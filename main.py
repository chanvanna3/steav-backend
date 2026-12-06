import asyncio
import base64
import binascii
import hashlib
import hmac
import json
import logging
import os
import secrets
import shutil
import sqlite3
import threading
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, Iterator, Optional

import aiofiles
from dotenv import load_dotenv
from fastapi import (
    FastAPI,
    File,
    Form,
    HTTPException,
    Request,
    UploadFile,
    Header,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

try:
    from google.oauth2 import id_token as google_id_token
    from google.auth.transport import requests as google_requests
except ImportError:
    google_id_token = None
    google_requests = None

from pipeline import (
    SUPPORTED_SOURCE_LANGS,
    DubbingOptions,
    cleanup_expired_files,
    generate_voice_preview,
    process_dubbing_job,
)

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("khmer_dubber.api")

GROQ_API_KEY = os.getenv("GROQ_API_KEY", "").strip()
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
MAX_UPLOAD_MB = int(os.getenv("MAX_UPLOAD_MB", "500"))
MAX_UPLOAD_BYTES = MAX_UPLOAD_MB * 1024 * 1024
JOB_RETENTION_HOURS = int(os.getenv("JOB_RETENTION_HOURS", "24"))

STORAGE_DIR = Path(os.getenv("STORAGE_DIR", "./storage")).resolve()
UPLOADS_DIR = STORAGE_DIR / "uploads"
TEMP_DIR = STORAGE_DIR / "temp"
OUTPUTS_DIR = STORAGE_DIR / "outputs"
CACHE_DIR = STORAGE_DIR / "cache"
DB_PATH = STORAGE_DIR / "jobs.db"
LICENSE_SIGNING_SECRET = os.getenv("LICENSE_SIGNING_SECRET", "").strip()
SESSION_SECRET = (
    os.getenv("SESSION_SECRET", "").strip()
    or LICENSE_SIGNING_SECRET
    or secrets.token_hex(32)
)
SESSION_TTL_SECONDS = 365 * 24 * 3600
APP_ACCESS_TTL_SECONDS = 365 * 24 * 3600
APP_ACCESS_USER_ID = os.getenv("APP_ACCESS_USER_ID", "").strip()
APP_ACCESS_PASSCODE = os.getenv("APP_ACCESS_PASSCODE", "")
ACCESS_GATE_ENABLED = bool(APP_ACCESS_USER_ID or APP_ACCESS_PASSCODE)
GOOGLE_CLIENT_ID = os.getenv("GOOGLE_CLIENT_ID", "").strip()
LICENSE_PLAN_CODES = {"1_month": "1M", "6_month": "6M", "12_month": "12M"}
LICENSE_PLAN_DAYS = {"1_month": 30, "6_month": 183, "12_month": 365}

ALLOWED_VIDEO_EXTS = {".mp4", ".mov", ".m4v", ".webm", ".mkv", ".avi"}


class JobStore:
    """Thread-safe SQLite job status tracker."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_db(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    progress INTEGER NOT NULL,
                    stage TEXT NOT NULL,
                    output_url TEXT,
                    error TEXT,
                    metadata TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            try:
                conn.execute("ALTER TABLE jobs ADD COLUMN account_id TEXT")
            except sqlite3.OperationalError as exc:
                if "duplicate column name" not in str(exc).lower():
                    raise
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS site_metrics (
                    metric TEXT PRIMARY KEY,
                    value INTEGER NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS account_metrics (
                    account_id TEXT PRIMARY KEY,
                    completed_videos INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            completed_count = conn.execute(
                "SELECT COUNT(*) FROM jobs WHERE status = 'completed'"
            ).fetchone()[0]
            conn.execute(
                "INSERT OR IGNORE INTO site_metrics (metric, value) VALUES ('completed_videos', ?)",
                (completed_count,),
            )
            conn.commit()

    def create_job(self, job_id: str, account_id: str) -> dict[str, Any]:
        now = time.time()
        record = {
            "job_id": job_id,
            "status": "queued",
            "progress": 0,
            "stage": "Queued",
            "output_url": None,
            "error": None,
            "metadata": None,
            "created_at": now,
            "updated_at": now,
        }
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO jobs (job_id, status, progress, stage, output_url, error, metadata, created_at, updated_at, account_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    record["status"],
                    record["progress"],
                    record["stage"],
                    None,
                    None,
                    None,
                    now,
                    now,
                    account_id,
                ),
            )
            conn.commit()
        return record

    def update_job(
        self,
        job_id: str,
        *,
        status: Optional[str] = None,
        progress: Optional[int] = None,
        stage: Optional[str] = None,
        output_url: Optional[str] = None,
        error: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        fields: list[str] = ["updated_at = ?"]
        values: list[Any] = [time.time()]

        if status is not None:
            fields.append("status = ?")
            values.append(status)
        if progress is not None:
            fields.append("progress = ?")
            values.append(progress)
        if stage is not None:
            fields.append("stage = ?")
            values.append(stage)
        if output_url is not None:
            fields.append("output_url = ?")
            values.append(output_url)
        if error is not None:
            fields.append("error = ?")
            values.append(error)
        if metadata is not None:
            fields.append("metadata = ?")
            values.append(json.dumps(metadata, ensure_ascii=False))

        values.append(job_id)
        query = f"UPDATE jobs SET {', '.join(fields)} WHERE job_id = ?"
        with self._lock, self._connect() as conn:
            previous_status = None
            if status == "completed":
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT status, account_id FROM jobs WHERE job_id = ?", (job_id,)
                ).fetchone()
                previous_status = row["status"] if row else None
                account_id = row["account_id"] if row else None
            updated = conn.execute(query, values)
            if (
                updated.rowcount
                and status == "completed"
                and previous_status != "completed"
            ):
                conn.execute(
                    "UPDATE site_metrics SET value = value + 1 WHERE metric = 'completed_videos'"
                )
                if account_id:
                    conn.execute(
                        """
                        INSERT INTO account_metrics (account_id, completed_videos)
                        VALUES (?, 1)
                        ON CONFLICT(account_id) DO UPDATE SET
                            completed_videos = completed_videos + 1
                        """,
                        (account_id,),
                    )
            conn.commit()

    def get_account_completed_videos(self, account_id: str) -> int:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT completed_videos FROM account_metrics WHERE account_id = ?",
                (account_id,),
            ).fetchone()
        return int(row["completed_videos"]) if row else 0

    def get_job(self, job_id: str) -> Optional[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
        if not row:
            return None
        meta = json.loads(row["metadata"]) if row["metadata"] else None
        return {
            "job_id": row["job_id"],
            "status": row["status"],
            "progress": row["progress"],
            "stage": row["stage"],
            "output_url": row["output_url"],
            "error": row["error"],
            "metadata": meta,
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def get_job_account_id(self, job_id: str) -> Optional[str]:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT account_id FROM jobs WHERE job_id = ?", (job_id,)
            ).fetchone()
        return str(row["account_id"]) if row and row["account_id"] else None

    def get_active_job(self, account_id: str) -> Optional[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                """
                SELECT job_id FROM jobs
                WHERE account_id = ? AND status IN ('queued', 'processing')
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (account_id,),
            ).fetchone()
        return self.get_job(str(row["job_id"])) if row else None

    def delete_expired_jobs(self, max_age_hours: int) -> int:
        cutoff = time.time() - (max_age_hours * 3600)
        with self._lock, self._connect() as conn:
            cur = conn.execute("DELETE FROM jobs WHERE created_at < ?", (cutoff,))
            conn.commit()
            return cur.rowcount


job_store = JobStore(DB_PATH)


class SiteStatsStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        with self._lock, sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS site_visitors (
                    visitor_id TEXT PRIMARY KEY,
                    first_seen REAL NOT NULL,
                    last_seen REAL NOT NULL
                )
                """
            )
            conn.commit()

    def record_visit(self, visitor_id: str) -> dict[str, int]:
        now = time.time()
        with self._lock, sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                INSERT INTO site_visitors (visitor_id, first_seen, last_seen)
                VALUES (?, ?, ?)
                ON CONFLICT(visitor_id) DO UPDATE SET last_seen = excluded.last_seen
                """,
                (visitor_id, now, now),
            )
            conn.commit()
        return self.get_stats()

    def get_stats(self) -> dict[str, int]:
        now = time.time()
        with self._lock, sqlite3.connect(self.db_path) as conn:
            online_now = conn.execute(
                "SELECT COUNT(*) FROM site_visitors WHERE last_seen >= ?",
                (now - 180,),
            ).fetchone()[0]
            all_users = conn.execute(
                "SELECT COUNT(*) FROM site_visitors"
            ).fetchone()[0]
            completed_videos = conn.execute(
                "SELECT value FROM site_metrics WHERE metric = 'completed_videos'"
            ).fetchone()[0]
        return {
            "online_now": online_now,
            "all_users": all_users,
            "completed_videos": completed_videos,
        }


site_stats_store = SiteStatsStore(DB_PATH)


class SiteVisitRequest(BaseModel):
    visitor_id: uuid.UUID


class AppAccessLoginRequest(BaseModel):
    user_id: str
    passcode: str


class LicenseStore:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._lock = threading.Lock()
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS accounts (
                    account_id TEXT PRIMARY KEY,
                    email TEXT,
                    name TEXT,
                    plan TEXT,
                    expires_at TEXT,
                    activated_key TEXT,
                    activation_source TEXT NOT NULL DEFAULT 'license_key',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS license_requests (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    account_id TEXT NOT NULL,
                    email TEXT,
                    plan TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS used_keys (
                    key TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    activated_at TEXT NOT NULL
                )
                """
            )
            # Safe schema migrations for existing SQLite databases
            for alter_sql in (
                "ALTER TABLE accounts ADD COLUMN revoked INTEGER NOT NULL DEFAULT 0",
                "ALTER TABLE accounts ADD COLUMN session_id TEXT",
                "ALTER TABLE accounts ADD COLUMN activation_source TEXT NOT NULL DEFAULT 'license_key'",
            ):
                try:
                    conn.execute(alter_sql)
                except sqlite3.OperationalError:
                    pass
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS account_sessions (
                    session_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY(account_id) REFERENCES accounts(account_id)
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_account_sessions_account_id "
                "ON account_sessions(account_id)"
            )
            now = datetime.now(timezone.utc).isoformat()
            conn.execute(
                """
                INSERT OR IGNORE INTO account_sessions (session_id, account_id, created_at)
                SELECT session_id, account_id, ?
                FROM accounts
                WHERE session_id IS NOT NULL AND TRIM(session_id) != ''
                """,
                (now,),
            )
            conn.execute(
                """
                DELETE FROM account_sessions
                WHERE EXISTS (
                    SELECT 1
                    FROM account_sessions AS newer
                    WHERE newer.account_id = account_sessions.account_id
                      AND (
                        newer.created_at > account_sessions.created_at
                        OR (
                            newer.created_at = account_sessions.created_at
                            AND newer.session_id > account_sessions.session_id
                        )
                      )
                )
                """
            )
            conn.execute("UPDATE accounts SET session_id = NULL WHERE session_id IS NOT NULL")
            conn.execute(
                """
                UPDATE accounts
                SET activated_key = (
                    SELECT used_keys.key
                    FROM used_keys
                    WHERE used_keys.account_id = accounts.account_id
                    ORDER BY used_keys.activated_at DESC, used_keys.key DESC
                    LIMIT 1
                )
                WHERE activated_key IS NULL
                  AND EXISTS (
                    SELECT 1
                    FROM used_keys
                    WHERE used_keys.account_id = accounts.account_id
                  )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS admin_activations (
                    activation_id TEXT PRIMARY KEY,
                    account_id TEXT NOT NULL,
                    plan TEXT NOT NULL,
                    expires_at TEXT NOT NULL,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.commit()

    def add_session(self, account_id: str, session_id: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        expired_before = (
            datetime.now(timezone.utc) - timedelta(seconds=SESSION_TTL_SECONDS)
        ).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute(
                "DELETE FROM account_sessions WHERE created_at < ?",
                (expired_before,),
            )
            conn.execute(
                "DELETE FROM account_sessions WHERE account_id = ?",
                (account_id,),
            )
            conn.execute(
                """
                INSERT INTO account_sessions (session_id, account_id, created_at)
                VALUES (?, ?, ?)
                """,
                (session_id, account_id, now),
            )
            conn.commit()

    def remove_session(self, account_id: str, session_id: str) -> None:
        with self._lock, self._connect() as conn:
            conn.execute(
                "DELETE FROM account_sessions WHERE account_id = ? AND session_id = ?",
                (account_id, session_id),
            )
            conn.commit()

    def has_session(self, account_id: str, session_id: str) -> bool:
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT session_id FROM account_sessions WHERE account_id = ?",
                (account_id,),
            ).fetchall()
        return any(
            hmac.compare_digest(str(row["session_id"]), session_id) for row in rows
        )

    def set_revoked(self, account_id: str, revoked: bool) -> Optional[dict[str, Any]]:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute(
                "UPDATE accounts SET revoked = ?, session_id = CASE WHEN ? = 1 THEN NULL ELSE session_id END, updated_at = ? WHERE account_id = ?",
                (1 if revoked else 0, 1 if revoked else 0, now, account_id),
            )
            if revoked:
                conn.execute(
                    "DELETE FROM account_sessions WHERE account_id = ?",
                    (account_id,),
                )
            row = conn.execute(
                """
                SELECT a.*, u.activated_at
                FROM accounts a
                LEFT JOIN used_keys u ON a.activated_key = u.key
                WHERE a.account_id = ?
                """,
                (account_id,),
            ).fetchone()
            conn.commit()
        return dict(row) if row else None

    def save_account(self, account_id: str, email: str, name: str) -> dict[str, Any]:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO accounts (account_id, email, name, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    email=excluded.email,
                    name=excluded.name,
                    updated_at=excluded.updated_at
                """,
                (account_id, email, name, now, now),
            )
            row = conn.execute(
                """
                SELECT a.*, u.activated_at
                FROM accounts a
                LEFT JOIN used_keys u ON a.activated_key = u.key
                WHERE a.account_id = ?
                """,
                (account_id,),
            ).fetchone()
            conn.commit()
        return dict(row)

    def get_account(self, account_id: str) -> Optional[dict[str, Any]]:
        with self._lock, self._connect() as conn:
            row = conn.execute(
                """
                SELECT a.*, u.activated_at
                FROM accounts a
                LEFT JOIN used_keys u ON a.activated_key = u.key
                WHERE a.account_id = ?
                """,
                (account_id,),
            ).fetchone()
        return dict(row) if row else None

    def request_plan(self, account_id: str, email: str, plan: str) -> None:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            conn.execute(
                """
                INSERT INTO license_requests (account_id, email, plan, status, created_at)
                VALUES (?, ?, ?, 'pending', ?)
                """,
                (account_id, email, plan, now),
            )
            conn.commit()

    def activate(self, account_id: str, plan: str, expires_at: datetime, key: str) -> dict[str, Any]:
        now = datetime.now(timezone.utc).isoformat()
        with self._lock, self._connect() as conn:
            existing = conn.execute(
                "SELECT account_id FROM used_keys WHERE key = ?", (key,)
            ).fetchone()
            if existing:
                if existing["account_id"] != account_id:
                    raise HTTPException(
                        status_code=409,
                        detail="License key already belongs to another account.",
                    )
                raise HTTPException(
                    status_code=409,
                    detail="This license key has already been redeemed and cannot be reused.",
                )
            conn.execute(
                "INSERT INTO used_keys (key, account_id, activated_at) VALUES (?, ?, ?)",
                (key, account_id, now),
            )
            conn.execute(
                """
                UPDATE accounts
                SET plan = ?, expires_at = ?, activated_key = ?,
                    activation_source = 'license_key', updated_at = ?
                WHERE account_id = ?
                """,
                (plan, expires_at.isoformat(), key, now, account_id),
            )
            row = conn.execute(
                """
                SELECT a.*, u.activated_at
                FROM accounts a
                LEFT JOIN used_keys u ON a.activated_key = u.key
                WHERE a.account_id = ?
                """,
                (account_id,),
            ).fetchone()
            conn.commit()
        return dict(row)

    def admin_activate(
        self, account_id: str, plan: str, activation_id: str
    ) -> dict[str, Any]:
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing_activation = conn.execute(
                """
                SELECT account_id, plan
                FROM admin_activations
                WHERE activation_id = ?
                """,
                (activation_id,),
            ).fetchone()
            if existing_activation:
                if (
                    existing_activation["account_id"] != account_id
                    or existing_activation["plan"] != plan
                ):
                    raise HTTPException(
                        status_code=409,
                        detail="This activation ID was already used for a different request.",
                    )
            else:
                account = conn.execute(
                    "SELECT expires_at, revoked FROM accounts WHERE account_id = ?",
                    (account_id,),
                ).fetchone()
                if not account:
                    raise HTTPException(status_code=404, detail="Account not found.")
                if account["revoked"]:
                    raise HTTPException(
                        status_code=403,
                        detail="Cannot activate a suspended account.",
                    )

                starts_at = now
                if account["expires_at"]:
                    current_expiry = datetime.fromisoformat(account["expires_at"])
                    if current_expiry.tzinfo is None:
                        current_expiry = current_expiry.replace(tzinfo=timezone.utc)
                    if current_expiry > starts_at:
                        starts_at = current_expiry
                expires_at = starts_at + timedelta(days=LICENSE_PLAN_DAYS[plan])
                expires_iso = expires_at.isoformat()
                conn.execute(
                    """
                    UPDATE accounts
                    SET plan = ?, expires_at = ?,
                        activation_source = 'admin', updated_at = ?
                    WHERE account_id = ?
                    """,
                    (plan, expires_iso, now_iso, account_id),
                )
                conn.execute(
                    """
                    INSERT INTO admin_activations
                        (activation_id, account_id, plan, expires_at, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (activation_id, account_id, plan, expires_iso, now_iso),
                )

            row = conn.execute(
                """
                SELECT a.*, u.activated_at
                FROM accounts a
                LEFT JOIN used_keys u ON a.activated_key = u.key
                WHERE a.account_id = ?
                """,
                (account_id,),
            ).fetchone()
            conn.commit()
        return dict(row)


license_store = LicenseStore(DB_PATH)


def _license_key(account_id: str, plan: str) -> str:
    if not LICENSE_SIGNING_SECRET:
        raise HTTPException(status_code=500, detail="LICENSE_SIGNING_SECRET is not configured.")
    plan_code = LICENSE_PLAN_CODES.get(plan)
    if not plan_code:
        raise HTTPException(status_code=400, detail="Invalid plan.")
    payload = f"$teav-dubber|{account_id}|{plan}"
    digest = hmac.new(
        LICENSE_SIGNING_SECRET.encode("utf-8"),
        payload.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    suffix = digest.hex().upper()[:10]
    return f"TAV-{plan_code}-{suffix}"


class SlidingWindowRateLimiter:
    """Thread-safe in-memory rate limiter to block brute-force and spam."""

    def __init__(self, max_requests: int, window_seconds: int) -> None:
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._lock = threading.Lock()
        self._hits: dict[str, list[float]] = defaultdict(list)

    def check_and_record(self, bucket: str) -> None:
        now = time.time()
        cutoff = now - self.window_seconds
        with self._lock:
            recent = [t for t in self._hits[bucket] if t > cutoff]
            if len(recent) >= self.max_requests:
                self._hits[bucket] = recent
                raise HTTPException(
                    status_code=429,
                    detail="Too many attempts. Please wait a few minutes and try again.",
                )
            recent.append(now)
            self._hits[bucket] = recent


activate_rate_limiter = SlidingWindowRateLimiter(max_requests=5, window_seconds=900)
request_rate_limiter = SlidingWindowRateLimiter(max_requests=3, window_seconds=600)
app_access_rate_limiter = SlidingWindowRateLimiter(max_requests=8, window_seconds=900)
_active_dub_accounts_lock = threading.Lock()
_active_dub_accounts: set[str] = set()
_active_dub_jobs: dict[str, asyncio.Task[None]] = {}


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(encoded: str) -> bytes:
    padding = "=" * (-len(encoded) % 4)
    return base64.urlsafe_b64decode(encoded + padding)


def _app_access_signing_key() -> bytes:
    secret = f"{SESSION_SECRET}\0{APP_ACCESS_PASSCODE}".encode("utf-8")
    return hmac.new(secret, b"$teav-dubber-app-access-v1", hashlib.sha256).digest()


def _issue_app_access_token(user_id: str) -> str:
    payload = json.dumps(
        {
            "sub": user_id,
            "typ": "app_access",
            "exp": int(time.time()) + APP_ACCESS_TTL_SECONDS,
        },
        separators=(",", ":"),
    ).encode("utf-8")
    body = _b64url_encode(payload)
    signature = hmac.new(
        _app_access_signing_key(),
        body.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return f"{body}.{_b64url_encode(signature)}"


def _require_app_access_token(token: str) -> None:
    if not ACCESS_GATE_ENABLED:
        return
    if not APP_ACCESS_USER_ID or not APP_ACCESS_PASSCODE:
        raise HTTPException(
            status_code=503,
            detail="Application access credentials are not fully configured.",
        )

    parts = token.strip().split(".")
    if len(parts) != 2:
        raise HTTPException(status_code=401, detail="Application access login required.")
    body, signature_b64 = parts
    try:
        provided_signature = _b64url_decode(signature_b64)
        claims = json.loads(_b64url_decode(body).decode("utf-8"))
        body_bytes = body.encode("ascii")
        expires_at = int(claims.get("exp", 0)) if isinstance(claims, dict) else 0
    except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError, binascii.Error) as exc:
        raise HTTPException(status_code=401, detail="Invalid application access token.") from exc

    expected_signature = hmac.new(
        _app_access_signing_key(),
        body_bytes,
        hashlib.sha256,
    ).digest()
    if not hmac.compare_digest(provided_signature, expected_signature):
        raise HTTPException(status_code=401, detail="Invalid application access token.")
    if (
        not isinstance(claims, dict)
        or claims.get("typ") != "app_access"
        or claims.get("sub") != APP_ACCESS_USER_ID
        or expires_at < int(time.time())
    ):
        raise HTTPException(status_code=401, detail="Application access session expired.")


def _issue_session_token(account_id: str, session_id: str) -> str:
    payload = json.dumps(
        {
            "sub": account_id,
            "sid": session_id,
            "exp": int(time.time()) + SESSION_TTL_SECONDS,
        },
        separators=(",", ":"),
    ).encode("utf-8")
    body = _b64url_encode(payload)
    sig = hmac.new(
        SESSION_SECRET.encode("utf-8"),
        body.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return f"{body}.{_b64url_encode(sig)}"


def _require_authenticated_account(authorization: str) -> dict[str, Any]:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise HTTPException(
            status_code=401,
            detail="Authentication required. Please sign in with Google.",
        )
    token = authorization[7:].strip()
    parts = token.split(".")
    if len(parts) != 2:
        raise HTTPException(status_code=401, detail="Invalid session token.")
    body, sig_b64 = parts
    expected_sig = hmac.new(
        SESSION_SECRET.encode("utf-8"),
        body.encode("ascii"),
        hashlib.sha256,
    ).digest()
    try:
        provided_sig = _b64url_decode(sig_b64)
        claims = json.loads(_b64url_decode(body).decode("utf-8"))
    except Exception as exc:
        raise HTTPException(status_code=401, detail="Malformed session token.") from exc

    if not hmac.compare_digest(provided_sig, expected_sig):
        raise HTTPException(status_code=401, detail="Invalid session signature.")

    if int(claims.get("exp", 0)) < int(time.time()):
        raise HTTPException(
            status_code=401,
            detail="Session expired. Please sign in with Google again.",
        )

    account_id = str(claims.get("sub") or "").strip()
    session_id = str(claims.get("sid") or "").strip()
    if not account_id or not session_id:
        raise HTTPException(status_code=401, detail="Invalid session claims.")

    account = license_store.get_account(account_id)
    if not account:
        raise HTTPException(status_code=401, detail="Account not found.")
    if account.get("revoked"):
        raise HTTPException(status_code=403, detail="This account has been suspended.")
    if not license_store.has_session(account_id, session_id):
        raise HTTPException(
            status_code=401,
            detail="Session ended. Please sign in again.",
        )
    account["authenticated_session_id"] = session_id
    return account


def _license_status(account: Optional[dict[str, Any]]) -> dict[str, Any]:
    if not account or account.get("revoked"):
        return {
            "active": False,
            "plan": None,
            "expires_at": None,
            "activated_at": None,
            "license_key": None,
        }
    expires_raw = account.get("expires_at")
    if not expires_raw:
        return {
            "active": False,
            "plan": None,
            "expires_at": None,
            "activated_at": None,
            "license_key": None,
        }
    expires = datetime.fromisoformat(expires_raw)
    plan = account.get("plan")
    activated_key = str(account.get("activated_key") or "").strip().upper()
    if account.get("activation_source") == "admin":
        entitlement_valid = True
    else:
        entitlement_valid = False
        if plan in LICENSE_PLAN_CODES and activated_key and LICENSE_SIGNING_SECRET:
            expected = _license_key(str(account["account_id"]), plan)
            entitlement_valid = hmac.compare_digest(activated_key, expected)
    active = entitlement_valid and expires > datetime.now(timezone.utc)
    return {
        "active": active,
        "plan": plan,
        "expires_at": expires_raw,
        "activated_at": account.get("activated_at"),
        "license_key": activated_key or None,
    }


async def _scheduled_cleanup_loop() -> None:
    while True:
        try:
            removed_files = await asyncio.to_thread(
                cleanup_expired_files, STORAGE_DIR, JOB_RETENTION_HOURS
            )
            removed_rows = await asyncio.to_thread(
                job_store.delete_expired_jobs, JOB_RETENTION_HOURS
            )
            if removed_files or removed_rows:
                logger.info(
                    "Auto-cleanup removed %d expired file/dir entries and %d DB records.",
                    removed_files,
                    removed_rows,
                )
        except Exception as exc:
            logger.exception("Auto-cleanup error: %s", exc)
        await asyncio.sleep(1800)  # Run every 30 minutes


@asynccontextmanager
async def lifespan(_app: FastAPI):
    for directory in (UPLOADS_DIR, TEMP_DIR, OUTPUTS_DIR, CACHE_DIR):
        directory.mkdir(parents=True, exist_ok=True)

    cleanup_expired_files(STORAGE_DIR, JOB_RETENTION_HOURS)
    cleanup_task = asyncio.create_task(_scheduled_cleanup_loop())
    logger.info("Khmer AI Dubber backend started (storage=%s).", STORAGE_DIR)
    try:
        yield
    finally:
        cleanup_task.cancel()
        try:
            await cleanup_task
        except asyncio.CancelledError:
            pass


app = FastAPI(
    title="Khmer AI Video Dubber API",
    version="1.0.0",
    lifespan=lifespan,
)

raw_origins = os.getenv("CORS_ORIGINS", "*")
allow_origins = (
    ["*"]
    if raw_origins.strip() == "*"
    else [origin.strip() for origin in raw_origins.split(",") if origin.strip()]
)

OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
app.mount("/outputs", StaticFiles(directory=str(OUTPUTS_DIR)), name="outputs")


@app.middleware("http")
async def require_app_access(request: Request, call_next: Any) -> Any:
    path = request.url.path
    public_paths = {
        "/api/health",
        "/api/access/login",
        "/api/stats",
        "/api/stats/visit",
    }
    public_prefixes = (
        "/api/admin/",
        "/api/download/",
        "/api/voice-preview/",
    )
    if (
        not ACCESS_GATE_ENABLED
        or request.method == "OPTIONS"
        or not path.startswith("/api/")
        or path in public_paths
        or path.startswith(public_prefixes)
    ):
        return await call_next(request)

    try:
        _require_app_access_token(request.headers.get("x-app-access", ""))
    except HTTPException as exc:
        return JSONResponse(
            status_code=exc.status_code,
            content={"detail": exc.detail},
        )
    return await call_next(request)


app.add_middleware(
    CORSMiddleware,
    allow_origins=allow_origins,
    allow_credentials=False if "*" in allow_origins else True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Disposition", "Content-Length", "Content-Range", "Accept-Ranges"],
)


async def _run_dubbing_task(
    job_id: str,
    account_id: str,
    uploaded_path: Optional[Path],
    video_url: Optional[str],
    options: DubbingOptions,
    logo_path: Optional[Path],
) -> None:
    work_dir = TEMP_DIR / job_id

    def on_progress(progress: int, stage: str) -> None:
        job_store.update_job(
            job_id,
            status="processing",
            progress=progress,
            stage=stage,
        )

    try:
        job_store.update_job(job_id, status="processing", progress=3, stage="Initializing")
        result = await process_dubbing_job(
            job_id=job_id,
            input_video_path=uploaded_path,
            video_url=video_url,
            options=options,
            work_dir=work_dir,
            output_dir=OUTPUTS_DIR,
            groq_api_key=GROQ_API_KEY,
            gemini_api_key=GEMINI_API_KEY,
            max_upload_mb=MAX_UPLOAD_MB,
            on_progress=on_progress,
            logo_path=logo_path,
        )
        job_store.update_job(
            job_id,
            status="completed",
            progress=100,
            stage="Completed",
            output_url=f"/outputs/{result.output_path.name}",
            metadata={
                "duration": result.duration,
                "segment_count": result.segment_count,
                "detected_language": result.detected_language,
                "voice_name": result.voice_name,
                "segments": result.segments,
            },
        )
    except asyncio.CancelledError:
        logger.info("Job %s was cancelled by its owner.", job_id)
        job_store.update_job(
            job_id,
            status="cancelled",
            stage="Cancelled",
            error="Cancelled by user.",
        )
        raise
    except Exception as exc:
        logger.exception("Job %s failed: %s", job_id, exc)
        job_store.update_job(
            job_id,
            status="failed",
            stage="Failed",
            error=str(exc),
        )
    finally:
        with _active_dub_accounts_lock:
            _active_dub_accounts.discard(account_id)
            _active_dub_jobs.pop(job_id, None)
        # Remove temporary working files & raw upload immediately to save disk space
        if work_dir.exists():
            shutil.rmtree(work_dir, ignore_errors=True)
        if uploaded_path and uploaded_path.exists():
            uploaded_path.unlink(missing_ok=True)
        if logo_path and logo_path.exists():
            logo_path.unlink(missing_ok=True)
        job = job_store.get_job(job_id)
        if job and job["status"] == "cancelled":
            (OUTPUTS_DIR / f"{job_id}_khmer.mp4").unlink(missing_ok=True)


@app.get("/api/health")
async def health_check() -> dict[str, Any]:
    return {
        "status": "ok",
        "groq_configured": bool(GROQ_API_KEY),
        "gemini_configured": bool(GEMINI_API_KEY),
        "max_upload_mb": MAX_UPLOAD_MB,
        "google_configured": bool(GOOGLE_CLIENT_ID),
        "google_client_id": GOOGLE_CLIENT_ID,
        "access_gate_enabled": ACCESS_GATE_ENABLED,
        "persistent_storage_mounted": STORAGE_DIR.is_mount(),
        "license_database_exists": DB_PATH.is_file(),
    }


@app.post("/api/access/login")
async def app_access_login(
    payload: AppAccessLoginRequest,
    request: Request,
) -> dict[str, Any]:
    if not APP_ACCESS_USER_ID or not APP_ACCESS_PASSCODE:
        raise HTTPException(
            status_code=503,
            detail="Application access credentials are not configured on the server.",
        )
    client_ip = request.client.host if request.client else "unknown"
    app_access_rate_limiter.check_and_record(f"ip:{client_ip}")
    valid_user = hmac.compare_digest(
        payload.user_id.strip().encode("utf-8"),
        APP_ACCESS_USER_ID.encode("utf-8"),
    )
    valid_passcode = hmac.compare_digest(
        payload.passcode.encode("utf-8"),
        APP_ACCESS_PASSCODE.encode("utf-8"),
    )
    if not valid_user or not valid_passcode:
        raise HTTPException(status_code=401, detail="User ID or passcode is incorrect.")
    return {
        "access_token": _issue_app_access_token(APP_ACCESS_USER_ID),
        "expires_in": APP_ACCESS_TTL_SECONDS,
    }


@app.get("/api/access/verify")
async def verify_app_access() -> dict[str, bool]:
    return {"ok": True}


@app.get("/api/stats")
async def get_site_stats() -> dict[str, int]:
    return site_stats_store.get_stats()


@app.get("/api/stats/me")
async def get_my_video_stats(
    authorization: str = Header(default=""),
) -> dict[str, int]:
    account = _require_authenticated_account(authorization)
    return {
        "completed_videos": job_store.get_account_completed_videos(
            str(account["account_id"])
        )
    }


@app.post("/api/stats/visit")
async def record_site_visit(payload: SiteVisitRequest) -> dict[str, int]:
    return site_stats_store.record_visit(str(payload.visitor_id))


@app.post("/api/auth/google")
async def auth_google(credential: str = Form(...)) -> dict[str, Any]:
    if not GOOGLE_CLIENT_ID or google_id_token is None:
        raise HTTPException(
            status_code=503,
            detail="Google Sign-In is not configured on the server.",
        )
    try:
        claims = google_id_token.verify_oauth2_token(
            credential,
            google_requests.Request(),
            audience=GOOGLE_CLIENT_ID,
            clock_skew_in_seconds=10,
        )
    except Exception as exc:
        raise HTTPException(status_code=401, detail="Invalid Google credential.") from exc

    account_id = str(claims.get("sub") or "")
    email = str(claims.get("email") or "")
    name = str(claims.get("name") or "")
    if not account_id:
        raise HTTPException(status_code=401, detail="Google account ID is missing.")
    account = license_store.save_account(account_id, email, name)
    if account.get("revoked"):
        raise HTTPException(status_code=403, detail="This account has been suspended.")
    session_id = secrets.token_hex(16)
    license_store.add_session(account_id, session_id)
    session_token = _issue_session_token(account_id, session_id)
    status = _license_status(account)
    return {
        "account_id": account_id,
        "email": email,
        "name": name,
        "license": status,
        "license_key": account.get("activated_key") or "",
        "session_token": session_token,
    }


@app.post("/api/auth/logout")
async def auth_logout(
    authorization: str = Header(default=""),
) -> dict[str, Any]:
    account = _require_authenticated_account(authorization)
    license_store.remove_session(
        str(account["account_id"]),
        str(account["authenticated_session_id"]),
    )
    return {"ok": True}


@app.get("/api/license/status")
async def license_status(
    authorization: str = Header(default=""),
) -> dict[str, Any]:
    account = _require_authenticated_account(authorization)
    return _license_status(account)


@app.post("/api/license/request")
async def request_license(
    plan: str = Form(...),
    authorization: str = Header(default=""),
) -> dict[str, Any]:
    account = _require_authenticated_account(authorization)
    account_id = str(account["account_id"])
    request_rate_limiter.check_and_record(f"req:{account_id}")
    if plan not in LICENSE_PLAN_CODES:
        raise HTTPException(status_code=400, detail="Invalid plan.")
    license_store.request_plan(account_id, str(account.get("email") or ""), plan)
    return {"ok": True, "status": "pending"}


@app.post("/api/license/activate")
async def activate_license(
    request: Request,
    key: str = Form(...),
    authorization: str = Header(default=""),
) -> dict[str, Any]:
    account = _require_authenticated_account(authorization)
    account_id = str(account["account_id"])
    client_ip = request.client.host if request.client else "unknown"
    activate_rate_limiter.check_and_record(f"ip:{client_ip}")
    activate_rate_limiter.check_and_record(f"acct:{account_id}")

    normalized_key = key.strip().upper()
    plan = next(
        (
            plan_name
            for plan_name, plan_code in LICENSE_PLAN_CODES.items()
            if normalized_key.startswith(f"TAV-{plan_code}-")
        ),
        None,
    )
    if plan is None:
        raise HTTPException(status_code=400, detail="Invalid license key.")

    expected = _license_key(account_id, plan)
    if not hmac.compare_digest(normalized_key, expected):
        raise HTTPException(status_code=400, detail="License key does not belong to this account.")

    expires_at = datetime.now(timezone.utc) + timedelta(days=LICENSE_PLAN_DAYS[plan])
    updated_account = license_store.activate(account_id, plan, expires_at, normalized_key)
    return {"ok": True, "license": _license_status(updated_account)}


@app.post("/api/admin/license/generate")
async def generate_license(
    account_id: str = Form(...),
    plan: str = Form(...),
    x_admin_secret: str = Header(default=""),
) -> dict[str, Any]:
    admin_secret = os.getenv("ADMIN_SECRET", "").strip()
    if not admin_secret or not hmac.compare_digest(x_admin_secret, admin_secret):
        raise HTTPException(status_code=401, detail="Admin authorization required.")
    if plan not in LICENSE_PLAN_CODES:
        raise HTTPException(status_code=400, detail="Invalid plan.")
    return {"key": _license_key(account_id.strip(), plan), "plan": plan}


@app.post("/api/admin/license/activate")
async def admin_activate_license(
    account_id: str = Form(...),
    plan: str = Form(...),
    activation_id: str = Form(...),
    x_admin_secret: str = Header(default=""),
) -> dict[str, Any]:
    admin_secret = os.getenv("ADMIN_SECRET", "").strip()
    if not admin_secret or not hmac.compare_digest(x_admin_secret, admin_secret):
        raise HTTPException(status_code=401, detail="Admin authorization required.")
    normalized_account_id = account_id.strip()
    if not normalized_account_id:
        raise HTTPException(status_code=400, detail="Account ID is required.")
    if plan not in LICENSE_PLAN_CODES:
        raise HTTPException(status_code=400, detail="Invalid plan.")
    try:
        normalized_activation_id = str(uuid.UUID(activation_id.strip()))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Invalid activation ID.") from exc

    updated_account = license_store.admin_activate(
        normalized_account_id, plan, normalized_activation_id
    )
    status = _license_status(updated_account)
    logger.info(
        "Admin activation completed for plan %s through operation %s.",
        plan,
        normalized_activation_id,
    )
    return {
        "ok": True,
        "activation_id": normalized_activation_id,
        "license": status,
    }


@app.post("/api/admin/license/revoke")
async def revoke_license(
    account_id: str = Form(...),
    revoked: bool = Form(default=True),
    x_admin_secret: str = Header(default=""),
) -> dict[str, Any]:
    admin_secret = os.getenv("ADMIN_SECRET", "").strip()
    if not admin_secret or not hmac.compare_digest(x_admin_secret, admin_secret):
        raise HTTPException(status_code=401, detail="Admin authorization required.")
    updated = license_store.set_revoked(account_id.strip(), bool(revoked))
    if not updated:
        raise HTTPException(status_code=404, detail="Account not found.")
    return {"ok": True, "account_id": account_id.strip(), "revoked": bool(revoked)}


@app.post("/api/dub")
async def create_dub_job(
    authorization: str = Header(default=""),
    file: Optional[UploadFile] = File(default=None),
    video_url: Optional[str] = Form(default=None),
    source_lang: str = Form(default="auto"),
    voice_gender: str = Form(default="female"),
    audio_mode: str = Form(default="ducking"),
    burn_subtitles: bool = Form(default=False),
    blur_original_subtitles: bool = Form(default=False),
    fast_mode: bool = Form(default=False),
    logo: Optional[UploadFile] = File(default=None),
    logo_x: float = Form(default=0.85),
    logo_y: float = Form(default=0.15),
    bgm_volume: float = Form(default=1.0),
    dub_volume: float = Form(default=1.15),
    ducking_level: str = Form(default="medium"),
) -> dict[str, Any]:
    account = _require_authenticated_account(authorization)
    account_id = str(account["account_id"])
    status = _license_status(account)
    if not status["active"]:
        raise HTTPException(
            status_code=402,
            detail="Active subscription required. Choose a 6-month or 12-month plan.",
        )

    with _active_dub_accounts_lock:
        if account_id in _active_dub_accounts:
            raise HTTPException(
                status_code=429,
                detail="A dubbing job is already running for your account. Please wait for it to finish.",
            )

    if not GROQ_API_KEY or not GEMINI_API_KEY:
        raise HTTPException(
            status_code=500,
            detail="Server API keys (GROQ_API_KEY / GEMINI_API_KEY) are not configured.",
        )

    cleaned_url = video_url.strip() if video_url else None
    if not file and not cleaned_url:
        raise HTTPException(
            status_code=400,
            detail="Please upload a video file or provide a video URL.",
        )
    if file and cleaned_url:
        raise HTTPException(
            status_code=400,
            detail="Provide either a video file upload or a video URL, not both.",
        )

    norm_lang = source_lang.strip().lower()
    if norm_lang not in SUPPORTED_SOURCE_LANGS:
        raise HTTPException(
            status_code=400,
            detail=f"Unsupported source_lang '{source_lang}'. Allowed: {sorted(SUPPORTED_SOURCE_LANGS)}",
        )

    norm_gender = "male" if voice_gender.strip().lower() == "male" else "female"
    norm_audio_mode = (
        "mute_original"
        if audio_mode.strip().lower() == "mute_original"
        else "ducking"
    )
    if not (0.0 <= logo_x <= 1.0 and 0.0 <= logo_y <= 1.0):
        raise HTTPException(status_code=400, detail="Logo position must be between 0 and 1.")

    job_id = uuid.uuid4().hex[:12]
    uploaded_path: Optional[Path] = None
    logo_path: Optional[Path] = None

    if file:
        ext = Path(file.filename or "video.mp4").suffix.lower()
        if ext not in ALLOWED_VIDEO_EXTS:
            ext = ".mp4"
        uploaded_path = UPLOADS_DIR / f"{job_id}{ext}"

        total_bytes = 0
        try:
            async with aiofiles.open(uploaded_path, "wb") as out_file:
                while True:
                    chunk = await file.read(1024 * 1024)
                    if not chunk:
                        break
                    total_bytes += len(chunk)
                    if total_bytes > MAX_UPLOAD_BYTES:
                        raise HTTPException(
                            status_code=413,
                            detail=f"File exceeds maximum allowed size of {MAX_UPLOAD_MB} MB.",
                        )
                    await out_file.write(chunk)
        except HTTPException:
            uploaded_path.unlink(missing_ok=True)
            raise
        except Exception as exc:
            uploaded_path.unlink(missing_ok=True)
            raise HTTPException(status_code=500, detail=f"Failed to save upload: {exc}")

        if total_bytes == 0:
            uploaded_path.unlink(missing_ok=True)
            raise HTTPException(status_code=400, detail="Uploaded file is empty.")

    if logo:
        logo_ext = Path(logo.filename or "").suffix.lower()
        allowed_logo_exts = {".png", ".jpg", ".jpeg", ".webp"}
        if logo_ext not in allowed_logo_exts:
            if uploaded_path and uploaded_path.exists():
                uploaded_path.unlink(missing_ok=True)
            raise HTTPException(
                status_code=400,
                detail="Logo must be a PNG, JPG, or WebP image.",
            )

        logo_header = await logo.read(12)
        is_valid_logo = (
            (logo_ext == ".png" and logo_header.startswith(b"\x89PNG\r\n\x1a\n"))
            or (logo_ext in {".jpg", ".jpeg"} and logo_header.startswith(b"\xff\xd8\xff"))
            or (
                logo_ext == ".webp"
                and logo_header.startswith(b"RIFF")
                and logo_header[8:12] == b"WEBP"
            )
        )
        if not is_valid_logo:
            if uploaded_path and uploaded_path.exists():
                uploaded_path.unlink(missing_ok=True)
            raise HTTPException(status_code=400, detail="Uploaded logo is not a valid image.")

        logo_path = UPLOADS_DIR / f"{job_id}_logo{logo_ext}"
        try:
            async with aiofiles.open(logo_path, "wb") as out_logo:
                total_logo_bytes = len(logo_header)
                await out_logo.write(logo_header)
                while True:
                    chunk = await logo.read(64 * 1024)
                    if not chunk:
                        break
                    total_logo_bytes += len(chunk)
                    if total_logo_bytes > 5 * 1024 * 1024:
                        raise HTTPException(
                            status_code=413,
                            detail="Logo file exceeds the 5 MB limit.",
                        )
                    await out_logo.write(chunk)
        except HTTPException:
            logo_path.unlink(missing_ok=True)
            if uploaded_path and uploaded_path.exists():
                uploaded_path.unlink(missing_ok=True)
            raise
        except Exception as exc:
            logo_path.unlink(missing_ok=True)
            if uploaded_path and uploaded_path.exists():
                uploaded_path.unlink(missing_ok=True)
            raise HTTPException(status_code=500, detail=f"Failed to save logo: {exc}")

    norm_ducking = ducking_level.strip().lower()
    if norm_ducking not in {"light", "medium", "strong"}:
        norm_ducking = "medium"

    options = DubbingOptions(
        source_lang=norm_lang,
        voice_gender=norm_gender,
        audio_mode=norm_audio_mode,
        burn_subtitles=bool(burn_subtitles),
        blur_original_subtitles=bool(blur_original_subtitles),
        fast_mode=bool(fast_mode),
        bgm_volume=min(max(float(bgm_volume), 0.1), 1.0),
        dub_volume=min(max(float(dub_volume), 0.5), 1.6),
        ducking_level=norm_ducking,
        logo_x=logo_x,
        logo_y=logo_y,
    )

    with _active_dub_accounts_lock:
        if account_id in _active_dub_accounts:
            if uploaded_path and uploaded_path.exists():
                uploaded_path.unlink(missing_ok=True)
            if logo_path and logo_path.exists():
                logo_path.unlink(missing_ok=True)
            raise HTTPException(
                status_code=429,
                detail="A dubbing job is already running for your account. Please wait for it to finish.",
            )
        _active_dub_accounts.add(account_id)

    try:
        record = job_store.create_job(job_id, account_id)
        task = asyncio.create_task(
            _run_dubbing_task(
                job_id,
                account_id,
                uploaded_path,
                cleaned_url,
                options,
                logo_path,
            )
        )
        with _active_dub_accounts_lock:
            _active_dub_jobs[job_id] = task
        await asyncio.sleep(0)
    except Exception:
        with _active_dub_accounts_lock:
            _active_dub_accounts.discard(account_id)
            _active_dub_jobs.pop(job_id, None)
        if uploaded_path and uploaded_path.exists():
            uploaded_path.unlink(missing_ok=True)
        if logo_path and logo_path.exists():
            logo_path.unlink(missing_ok=True)
        raise
    return record


@app.get("/api/jobs/active")
async def get_active_dubbing_job(
    authorization: str = Header(default=""),
) -> Optional[dict[str, Any]]:
    account = _require_authenticated_account(authorization)
    account_id = str(account["account_id"])
    job = job_store.get_active_job(account_id)
    if not job:
        return None

    with _active_dub_accounts_lock:
        task = _active_dub_jobs.get(job["job_id"])
        if task is not None and not task.done():
            return job
        _active_dub_jobs.pop(job["job_id"], None)
        _active_dub_accounts.discard(account_id)

    job_store.update_job(
        job["job_id"],
        status="failed",
        stage="Failed",
        error="This job was interrupted and is no longer running. Please start it again.",
    )
    return None


@app.post("/api/jobs/{job_id}/cancel")
async def cancel_dubbing_job(
    job_id: str,
    authorization: str = Header(default=""),
) -> dict[str, Any]:
    account = _require_authenticated_account(authorization)
    account_id = str(account["account_id"])
    if not job_id.isalnum():
        raise HTTPException(status_code=400, detail="Invalid job ID.")

    job = job_store.get_job(job_id)
    if not job or job_store.get_job_account_id(job_id) != account_id:
        raise HTTPException(status_code=404, detail="Dubbing job not found.")
    if job["status"] not in {"queued", "processing"}:
        return job

    with _active_dub_accounts_lock:
        task = _active_dub_jobs.get(job_id)
        if task is None or task.done():
            raise HTTPException(
                status_code=409,
                detail="This job is no longer running and cannot be cancelled.",
            )
        task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass

    with _active_dub_accounts_lock:
        _active_dub_accounts.discard(account_id)
        _active_dub_jobs.pop(job_id, None)

    updated_job = job_store.get_job(job_id)
    if not updated_job:
        raise HTTPException(status_code=404, detail="Dubbing job not found.")
    return updated_job


@app.get("/api/status/{job_id}")
async def get_job_status(job_id: str) -> dict[str, Any]:
    if not job_id.isalnum():
        raise HTTPException(status_code=400, detail="Invalid job ID.")
    record = job_store.get_job(job_id)
    if not record:
        raise HTTPException(status_code=404, detail="Dubbing job not found.")
    return record


@app.get("/api/voice-preview/{voice_gender}")
async def get_voice_preview(voice_gender: str) -> FileResponse:
    if voice_gender not in {"male", "female"}:
        raise HTTPException(status_code=400, detail="voice_gender must be 'male' or 'female'.")
    try:
        mp3_path = await generate_voice_preview(voice_gender, CACHE_DIR)
    except Exception as exc:
        logger.exception("Voice preview failed: %s", exc)
        raise HTTPException(status_code=502, detail="Failed to generate voice preview.")

    return FileResponse(
        path=mp3_path,
        media_type="audio/mpeg",
        filename=f"khmer_{voice_gender}_preview.mp3",
    )


@app.get("/api/download/{filename}")
async def download_output_video(filename: str) -> FileResponse:
    safe_name = Path(filename).name
    target = (OUTPUTS_DIR / safe_name).resolve()
    if target.parent != OUTPUTS_DIR.resolve() or not target.exists():
        raise HTTPException(status_code=404, detail="Output video not found or expired.")
    return FileResponse(
        path=target,
        media_type="video/mp4",
        filename=safe_name,
    )
