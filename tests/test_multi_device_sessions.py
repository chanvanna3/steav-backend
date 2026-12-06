import atexit
import os
import sqlite3
import tempfile
import unittest
import uuid
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

test_storage = tempfile.TemporaryDirectory()
atexit.register(test_storage.cleanup)
os.environ["STORAGE_DIR"] = test_storage.name

from fastapi import HTTPException

import main


class SingleDeviceSessionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.storage = tempfile.TemporaryDirectory()
        self.store = main.LicenseStore(Path(self.storage.name) / "licenses.db")
        self.store.save_account("account-1", "one@example.com", "One")
        self.previous_store = main.license_store
        main.license_store = self.store

    def tearDown(self) -> None:
        main.license_store = self.previous_store
        self.storage.cleanup()

    def _authorization(self, session_id: str) -> str:
        token = main._issue_session_token("account-1", session_id)
        return f"Bearer {token}"

    async def test_new_login_replaces_the_previous_device_session(self) -> None:
        self.store.admin_activate("account-1", "1_month", str(uuid.uuid4()))
        self.store.add_session("account-1", "browser-one")
        self.store.add_session("account-1", "browser-two")

        self.assertFalse(self.store.has_session("account-1", "browser-one"))
        with self.assertRaises(HTTPException) as raised:
            main._require_authenticated_account(self._authorization("browser-one"))
        self.assertEqual(raised.exception.status_code, 401)

        second_account = main._require_authenticated_account(
            self._authorization("browser-two")
        )
        self.assertTrue(main._license_status(second_account)["active"])

        await main.auth_logout(self._authorization("browser-two"))

        with self.assertRaises(HTTPException) as raised:
            main._require_authenticated_account(self._authorization("browser-two"))
        self.assertEqual(raised.exception.status_code, 401)

    def test_session_remains_valid_after_a_week_idle(self) -> None:
        self.store.add_session("account-1", "browser-one")
        issued_at = 1_800_000_000
        with patch("main.time.time", return_value=issued_at):
            token = main._issue_session_token("account-1", "browser-one")

        with patch("main.time.time", return_value=issued_at + 8 * 24 * 3600):
            account = main._require_authenticated_account(f"Bearer {token}")

        self.assertEqual(account["account_id"], "account-1")

    async def test_revoking_account_invalidates_its_session(self) -> None:
        self.store.add_session("account-1", "browser-one")

        self.store.set_revoked("account-1", True)
        self.assertFalse(self.store.has_session("account-1", "browser-one"))

        with self.assertRaises(HTTPException) as raised:
            main._require_authenticated_account(self._authorization("browser-one"))
        self.assertEqual(raised.exception.status_code, 403)


class LegacySessionMigrationTests(unittest.TestCase):
    def test_existing_single_session_is_migrated(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "licenses.db"
            with closing(sqlite3.connect(db_path)) as conn:
                with conn:
                    conn.execute(
                        """
                        CREATE TABLE accounts (
                            account_id TEXT PRIMARY KEY,
                            email TEXT,
                            name TEXT,
                            plan TEXT,
                            expires_at TEXT,
                            activated_key TEXT,
                            activation_source TEXT NOT NULL DEFAULT 'license_key',
                            created_at TEXT NOT NULL,
                            updated_at TEXT NOT NULL,
                            session_id TEXT
                        )
                        """
                    )
                    conn.execute(
                        """
                        INSERT INTO accounts (
                            account_id, created_at, updated_at, session_id
                        ) VALUES ('account-legacy', '2026-01-01', '2026-01-01', 'old-session')
                        """
                    )

            store = main.LicenseStore(db_path)

            self.assertTrue(store.has_session("account-legacy", "old-session"))
            self.assertIsNone(store.get_account("account-legacy")["session_id"])

    def test_existing_multiple_sessions_are_reduced_to_the_latest(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "licenses.db"
            with closing(sqlite3.connect(db_path)) as conn:
                with conn:
                    conn.execute(
                        """
                        CREATE TABLE accounts (
                            account_id TEXT PRIMARY KEY,
                            email TEXT,
                            name TEXT,
                            plan TEXT,
                            expires_at TEXT,
                            activated_key TEXT,
                            activation_source TEXT NOT NULL DEFAULT 'license_key',
                            created_at TEXT NOT NULL,
                            updated_at TEXT NOT NULL,
                            session_id TEXT
                        )
                        """
                    )
                    conn.execute(
                        """
                        INSERT INTO accounts (account_id, created_at, updated_at)
                        VALUES ('account-legacy', '2026-01-01', '2026-01-01')
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE account_sessions (
                            session_id TEXT PRIMARY KEY,
                            account_id TEXT NOT NULL,
                            created_at TEXT NOT NULL
                        )
                        """
                    )
                    conn.executemany(
                        """
                        INSERT INTO account_sessions (session_id, account_id, created_at)
                        VALUES (?, 'account-legacy', ?)
                        """,
                        [
                            ("older-device", "2026-01-01"),
                            ("latest-device", "2026-01-02"),
                        ],
                    )

            store = main.LicenseStore(db_path)

            self.assertFalse(store.has_session("account-legacy", "older-device"))
            self.assertTrue(store.has_session("account-legacy", "latest-device"))


if __name__ == "__main__":
    unittest.main()
