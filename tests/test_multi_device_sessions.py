import atexit
import os
import sqlite3
import tempfile
import unittest
import uuid
from pathlib import Path

test_storage = tempfile.TemporaryDirectory()
atexit.register(test_storage.cleanup)
os.environ["STORAGE_DIR"] = test_storage.name

from fastapi import HTTPException

import main


class MultiDeviceSessionTests(unittest.IsolatedAsyncioTestCase):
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

    async def test_logout_removes_only_the_current_browser_session(self) -> None:
        self.store.admin_activate("account-1", "1_month", str(uuid.uuid4()))
        self.store.add_session("account-1", "browser-one")
        self.store.add_session("account-1", "browser-two")

        first_account = main._require_authenticated_account(
            self._authorization("browser-one")
        )
        second_account = main._require_authenticated_account(
            self._authorization("browser-two")
        )
        self.assertTrue(main._license_status(first_account)["active"])
        self.assertTrue(main._license_status(second_account)["active"])

        await main.auth_logout(self._authorization("browser-one"))

        with self.assertRaises(HTTPException) as raised:
            main._require_authenticated_account(self._authorization("browser-one"))
        self.assertEqual(raised.exception.status_code, 401)

        remaining_account = main._require_authenticated_account(
            self._authorization("browser-two")
        )
        self.assertTrue(main._license_status(remaining_account)["active"])

    async def test_revoking_account_invalidates_all_browser_sessions(self) -> None:
        self.store.add_session("account-1", "browser-one")
        self.store.add_session("account-1", "browser-two")

        self.store.set_revoked("account-1", True)
        self.assertFalse(self.store.has_session("account-1", "browser-one"))
        self.assertFalse(self.store.has_session("account-1", "browser-two"))

        for session_id in ("browser-one", "browser-two"):
            with self.subTest(session_id=session_id):
                with self.assertRaises(HTTPException) as raised:
                    main._require_authenticated_account(
                        self._authorization(session_id)
                    )
                self.assertEqual(raised.exception.status_code, 403)


class LegacySessionMigrationTests(unittest.TestCase):
    def test_existing_single_session_is_migrated(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "licenses.db"
            with sqlite3.connect(db_path) as conn:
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


if __name__ == "__main__":
    unittest.main()
