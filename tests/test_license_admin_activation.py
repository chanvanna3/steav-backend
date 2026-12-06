import atexit
import os
import tempfile
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

test_storage = tempfile.TemporaryDirectory()
atexit.register(test_storage.cleanup)
os.environ["STORAGE_DIR"] = test_storage.name

from fastapi import HTTPException

from main import LicenseStore, _license_status


class AdminLicenseActivationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.storage = tempfile.TemporaryDirectory()
        self.store = LicenseStore(Path(self.storage.name) / "licenses.db")
        self.store.save_account("account-1", "one@example.com", "One")

    def tearDown(self) -> None:
        self.storage.cleanup()

    def test_google_sign_in_upsert_preserves_redeemed_license(self) -> None:
        key = "TAV-1M-REDEEMED-KEY"
        expiry = datetime.now(timezone.utc) + timedelta(days=30)
        self.store.activate("account-1", "1_month", expiry, key)

        signed_in = self.store.save_account(
            "account-1", "updated@example.com", "Updated Name"
        )

        self.assertEqual(signed_in["activated_key"], key)
        self.assertEqual(signed_in["expires_at"], expiry.isoformat())
        self.assertEqual(signed_in["email"], "updated@example.com")

    def test_repeating_activation_id_does_not_extend_plan_twice(self) -> None:
        activation_id = str(uuid.uuid4())
        first = self.store.admin_activate("account-1", "1_month", activation_id)
        retried = self.store.admin_activate("account-1", "1_month", activation_id)

        self.assertEqual(first["expires_at"], retried["expires_at"])
        self.assertTrue(_license_status(retried)["active"])
        self.assertEqual(retried["activation_source"], "admin")

    def test_new_activation_extends_an_active_plan(self) -> None:
        first = self.store.admin_activate(
            "account-1", "1_month", str(uuid.uuid4())
        )
        renewed = self.store.admin_activate(
            "account-1", "1_month", str(uuid.uuid4())
        )

        self.assertGreater(
            datetime.fromisoformat(renewed["expires_at"]),
            datetime.fromisoformat(first["expires_at"]),
        )

    def test_activation_id_cannot_be_reused_for_another_request(self) -> None:
        activation_id = str(uuid.uuid4())
        self.store.admin_activate("account-1", "1_month", activation_id)
        with self.assertRaises(HTTPException) as raised:
            self.store.admin_activate("account-1", "6_month", activation_id)

        self.assertEqual(raised.exception.status_code, 409)

    def test_admin_renewal_preserves_the_last_redeemed_key(self) -> None:
        key = "TAV-1M-REDEEMED-KEY"
        self.store.activate(
            "account-1",
            "1_month",
            datetime.now(timezone.utc) + timedelta(days=30),
            key,
        )

        renewed = self.store.admin_activate(
            "account-1", "1_month", str(uuid.uuid4())
        )

        self.assertEqual(renewed["activated_key"], key)
        self.assertEqual(_license_status(renewed)["license_key"], key)

    def test_startup_recovers_key_cleared_by_an_older_admin_activation(self) -> None:
        key = "TAV-1M-LEGACY-KEY"
        self.store.activate(
            "account-1",
            "1_month",
            datetime.now(timezone.utc) + timedelta(days=30),
            key,
        )
        self.store.admin_activate("account-1", "1_month", str(uuid.uuid4()))
        with self.store._connect() as conn:
            conn.execute(
                "UPDATE accounts SET activated_key = NULL WHERE account_id = ?",
                ("account-1",),
            )

        restored = LicenseStore(self.store.db_path).get_account("account-1")

        self.assertIsNotNone(restored)
        self.assertEqual(restored["activated_key"], key)
        self.assertEqual(_license_status(restored)["license_key"], key)


if __name__ == "__main__":
    unittest.main()
