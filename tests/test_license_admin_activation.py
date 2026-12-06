import atexit
import os
import tempfile
import unittest
import uuid
from datetime import datetime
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


if __name__ == "__main__":
    unittest.main()
