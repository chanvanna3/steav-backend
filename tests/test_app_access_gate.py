import atexit
import os
import tempfile
import unittest
from unittest.mock import patch

test_storage = tempfile.TemporaryDirectory()
atexit.register(test_storage.cleanup)
os.environ["STORAGE_DIR"] = test_storage.name
os.environ["APP_ACCESS_USER_ID"] = "test-user"
os.environ["APP_ACCESS_PASSCODE"] = "test-only-passcode"
os.environ["SESSION_SECRET"] = "test-only-session-secret"
os.environ["CORS_ORIGINS"] = "*"

from fastapi import HTTPException
from fastapi.testclient import TestClient

from main import (
    APP_ACCESS_USER_ID,
    app,
    _issue_app_access_token,
    _require_app_access_token,
)


class AppAccessGateTests(unittest.TestCase):
    def test_accepts_a_valid_access_token(self) -> None:
        token = _issue_app_access_token(APP_ACCESS_USER_ID)
        _require_app_access_token(token)

    def test_rejects_malformed_access_tokens(self) -> None:
        with self.assertRaises(HTTPException) as raised:
            _require_app_access_token("not-a-token")

        self.assertEqual(raised.exception.status_code, 401)

    def test_passcode_rotation_invalidates_existing_tokens(self) -> None:
        token = _issue_app_access_token(APP_ACCESS_USER_ID)
        with patch("main.APP_ACCESS_PASSCODE", "rotated-passcode"):
            with self.assertRaises(HTTPException) as raised:
                _require_app_access_token(token)

        self.assertEqual(raised.exception.status_code, 401)

    def test_rejects_expired_access_tokens(self) -> None:
        with patch("main.APP_ACCESS_TTL_SECONDS", -1):
            token = _issue_app_access_token(APP_ACCESS_USER_ID)

        with self.assertRaises(HTTPException) as raised:
            _require_app_access_token(token)

        self.assertEqual(raised.exception.status_code, 401)

    def test_login_issues_token_accepted_by_protected_routes(self) -> None:
        with TestClient(app) as client:
            health = client.get("/api/health")
            invalid_login = client.post(
                "/api/access/login",
                json={"user_id": "test-user", "passcode": "incorrect"},
            )
            login = client.post(
                "/api/access/login",
                json={"user_id": "test-user", "passcode": "test-only-passcode"},
            )

            self.assertTrue(health.json()["access_gate_enabled"])
            self.assertEqual(invalid_login.status_code, 401)
            self.assertEqual(login.status_code, 200)
            verified = client.get(
                "/api/access/verify",
                headers={"X-App-Access": login.json()["access_token"]},
            )

        self.assertEqual(verified.status_code, 200)
        self.assertEqual(verified.json(), {"ok": True})

    def test_unauthenticated_protected_requests_are_blocked_with_cors(self) -> None:
        with TestClient(app) as client:
            response = client.get(
                "/api/access/verify",
                headers={"Origin": "http://localhost:3000"},
            )

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.headers.get("access-control-allow-origin"), "*")


if __name__ == "__main__":
    unittest.main()
