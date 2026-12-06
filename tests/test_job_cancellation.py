import atexit
import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

test_storage = tempfile.TemporaryDirectory()
atexit.register(test_storage.cleanup)
os.environ["STORAGE_DIR"] = test_storage.name
os.environ["CORS_ORIGINS"] = "*"

from fastapi import HTTPException

import main


class JobCancellationTests(unittest.IsolatedAsyncioTestCase):
    def test_active_job_lookup_is_scoped_to_account(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            store = main.JobStore(Path(temp_dir) / "jobs.db")
            store.create_job("jobactive123", "account-1")

            active_job = store.get_active_job("account-1")

            self.assertIsNotNone(active_job)
            self.assertEqual(active_job["job_id"], "jobactive123")
            self.assertIsNone(store.get_active_job("account-2"))

    async def test_owner_can_cancel_job_and_release_account_lock(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            store = main.JobStore(Path(temp_dir) / "jobs.db")
            job_id = "jobcancel123"
            account_id = "account-1"
            store.create_job(job_id, account_id)
            store.update_job(job_id, status="processing", stage="Transcribing")
            started = asyncio.Event()

            async def wait_for_cancellation(**_kwargs):
                started.set()
                await asyncio.Event().wait()

            previous_store = main.job_store
            main.job_store = store
            main._active_dub_accounts.add(account_id)
            with patch("main.process_dubbing_job", side_effect=wait_for_cancellation):
                task = asyncio.create_task(
                    main._run_dubbing_task(
                        job_id,
                        account_id,
                        None,
                        None,
                        None,
                        None,
                    )
                )
                main._active_dub_jobs[job_id] = task
                try:
                    await asyncio.wait_for(started.wait(), timeout=5)

                    with patch(
                        "main._require_authenticated_account",
                        return_value={"account_id": "another-account"},
                    ):
                        with self.assertRaises(HTTPException) as raised:
                            await main.cancel_dubbing_job(
                                job_id, "Bearer other-session"
                            )
                    self.assertEqual(raised.exception.status_code, 404)

                    with patch(
                        "main._require_authenticated_account",
                        return_value={"account_id": account_id},
                    ):
                        result = await main.cancel_dubbing_job(
                            job_id, "Bearer owner-session"
                        )

                    self.assertEqual(result["status"], "cancelled")
                    self.assertNotIn(account_id, main._active_dub_accounts)
                    self.assertNotIn(job_id, main._active_dub_jobs)
                finally:
                    if not task.done():
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
                    main._active_dub_accounts.discard(account_id)
                    main._active_dub_jobs.pop(job_id, None)
                    main.job_store = previous_store


if __name__ == "__main__":
    unittest.main()
