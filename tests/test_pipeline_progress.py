import asyncio
import sys
import unittest

from pipeline import (
    _encoding_progress_from_time,
    _run_ffmpeg_with_progress,
    run_subprocess,
)


class EncodingProgressTests(unittest.TestCase):
    def test_maps_ffmpeg_output_time_into_final_stage_progress(self) -> None:
        self.assertEqual(_encoding_progress_from_time("00:00:30.000000", 60), 92)
        self.assertEqual(_encoding_progress_from_time("00:01:00.000000", 60), 99)

    def test_ignores_invalid_timestamps_and_nonpositive_durations(self) -> None:
        self.assertIsNone(_encoding_progress_from_time("N/A", 60))
        self.assertIsNone(_encoding_progress_from_time("00:00:10.000000", 0))


class SubprocessCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_run_subprocess_terminates_child_when_cancelled(self) -> None:
        task = asyncio.create_task(
            run_subprocess(
                [sys.executable, "-c", "import time; time.sleep(60)"],
                "test process",
            )
        )
        await asyncio.sleep(0.1)
        task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)

    async def test_ffmpeg_progress_runner_terminates_child_when_cancelled(self) -> None:
        command = [
            sys.executable,
            "-u",
            "-c",
            "import time; print('out_time=00:00:01.000000', flush=True); time.sleep(60)",
        ]
        task = asyncio.create_task(
            _run_ffmpeg_with_progress(command, 10, lambda *_: None)
        )
        await asyncio.sleep(0.1)
        task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=10)


if __name__ == "__main__":
    unittest.main()
