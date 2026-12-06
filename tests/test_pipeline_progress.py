import unittest

from pipeline import _encoding_progress_from_time


class EncodingProgressTests(unittest.TestCase):
    def test_maps_ffmpeg_output_time_into_final_stage_progress(self) -> None:
        self.assertEqual(_encoding_progress_from_time("00:00:30.000000", 60), 92)
        self.assertEqual(_encoding_progress_from_time("00:01:00.000000", 60), 99)

    def test_ignores_invalid_timestamps_and_nonpositive_durations(self) -> None:
        self.assertIsNone(_encoding_progress_from_time("N/A", 60))
        self.assertIsNone(_encoding_progress_from_time("00:00:10.000000", 0))


if __name__ == "__main__":
    unittest.main()
