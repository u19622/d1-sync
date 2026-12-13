import datetime as dt
import unittest
from trigger import allowed_hours, hours_since_last_success

NOW = dt.datetime(2026, 12, 13, 16, 0, tzinfo=dt.timezone.utc)


class TriggerTests(unittest.TestCase):
    def test_counts_only_successful_automatic_runs(self):
        runs = [{"created_at": "2026-12-13T15:00:00Z", "conclusion": "success", "event": "push"},
                {"created_at": "2026-12-13T14:00:00Z", "conclusion": "failure", "event": "schedule"},
                {"created_at": "2026-12-13T12:00:00Z", "conclusion": "success", "event": "workflow_dispatch"}]
        self.assertEqual(hours_since_last_success(runs, NOW), 4)

    def test_no_runs_means_alert(self):
        self.assertIsNone(hours_since_last_success([], NOW))

    def test_morning_run_allows_night_gap(self):
        self.assertEqual(allowed_hours(dt.datetime(2026, 12, 13, 12, 0, tzinfo=dt.timezone.utc)), 9)
        self.assertEqual(allowed_hours(dt.datetime(2026, 12, 13, 16, 0, tzinfo=dt.timezone.utc)), 5)


if __name__ == "__main__":
    unittest.main()
