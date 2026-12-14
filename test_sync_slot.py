"""Run the actual workflow wrapper with fake Actions evidence and a fake sync entry point."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
import unittest

from sync_slot import receipt_name, slot_for, utc

CUT = "2026-12-15T00:04:14+00:00"  # Dec 14, 19:04 in Lima
SLOT = utc("2026-12-15T00:00:00Z")
NAME = receipt_name(SLOT)
SCRIPT = Path(__file__).with_name("sync_slot.py").resolve()


class SlotTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.d = Path(self.temp.name)
        self.child = self.d / "child"
        self.receipt = self.d / "receipt.json"
        self.output = self.d / "out"
        self.env = dict(os.environ, GH_TOKEN="fake-test-token", GITHUB_REPOSITORY="example/test",
                        GITHUB_RUN_ID="2", GITHUB_EVENT_NAME="schedule", GITHUB_OUTPUT=str(self.output),
                        FORCE_SYNC="false", TEST_SYNC_STATUS="applied", TEST_SYNC_EXIT="0", TEST_CUT=CUT)
        (self.d / "sync_safe.py").write_text("""
import json, os, sys
from pathlib import Path
assert 'GH_TOKEN' not in os.environ
assert not os.getenv('RAILWAY_URL') and not os.getenv('NEON_URL')
Path('child').write_text(sys.argv[-1])
print('DR_SYNC_RESULT=' + json.dumps(dict(status=os.environ['TEST_SYNC_STATUS'],
      checks='counts_and_payload', source_cut_utc=os.environ['TEST_CUT'], candidates=0)))
raise SystemExit(int(os.environ['TEST_SYNC_EXIT']))
""")
        self.env.pop("RAILWAY_URL", None)
        self.env.pop("NEON_URL", None)
        self.current = {"id": 2, "workflow_id": 20, "repository": {"id": 70},
                        "event": "schedule", "head_sha": "abc", "created_at": "2026-12-15T00:30:05Z"}
        self.previous = {"id": 1, "workflow_id": 20, "head_branch": "main", "head_sha": "abc",
                         "event": "workflow_dispatch", "created_at": "2026-12-15T00:03:00Z",
                         "status": "completed", "conclusion": "success", "updated_at": "2026-12-15T00:05:01Z"}
        self.artifacts = [{"name": NAME, "expired": False, "created_at": "2026-12-15T00:05:00Z",
                           "workflow_run": {"id": 1, "head_repository_id": 70, "head_branch": "main",
                                            "head_sha": "abc"}}]
        self.artifact_api_fails = False
        self.request_paths = []
        fixture = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                fixture.request_paths.append(self.path)
                if self.path.endswith("/actions/runs/2"):
                    data = fixture.current
                elif self.path.endswith("/actions/runs/1"):
                    data = fixture.previous
                elif "/actions/artifacts?" in self.path and not fixture.artifact_api_fails:
                    data = {"artifacts": fixture.artifacts}
                else:
                    self.send_error(503)
                    return
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(data).encode())

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": .03}, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.env["GITHUB_API_URL"] = "http://127.0.0.1:" + str(server.server_port)

    def invoke(self, mode="apply"):
        return subprocess.run([sys.executable, str(SCRIPT), "--mode", mode, "--receipt", str(self.receipt)],
                              cwd=self.d, env=self.env, capture_output=True, text=True, timeout=10)

    def assert_applied(self):
        call = self.invoke()
        self.assertEqual(call.returncode, 0, call.stdout + call.stderr)
        self.assertEqual(self.child.read_text(), "apply")
        self.assertEqual(json.loads(self.receipt.read_text())["status"], "applied")
        self.assertIn(NAME, self.output.read_text())

    def test_valid_primary_skips_real_sync(self):
        call = self.invoke()
        self.assertEqual(call.returncode, 0, call.stderr)
        self.assertIn('"validated_run_id": 1', call.stdout)
        self.assertFalse(self.child.exists())
        self.assertFalse(self.receipt.exists())

    def test_missing_primary_triggers_fallback_and_records_zero_change_cut(self):
        self.artifacts.clear()
        self.env["TEST_CUT"] = "2026-12-15T00:30:21+00:00"
        self.assert_applied()

    def test_failed_primary_triggers_fallback(self):
        self.previous["conclusion"] = "failure"
        self.env["TEST_CUT"] = "2026-12-15T00:30:21+00:00"
        self.assert_applied()

    def test_expired_or_untrusted_receipt_cannot_skip(self):
        self.artifacts[0]["workflow_run"]["head_branch"] = "feature"
        self.assert_applied()

    def test_previous_turn_cannot_skip(self):
        self.previous["created_at"] = "2026-12-14T20:10:00Z"
        self.assert_applied()

    def test_another_workflow_cannot_skip(self):
        self.previous["workflow_id"] = 99
        self.assert_applied()

    def test_api_outage_preserves_sync(self):
        self.artifact_api_fails = True
        self.assert_applied()

    def test_late_primary_after_completed_backup_also_skips(self):
        self.current.update(event="workflow_dispatch", created_at="2026-12-15T00:39:00Z")
        self.env["GITHUB_EVENT_NAME"] = "workflow_dispatch"
        self.previous.update(event="schedule", created_at="2026-12-15T00:31:00Z",
                             updated_at="2026-12-15T00:34:12Z")
        self.artifacts[0]["created_at"] = "2026-12-15T00:33:53Z"
        self.assertIn("DR_SYNC_SKIPPED=", self.invoke().stdout)
        self.assertFalse(self.child.exists())

    def test_force_sync_still_available(self):
        self.env["FORCE_SYNC"] = "true"
        self.assert_applied()

    def test_failed_sync_leaves_no_receipt_even_if_log_contains_applied(self):
        self.artifacts.clear()
        self.env["TEST_SYNC_EXIT"] = "1"
        self.assertEqual(self.invoke().returncode, 1)
        self.assertFalse(self.receipt.exists())

    def test_invalid_cut_leaves_no_receipt(self):
        self.artifacts.clear()
        self.env["TEST_CUT"] = "2026-12-14T20:00:00Z"
        self.assertEqual(self.invoke().returncode, 0)
        self.assertFalse(self.receipt.exists())

    def test_inspect_leaves_no_receipt_and_uses_no_api(self):
        self.assertEqual(self.invoke("inspect").returncode, 0)
        self.assertEqual(self.child.read_text(), "inspect")
        self.assertFalse(self.receipt.exists())
        self.assertFalse(self.request_paths)

    def test_utc_slots_cover_lima_and_do_not_invent_missing_windows(self):
        for hour in (0, 4, 12, 16, 20):
            day_hour = f"2026-12-15T{hour:02d}"
            with self.subTest(hour=hour):
                self.assertEqual(slot_for(day_hour + ":01:00Z", "workflow_dispatch"),
                                 slot_for(day_hour + ":45:00Z", "schedule"))
        self.assertIsNone(slot_for("2026-12-15T01:30:00Z", "schedule"))
        self.assertIsNone(slot_for("2026-12-15T08:30:00Z", "schedule"))
        self.assertIsNone(slot_for("2026-12-15T00:15:00Z", "schedule"))


if __name__ == "__main__":
    unittest.main()
