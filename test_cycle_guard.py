import datetime as dt
import json
import unittest
from cycle_guard import cycle, decide, matching_cut, parse_utc, Unknown

def ts(t):
    return parse_utc(t)

def log(cut, status="applied", checks="counts_and_payload"):
    return "2026-12-23T00:01:45.9Z DR_SYNC_RESULT=" + json.dumps(
        {"status":status,"checks":checks,"source_cut_utc":cut,"candidates":0})

def fake(runs, logs):
    def get(path):
        if "/workflows/" in path:
            return json.dumps({"total_count":len(runs),"workflow_runs":runs})
        if "/runs/" in path:
            rid=int(path.split("/runs/")[1].split("/")[0])
            rows=[{"id":rid, "name":"sync", "status":"completed","conclusion":"success"}]
            return json.dumps({"total_count":len(rows),"jobs":rows})
        jid=int(path.split("/jobs/")[1].split("/")[0])
        return logs[jid]
    return get

def run(id,event="workflow_dispatch",status="completed",branch="main"):
    return {"id":id,"event":event,"status":status,"head_branch":branch}
class CycleTests(unittest.TestCase):
    def test_clock_windows(self):
        for local, utc in [(7,12),(11,16),(15,20),(19,0),(23,4)]:
            t=dt.datetime(2026,12,23,utc,15,tzinfo=dt.timezone.utc)
            a,b=cycle(t)
            self.assertEqual(a.hour,utc)
            self.assertLess(a,t)
            self.assertGreater(b,t)
    def test_no_night(self):
        for h in (5,6,7,8,9,10,11):
            t=dt.datetime(2026,12,23,h,30,tzinfo=dt.timezone.utc)
            self.assertIsNone(cycle(t))
            self.assertEqual(decide("schedule",t,2,lambda *_: self.fail("should not call API"))[0],"skip_night")
    def test_primary_then_backup(self):
        g=fake([run(1)],{1:log("2026-12-23T00:01:30Z")})
        self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,g)[0],"skip_verified")
    def test_backup_then_primary(self):
        g=fake([run(1,"schedule")],{1:log("2026-12-23T00:31:00Z")})
        self.assertEqual(decide("workflow_dispatch",ts("2026-12-23T00:40:00Z"),2,g)[0],"skip_verified")
    def test_failed_or_inspect_not_evidence(self):
        for marker in [log("2026-12-23T00:01:30Z","inspect"),log("2026-12-23T00:01:30Z","applied","counts"),"no marker"]:
            g=fake([run(1)],{1:marker})
            self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,g)[0],"apply")
    def test_previous_slot_not_evidence(self):
        g=fake([run(1)],{1:log("2026-12-22T20:01:30Z")})
        self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,g)[0],"apply")
    def test_next_slot_not_evidence(self):
        g=fake([run(1)],{1:log("2026-12-23T04:00:00Z")})
        self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,g)[0],"apply")
    def test_current_and_push_and_other_branch_ignored(self):
        g=fake([run(2),run(1,"push"),run(3,branch="staging")],{})
        self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,g)[0],"apply")
    def test_old_completed_run_ignored(self):
        old=run(1); old["updated_at"]="2026-12-22T23:59:00Z"
        self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,fake([old],{}))[0],"apply")
    def test_rerun_same_run_does_not_repeat(self):
        g=fake([], {2:log("2026-12-23T00:01:30Z")})
        self.assertEqual(decide("workflow_dispatch",ts("2026-12-23T00:39:00Z"),2,g,attempt=2)[0],"skip_verified")
    def test_push_only_inspect(self):
        self.assertEqual(decide("push",ts("2026-12-23T00:39:00Z"),2,None)[0],"inspect")
    def test_incomplete_evidence_fails(self):
        with self.assertRaises(Unknown):
            decide("schedule",ts("2026-12-23T00:39:00Z"),2,lambda _: '{"total_count":2,"workflow_runs":[]}')
    def test_api_error_fails(self):
        def unavailable(_):
            raise Unknown("unavailable")
        with self.assertRaises(Unknown):
            decide("schedule",ts("2026-12-23T00:39:00Z"),2,unavailable)
    def test_skip_marker_never_counts(self):
        g=fake([run(1)],{1:"DR_SYNC_SKIP=verified_prior source_cut_utc=2026-12-23T00:01:30Z"})
        self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,g)[0],"apply")
    def test_applied_zero_counts_as_copy(self):
        start,end=cycle(ts("2026-12-23T00:40:00Z"))
        self.assertEqual(matching_cut(log("2026-12-23T00:01:30Z"),start,end),ts("2026-12-23T00:01:30Z"))
    def test_no_markers_missed_primary(self):
        self.assertEqual(decide("schedule",ts("2026-12-23T00:39:00Z"),2,fake([],{}))[0],"apply")
if __name__=="__main__":
    unittest.main()
