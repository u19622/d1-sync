import unittest
from sync_safe import Guard, guarded_url, hashes, topological

class RuleTests(unittest.TestCase):
    def test_gaps_and_updates_no_deletes(self):
        self.assertEqual(hashes(("id",),{"old":"0","same":"1","new":"2"},{"same":"x","neon_only":"3"}),
                         (["new","old","same"],1,0))
    def test_audit_never_rewrites(self):
        self.assertEqual(hashes(("id",),{"old":"0","same":"1"},{"same":"x","neon_only":"3"},True),
                         (["old"],1,1))
    def test_foreign_keys_order(self):
        self.assertEqual(topological({"child":{"parent"},"parent":set()},["child","parent"]),["parent","child"])
    def test_cycles_fail_closed(self):
        with self.assertRaises(Guard):
            topological({"a":{"b"},"b":{"a"}},["a","b"])
    def test_invalid_dest_fails_before_connecting(self):
        with self.assertRaises(Guard):
            guarded_url("postgresql://fake:fake@wrong.example:5432/neondb","0"*64,5432)
    def test_empty_source_preserves_all_rows(self):
        self.assertEqual(hashes(("id",),{},{"[1]":"hash","[2]":"hash"}),([],2,0))

if __name__=="__main__":
    unittest.main()
