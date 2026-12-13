import hashlib, os, ssl, subprocess, sys, tempfile, unittest
from sync_safe import Guard, guarded_url, hashes, make_railway_ca, topological


def _openssl(*args, cwd):
    subprocess.run(["openssl", *args], cwd=cwd, check=True, capture_output=True)


def _fake_chain(d, ca_name, leaf_name):
    _openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", ca_name + ".key", "-out", ca_name + ".pem",
             "-days", "2", "-subj", "/CN=" + ca_name, cwd=d)
    _openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", leaf_name + ".key", "-out", leaf_name + ".csr",
             "-subj", "/CN=localhost", cwd=d)
    _openssl("x509", "-req", "-in", leaf_name + ".csr", "-CA", ca_name + ".pem", "-CAkey", ca_name + ".key",
             "-CAcreateserial", "-out", leaf_name + ".pem", "-days", "2", cwd=d)
    return os.path.join(d, ca_name + ".pem"), os.path.join(d, leaf_name + ".pem")


def _sha(pem_path):
    with open(pem_path) as f:
        return hashlib.sha256(ssl.PEM_cert_to_DER_cert(f.read())).hexdigest()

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

class RailwayCaPinTests(unittest.TestCase):
    """El pin es de la CA: un certificado de servidor nuevo firmado por la misma CA pasa; otra CA no."""
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.ca, self.leaf = _fake_chain(self.dir, "ca", "leaf1")
        self.other_ca, _ = _fake_chain(self.dir, "otra", "leaf_otra")
        self.fake = os.path.join(self.dir, "fake_openssl")
        self.old = os.environ.get("DR_OPENSSL")
        os.environ["DR_OPENSSL"] = self.fake

    def tearDown(self):
        if self.old is None:
            os.environ.pop("DR_OPENSSL", None)
        else:
            os.environ["DR_OPENSSL"] = self.old

    def _serve(self, leaf, ca):
        with open(self.fake, "w") as f:
            f.write("#!/bin/sh\ncat '%s' '%s'\n" % (leaf, ca))
        os.chmod(self.fake, 0o755)

    def test_new_server_cert_same_ca_passes(self):
        _openssl("req", "-newkey", "rsa:2048", "-nodes", "-keyout", "leaf2.key", "-out", "leaf2.csr",
                 "-subj", "/CN=localhost", cwd=self.dir)
        _openssl("x509", "-req", "-in", "leaf2.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                 "-out", "leaf2.pem", "-days", "2", cwd=self.dir)
        self._serve(os.path.join(self.dir, "leaf2.pem"), self.ca)
        out = make_railway_ca("127.0.0.1", "h", 1, self.dir, _sha(self.ca))
        self.assertEqual(_sha(out), _sha(self.ca))

    def test_other_ca_fails_closed(self):
        self._serve(self.leaf, self.other_ca)
        with self.assertRaises(Guard):
            make_railway_ca("127.0.0.1", "h", 1, self.dir, _sha(self.ca))

    def test_leaf_fingerprint_no_longer_accepted(self):
        self._serve(self.leaf, self.ca)
        with self.assertRaises(Guard):
            make_railway_ca("127.0.0.1", "h", 1, self.dir, _sha(self.leaf))


if __name__=="__main__":
    unittest.main()
