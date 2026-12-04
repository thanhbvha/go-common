import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("evidence", Path(__file__).with_name("release-evidence.py"))
evidence = importlib.util.module_from_spec(spec)
spec.loader.exec_module(evidence)


class EvidenceTests(unittest.TestCase):
    def test_scan(self):
        config = {"config": {"scan_mode": "source", "scan_level": "symbol"}}
        module = {"finding": {"osv": "GO-fixture", "trace": [{"module": "fixture"}]}}
        reachable = {"finding": {"osv": "GO-fixture", "trace": [{"function": "Unsafe"}]}}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "scan.json"
            for messages, valid in [([config], True), ([config, module], True),
                                    ([config, reachable], False), ([], False),
                                    ([config, config], False), ([module], False),
                                    ([{"config": {"scan_mode": "binary"}}], False),
                                    ([config, {"finding": {}}], False)]:
                with self.subTest(messages=messages):
                    path.write_text("\n".join(json.dumps(m) for m in messages))
                    if valid:
                        evidence.scan(path)
                    else:
                        with self.assertRaises(ValueError):
                            evidence.scan(path)
            path.write_text(json.dumps(config) + '{"finding":')
            with self.assertRaises(ValueError):
                evidence.scan(path)

    def exception(self, **changes):
        item = {"id": "GO-fixture", "module": "fixture/mod", "reason": "upstream data gap",
                "approved": "2026-11-11", "review_by": "2026-12-11"}
        item.update(changes)
        return item

    def write_stream(self, tmp, finding):
        path = Path(tmp) / "scan.json"
        config = {"config": {"scan_mode": "source", "scan_level": "symbol"}}
        path.write_text("\n".join(json.dumps(m) for m in [config, {"finding": finding}]))
        return path

    def test_exceptions(self):
        import datetime
        today = datetime.date(2026, 11, 11)
        reachable = {"osv": "GO-fixture", "trace": [{"module": "fixture/mod", "function": "Unsafe"}]}
        with tempfile.TemporaryDirectory() as tmp:
            path = self.write_stream(tmp, reachable)
            exceptions = {"GO-fixture": self.exception()}
            self.assertEqual(evidence.scan(path, exceptions), ["GO-fixture"])
            self.assertEqual(len(evidence.filtered(path, exceptions)), 1)
            for name, finding, excs in [
                ("no exception", reachable, {}),
                ("other id", dict(reachable, osv="GO-other"), exceptions),
                ("other module", {"osv": "GO-fixture", "trace": [{"module": "evil/mod", "function": "Unsafe"}]}, exceptions),
                ("fix exists", dict(reachable, fixed_version="v9.9.9"), exceptions),
            ]:
                with self.subTest(name=name):
                    path = self.write_stream(tmp, finding)
                    with self.assertRaises(ValueError):
                        evidence.scan(path, excs)
                    self.assertEqual(len(evidence.filtered(path, excs)), 2)
            config_path = Path(tmp) / "exceptions.json"
            real = "GO-2026-0001"
            for name, items, valid in [
                ("ok", [self.exception(id=real)], True),
                ("review date is today", [self.exception(id=real, review_by="2026-11-11")], True),
                ("expired", [self.exception(id=real, review_by="2026-11-10")], False),
                ("duplicate", [self.exception(id=real), self.exception(id=real)], False),
                ("bad id", [self.exception(id="CVE-1")], False),
                ("fixture id", [self.exception()], False),
                ("no reason", [self.exception(id=real, reason=" ")], False),
                ("no review date", [{k: v for k, v in self.exception(id=real).items() if k != "review_by"}], False),
            ]:
                with self.subTest(name=name):
                    config_path.write_text(json.dumps({"exceptions": items}))
                    if valid:
                        self.assertIn(real, evidence.load_exceptions(today, config_path))
                    else:
                        with self.assertRaises(ValueError):
                            evidence.load_exceptions(today, config_path)
            self.assertEqual(evidence.load_exceptions(today, Path(tmp) / "missing.json"), {})

    def test_pinned_acceptance_requires_exact_version(self):
        def finding(osv="GO-2026-6278", module="github.com/gorilla/websocket", version="v1.5.3"):
            return {"osv": osv, "fixed_version": "v1.5.4-0.2024", "trace": [
                {"module": module, "version": version, "function": "ReadMessage"}]}

        with tempfile.TemporaryDirectory() as tmp:
            self.assertEqual(evidence.scan(self.write_stream(tmp, finding()), {}), ["GO-2026-6278"])
            for other in (finding(version="v1.5.4"), finding(osv="GO-other"), finding(module="example.test/x")):
                with self.assertRaises(ValueError):
                    evidence.scan(self.write_stream(tmp, other), {})

    def test_repository_exceptions_are_valid(self):
        for item in evidence.load_exceptions().values():
            self.assertTrue(item["reason"])

    def fixture(self, root):
        (root.parent / "govulncheck.json").write_text(json.dumps(
            {"config": {"scan_mode": "source", "scan_level": "symbol"}}))
        for gate in evidence.GATES:
            log = root / (gate + ".txt")
            text = "ok  github.com/thanhbvha/go-common/v2/fixture 1.0s\n"
            for test in evidence.REQUIRED_TESTS.get(gate, ()):
                text += ("--- PASS: " + test + " (1.00s)\n") * (5 if gate == "faults" else 1)
            if gate == "soak":
                text += "duration=1h0m0s requests=720000 failures=0\n"
            log.write_text(text)
            self.record(root, gate)

    def record(self, root, gate, **changes):
        record = dict(gate=gate, revision="a" * 40, exit_code=0,
                      sha256=evidence.digest(root / (gate + ".txt")), command=["fixture"])
        record.update(changes)
        if gate == "security":
            record["scan_sha256"] = evidence.digest(root.parent / "govulncheck.json")
        (root / (gate + ".json")).write_text(json.dumps(record))

    def test_complete_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "release"
            root.mkdir()
            self.fixture(root)
            evidence.verify(root, "a" * 40)

    def test_messaging_requires_mysql_and_no_skips(self):
        for fault in ("missing-mysql-contract", "skipped-fixture"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp) / "release"
                root.mkdir()
                self.fixture(root)
                log = root / "messaging.txt"
                text = log.read_text()
                if fault == "missing-mysql-contract":
                    text = text.replace("--- PASS: TestMySQLMessagingContract (1.00s)\n", "")
                else:
                    text += "--- SKIP: TestMySQLMessagingContract\n"
                log.write_text(text)
                self.record(root, "messaging")
                with self.assertRaises(ValueError):
                    evidence.verify(root, "a" * 40)

    def test_reject_invalid_evidence(self):
        for fault in ("missing", "revision", "failure", "tamper", "skip", "empty", "short-soak", "missing-test", "scan-tamper"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp) / "release"
                root.mkdir()
                self.fixture(root)
                if fault == "missing":
                    (root / "brokers.json").unlink()
                elif fault == "revision":
                    self.record(root, "brokers", revision="b" * 40)
                elif fault == "failure":
                    self.record(root, "brokers", exit_code=1)
                elif fault == "scan-tamper":
                    (root.parent / "govulncheck.json").write_text("{}")
                else:
                    gate = "soak" if fault == "short-soak" else "brokers"
                    log = root / (gate + ".txt")
                    if fault == "empty":
                        log.write_text("")
                    elif fault == "short-soak":
                        log.write_text(log.read_text().replace("1h0m0s", "1m0s"))
                    elif fault == "missing-test":
                        log.write_text("ok  github.com/thanhbvha/go-common/v2/fixture 1.0s\n")
                    else:
                        log.write_text(log.read_text() + "--- SKIP: required-drill\n")
                    if fault != "tamper":
                        self.record(root, gate)
                with self.assertRaises((ValueError, OSError)):
                    evidence.verify(root, "a" * 40)


if __name__ == "__main__":
    unittest.main()
