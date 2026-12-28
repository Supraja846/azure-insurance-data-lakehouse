import json
import shutil
import tempfile
import unittest
from pathlib import Path

from local import session
from run import HERE, process


class Close(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.source = Path(temp.name) / "input"
        self.source.mkdir()
        self.root = Path(temp.name) / "lake"
        self.copy("001")

    def copy(self, batch):
        for file in (HERE / "demo").glob(batch + ".*"):
            shutil.copy(file, self.source)

    def close(self):
        return process(self.spark, self.source, self.root)

    def test_incremental_replay_and_history(self):
        first = self.close()
        self.assertEqual(first["reasons"], {})
        self.copy("002")
        second = self.close()
        self.assertEqual(second, self.close())
        self.assertNotEqual(first["snapshot"], second["snapshot"])
        self.assertEqual(
            second["reasons"],
            {"invalid_amount": 1, "duplicate_key": 1, "missing_claim": 1},
        )
        self.assertEqual(second["audits"][1]["payment"]["held"], "60500.00")
        out = self.root / second["snapshot"]
        claims = self.spark.read.format("delta").load(str(out / "gold/claims"))
        facts = {c.claim_id: c for c in claims.collect()}
        self.assertEqual(len(facts), 4)
        self.assertEqual(facts["C4"].product, "Motor")
        self.assertEqual(facts["C3"].product, "Motor Plus")
        self.assertEqual(facts["C1"].paid, 50000)
        self.assertIn("₹125,000.25", (out / "report.html").read_text())
        with (self.source / "001.csv").open("a") as stream:
            stream.write("\n")
        with self.assertRaisesRegex(ValueError, "Changed batch"):
            self.close()
        self.assertEqual(json.loads((self.root / "current.json").read_text()), second)

    def test_bad_controls_stop_publication(self):
        (self.source / "001.json").write_text('{"rows":7,"claim":"0"}')
        with self.assertRaisesRegex(ValueError, "Control mismatch"):
            self.close()
        self.assertFalse((self.root / "current.json").exists())

    def test_header_drift(self):
        (self.source / "001.csv").write_text("changed,columns\n")
        with self.assertRaisesRegex(ValueError, "Schema drift"):
            self.close()
