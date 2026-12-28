import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock
from run import HERE, ingest, process
from report import render


class Contract(unittest.TestCase):
    def test_empty_or_shifted_columns(self):
        header = (HERE / "demo/001.csv").read_text().splitlines()[0]
        with TemporaryDirectory() as d:
            file = Path(d) / "001.csv"
            for row in ("", "claim,C3,12"):
                file.write_text(header + "\n" + row)
                with self.assertRaises(ValueError):
                    ingest(Mock(), file)

    def test_no_publish_without_controls(self):
        with TemporaryDirectory() as d:
            root = Path(d)
            (root / "001.csv").write_text("data")
            with self.assertRaises(FileNotFoundError):
                process(Mock(), root, root / "lake")
            self.assertFalse((root / "lake/current.json").exists())

    def test_report_escapes_product(self):
        data = json.loads((HERE / "docs/example.json").read_text())
        data["summary"][0]["product"] = "<b>Motor</b>"
        self.assertIn("&lt;b&gt;Motor", render(data))
