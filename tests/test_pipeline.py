"""Tests locaux (sans Hadoop) : python3 -m unittest discover -s tests -v
Necessite pyspark (pip install pyspark==3.5.*) et le dossier datalake/ fourni.
Variable DATALAKE_SRC : chemin du datalake fourni (defaut ../datalake)."""
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, os.path.join(ROOT, "spark"))
sys.path.insert(0, HERE)

from vigie import quality  # noqa: E402


class ReplayResolution(unittest.TestCase):
    def test_first_occurrence_is_original(self):
        rows = [("2026-01-02", "B"), ("2025-12-01", "A"), ("2026-01-01", "A"), ("2025-12-02", "B")]
        self.assertEqual(quality.resolve_replays(rows), {
            "2025-12-01": None, "2025-12-02": None,
            "2026-01-01": "2025-12-01", "2026-01-02": "2025-12-02"})


@unittest.skipUnless(os.path.isdir(os.environ.get("DATALAKE_SRC", os.path.join(ROOT, "..", "datalake"))),
                     "datalake fourni introuvable")
class SandboxRefine(unittest.TestCase):
    """Rejoue le bac a sable : 3 journees avec anomalies connues."""

    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        import make_fixtures
        from vigie.audit import RunAudit, new_run_id
        from vigie.fs import HadoopFS
        from vigie.pipeline import Pipeline
        from vigie.readers import discover_raw_days

        cls.tmp = tempfile.mkdtemp()
        src = os.environ.get("DATALAKE_SRC", os.path.join(ROOT, "..", "datalake"))
        base = "file://" + os.path.join(cls.tmp, "sandbox")
        make_fixtures.main(src, os.path.join(cls.tmp, "sandbox"))
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        with open(os.path.join(ROOT, "conf", "vigie.json"), encoding="utf-8") as fh:
            cfg = json.load(fh)
        fs = HadoopFS(cls.spark)
        audit = RunAudit(cls.spark, fs, base, new_run_id(), {})
        Pipeline(cls.spark, fs, cfg, base, audit).refine(discover_raw_days(fs, base))
        cls.metrics = audit.steps[0]
        cls.base = base

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_header_contract_refuses_file(self):
        self.assertEqual(json.loads(self.metrics[7])["files_refused"], 1)

    def test_quality_gate_quarantines_bad_day(self):
        self.assertEqual(json.loads(self.metrics[7])["quarantined_dates"], ["2026-03-02"])
        self.assertEqual(self.metrics[3], "WARNING")

    def test_every_reject_rule_fires(self):
        rej = self.spark.read.parquet(self.base + "/audit/rejects")
        reasons = {r.reject_reason for r in rej.select("reject_reason").distinct().collect()}
        self.assertEqual(reasons, {f"R0{i}" + s for i, s in [
            (1, "_UNPARSABLE"), (2, "_MISSING_FIELD"), (3, "_PARTITION_MISMATCH"),
            (4, "_STATUS_DOMAIN"), (5, "_MEASURE_RANGE"), (6, "_UNKNOWN_APP"),
            (7, "_TEAM_MISMATCH"), (8, "_DOMAIN_VALUE"), (9, "_DUPLICATE_EVENT")]})

    def test_only_clean_day_is_published(self):
        ev = self.spark.read.parquet(self.base + "/processed/events")
        days = {str(r.event_date) for r in ev.select("event_date").distinct().collect()}
        self.assertEqual(days, {"2026-03-01"})
        self.assertEqual(ev.count(), 400 - 11)  # 10 lignes invalides + 1 doublon


if __name__ == "__main__":
    unittest.main()
