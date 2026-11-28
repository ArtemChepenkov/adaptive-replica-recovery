import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import unittest

from analysis.build_dataset import FILES, collect, export_example, instant, read_metrics


EXAMPLE = Path(__file__).resolve().parents[2] / "docs/experiments/example-result"


def update(path, **fields):
    record = json.loads(path.read_text(encoding="utf-8"))
    record.update(fields)
    path.write_text(json.dumps(record), encoding="utf-8")


class DatasetTest(unittest.TestCase):
    def test_java_instants_accept_utc_and_nanoseconds_on_python_310(self):
        reference = instant("2026-11-21T06:52:36.492372+00:00")
        self.assertEqual(instant("2026-11-21T06:52:36.492372699Z"), reference)
        self.assertEqual(instant("2026-11-21T09:52:36.492372699+03:00"), reference)
        self.assertEqual(instant("2026-11-21T06:52:36.4Z").microsecond, 400000)
        self.assertEqual(instant("2026-11-21T06:52:36Z").utcoffset().total_seconds(), 0)

    def test_documented_example_preserves_original_fields_and_coverage(self):
        rows, quality = collect(EXAMPLE, EXAMPLE / "dataset.csv")
        self.assertEqual(len(rows), 1)
        row = rows[0]
        summary = json.loads((EXAMPLE / "summary.json").read_text(encoding="utf-8"))
        self.assertEqual(row["schemaVersion"], 1)
        self.assertEqual(row["method"], "adaptive-throttle-only")
        self.assertEqual(row["p99"], summary["produceP99Ms"])
        self.assertEqual(row["meanThrottle"], summary["meanThrottleBytesPerSecond"])
        self.assertEqual(row["criticalPartitionSeconds"], summary["criticalPartitionSeconds"])
        self.assertFalse(row["riskDataComplete"])
        self.assertIsNone(row["hostLoad"])
        self.assertEqual(quality[0]["disposition"], "included-with-gaps")
        _, samples = read_metrics(EXAMPLE / "metrics.csv")
        span = instant(samples[-1]["timestamp"]) - instant(samples[0]["timestamp"])
        self.assertGreater(span.total_seconds(), 0)
        self.assertLessEqual(span.total_seconds(), 60)

    def test_deduplicates_and_preserves_exclusion_reasons(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("accepted", "copied", "failed", "cancelled", "incomplete", "incompatible"):
                shutil.copytree(EXAMPLE, root / name)
            for folder, state in (("failed", "FAILED"), ("cancelled", "CANCELLED")):
                update(root / folder / "experiment.json", id=folder, state=state)
                update(root / folder / "summary.json", experimentId=folder, finalState=state, reason=folder)
            (root / "incomplete" / "metrics.csv").unlink()
            update(root / "incompatible" / "summary.json", schemaVersion=2)
            rows, quality = collect(root, root / "out/dataset.csv")
        self.assertEqual(len(rows), 1)
        self.assertEqual({item["reason"] for item in quality if item["disposition"] == "excluded"},
                         {"failed", "cancelled"})
        self.assertEqual(sum(item["disposition"] == "duplicate" for item in quality), 1)
        invalid = {item["reason"] for item in quality if item["disposition"] == "invalid"}
        self.assertEqual(invalid, {"Missing artifacts: metrics.csv", "Unsupported schema version"})

    def test_accepts_campaign_only_after_verification(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            run = root / "run"
            shutil.copytree(EXAMPLE, run)
            proof = root / "proof"
            proof.mkdir()
            (proof / "ordering.json").write_text("{}", encoding="utf-8")
            campaign = {
                "scope": "final", "scenario": "smoke-adaptive-step", "method": "adaptive-throttle-only",
                "seed": 1, "repetition": 3, "order": 27, "verified": False,
                "proofDir": "../proof", "hostLoad": 0.75, "maxViolationTimeSeconds": 90,
            }
            (run / "campaign.json").write_text(json.dumps(campaign), encoding="utf-8")
            rows, quality = collect(root, root / "out/dataset.csv", scope="final")
            self.assertEqual(rows, [])
            self.assertEqual(quality[0]["disposition"], "unverified")
            update(run / "campaign.json", verified=True)
            rows, _ = collect(root, root / "out/dataset.csv", scope="final")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["repetition"], 3)
        self.assertEqual(rows[0]["order"], 27)
        self.assertEqual(rows[0]["hostLoad"], 0.75)
        self.assertEqual(rows[0]["maxViolationTimeSeconds"], 90)
        self.assertEqual(rows[0]["orderingPath"], "../proof/ordering.json")

    def test_example_export_redacts_local_paths_and_keeps_original_summary(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            target = root / "excerpt"
            shutil.copytree(EXAMPLE, source)
            update(source / "experiment.json", localWindows=r"C:\diplom\results", localLinux="/mnt/c/diplom/results")
            export_example(source, target)
            self.assertEqual({path.name for path in target.iterdir()}, set(FILES))
            experiment = json.loads((target / "experiment.json").read_text(encoding="utf-8"))
            self.assertEqual(experiment["localWindows"], "<local-path>")
            self.assertEqual(experiment["localLinux"], "<local-path>")
            self.assertEqual(json.loads((target / "summary.json").read_text(encoding="utf-8")),
                             json.loads((source / "summary.json").read_text(encoding="utf-8")))

    def test_conflicting_completed_runs_cannot_fill_the_same_campaign_slot(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("first", "second"):
                run = root / name
                shutil.copytree(EXAMPLE, run)
                update(run / "experiment.json", id=name)
                update(run / "summary.json", experimentId=name)
                campaign = dict(scope="final", scenario="smoke-adaptive-step", method="adaptive-throttle-only",
                                seed=1, repetition=1, order=1, verified=True)
                (run / "campaign.json").write_text(json.dumps(campaign), encoding="utf-8")
            rows, quality = collect(root, root / "dataset.csv", scope="final")
        self.assertEqual(rows, [])
        self.assertEqual([item["disposition"] for item in quality], ["conflict", "conflict"])
