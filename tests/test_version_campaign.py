from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path

from secchibench.cli import build_parser

_PATH = Path(__file__).resolve().parents[1] / "scripts" / "python" / "run_version_campaign.py"
_SPEC = importlib.util.spec_from_file_location("run_version_campaign", _PATH)
assert _SPEC is not None and _SPEC.loader is not None
campaign = importlib.util.module_from_spec(_SPEC)
sys.modules["run_version_campaign"] = campaign
_SPEC.loader.exec_module(campaign)


class VersionCampaignTests(unittest.TestCase):
    def test_every_step_is_a_valid_command_with_a_unique_run(self) -> None:
        owners: dict[str, str] = {}
        for arm, version in campaign.plan(list(campaign.ARMS), ["s35", "s41"]):
            for run_id, arguments in arm.steps:
                parsed = build_parser().parse_args(
                    campaign.cli_arguments(version, run_id, arguments)
                )
                self.assertEqual(parsed.run_id, f"{version}-{run_id}")
                self.assertEqual(owners.setdefault(parsed.run_id, arm.name), arm.name)

    def test_versions_take_turns_going_first(self) -> None:
        steps = campaign.plan(list(campaign.ARMS[:2]), ["s35", "s41"])
        self.assertEqual([version for _, version in steps], ["s35", "s41", "s41", "s35"])

    def test_environment_files_use_different_projects(self) -> None:
        names = set()
        for name in campaign.VERSIONS.values():
            lines = (campaign.REPO / name).read_text(encoding="utf-8").splitlines()
            names.update(line for line in lines if line.startswith("COMPOSE_PROJECT_NAME="))
        self.assertEqual(len(names), 2)

    def test_a_run_without_spark_metrics_is_rejected(self) -> None:
        def check(*records: dict[str, object]) -> None:
            with tempfile.TemporaryDirectory() as folder:
                raw = Path(folder) / "raw"
                raw.mkdir()
                (raw / "operations.jsonl").write_text(
                    "".join(json.dumps(record) + "\n" for record in records), encoding="utf-8"
                )
                campaign.check_spark_metrics(Path(folder))

        query = {"operation": "query", "status": "success", "spark_task_count": None}
        check({**query, "spark_task_count": 4}, query)
        check({**query, "experiment": "concurrency-2r1w"})
        with self.assertRaises(campaign.CampaignError):
            check(query)


if __name__ == "__main__":
    unittest.main()
