from __future__ import annotations

import contextlib
import importlib.util
import io
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from secchibench.cli import build_parser

_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "python"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _SCRIPTS / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


campaign = _load("run_campaign")
evidence = _load("build_paper_evidence")


class CampaignTests(unittest.TestCase):
    def test_arms_cover_every_admitted_run_exactly_once(self) -> None:
        run_ids = [run_id for arm in campaign.ARMS for run_id in arm.run_ids]
        self.assertEqual(len(run_ids), len(set(run_ids)))
        self.assertEqual(set(run_ids) - {"cold-sf1-setup"}, set(evidence.ADMITTED))

    def test_every_step_is_a_valid_command(self) -> None:
        for arm in campaign.ARMS:
            for run_id, arguments in arm.steps:
                parsed = build_parser().parse_args(campaign.cli_arguments(run_id, arguments))
                self.assertEqual(parsed.run_id, run_id)
                self.assertEqual(parsed.config, Path(campaign.CONFIG))

    def test_default_only_prints_the_plan(self) -> None:
        output = io.StringIO()
        with (
            patch.object(campaign.subprocess, "run") as run,
            contextlib.redirect_stdout(output),
        ):
            self.assertEqual(campaign.main([]), 0)
        run.assert_not_called()
        self.assertIn("sf1-main", output.getvalue())
        self.assertNotIn("cold-protocol", output.getvalue())

    def test_execute_requires_the_exact_confirmation(self) -> None:
        with (
            patch.object(campaign, "run_arms") as run_arms,
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(SystemExit),
        ):
            campaign.main(["--execute", "--confirm", "yes"])
        run_arms.assert_not_called()

    def test_failed_event_log_archive_blocks_the_volume_reset(self) -> None:
        commands: list[list[str]] = []

        def fake_run(command, **_):
            commands.append(command)
            return SimpleNamespace(returncode=1, stdout="", stderr="unavailable")

        with (
            patch.object(campaign.subprocess, "run", side_effect=fake_run),
            self.assertRaises(campaign.CampaignError),
        ):
            campaign.reset_warehouse("label")
        self.assertFalse(any("down" in command for command in commands))

    def test_arm_resets_first_and_stops_at_the_first_failure(self) -> None:
        events: list[str] = []

        def fake_secchibench(*arguments: str) -> None:
            events.append(arguments[2])
            if arguments[2] == "mutate":
                raise campaign.CampaignError("failed")

        arm = next(arm for arm in campaign.ARMS if arm.name == "mor-load")
        with (
            patch.object(campaign, "check_ready"),
            patch.object(campaign, "reset_warehouse", side_effect=lambda _: events.append("reset")),
            patch.object(campaign, "_secchibench", side_effect=fake_secchibench),
            contextlib.redirect_stdout(io.StringIO()),
            self.assertRaises(campaign.CampaignError),
        ):
            campaign.run_arms([arm], 0)
        self.assertEqual(events, ["reset", "load", "mutate"])


if __name__ == "__main__":
    unittest.main()
