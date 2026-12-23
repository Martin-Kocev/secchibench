from __future__ import annotations

import argparse
import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from secchibench.cli import _initialize_store, build_parser, main


class CliTests(unittest.TestCase):
    def test_format_all_alias_expands_to_all_formats(self) -> None:
        parsed = build_parser().parse_args(["load", "--format", "all"])
        self.assertEqual(parsed.formats, ["parquet", "iceberg", "delta", "hudi"])

    def test_metadata_file_count_parser_returns_positive_targets(self) -> None:
        parsed = build_parser().parse_args(
            ["experiment", "--name", "metadata-planning", "--file-counts", "2, 8,32"]
        )
        self.assertEqual(parsed.file_counts, (2, 8, 32))

    def test_expire_accepts_zero_retention_for_immediate_expiry(self) -> None:
        parsed = build_parser().parse_args(["expire", "--retention-hours", "0"])
        self.assertEqual(parsed.retention_hours, 0)

    def test_every_required_command_is_registered(self) -> None:
        parser = build_parser()
        subcommands = next(
            action.choices
            for action in parser._actions
            if hasattr(action, "choices") and isinstance(action.choices, dict) and action.choices
        )
        expected = {
            "start",
            "stop",
            "health",
            "versions",
            "generate",
            "load",
            "validate",
            "query",
            "smoke",
            "experiment",
            "sweep",
            "storage",
            "mutate",
            "compact",
            "expire",
            "analyze",
            "reset",
        }
        self.assertTrue(expected.issubset(subcommands))

    def test_invalid_query_is_actionable(self) -> None:
        parser = build_parser()
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                parser.parse_args(["query", "--queries", "23"])

    def test_help_succeeds(self) -> None:
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            with self.assertRaises(SystemExit) as result:
                build_parser().parse_args(["query", "--help"])
        self.assertEqual(result.exception.code, 0)
        self.assertIn("--cache-state", output.getvalue())

    def test_every_command_appends_to_the_invocation_log(self) -> None:
        from secchibench.config import load_config
        from secchibench.results import read_jsonl

        config = load_config(Path("config/default.toml"))
        with tempfile.TemporaryDirectory() as directory:
            resolved = {"output_dir": Path(directory), "run_id": "run"}
            for command in ("load", "query"):
                args = argparse.Namespace(command=command, scale_factor=1.0)
                store = _initialize_store(args, config, resolved)

            manifest = json.loads((store.run_dir / "manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(manifest["command"], "load")
            entries = read_jsonl(store.run_dir / "invocations.jsonl", validate=False)
            self.assertEqual([entry["command"] for entry in entries], ["load", "query"])
            for entry in entries:
                self.assertEqual(entry["profile"], manifest["profile"])
                self.assertEqual(
                    entry["publication_eligible"], manifest["publication_eligible"]
                )
                self.assertIn("git", entry["environment"])

    def test_missing_config_returns_error_code(self) -> None:
        error = io.StringIO()
        with contextlib.redirect_stderr(error):
            code = main(["--config", "does-not-exist.toml", "health"])
        self.assertEqual(code, 2)
        self.assertIn("Configuration file not found", error.getvalue())

    def test_driver_repetition_number_is_parseable(self) -> None:
        from secchibench.spark_jobs.driver import build_parser as build_driver_parser

        args = build_driver_parser().parse_args(
            [
                "query",
                "--run-id",
                "run",
                "--scale-factor",
                "1",
                "--formats",
                "parquet",
                "--queries",
                "1",
                "--repetitions",
                "1",
                "--warmups",
                "0",
                "--cache-state",
                "cold",
                "--repetition-number",
                "3",
            ]
        )
        self.assertEqual(args.repetition_number, 3)

    def test_direct_multi_action_cold_driver_is_rejected(self) -> None:
        from secchibench.spark_jobs.driver import build_parser as build_driver_parser
        from secchibench.spark_jobs.driver import query_action

        parsed = build_driver_parser().parse_args(
            [
                "query",
                "--run-id",
                "run",
                "--scale-factor",
                "1",
                "--formats",
                "parquet",
                "--queries",
                "1,6",
                "--repetitions",
                "2",
                "--warmups",
                "0",
                "--cache-state",
                "cold",
            ]
        )
        with self.assertRaisesRegex(ValueError, "one action"):
            query_action(parsed)

    def test_both_cold_path_resets_once_per_dedicated_spec(self) -> None:
        from secchibench.cli import _run_query
        from secchibench.lifecycle import ColdCacheResult

        args = argparse.Namespace(
            experiment="baseline",
            read_mode="snapshot",
            scale_factor=1.0,
        )
        resolved = {
            "run_id": "run",
            "container_results_dir": "/workspace/results/run",
            "cache_state": "both",
            "formats": ["parquet", "delta"],
            "queries": [1, 3, 6, 18],
            "repetitions": 2,
            "warmups": 1,
            "seed": 7,
            "compression": "snappy",
            "partitioning": "none",
            "target_file_size_mb": 128,
            "table_mode": "copy-on-write",
            "spark_shuffle_partitions": None,
            "adaptive_query_execution": None,
            "vectorized_reads": None,
        }
        reset = Mock(return_value=ColdCacheResult(procedure="reset", verified=False))
        invoke_driver = Mock(return_value=0)
        with (
            patch("secchibench.cli._invoke_rotated_repetitions", return_value=0) as warm_invoke,
            patch("secchibench.cli.restart_for_cold_cache", reset),
            patch("secchibench.cli._invoke_driver", invoke_driver),
            patch("secchibench.cli._append_cross_format_query_gates", return_value=0),
            contextlib.redirect_stdout(io.StringIO()),
        ):
            status = _run_query(args, object(), resolved)

        self.assertEqual(status, 0)
        warm_invoke.assert_called_once()
        self.assertEqual(reset.call_count, 2 * 3 * 2)
        self.assertEqual(invoke_driver.call_count, 2 * 3 * 2)
        invocations = [call.args[2] for call in invoke_driver.call_args_list]
        cold_queries = []
        repetitions = []
        for invocation in invocations:
            queries_index = invocation.index("--queries")
            repetitions_index = invocation.index("--repetition-number")
            self.assertEqual(invocation[queries_index + 1].count(","), 0)
            self.assertIn("--repetitions", invocation)
            self.assertEqual(invocation[invocation.index("--repetitions") + 1], "1")
            self.assertIn("--warmups", invocation)
            self.assertEqual(invocation[invocation.index("--warmups") + 1], "0")
            cold_queries.append(int(invocation[queries_index + 1]))
            repetitions.append(int(invocation[repetitions_index + 1]))
        self.assertEqual(set(cold_queries), {1, 6, 18})
        self.assertEqual(set(repetitions), {1, 2})

    def test_warm_path_performs_zero_restarts(self) -> None:
        from secchibench.cli import _run_query

        args = argparse.Namespace(
            experiment="baseline",
            read_mode="snapshot",
            scale_factor=1.0,
        )
        resolved = {"cache_state": "warm", "formats": ["parquet"]}
        reset = Mock()
        with (
            patch("secchibench.cli._invoke_rotated_repetitions", return_value=0),
            patch("secchibench.cli.restart_for_cold_cache", reset),
            patch("secchibench.cli._append_cross_format_query_gates", return_value=0),
        ):
            self.assertEqual(_run_query(args, object(), resolved), 0)
        reset.assert_not_called()

    def test_ansi_mode_reaches_the_driver(self) -> None:
        from secchibench.cli import _driver_common, _resolved
        from secchibench.config import load_config

        config = load_config(Path("config/default.toml"))
        args = build_parser().parse_args(["query", "--no-ansi-mode", "--scale-factor", "1"])
        arguments = _driver_common(args, _resolved(args, config))
        self.assertEqual(arguments[arguments.index("--ansi-mode") + 1], "false")
        args = build_parser().parse_args(["query", "--scale-factor", "1"])
        self.assertNotIn("--ansi-mode", _driver_common(args, _resolved(args, config)))

    def test_warm_repetitions_rotate_the_format_order(self) -> None:
        from secchibench.cli import _run_query

        formats = ["parquet", "iceberg", "delta", "hudi"]
        args = argparse.Namespace(experiment="baseline", read_mode="snapshot", scale_factor=1.0)
        resolved = {
            "cache_state": "warm",
            "formats": formats,
            "queries": [1, 6],
            "repetitions": 4,
            "warmups": 1,
            "seed": 42,
        }
        invoke_driver = Mock(return_value=0)
        with (
            patch("secchibench.cli._driver_common", return_value=[]),
            patch("secchibench.cli._invoke_driver", invoke_driver),
            patch("secchibench.cli._append_cross_format_query_gates", return_value=0),
        ):
            self.assertEqual(_run_query(args, object(), resolved), 0)

        calls = invoke_driver.call_args_list
        order = [call.kwargs["table_format"] for call in calls]
        blocks = [order[index : index + 4] for index in range(0, 16, 4)]
        self.assertEqual(len(calls), 16)
        for position in range(4):
            self.assertEqual({block[position] for block in blocks}, set(formats))
        for index, call in enumerate(calls):
            argv = call.args[2]
            self.assertEqual(argv[argv.index("--repetitions") + 1], "1")
            self.assertEqual(argv[argv.index("--warmups") + 1], "1")
            self.assertEqual(argv[argv.index("--repetition-number") + 1], str(index // 4 + 1))

    def test_incremental_refresh_equivalence_excludes_unsupported_format(self) -> None:
        from secchibench.cli import _build_cross_format_query_gates

        formats = ["parquet", "iceberg", "delta", "hudi"]
        records = []
        for table_format in formats:
            mutation_status = "unsupported" if table_format == "parquet" else "success"
            records.append(
                {
                    "operation": "merge",
                    "format": table_format,
                    "experiment": "incremental-refresh-step-1",
                    "status": mutation_status,
                    "valid": mutation_status == "success",
                    "error": "no native mutation" if mutation_status == "unsupported" else None,
                    "timestamp_utc": "2026-09-07T00:00:00Z",
                }
            )
            records.append(
                {
                    "operation": "query",
                    "format": table_format,
                    "experiment": "incremental-refresh-step-1",
                    "query_id": "Q9",
                    "workload_id": "tpch-q09",
                    "repetition": 1,
                    "warmup": False,
                    "cache_state": "warm",
                    "scale_factor": 0.01,
                    "status": "success",
                    "valid": True,
                    "result_hash": "wrong" if table_format == "parquet" else "same",
                }
            )

        gates = _build_cross_format_query_gates(records, formats)

        self.assertEqual(len(gates), 1)
        gate = gates[0]
        self.assertTrue(gate["passed"])
        self.assertEqual(gate["expected_formats"], ["delta", "hudi", "iceberg"])
        self.assertEqual(set(gate["hashes"]), {"delta", "hudi", "iceberg"})
        self.assertEqual(gate["excluded_formats"]["parquet"]["first_excluded_step"], 1)
        self.assertIn("unsupported", gate["excluded_formats"]["parquet"]["reason"])

    def test_incremental_refresh_equivalence_exclusion_persists_after_later_step(self) -> None:
        from secchibench.cli import _build_cross_format_query_gates

        formats = ["parquet", "iceberg", "delta"]
        records = []
        for step in (1, 2):
            for table_format in formats:
                records.append(
                    {
                        "operation": "merge",
                        "format": table_format,
                        "experiment": f"incremental-refresh-step-{step}",
                        "status": (
                            "unsupported"
                            if table_format == "parquet" and step == 1
                            else "success"
                        ),
                        "valid": not (table_format == "parquet" and step == 1),
                        "error": (
                            "no native mutation"
                            if table_format == "parquet" and step == 1
                            else None
                        ),
                        "timestamp_utc": f"2026-09-07T00:0{step}:00Z",
                    }
                )
                records.append(
                    {
                        "operation": "query",
                        "format": table_format,
                        "experiment": f"incremental-refresh-step-{step}",
                        "query_id": "Q1",
                        "workload_id": "tpch-q01",
                        "repetition": 1,
                        "warmup": False,
                        "cache_state": "warm",
                        "scale_factor": 0.01,
                        "status": "success",
                        "valid": True,
                        "result_hash": "wrong" if table_format == "parquet" else "same",
                    }
                )

        gates = _build_cross_format_query_gates(records, formats)

        self.assertEqual(len(gates), 2)
        self.assertTrue(all(gate["passed"] for gate in gates))
        self.assertEqual(
            gates[1]["excluded_formats"]["parquet"]["first_excluded_step"], 1
        )

    def test_comparable_incremental_refresh_hash_mismatch_fails(self) -> None:
        from secchibench.cli import _build_cross_format_query_gates

        records = []
        for table_format, result_hash in (("iceberg", "same"), ("delta", "different")):
            records.extend(
                [
                    {
                        "operation": "merge",
                        "format": table_format,
                        "experiment": "incremental-refresh-step-1",
                        "status": "success",
                        "valid": True,
                    },
                    {
                        "operation": "query",
                        "format": table_format,
                        "experiment": "incremental-refresh-step-1",
                        "query_id": "Q1",
                        "workload_id": "tpch-q01",
                        "repetition": 1,
                        "warmup": False,
                        "cache_state": "warm",
                        "scale_factor": 0.01,
                        "status": "success",
                        "valid": True,
                        "result_hash": result_hash,
                    },
                ]
            )

        gates = _build_cross_format_query_gates(records, ["iceberg", "delta"])

        self.assertFalse(gates[0]["passed"])
        self.assertIn("mismatch", gates[0]["error"])

    def test_query_gate_excludes_a_cell_a_format_records_as_unsupported(self) -> None:
        from secchibench.cli import _build_cross_format_query_gates

        def query(table_format, status, result_hash):
            record = {
                "operation": "query",
                "format": table_format,
                "experiment": "query-mode",
                "query_id": "point",
                "workload_id": "query-mode-read-optimized",
                "repetition": 1,
                "warmup": False,
                "cache_state": "warm",
                "scale_factor": 1.0,
                "status": status,
                "valid": status == "success",
            }
            if result_hash is not None:
                record["result_hash"] = result_hash
            return record

        records = [
            query("hudi", "success", "same"),
            query("delta", "success", "same"),
            query("iceberg", "unsupported", None),
        ]

        gates = _build_cross_format_query_gates(records, ["hudi", "delta", "iceberg"])

        self.assertEqual(len(gates), 1)
        gate = gates[0]
        self.assertTrue(gate["passed"], gate["error"])
        self.assertEqual(sorted(gate["expected_formats"]), ["delta", "hudi"])
        self.assertIn("iceberg", gate["excluded_formats"])

    def test_query_gate_still_fails_when_a_format_records_nothing(self) -> None:
        from secchibench.cli import _build_cross_format_query_gates

        records = [
            {
                "operation": "query",
                "format": "hudi",
                "experiment": "query-mode",
                "query_id": "point",
                "workload_id": "query-mode-snapshot",
                "repetition": 1,
                "warmup": False,
                "cache_state": "warm",
                "scale_factor": 1.0,
                "status": "success",
                "valid": True,
                "result_hash": "only-one",
            }
        ]

        gates = _build_cross_format_query_gates(records, ["hudi", "iceberg"])

        self.assertEqual(len(gates), 1)
        self.assertFalse(gates[0]["passed"])
        self.assertIn("mismatch or missing format", gates[0]["error"])

    def test_legacy_incremental_refresh_mutations_are_ordered_for_audit(self) -> None:
        from secchibench.cli import _build_cross_format_query_gates

        formats = ["parquet", "iceberg", "delta"]
        records = []
        for step in (1, 2):
            for table_format in formats:
                records.append(
                    {
                        "operation": "merge",
                        "format": table_format,
                        "experiment": "incremental-refresh",
                        "status": "unsupported" if table_format == "parquet" else "success",
                        "valid": table_format != "parquet",
                        "error": "no native mutation" if table_format == "parquet" else None,
                        "timestamp_utc": f"2026-09-07T00:0{step}:00Z",
                    }
                )
            for table_format in formats:
                records.append(
                    {
                        "operation": "query",
                        "format": table_format,
                        "experiment": f"incremental-refresh-step-{step}",
                        "query_id": "Q1",
                        "workload_id": "tpch-q01",
                        "repetition": 1,
                        "warmup": False,
                        "cache_state": "warm",
                        "scale_factor": 0.01,
                        "status": "success",
                        "valid": True,
                        "result_hash": "wrong" if table_format == "parquet" else "same",
                    }
                )

        gates = _build_cross_format_query_gates(records, formats)

        self.assertEqual(len(gates), 2)
        self.assertTrue(all(gate["passed"] for gate in gates))
        self.assertEqual(gates[0]["expected_formats"], ["delta", "iceberg"])


if __name__ == "__main__":
    unittest.main()


class DriverConfigForwardingTests(unittest.TestCase):
    """The driver container must resolve the same config the host used.

    `load_config` falls back to `SECCHIBENCH_CONFIG` and then to
    `config/default.toml`. Without forwarding the active config path, a run
    launched with `--config config/measurement.toml` writes a manifest saying
    `measurement` / publication-eligible while every record produced inside the
    driver says `development` / not eligible.
    """

    def test_resolved_carries_the_container_config_path(self) -> None:
        from pathlib import Path

        from secchibench.cli import _resolved

        config = Mock()
        config.project.root = Path("/project").resolve()
        config.project.results_dir = Path("/project/results").resolve()
        config.project.config_source = Path("/project/config/measurement.toml").resolve()
        config.benchmark = Mock(
            formats=("parquet",),
            queries=(1,),
            repetitions=5,
            warmups=1,
            cache_state="warm",
            seed=1,
            compression="snappy",
            partitioning="none",
            target_file_size_mb=128,
            table_mode="copy-on-write",
        )
        args = argparse.Namespace(run_id="run", output_dir=None)
        resolved = _resolved(args, config)
        self.assertEqual(
            resolved["container_config"], "/workspace/config/measurement.toml"
        )

    def test_invoke_driver_forwards_the_config_path(self) -> None:
        from secchibench.cli import _invoke_driver

        config = Mock()
        resolved = {
            "container_results_dir": "/workspace/results/run",
            "container_config": "/workspace/config/measurement.toml",
        }
        with patch("secchibench.cli.run_driver") as run_driver:
            run_driver.return_value = Mock(returncode=0, output="")
            _invoke_driver(config, resolved, ["query"])
        environment = run_driver.call_args.kwargs["environment"]
        self.assertEqual(
            environment["SECCHIBENCH_CONFIG"], "/workspace/config/measurement.toml"
        )
