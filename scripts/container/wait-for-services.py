#!/usr/bin/env python3
"""Check the in-network services required by the benchmark container."""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


def check_tcp(host: str, port: int, timeout: float) -> tuple[bool, str]:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True, "reachable"
    except OSError as exc:
        return False, str(exc)


def check_http(url: str, timeout: float) -> tuple[bool, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            code = response.getcode()
            if 200 <= code < 400:
                return True, f"HTTP {code}"
            return False, f"HTTP {code}"
    except (OSError, urllib.error.URLError) as exc:
        return False, str(exc)


def check_spark_master(url: str, timeout: float) -> tuple[bool, str]:
    """Require the master to be up *and* to have at least one live worker.

    A status-code-only check is not enough: the standalone master answers
    HTTP 200 with zero workers registered, so after a `spark-worker` restart
    (the cold-cache protocol in `src/secchibench/lifecycle.py`) a probe could
    pass while the cluster has no executor capacity, and the next driver
    would submit into an empty cluster.
    """
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            code = response.getcode()
            if not 200 <= code < 400:
                return False, f"HTTP {code}"
            body = response.read()
    except (OSError, urllib.error.URLError) as exc:
        return False, str(exc)
    try:
        state = json.loads(body)
    except (ValueError, TypeError) as exc:
        return False, f"HTTP {code} but unparseable master JSON: {exc}"
    alive = state.get("aliveworkers")
    if not isinstance(alive, int):
        alive = sum(
            1
            for worker in state.get("workers", []) or []
            if isinstance(worker, dict) and worker.get("state") == "ALIVE"
        )
    if alive < 1:
        return False, f"HTTP {code} but aliveworkers={alive} (no executor capacity)"
    return True, f"HTTP {code}, aliveworkers={alive}"


def run_checks(timeout: float) -> dict[str, dict[str, object]]:
    warehouse = os.environ.get("ICEBERG_WAREHOUSE", "s3://warehouse/iceberg")
    catalog_url = (
        os.environ.get("ICEBERG_REST_URI", "http://iceberg-rest:8181")
        + "/v1/config?warehouse="
        + urllib.parse.quote(warehouse, safe="")
    )
    checks = {
        "spark_master_rpc": check_tcp("spark-master", 7077, timeout),
        "spark_master_ui": check_spark_master("http://spark-master:8080/json/", timeout),
        "minio": check_http("http://minio:9000/minio/health/live", timeout),
        "iceberg_rest": check_http(catalog_url, timeout),
    }
    return {
        name: {"ok": ok, "detail": detail}
        for name, (ok, detail) in checks.items()
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Wait for Spark, MinIO, and the Iceberg REST catalog."
    )
    parser.add_argument(
        "--check-once",
        action="store_true",
        help="Run one check and exit immediately.",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=3.0,
        help="Timeout for each individual network check (default: 3).",
    )
    parser.add_argument(
        "--wait-seconds",
        type=float,
        default=120.0,
        help="Maximum total wait when not using --check-once (default: 120).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    deadline = time.monotonic() + args.wait_seconds
    while True:
        result = run_checks(args.timeout_seconds)
        print(json.dumps(result, sort_keys=True))
        if all(bool(item["ok"]) for item in result.values()):
            return 0
        if args.check_once or time.monotonic() >= deadline:
            return 1
        time.sleep(2.0)


if __name__ == "__main__":
    sys.exit(main())
