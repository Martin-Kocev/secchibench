from __future__ import annotations

import importlib.util
import json
import unittest
from pathlib import Path
from typing import Any

_SCRIPT = (
    Path(__file__).resolve().parents[1] / "scripts" / "container" / "wait-for-services.py"
)
_spec = importlib.util.spec_from_file_location("wait_for_services", _SCRIPT)
assert _spec is not None and _spec.loader is not None
wait_for_services = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(wait_for_services)


class _FakeResponse:
    def __init__(self, code: int, payload: bytes) -> None:
        self._code = code
        self._payload = payload

    def getcode(self) -> int:
        return self._code

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> _FakeResponse:
        return self

    def __exit__(self, *args: Any) -> None:
        return None


def _master_json(alive_workers: int) -> bytes:
    return json.dumps(
        {
            "url": "spark://spark-master:7077",
            "workers": [{"state": "ALIVE"} for _ in range(alive_workers)],
            "aliveworkers": alive_workers,
            "status": "ALIVE",
        }
    ).encode("utf-8")


class SparkMasterWorkerCheckTests(unittest.TestCase):
    """The master answers HTTP 200 with zero workers registered.

    After `compose restart spark-worker` in the cold-cache protocol, a probe
    that only checks the status code passes while no executor capacity exists,
    so the next driver submits into an empty cluster.
    """

    def _patch(self, response: _FakeResponse) -> None:
        original = wait_for_services.urllib.request.urlopen
        wait_for_services.urllib.request.urlopen = lambda *a, **k: response  # type: ignore[assignment]
        self.addCleanup(
            lambda: setattr(wait_for_services.urllib.request, "urlopen", original)
        )

    def test_master_with_no_alive_workers_is_not_ready(self) -> None:
        self._patch(_FakeResponse(200, _master_json(0)))
        ok, detail = wait_for_services.check_spark_master(
            "http://spark-master:8080/json/", 1.0
        )
        self.assertFalse(ok)
        self.assertIn("aliveworkers=0", detail)

    def test_master_with_one_alive_worker_is_ready(self) -> None:
        self._patch(_FakeResponse(200, _master_json(1)))
        ok, detail = wait_for_services.check_spark_master(
            "http://spark-master:8080/json/", 1.0
        )
        self.assertTrue(ok)
        self.assertIn("aliveworkers=1", detail)

    def test_unparseable_master_payload_is_not_ready(self) -> None:
        self._patch(_FakeResponse(200, b"<html>not json</html>"))
        ok, detail = wait_for_services.check_spark_master(
            "http://spark-master:8080/json/", 1.0
        )
        self.assertFalse(ok)
        self.assertIn("unparseable", detail)

    def test_non_success_status_is_not_ready(self) -> None:
        self._patch(_FakeResponse(503, b""))
        ok, detail = wait_for_services.check_spark_master(
            "http://spark-master:8080/json/", 1.0
        )
        self.assertFalse(ok)
        self.assertIn("503", detail)


if __name__ == "__main__":
    unittest.main()
