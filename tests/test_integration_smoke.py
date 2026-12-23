from __future__ import annotations

import os
import subprocess
import sys
import unittest
from pathlib import Path


@unittest.skipUnless(
    os.environ.get("SECCHIBENCH_RUN_INTEGRATION") == "1",
    "set SECCHIBENCH_RUN_INTEGRATION=1 with the Docker stack available",
)
class DockerIntegrationSmokeTests(unittest.TestCase):
    def test_complete_smoke_pipeline(self) -> None:
        root = Path(__file__).resolve().parents[1]
        command = [
            sys.executable,
            "-m",
            "secchibench",
            "smoke",
            "--scale-factor",
            "0.01",
            "--queries",
            "1",
            "--repetitions",
            "1",
            "--warmups",
            "0",
            "--run-id",
            "integration-smoke",
            "--overwrite-data",
        ]
        completed = subprocess.run(command, cwd=root, check=False)
        self.assertEqual(completed.returncode, 0)


if __name__ == "__main__":
    unittest.main()
