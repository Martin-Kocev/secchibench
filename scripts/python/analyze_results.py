from __future__ import annotations

import argparse
import json
from pathlib import Path

from secchibench.analysis import analyze_run


def main() -> int:
    parser = argparse.ArgumentParser(description="Validate and analyse one secchibench run")
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("--expected-repetitions", type=int, default=5)
    parser.add_argument("--cv-threshold", type=float, default=0.20)
    parser.add_argument("--plots", action="store_true")
    args = parser.parse_args()
    report = analyze_run(
        args.run_dir.resolve(),
        expected_repetitions=args.expected_repetitions,
        cv_threshold=args.cv_threshold,
        make_plots=args.plots,
    )
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
