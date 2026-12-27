#!/usr/bin/env python3
"""Regenerate all checked-in fixtures/reports from the pinned live drivers.

Runs, in order:
  1. experiments/make_reference_vectors.py  -> fixtures/vectors/reference_vectors.json
  2. experiments/run_benchmark.py           -> reports/benchmark_100k*
  3. experiments/run_study.py               -> reports/fixture_results*, reports/edge_cases*

Requires the runtime built by scripts/setup_runtime.sh (Node, JDK, librdkafka).
Run from anywhere: python experiments/run_all.py
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = [
    "experiments/make_reference_vectors.py",
    "experiments/run_benchmark.py",
    "experiments/run_study.py",
]


def main() -> int:
    for script in SCRIPTS:
        print(f"==> {script}", flush=True)
        completed = subprocess.run([sys.executable, str(ROOT / script)], cwd=str(ROOT))
        if completed.returncode != 0:
            print(f"FAILED: {script} (exit {completed.returncode})", file=sys.stderr)
            return completed.returncode
    print("all fixtures and reports regenerated")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
