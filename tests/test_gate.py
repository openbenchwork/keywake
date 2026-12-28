"""Freshness, tamper and missing-evidence tests for the retroactive gate."""

from __future__ import annotations

import importlib.util
import json
import shutil
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]


def _load_check_gate():
    path = REPO_ROOT / "experiments" / "check_gate.py"
    spec = importlib.util.spec_from_file_location("keywake_check_gate", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


check_gate = _load_check_gate()


def fake_measure(root: Path) -> dict:
    return {
        "elapsed_seconds": 0.1,
        "returncode": 1,
        "verdict": "hazard",
        "causes": ["partitioner_changed"],
        "minimized_keys": 1,
    }


def copy_evidence(tmp_path: Path) -> Path:
    for rel in check_gate.expected_paths(REPO_ROOT):
        source = REPO_ROOT / rel
        if not source.is_file():
            continue
        target = tmp_path / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, target)
    gate = REPO_ROOT / "reports" / "gate.json"
    if gate.is_file():
        target = tmp_path / "reports" / "gate.json"
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(gate, target)
    return tmp_path


def test_gate_json_is_fresh_and_recomputed_from_evidence():
    stored = json.loads((REPO_ROOT / "reports" / "gate.json").read_text(encoding="utf-8"))
    fresh = check_gate.evaluate_gate(REPO_ROOT, measure_fn=fake_measure)
    assert stored["evidence"]["files"] == fresh["evidence"]["files"]
    assert stored["evidence"]["missing"] == fresh["evidence"]["missing"] == []
    assert check_gate.canonical_for_freshness(stored) == check_gate.canonical_for_freshness(fresh)
    assert fresh["gate_passed"] is True
    assert fresh["all_success_passed"] is True
    assert fresh["kill_triggered"] is False
    assert fresh["fail_closed_triggered"] is False
    assert fresh["fail_closed"] is True


def test_gate_check_cli_passes_on_fresh_repo(monkeypatch):
    monkeypatch.setattr(check_gate, "measure_cold_cli_seconds", fake_measure)
    assert check_gate.main(["--root", str(REPO_ROOT), "--check"]) == 0


def test_tampered_evidence_fails_gate_and_freshness(tmp_path, monkeypatch):
    root = copy_evidence(tmp_path)
    bench_path = root / "reports" / "benchmark_100k.json"
    bench = json.loads(bench_path.read_text(encoding="utf-8"))
    bench["keys"] = 99_999
    bench_path.write_text(json.dumps(bench, indent=2) + "\n", encoding="utf-8")

    monkeypatch.setattr(check_gate, "measure_cold_cli_seconds", fake_measure)
    assert check_gate.main(["--root", str(root), "--check"]) == 1
    assert check_gate.main(["--root", str(root)]) == 1
    doc = json.loads((root / "reports" / "gate.json").read_text(encoding="utf-8"))
    assert doc["gate_passed"] is False
    assert doc["all_success_passed"] is False
    criterion = next(c for c in doc["criteria"] if c["id"] == "S1_100k_keys_8_partition_counts")
    assert criterion["passed"] is False
    assert doc["evidence"]["files"]["reports/benchmark_100k.json"] != json.loads(
        (REPO_ROOT / "reports" / "gate.json").read_text(encoding="utf-8")
    )["evidence"]["files"]["reports/benchmark_100k.json"]


def test_tampered_gate_json_fails_freshness(tmp_path, monkeypatch):
    root = copy_evidence(tmp_path)
    gate_path = root / "reports" / "gate.json"
    doc = json.loads(gate_path.read_text(encoding="utf-8"))
    doc["criteria"][0]["passed"] = False
    gate_path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")

    monkeypatch.setattr(check_gate, "measure_cold_cli_seconds", fake_measure)
    assert check_gate.main(["--root", str(root), "--check"]) == 1


def test_missing_evidence_fails_closed(tmp_path, monkeypatch):
    root = copy_evidence(tmp_path)
    (root / "reports" / "edge_cases.json").unlink()
    monkeypatch.setattr(check_gate, "measure_cold_cli_seconds", fake_measure)
    assert check_gate.main(["--root", str(root)]) == 1
    doc = json.loads((root / "reports" / "gate.json").read_text(encoding="utf-8"))
    assert doc["gate_passed"] is False
    assert doc["all_success_passed"] is False
    assert doc["kill_triggered"] is True
    assert doc["fail_closed"] is True
    assert doc["fail_closed_triggered"] is True
    assert doc["flags"]["fail_closed_triggered"] is True
    assert "reports/edge_cases.json" in doc["evidence"]["missing"]
    assert any("reports/edge_cases.json" in error for error in doc["errors"])
    assert check_gate.main(["--root", str(root), "--check"]) == 1
