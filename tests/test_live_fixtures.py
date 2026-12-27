"""Live evaluation of every checked-in migration fixture and the 5-second minimal-fixture check."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from keywake.config import load_config, parse_config
from keywake.migration import check_migration, evaluate_migration

pytestmark = pytest.mark.live

REPO_ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = REPO_ROOT / "fixtures" / "migrations"
FIXTURE_FILES = sorted(MIGRATIONS.glob("*.json"))


def assert_expected(cfg, report):
    expected = cfg.expected
    assert report["verdict"] == expected["verdict"], cfg.name
    for key, value in expected.get("summary", {}).items():
        assert report["summary"][key] == value, (cfg.name, key)
    by_id = {row["id"]: row for row in report["keys"]}
    for exp_key in expected.get("keys", []):
        row = by_id[exp_key["id"]]
        for field, value in exp_key.items():
            assert row[field] == value, (cfg.name, exp_key["id"], field)
    if "minimized_keys" in expected:
        assert [k["id"] for k in report["minimized"]["keys"]] == expected["minimized_keys"]
    if "minimized_schema_ids" in expected:
        minimal_cfg = parse_config(report["minimized"]["config"])
        assert [str(sid) for sid in sorted(minimal_cfg.schemas)] == expected["minimized_schema_ids"]


@pytest.mark.parametrize("path", FIXTURE_FILES, ids=lambda p: p.stem)
def test_checked_in_fixture_matches_live_expectation(path, drivers):
    cfg = load_config(path)
    report = check_migration(cfg, drivers, minimize=True)
    assert_expected(cfg, report)
    if report["verdict"] != "pass":
        assert report["minimized"]["verdict"] != "pass"


def test_live_fixtures_demonstrate_four_independent_ineffective_tombstone_causes(drivers):
    causes: dict[str, list[str]] = {}
    ineffective_fixtures = []
    for path in FIXTURE_FILES:
        cfg = load_config(path)
        report = evaluate_migration(cfg, drivers)
        if report["verdict"] == "hazard" and report["summary"]["tombstone_ineffective"]:
            ineffective_fixtures.append(path.stem)
            for row in report["keys"]:
                if row["tombstone_outcome"] == "ineffective":
                    for cause in row["tombstone_causes"]:
                        causes.setdefault(cause, []).append(path.stem)
    # At least three independent causes, and provably ineffective (not just indeterminate).
    for cause in (
        "partitioner_changed",
        "partition_count_changed",
        "key_bytes_changed",
        "tombstone_keyless",
    ):
        assert causes.get(cause), f"no fixture demonstrates {cause}"
    assert len(ineffective_fixtures) >= 4
    # KafkaJS migration also appears only via partitioner_changed even though it
    # uses identical key bytes.
    assert "kafkajs-2.0-legacy-to-default" in causes["partitioner_changed"]


def test_minimal_failing_fixture_under_five_seconds_from_fresh_cli_process():
    fixture = MIGRATIONS / "kafkajs-2.0-legacy-to-default.json"
    env = dict(os.environ)
    env.setdefault("KEYWAKE_RUNTIME", str(REPO_ROOT / ".runtime"))
    started = time.monotonic()
    proc = subprocess.run(
        [sys.executable, "-m", "keywake.cli", "check", str(fixture), "--format", "json"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=str(REPO_ROOT),
    )
    elapsed = time.monotonic() - started
    assert proc.returncode == 1, proc.stderr
    report = json.loads(proc.stdout)
    assert report["verdict"] == "hazard"
    assert report["keys"][0]["tombstone_causes"] == ["partitioner_changed"]
    assert elapsed < 5.0, f"minimal fixture took {elapsed:.2f}s (cold CLI + JVM + Node)"


def test_multi_key_fixture_minimized_config_still_fails_live(drivers):
    cfg = load_config(MIGRATIONS / "kafkajs-2.0-upgrade-service.json")
    report = check_migration(cfg, drivers, minimize=True)
    minimal_cfg = parse_config(report["minimized"]["config"])
    assert len(minimal_cfg.keys) == 1
    minimal_report = evaluate_migration(minimal_cfg, drivers)
    assert minimal_report["verdict"] == "hazard"
    assert minimal_report["keys"][0]["tombstone_causes"] == ["partitioner_changed"]
    assert len(minimal_cfg.keys) < len(cfg.keys)
