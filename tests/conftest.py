from __future__ import annotations

from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES = REPO_ROOT / "fixtures"
MIGRATIONS = FIXTURES / "migrations"
VECTORS = FIXTURES / "vectors" / "reference_vectors.json"


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture(scope="session")
def migrations_dir() -> Path:
    return MIGRATIONS


@pytest.fixture(scope="session")
def drivers():
    """Session-scoped live Drivers (only used by tests marked live)."""
    from keywake.workers import Drivers

    d = Drivers()
    try:
        yield d
    finally:
        d.close()
