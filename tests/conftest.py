"""Shared pytest fixtures for memory5d Milestone 1 tests."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from memory5d import MemoryConfig, MemoryRouter


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "penteract_test.db"


@pytest.fixture
def config(db_path: Path) -> MemoryConfig:
    return MemoryConfig(db_path=db_path, busy_timeout_ms=5000)


@pytest.fixture
def router(config: MemoryConfig) -> Iterator[MemoryRouter]:
    with MemoryRouter(config) as r:
        yield r
