"""Shared golden fixture helpers and environment isolation for `bt_api_upstox` test suites."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pytest

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"


@pytest.fixture(autouse=True)
def _isolate_upstox_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Scrub ambient `UPSTOX_*` environment variables so host credentials never leak into tests."""
    for key in tuple(os.environ):
        if key.upper().startswith("UPSTOX_"):
            monkeypatch.delenv(key, raising=False)


def load_golden_text(filename: str) -> str:
    """Read raw UTF-8 text from `tests/golden/<filename>`."""
    return (GOLDEN_DIR / filename).read_text(encoding="utf-8")


def load_golden(filename: str) -> Any:
    """Parse JSON fixture from `tests/golden/<filename>`."""
    return json.loads(load_golden_text(filename))
