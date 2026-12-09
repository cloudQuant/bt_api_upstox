"""Shared golden fixture helpers for `bt_api_upstox` offline test suites."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

GOLDEN_DIR = Path(__file__).resolve().parent / "golden"


def load_golden_text(filename: str) -> str:
    """Read raw UTF-8 text from `tests/golden/<filename>`."""
    return (GOLDEN_DIR / filename).read_text(encoding="utf-8")


def load_golden(filename: str) -> Any:
    """Parse JSON fixture from `tests/golden/<filename>`."""
    return json.loads(load_golden_text(filename))
