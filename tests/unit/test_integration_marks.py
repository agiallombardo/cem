"""Every integration module carries the `integration` mark (`make test` deselects it, `make test-integration` selects it)."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

INTEGRATION = Path(__file__).resolve().parents[1] / "integration"


def _has_integration_mark(path: Path) -> bool:
    """A module-level `pytestmark = pytest.mark.integration` (or a list holding it)."""
    for node in ast.parse(path.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign) and any(
            isinstance(t, ast.Name) and t.id == "pytestmark" for t in node.targets
        ):
            return "pytest.mark.integration" in ast.unparse(node.value)
    return False


@pytest.mark.parametrize("path", sorted(INTEGRATION.glob("test_*.py")), ids=lambda p: p.name)
def test_every_integration_module_is_marked_integration(path: Path) -> None:
    assert _has_integration_mark(path), f"{path.name} lacks pytestmark = pytest.mark.integration"


def test_the_guard_sees_the_modules_it_guards() -> None:
    assert len(list(INTEGRATION.glob("test_*.py"))) >= 13
