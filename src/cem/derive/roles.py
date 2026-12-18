"""The roles a connector can declare, and the field names each role defines.

A connector emits these names; which source field fills each one is its own concern.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

ROLES = ("account", "organization", "ticket")

_COMMON = frozenset({"source_key", "source_updated_at"})

ROLE_FIELDS: Mapping[str, frozenset[str]] = MappingProxyType(
    {
        "account": _COMMON | {"source_name", "source_parent_key"},
        "organization": _COMMON | {"source_name", "reference_key"},
        "ticket": _COMMON
        | {
            "source_number",
            "source_class",
            "source_status",
            "source_severity",
            "source_priority",
            "source_company_key",
            "opened_at",
            "resolved_at",
            "closed_at",
            "acknowledged_at",
            "first_response_at",
            "time_worked_seconds",
        },
    }
)
