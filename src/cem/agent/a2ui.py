"""Server-side A2UI output: each chosen tool result becomes one surface of catalog components.

The model never writes A2UI. A renderer per tool places the rows in the surface's data model and binds
catalog components to them; every emitted component is then checked against a closed allow-list of
components and properties, and nothing that writes can pass (no action or ``on...`` property, and no
input component).

The wire shapes are in ``_message`` and ``_component`` only. The repository documents no wire format
(``docs/superpowers/specs/2026-12-04-cem-a2ui-catalog-design.md`` names the message kinds and the
components, and branch ``origin/claude/a2ui-quickstart-setup-9b5071`` holds no code), so they follow
the A2UI v0.9 draft as remembered: ``{"version", <kind>: {...}}`` messages, a flat component list with
``"component": <Name>`` and inline properties, and ``{"path": "/..."}`` for a data-model binding.
Check them against the A2UI release the client uses before relying on them.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from cem.agent.tools import Outcome

WIRE_VERSION = "v0.9"
CATALOG_ID = "cem"
ROOT_ID = "root"

#: The catalog components this agent may emit (section 5 of the catalog design) and their properties.
CEM_COMPONENTS: dict[str, frozenset[str]] = {
    "IdentityRow": frozenset(
        [
            "sourceSystem",
            "entityKind",
            "sourceKey",
            "sourceName",
            "sourceStatus",
            "normStatus",
            "isLive",
            "sourceUrl",
            "matchMethod",
            "confidence",
            "lastSeenAt",
        ]
    ),
    "TicketRow": frozenset(
        [
            "sourceSystem",
            "number",
            "normClass",
            "normStatus",
            "sourceStatus",
            "normSeverity",
            "sourceSeverity",
            "origin",
            "openedAt",
            "isOpen",
            "isAuditMode",
            "timeWorked",
            "slaResults",
            "sourceUrl",
        ]
    ),
    "ContractCard": frozenset(
        [
            "dealRef",
            "dealType",
            "termStart",
            "termEnd",
            "contractStatus",
            "renewalStage",
            "offerings",
            "sourceUrl",
        ]
    ),
    "OffboardingChecklist": frozenset(["customerName", "lifecycleStatus", "offboardedOn", "gaps"]),
    "FeedHealthRow": frozenset(
        [
            "sourceSystem",
            "entity",
            "health",
            "healthReason",
            "lastSuccessAt",
            "overdueBy",
            "consecutiveFailures",
            "rejectRatio24h",
            "openRejectedRows",
            "ownerTeam",
        ]
    ),
    "TicketTrend": frozenset(["series", "metric", "asOf", "stale"]),
    "AutomationFunnel": frozenset(
        [
            "received",
            "routedToCustomer",
            "excludedByRule",
            "closedByAutomation",
            "handedToPerson",
            "pending",
            "asOf",
            "stale",
        ]
    ),
    # no onSendToSales: nothing here writes or sends
    "OverageCard": frozenset(
        ["customerName", "offering", "family", "unit", "sold", "observed", "asOf"]
    ),
    "StatTile": frozenset(["label", "value", "delta", "asOf"]),
    "DataFreshness": frozenset(["asOf", "missingDays", "pendingRebuilds"]),
}
#: Structural components of the A2UI basic set. No input component (Button, TextField, ...) is allowed.
LAYOUT_COMPONENTS: dict[str, frozenset[str]] = {
    "Column": frozenset({"children"}),
    "Text": frozenset({"text"}),
}
ALLOWED: dict[str, frozenset[str]] = {**CEM_COMPONENTS, **LAYOUT_COMPONENTS}
COMMON_PROPS = frozenset({"id", "component", "weight", "accessibility"})


class A2uiError(Exception):
    """A renderer produced something outside the allow-list (a bug, never the model's doing)."""


# ---- wire shapes (the only place that knows them) -----------------------------------------------


def _message(kind: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {"version": WIRE_VERSION, kind: payload}


def _component(component_id: str, name: str, **props: Any) -> dict[str, Any]:
    return {"id": component_id, "component": name, **props}


def _bind(path: str) -> dict[str, str]:
    return {"path": path}


def surface_messages(
    surface_id: str, components: list[dict[str, Any]], data: dict[str, Any]
) -> list[dict[str, Any]]:
    """``createSurface``, ``updateComponents`` and ``updateDataModel`` for one checked surface."""
    check_components(components)
    return [
        _message("createSurface", {"surfaceId": surface_id, "catalogId": CATALOG_ID}),
        _message("updateComponents", {"surfaceId": surface_id, "components": components}),
        _message("updateDataModel", {"surfaceId": surface_id, "path": "/", "value": data}),
    ]


# ---- the allow-list -------------------------------------------------------------------------------


def _writes(prop: str) -> bool:
    return prop == "action" or prop == "actions" or (prop.startswith("on") and prop[2:3].isupper())


def check_components(components: list[dict[str, Any]]) -> None:
    """Raise ``A2uiError`` unless every component is allowed, has only its own properties, writes
    nothing, and the tree hangs together (unique ids, a root, children that exist)."""
    ids = [c.get("id") for c in components]
    if len(set(ids)) != len(ids) or ROOT_ID not in ids:
        raise A2uiError("component ids must be unique and include a root")
    for c in components:
        name = c.get("component")
        if name not in ALLOWED:
            raise A2uiError(f"component {name!r} is not in the catalog allow-list")
        for prop in c:
            if _writes(prop):
                raise A2uiError(f"{name}.{prop} would write")
            if prop not in COMMON_PROPS and prop not in ALLOWED[name]:
                raise A2uiError(f"{name} has no property {prop!r}")
        for child in c.get("children", []):
            if child not in ids:
                raise A2uiError(f"child {child!r} does not exist")


# ---- renderers --------------------------------------------------------------------------------------


@dataclass
class Surface:
    components: list[dict[str, Any]] = field(default_factory=list)
    data: dict[str, Any] = field(default_factory=dict)

    def finish(self) -> Surface:
        children = [c["id"] for c in self.components]
        self.components.insert(0, _component(ROOT_ID, "Column", children=children))
        return self


def _num(value: Any) -> float | int | None:
    """A number from Cube's string or a JSON number; None when absent or not a number."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return int(number) if number == int(number) else number


def _present(row: dict[str, Any], mapping: dict[str, str]) -> dict[str, Any]:
    """``{prop: row[key]}`` for the keys the row has a value for."""
    return {prop: row[key] for prop, key in mapping.items() if row.get(key) is not None}


def _rows(surface: Surface, name: str, rows: list[dict[str, Any]], mapping: dict[str, str]) -> None:
    """One ``name`` component per row; each property is bound to the row's place in the data model."""
    surface.data["rows"] = [_present(r, mapping) for r in rows]
    for i, values in enumerate(surface.data["rows"]):
        props = {prop: _bind(f"/rows/{i}/{prop}") for prop in values}
        surface.components.append(_component(f"{name.lower()}-{i}", name, **props))


def _stats(surface: Surface, tiles: list[tuple[str, Any]], as_of: str) -> None:
    surface.data["stats"] = [
        {"label": label, "value": value, "asOf": as_of}
        for label, value in tiles
        if value is not None
    ]
    for i in range(len(surface.data["stats"])):
        surface.components.append(
            _component(
                f"stat-{i}",
                "StatTile",
                label=_bind(f"/stats/{i}/label"),
                value=_bind(f"/stats/{i}/value"),
                asOf=_bind(f"/stats/{i}/asOf"),
            )
        )


def _no_complete_days(surface: Surface) -> None:
    """A missing day is not a zero day: say there is nothing to show rather than draw zeros."""
    surface.components.append(
        _component(
            "nodata", "Text", text="No complete days in the range, so there is nothing to total."
        )
    )


def _fresh(surface: Surface, as_of: str) -> None:
    surface.data["freshness"] = {"asOf": as_of}
    surface.components.append(
        _component("freshness", "DataFreshness", asOf=_bind("/freshness/asOf"))
    )


def _items(outcome: Outcome) -> list[dict[str, Any]]:
    data = outcome.data
    items = data.get("items", []) if isinstance(data, dict) else data
    return [i for i in items if isinstance(i, dict)] if isinstance(items, list) else []


def _identities(o: Outcome, now: str) -> Surface:
    s = Surface()
    _rows(
        s,
        "IdentityRow",
        _items(o),
        {
            "sourceSystem": "source_system",
            "entityKind": "entity_kind",
            "sourceKey": "source_key",
            "sourceName": "source_name",
            "sourceStatus": "source_status",
            "normStatus": "norm_status",
            "isLive": "is_live",
            "sourceUrl": "source_url",
        },
    )
    return s


def _tickets(o: Outcome, now: str) -> Surface:
    s = Surface()
    _rows(
        s,
        "TicketRow",
        _items(o),
        {
            "sourceSystem": "source_system",
            "number": "number",
            "normClass": "norm_class",
            "normStatus": "norm_status",
            "sourceStatus": "source_status",
            "normSeverity": "norm_severity",
            "sourceSeverity": "source_severity",
            "origin": "origin",
            "openedAt": "opened_at",
            "isOpen": "is_open",
            "isAuditMode": "is_audit_mode",
            "timeWorked": "time_worked_seconds",
            "sourceUrl": "source_url",
        },
    )
    return s


def _contracts(o: Outcome, now: str) -> Surface:
    s = Surface()
    _rows(
        s,
        "ContractCard",
        _items(o),
        {
            "dealRef": "deal_ref",
            "dealType": "deal_type",
            "termStart": "term_start",
            "termEnd": "term_end",  # absent = no end date
            "contractStatus": "contract_status",
            "renewalStage": "renewal_stage",
            "sourceUrl": "source_url",
        },
    )
    return s


def _gaps(o: Outcome, now: str) -> Surface:
    d = o.data if isinstance(o.data, dict) else {}
    s = Surface()
    s.data["checklist"] = {
        **_present(
            d,
            {
                "customerName": "customer_name",
                "lifecycleStatus": "lifecycle_status",
                "offboardedOn": "offboarded_on",
            },
        ),
        "gaps": [
            _present(
                g,
                {
                    "gapKind": "gap_kind",
                    "sourceSystem": "source_system",
                    "reference": "reference",
                    "detail": "detail",
                    "sourceUrl": "source_url",
                },
            )
            for g in d.get("gaps", [])
            if isinstance(g, dict)
        ],
    }
    props = {k: _bind(f"/checklist/{k}") for k in s.data["checklist"]}
    s.components.append(_component("checklist", "OffboardingChecklist", **props))
    return s


def _due(o: Outcome, now: str) -> Surface:
    items = _items(o)
    more = isinstance(o.data, dict) and o.data.get("next_cursor") is not None
    s = Surface()
    _stats(s, [("Families due for offboarding" + (" (at least)" if more else ""), len(items))], now)
    s.data["lines"] = [
        {
            "text": f"{i['customer_name']}: last contract end {i.get('last_end_date') or 'open'}, "
            f"{i['contract_count']} contract(s)"
        }
        for i in items
    ]
    for n in range(len(items)):
        s.components.append(_component(f"line-{n}", "Text", text=_bind(f"/lines/{n}/text")))
    return s


def _feeds(o: Outcome, now: str) -> Surface:
    s = Surface()
    _rows(
        s,
        "FeedHealthRow",
        _items(o),
        {
            "sourceSystem": "source_system",
            "entity": "entity",
            "health": "health",
            "healthReason": "health_reason",
            "lastSuccessAt": "last_success_at",
            "overdueBy": "overdue_by",
            "consecutiveFailures": "consecutive_failures",
            "rejectRatio24h": "reject_ratio_24h",
            "openRejectedRows": "open_rejected_rows",
            "ownerTeam": "owner_team",
        },
    )
    return s


def _cube_rows(o: Outcome) -> list[dict[str, Any]]:
    rows = o.data.get("rows", []) if isinstance(o.data, dict) else []
    return [r for r in rows if isinstance(r, dict)]


def _day(value: Any) -> str | None:
    return str(value)[:10] if value else None


def _trend(
    o: Outcome, now: str, metric: str, point: Callable[[dict[str, Any]], dict[str, Any] | None]
) -> Surface:
    s = Surface()
    s.data["trend"] = {
        "series": [p for p in (point(r) for r in _cube_rows(o)) if p is not None],
        "metric": metric,
        "asOf": now,
    }
    s.components.append(
        _component(
            "trend",
            "TicketTrend",
            series=_bind("/trend/series"),
            metric=metric,  # static: a literal
            asOf=_bind("/trend/asOf"),
        )
    )
    return _with_freshness(s, now)


def _with_freshness(s: Surface, now: str) -> Surface:
    _fresh(s, now)
    return s


def _opened_per_week(o: Outcome, now: str) -> Surface:
    def point(r: dict[str, Any]) -> dict[str, Any] | None:
        day, value = _day(r.get("tickets.activity_date.week")), _num(r.get("tickets.opened_count"))
        return {"date": day, "value": value} if day and value is not None else None

    return _trend(o, now, "opened", point)


def _mean_resolve(o: Outcome, now: str) -> Surface:
    def point(r: dict[str, Any]) -> dict[str, Any] | None:
        day = _day(r.get("tickets.activity_date.month"))
        total, count = (
            _num(r.get("tickets.sum_resolve_seconds")),
            _num(r.get("tickets.resolved_count")),
        )
        if not day or total is None or not count:
            return None  # a month with nothing resolved has no mean
        return {"date": day, "value": round(total / count, 1)}

    return _trend(o, now, "mean_resolve", point)


def _by_system(o: Outcome, now: str) -> Surface:
    def point(r: dict[str, Any]) -> dict[str, Any] | None:
        day, value = _day(r.get("tickets.activity_date.week")), _num(r.get("tickets.opened_count"))
        system = r.get("tickets.source_system_id")
        if not day or value is None or system is None:
            return None
        return {"date": day, "value": value, "sourceSystem": f"system {system}"}

    return _trend(o, now, "opened", point)


def _backlog(o: Outcome, now: str) -> Surface:
    s = Surface()
    _stats(
        s,
        [
            (
                f"Open backlog, {r.get('tickets.norm_severity') or 'unknown'}",
                _num(r.get("tickets.current_open_backlog")),
            )
            for r in _cube_rows(o)
        ],
        now,
    )
    if not s.data["stats"]:
        _no_complete_days(s)
    return _with_freshness(s, now)


def _funnel(o: Outcome, now: str) -> Surface:
    row = (_cube_rows(o) or [{}])[0]
    mapping = {
        "received": "alerts.received_count",
        "routedToCustomer": "alerts.routed_to_customer_count",
        "excludedByRule": "alerts.excluded_by_rule_count",
        "closedByAutomation": "alerts.closed_by_automation_count",
        "handedToPerson": "alerts.handed_to_person_count",
        "pending": "alerts.pending_count",
    }
    s = Surface()
    values = {k: _num(row.get(v)) for k, v in mapping.items()}
    if all(v is None for v in values.values()):
        _no_complete_days(s)
        return _with_freshness(s, now)
    # a measure Cube left null is left out, not drawn as 0
    s.data["funnel"] = {k: v for k, v in values.items() if v is not None} | {"asOf": now}
    s.components.append(
        _component(
            "funnel", "AutomationFunnel", **{k: _bind(f"/funnel/{k}") for k in s.data["funnel"]}
        )
    )
    return _with_freshness(s, now)


def _contract_status(o: Outcome, now: str) -> Surface:
    s = Surface()
    _stats(
        s,
        [
            (
                f"Contracts, {r.get('contracts.contract_status')}",
                _num(r.get("contracts.contract_count")),
            )
            for r in _cube_rows(o)
        ],
        now,
    )
    if not s.data["stats"]:
        _no_complete_days(s)
    return _with_freshness(s, now)


def _overage(o: Outcome, now: str) -> Surface:
    s = Surface()
    customer = o.args.get("customer_id")
    rows = [
        {
            **({"customerName": f"customer {customer}"} if customer is not None else {}),
            "offering": f"offering {r.get('current_overage.offering_id')}",
            "unit": r.get("current_overage.unit_code"),
            "sold": _num(r.get("current_overage.sold_quantity")),
            "observed": _num(r.get("current_overage.observed_quantity")),
            "asOf": now,
        }
        for r in _cube_rows(o)
    ]
    s.data["rows"] = [{k: v for k, v in r.items() if v is not None} for r in rows]
    for i, values in enumerate(s.data["rows"]):
        s.components.append(
            _component(
                f"overagecard-{i}", "OverageCard", **{k: _bind(f"/rows/{i}/{k}") for k in values}
            )
        )
    return _with_freshness(s, now)


def _feed_label(key: str) -> str:
    name = key.split(".", 1)[1].removesuffix("_count").replace("_", " ")
    return "Feeds" if name == "feed" else f"{name.capitalize()} feeds"


def _feed_totals(o: Outcome, now: str) -> Surface:
    row = (_cube_rows(o) or [{}])[0]
    s = Surface()
    _stats(s, [(_feed_label(key), _num(v)) for key, v in row.items()], now)
    if not s.data["stats"]:
        _no_complete_days(s)
    return _with_freshness(s, now)


Renderer = Callable[[Outcome, str], Surface]
RENDERERS: dict[str, Renderer] = {
    "find_customer": _identities,
    "customer_tickets": _tickets,
    "customer_contracts": _contracts,
    "customer_offboarding_gaps": _gaps,
    "offboarding_due": _due,
    "feed_health": _feeds,
    "late_feeds": _feeds,
    "tickets_opened_per_week": _opened_per_week,
    "open_backlog_by_severity": _backlog,
    "mean_resolve_time_per_month": _mean_resolve,
    "ticket_activity_by_source_system": _by_system,
    "alert_automation_funnel": _funnel,
    "contract_status_counts": _contract_status,
    "current_overage_by_offering": _overage,
    "feed_health_totals": _feed_totals,
}


def build_messages(outcomes: list[Outcome], *, now: datetime) -> list[dict[str, Any]]:
    """A2UI messages for the outcomes to show: one surface each. An outcome that failed, or whose
    tool has no renderer, is skipped."""
    stamp = now.isoformat()
    messages: list[dict[str, Any]] = []
    for n, outcome in enumerate(outcomes):
        renderer = RENDERERS.get(outcome.tool)
        if renderer is None or outcome.error is not None:
            continue
        surface = renderer(outcome, stamp).finish()
        messages += surface_messages(f"{n}-{outcome.tool}", surface.components, surface.data)
    return messages
