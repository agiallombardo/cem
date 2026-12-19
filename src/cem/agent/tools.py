"""The agent's tools: typed arguments in, one fixed read out.

Records tools call the CEM API (``records.py``). Totals tools are the ``cube/examples/*.json`` files:
the model picks one and fills typed parameters, and this module puts the validated values into the
file's Cube query. The model never writes SQL or a Cube query.
"""

from __future__ import annotations

import json
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Annotated, Any

from pydantic import (
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    create_model,
)

from cem.agent.cube import CubeClient, CubeError
from cem.agent.records import RecordsClient, RecordsError
from cem.schemas.types import no_control_chars

PLACEHOLDER = re.compile(r"^\$([A-Za-z_]\w*)$")
#: Rows or list items of one tool result that are sent to the model.
MAX_ITEMS_TO_MODEL = 50


def examples_dir() -> Path:
    """``cube/examples``: next to ``src`` in a checkout (the agent runs from one)."""
    return Path(__file__).resolve().parents[3] / "cube" / "examples"


class _Args(BaseModel):
    model_config = ConfigDict(extra="forbid")


class NoArgs(_Args):
    pass


class FindCustomerArgs(_Args):
    key: Annotated[
        str,
        StringConstraints(strip_whitespace=True, min_length=1, max_length=200),
        AfterValidator(no_control_chars),
    ] = Field(description="Any source key or id of the customer, from any source system.")


class CustomerIdArgs(_Args):
    customer_id: int = Field(ge=1, le=2**63 - 1, description="Hub customer id.")


class CustomerTicketsArgs(CustomerIdArgs):
    limit: int = Field(10, ge=1, le=50, description="How many of the newest tickets.")


class OffboardingDueArgs(_Args):
    limit: int = Field(20, ge=1, le=50, description="How many families.")


@dataclass(frozen=True, slots=True)
class Tool:
    name: str
    description: str
    args: type[BaseModel]
    run: Callable[[BaseModel], Awaitable[Any]]
    kind: str = field(default="records")  # "records" | "totals"

    def spec(self) -> dict[str, Any]:
        """The OpenAI-style function definition."""
        schema = self.args.model_json_schema()
        schema.pop("title", None)
        for prop in schema.get("properties", {}).values():
            prop.pop("title", None)
        return {
            "type": "function",
            "function": {"name": self.name, "description": self.description, "parameters": schema},
        }


@dataclass(frozen=True, slots=True)
class Outcome:
    """What one tool call produced. Exactly one of ``data`` and ``error`` is set."""

    call_id: str
    tool: str
    args: dict[str, Any]
    data: Any = None
    error: str | None = None


# ---- totals tools from the Cube examples -------------------------------------------------------


def _date_text(value: str) -> str:
    date.fromisoformat(value)
    return value


_PARAM_TYPES: dict[str, Any] = {
    "integer": Annotated[int, Field(ge=0, le=2**63 - 1)],
    "date": Annotated[
        str, StringConstraints(pattern=r"^\d{4}-\d{2}-\d{2}$"), AfterValidator(_date_text)
    ],
    "string": Annotated[str, StringConstraints(max_length=100), AfterValidator(no_control_chars)],
}


#: Examples whose data nothing builds yet: ``summary.v_current_overage`` reads ``customer_offering_daily``, which no
#: job fills, so the tool would answer "nothing is over" for every question. The file stays (it is Cube's example);
#: the agent offers it once the table is built.
NOT_OFFERED: frozenset[str] = frozenset({"current_overage_by_offering"})


def load_examples(directory: Path | None = None) -> dict[str, dict[str, Any]]:
    """Every ``*.json`` example by file stem."""
    found: dict[str, dict[str, Any]] = {}
    for path in sorted((directory or examples_dir()).glob("*.json")):
        found[path.stem] = json.loads(path.read_text())
    return found


def args_model(name: str, params: dict[str, dict[str, Any]]) -> type[BaseModel]:
    fields: dict[str, Any] = {}
    for pname, spec in params.items():
        annotation = _PARAM_TYPES[spec["type"]]
        if spec["required"]:
            fields[pname] = (annotation, Field(description=spec["description"]))
        else:
            fields[pname] = (annotation | None, Field(None, description=spec["description"]))
    return create_model(name, __base__=_Args, **fields)


def fill(node: Any, values: dict[str, Any]) -> Any:
    """``node`` with every ``"$name"`` string replaced by ``str(values[name])``."""
    if isinstance(node, str):
        found = PLACEHOLDER.match(node)
        return str(values[found.group(1)]) if found else node
    if isinstance(node, list):
        return [fill(v, values) for v in node]
    if isinstance(node, dict):
        return {k: fill(v, values) for k, v in node.items()}
    return node


def _names(node: Any) -> set[str]:
    if isinstance(node, str):
        found = PLACEHOLDER.match(node)
        return {found.group(1)} if found else set()
    if isinstance(node, list):
        return set().union(*(_names(v) for v in node)) if node else set()
    if isinstance(node, dict):
        return set().union(*(_names(v) for v in node.values())) if node else set()
    return set()


def build_query(example: dict[str, Any], given: dict[str, Any]) -> dict[str, Any]:
    """The example's Cube query for the validated, non-null ``given`` values. A filter that needs an
    optional parameter the caller left out is dropped."""
    query = json.loads(json.dumps(example["query"]))
    if "filters" in query:
        kept = [f for f in query["filters"] if _names(f) <= given.keys()]
        if kept:
            query["filters"] = kept
        else:
            del query["filters"]
    filled: dict[str, Any] = fill(query, given)
    return filled


# ---- the toolbox -------------------------------------------------------------------------------


class Toolbox:
    def __init__(
        self,
        records: RecordsClient,
        cube: CubeClient,
        examples: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self._tools: dict[str, Tool] = {}
        for tool in self._record_tools(records):
            self._tools[tool.name] = tool
        for stem, example in (load_examples() if examples is None else examples).items():
            if stem in NOT_OFFERED:
                continue
            self._tools[stem] = self._totals_tool(stem, example, cube)

    @staticmethod
    def _record_tools(records: RecordsClient) -> list[Tool]:
        async def find(a: BaseModel) -> Any:
            assert isinstance(a, FindCustomerArgs)  # noqa: S101
            return await records.lookup(a.key)

        async def tickets(a: BaseModel) -> Any:
            assert isinstance(a, CustomerTicketsArgs)  # noqa: S101
            return await records.customer_tickets(a.customer_id, a.limit)

        async def contracts(a: BaseModel) -> Any:
            assert isinstance(a, CustomerIdArgs)  # noqa: S101
            return await records.customer_contracts(a.customer_id)

        async def gaps(a: BaseModel) -> Any:
            assert isinstance(a, CustomerIdArgs)  # noqa: S101
            return await records.offboarding_gaps(a.customer_id)

        async def due(a: BaseModel) -> Any:
            assert isinstance(a, OffboardingDueArgs)  # noqa: S101
            return await records.offboarding_due(a.limit)

        async def feeds(_: BaseModel) -> Any:
            return await records.feed_health()

        async def late(_: BaseModel) -> Any:
            return await records.late_feeds()

        return [
            Tool(
                "find_customer",
                "Find a customer by any id or key from any source system; returns every identity "
                "of that customer with its source status and a link to the source record.",
                FindCustomerArgs,
                find,
            ),
            Tool(
                "customer_tickets",
                "The newest tickets of one customer: numbers, states and times, never content.",
                CustomerTicketsArgs,
                tickets,
            ),
            Tool(
                "customer_contracts",
                "Contracts of one customer's account family: term, status and renewal stage.",
                CustomerIdArgs,
                contracts,
            ),
            Tool(
                "customer_offboarding_gaps",
                "What is still live for an offboarding or offboarded customer.",
                CustomerIdArgs,
                gaps,
            ),
            Tool(
                "offboarding_due",
                "Account families whose contracts ended with the renewal lost and that are not "
                "yet marked offboarding.",
                OffboardingDueArgs,
                due,
            ),
            Tool("feed_health", "Health of every registered data feed.", NoArgs, feeds),
            Tool("late_feeds", "Data feeds that need attention now, worst first.", NoArgs, late),
        ]

    @staticmethod
    def _totals_tool(stem: str, example: dict[str, Any], cube: CubeClient) -> Tool:
        model = args_model(f"{stem}_args", example["params"])

        async def run(a: BaseModel) -> Any:
            given = {k: v for k, v in a.model_dump().items() if v is not None}
            return {"rows": await cube.load(build_query(example, given))}

        return Tool(stem, f"{example['title']}. {example['question']}", model, run, kind="totals")

    @property
    def names(self) -> list[str]:
        return list(self._tools)

    def get(self, name: str) -> Tool | None:
        return self._tools.get(name)

    def specs(self) -> list[dict[str, Any]]:
        return [t.spec() for t in self._tools.values()]

    async def call(self, call_id: str, name: str, arguments: str) -> Outcome:
        """Run one tool call. A bad name, bad arguments or a failed read is an ``error`` text the model
        can act on; it names fields and rules, never values, a secret or a response body."""
        tool = self._tools.get(name)
        if tool is None:
            return Outcome(call_id, name, {}, error="unknown tool")
        try:
            raw = json.loads(arguments) if arguments.strip() else {}
            parsed = tool.args.model_validate(raw)
        except (ValueError, ValidationError) as exc:
            fields = (
                sorted({".".join(str(p) for p in e["loc"]) for e in exc.errors()})
                if isinstance(exc, ValidationError)
                else []
            )
            return Outcome(
                call_id, name, {}, error="invalid arguments: " + ", ".join(fields or ["body"])
            )
        args = {k: v for k, v in parsed.model_dump().items() if v is not None}
        try:
            return Outcome(call_id, name, args, data=await tool.run(parsed))
        except (CubeError, RecordsError) as exc:
            return Outcome(call_id, name, args, error=f"the read failed: {type(exc).__name__}")


def cap_for_model(value: Any, depth: int = 0) -> Any:
    """``value`` with every list cut to ``MAX_ITEMS_TO_MODEL`` items (down to a few levels)."""
    if isinstance(value, list):
        out = [cap_for_model(v, depth + 1) for v in value[:MAX_ITEMS_TO_MODEL]]
        return out
    if isinstance(value, dict) and depth < 3:
        capped = {k: cap_for_model(v, depth + 1) for k, v in value.items()}
        if any(isinstance(v, list) and len(v) > MAX_ITEMS_TO_MODEL for v in value.values()):
            capped["_truncated"] = True
        return capped
    return value
