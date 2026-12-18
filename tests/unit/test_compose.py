"""The local stack's dlt settings: ``docker-compose.yml`` and ``.env.ingest.example``."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parents[2]
EXAMPLE = REPO / ".env.ingest.example"


def _services() -> dict[str, dict[str, object]]:
    return yaml.safe_load((REPO / "docker-compose.yml").read_text())["services"]


def test_only_the_worker_reads_the_optional_ingest_env_file() -> None:
    services = _services()
    assert services["worker"]["env_file"] == [{"path": ".env.ingest", "required": False}]
    assert [name for name, service in services.items() if "env_file" in service] == ["worker"]
    # the x-app merge is intact
    assert services["worker"]["image"] == "cem:local"
    assert "CEM_DATABASE_URL" in services["worker"]["environment"]


def test_the_example_sets_only_the_local_destination() -> None:
    lines = [line.strip() for line in EXAMPLE.read_text().splitlines()]
    values = dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))
    assert values == {
        "DESTINATION_TYPE": "sqlalchemy",
        "DESTINATION__SQLALCHEMY__CREDENTIALS": "postgresql+psycopg://cem:cem@postgres:5432/cem",
    }


def test_the_example_names_every_documented_source_setting() -> None:
    docs = (REPO / "docs" / "ingestion-dlt.md").read_text()
    table = docs.split("## Sources")[1].split("## Register")[0]
    documented = set(re.findall(r"`(?:SOURCES__(\w+?|<SOURCE>))?(?:\.\.)?__(\w+)`", table))
    assert documented
    example = EXAMPLE.read_text()
    for source, setting in documented:
        for name in ("SALESFORCE", "SERVICENOW") if source == "<SOURCE>" else (source,):
            assert re.search(rf"SOURCES__{name}\w*__{setting}=", example), (name, setting)


def test_the_ingest_env_file_is_ignored_by_git_and_the_example_is_not() -> None:
    def ignored(path: str) -> bool:
        command = ["git", "check-ignore", "--quiet", "--no-index", path]
        return subprocess.run(command, cwd=REPO, check=False).returncode == 0  # noqa: S603

    assert ignored(".env.ingest")
    assert not ignored(".env.ingest.example")
