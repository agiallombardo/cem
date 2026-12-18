"""Repository settings around the dlt loaders."""

import io
import logging
import subprocess
from pathlib import Path

from cem.logging import configure_logging

ROOT = Path(__file__).resolve().parents[3]


def test_dlt_secrets_are_ignored_by_git():
    subprocess.run(
        ["git", "check-ignore", "-q", ".dlt/secrets.toml"],  # noqa: S607
        cwd=ROOT,
        check=True,
    )


def test_env_example_turns_dlt_telemetry_off():
    lines = (ROOT / ".env.example").read_text().splitlines()
    assert "RUNTIME__DLTHUB_TELEMETRY=false" in lines


def test_urllib3_and_dlt_are_quieted():
    root = logging.getLogger()
    saved = root.handlers[:], root.level
    names = ("urllib3", "dlt")
    try:
        for name in names:
            logging.getLogger(name).setLevel(logging.DEBUG)
        configure_logging(
            "DEBUG", True, service="cem-cli", version="0", environment="dev", stream=io.StringIO()
        )
        assert [logging.getLogger(n).level for n in names] == [logging.WARNING] * 2
    finally:
        root.handlers[:], level = saved
        root.setLevel(level)
