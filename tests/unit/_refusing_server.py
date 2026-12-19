"""Test helper (run as ``python -m tests.unit._refusing_server``): the real uvicorn factory path with
the startup role check stubbed to report an owner-like role. No database is involved."""

from __future__ import annotations

import os

import uvicorn

import cem.main
from cem.db.roles import RoleCheck

cem.main._run_role_check = lambda _settings: RoleCheck(reason=os.environ["REFUSE_WITH"])  # type: ignore[assignment]
uvicorn.run("cem.main:create_app", factory=True, port=0, log_config=None)
