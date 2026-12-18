import pytest


@pytest.fixture(autouse=True)
def no_dlt_telemetry(monkeypatch):
    monkeypatch.setenv("RUNTIME__DLTHUB_TELEMETRY", "false")
