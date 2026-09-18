from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from dask.api.app import create_app
from dask.composition_root import Settings


@pytest.fixture
def settings() -> Settings:
    return Settings(app_name="d-ask-test", environment="test", log_level="WARNING")


@pytest.fixture
def client(settings: Settings) -> TestClient:
    # raise_server_exceptions=False so the installed handlers produce the real
    # HTTP response instead of the exception propagating into the test.
    return TestClient(create_app(settings), raise_server_exceptions=False)
