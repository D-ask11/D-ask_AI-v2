"""Conversation store selection and input rules — ADR-016, M8-5. No database needed.

What this file pins:

* the default is the in-process store, and nothing but the explicit
  `conversation_store=postgres` value reaches PostgreSQL;
* a missing or malformed URL, an unknown store, an unbounded timeout and a
  non-allow-listed environment are start-up errors, and none of their messages
  quotes the URL (it can hold a password);
* a process that never selects PostgreSQL never imports SQLAlchemy or psycopg;
* the NUL / lone-surrogate input rule gives the same 400 on every route that
  takes the string, with the in-process store.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from dask.api.app import create_app
from dask.composition_root import Settings, load_settings
from dask.composition_root.config import (
    CONVERSATION_STORES,
    DEFAULT_DATABASE_CONNECT_TIMEOUT_SECONDS,
    DEFAULT_DATABASE_LOCK_TIMEOUT_MS,
    DEFAULT_DATABASE_MAX_OVERFLOW,
    DEFAULT_DATABASE_POOL_SIZE,
    DEFAULT_DATABASE_POOL_TIMEOUT_SECONDS,
    DEFAULT_DATABASE_STATEMENT_TIMEOUT_MS,
    POSTGRES_ENVIRONMENTS,
)
from dask.composition_root.wiring import build_conversation_store
from dask.conversation.errors import ConversationNotFound
from dask.errors import RequestError
from tests_app.conftest import TEST_ADMIN_HEADER

ROOT = Path(__file__).resolve().parents[1]
PASSWORD = "pw-SECRET-4711"
URL = f"postgresql+psycopg://svc:{PASSWORD}@db.internal:5432/dask_test"


def postgres_settings(**overrides) -> Settings:
    base = {"environment": "test", "conversation_store": "postgres", "database_url": URL}
    return Settings(**{**base, **overrides})


# ----------------------------------------------------------------- defaults


def test_the_default_store_is_the_in_process_one() -> None:
    settings = Settings()
    assert settings.conversation_store == "memory"
    assert settings.database_url is None
    assert load_settings({}).conversation_store == "memory"
    assert CONVERSATION_STORES == ("memory", "postgres")


def test_the_bounds_default_to_the_documented_provisional_values() -> None:
    settings = Settings()
    assert settings.database_pool_size == DEFAULT_DATABASE_POOL_SIZE == 10
    assert settings.database_max_overflow == DEFAULT_DATABASE_MAX_OVERFLOW == 0
    assert settings.database_pool_timeout_seconds == DEFAULT_DATABASE_POOL_TIMEOUT_SECONDS == 5.0
    assert settings.database_connect_timeout_seconds == DEFAULT_DATABASE_CONNECT_TIMEOUT_SECONDS == 5
    assert settings.database_lock_timeout_ms == DEFAULT_DATABASE_LOCK_TIMEOUT_MS == 5000
    assert settings.database_statement_timeout_ms == DEFAULT_DATABASE_STATEMENT_TIMEOUT_MS == 10000


def test_environment_variables_are_read_under_the_dask_prefix() -> None:
    settings = load_settings(
        {
            "DASK_ENVIRONMENT": "test",
            "DASK_CONVERSATION_STORE": "POSTGRES",
            "DASK_DATABASE_URL": URL,
            "DASK_DATABASE_POOL_SIZE": "3",
            "DASK_DATABASE_MAX_OVERFLOW": "2",
            "DASK_DATABASE_POOL_TIMEOUT_SECONDS": "1.5",
            "DASK_DATABASE_CONNECT_TIMEOUT_SECONDS": "2",
            "DASK_DATABASE_LOCK_TIMEOUT_MS": "700",
            "DASK_DATABASE_STATEMENT_TIMEOUT_MS": "900",
        }
    )
    assert settings.conversation_store == "postgres"
    assert settings.database_url == URL
    assert (
        settings.database_pool_size,
        settings.database_max_overflow,
        settings.database_pool_timeout_seconds,
        settings.database_connect_timeout_seconds,
        settings.database_lock_timeout_ms,
        settings.database_statement_timeout_ms,
    ) == (3, 2, 1.5, 2, 700, 900)


# ------------------------------------------------- explicit selection only


def test_a_url_alone_selects_nothing() -> None:
    # The same variable feeds Alembic, so it is normally present in the environment.
    settings = load_settings({"DASK_DATABASE_URL": URL})
    assert settings.conversation_store == "memory"
    assert settings.database_url == URL


def test_a_present_url_with_the_memory_store_never_builds_an_engine(monkeypatch) -> None:
    import sqlalchemy

    def forbidden(*_, **__):
        raise AssertionError("an engine was created although the memory store was selected")

    monkeypatch.setattr(sqlalchemy, "create_engine", forbidden)
    store = build_conversation_store(Settings(database_url=URL))
    assert store.backend == "memory"
    store.close()  # a no-op, safe to call repeatedly
    store.close()


@pytest.mark.parametrize("bad", ["sqlite", "mysql", "", " ", "Postgres ", "pg"])
def test_an_unknown_store_is_refused(bad: str) -> None:
    with pytest.raises(ValueError, match="conversation_store must be one of"):
        Settings(conversation_store=bad)


def test_postgres_without_a_url_is_refused_and_does_not_fall_back() -> None:
    with pytest.raises(ValueError, match="never falls back to memory"):
        Settings(environment="test", conversation_store="postgres")
    with pytest.raises(ValueError, match="never falls back to memory"):
        load_settings({"DASK_ENVIRONMENT": "test", "DASK_CONVERSATION_STORE": "postgres"})
    # An explicitly empty variable clears the URL; it is not "any URL".
    with pytest.raises(ValueError, match="never falls back to memory"):
        load_settings(
            {
                "DASK_ENVIRONMENT": "test",
                "DASK_CONVERSATION_STORE": "postgres",
                "DASK_DATABASE_URL": "",
            }
        )


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://u:pw-SECRET-4711@h/db",  # would resolve to psycopg2, which is not installed
        "postgres://u:pw-SECRET-4711@h/db",
        "sqlite:///pw-SECRET-4711.db",
        "mysql+pymysql://u:pw-SECRET-4711@h/db",
        "not a url pw-SECRET-4711",
    ],
)
def test_only_the_psycopg3_url_form_is_accepted_and_the_message_hides_the_url(url: str) -> None:
    with pytest.raises(ValueError) as caught:
        Settings(environment="test", conversation_store="postgres", database_url=url)
    assert PASSWORD not in str(caught.value)
    assert url not in str(caught.value)


def test_the_url_is_not_in_the_settings_repr() -> None:
    settings = postgres_settings()
    assert PASSWORD not in repr(settings)
    assert "database_url" not in repr(settings)
    assert PASSWORD not in str(settings)


# ------------------------------------------ production activation is blocked


@pytest.mark.parametrize("environment", ["production", "staging", "prod", "PRODUCTION", "dev", ""])
def test_postgres_is_refused_outside_the_allow_listed_environments(environment: str) -> None:
    if not environment:
        # `Settings` rejects a blank environment before the store rule is reached.
        with pytest.raises(ValueError):
            postgres_settings(environment=environment)
        return
    with pytest.raises(ValueError, match="crash recovery is undecided") as caught:
        postgres_settings(environment=environment, admin_bearer_secret="A" * 43,
                          cors_allow_origins=("https://example.org",))
    assert PASSWORD not in str(caught.value)


def test_the_production_block_is_in_the_settings_and_so_in_preflight(monkeypatch) -> None:
    # `scripts/deploy/preflight.py` builds `Settings` through `load_settings`, so the
    # same refusal reaches ExecStartPre: the unit does not start.
    with pytest.raises(ValueError, match="crash recovery is undecided"):
        load_settings(
            {
                "DASK_ENVIRONMENT": "production",
                "DASK_ADMIN_BEARER_SECRET": "A" * 43,
                "DASK_CORS_ALLOW_ORIGINS": "https://example.org",
                "DASK_CONVERSATION_STORE": "postgres",
                "DASK_DATABASE_URL": URL,
            }
        )


def test_the_allow_list_is_exactly_the_non_serving_environments() -> None:
    assert POSTGRES_ENVIRONMENTS == ("local", "test")
    for environment in POSTGRES_ENVIRONMENTS:
        assert postgres_settings(environment=environment).conversation_store == "postgres"


def test_production_with_the_memory_store_is_unaffected() -> None:
    settings = Settings(
        environment="production",
        admin_bearer_secret="A" * 43,
        cors_allow_origins=("https://example.org",),
    )
    assert settings.conversation_store == "memory"


# --------------------------------------------------- nothing may be unbounded


@pytest.mark.parametrize(
    "field,value",
    [
        ("database_pool_size", 0),
        ("database_max_overflow", -1),
        ("database_pool_timeout_seconds", 0.0),
        ("database_pool_timeout_seconds", float("inf")),
        ("database_pool_timeout_seconds", float("nan")),
        ("database_connect_timeout_seconds", 0),
        ("database_lock_timeout_ms", 0),  # PostgreSQL reads 0 as "wait forever"
        ("database_statement_timeout_ms", 0),
        ("database_lock_timeout_ms", -5),
    ],
)
def test_no_wait_can_be_configured_to_be_unbounded(field: str, value) -> None:
    with pytest.raises(ValueError, match=field):
        Settings(**{field: value})


def test_a_non_numeric_bound_is_refused_when_the_settings_are_built() -> None:
    with pytest.raises(ValueError, match="DASK_DATABASE_LOCK_TIMEOUT_MS must be an integer"):
        load_settings({"DASK_DATABASE_LOCK_TIMEOUT_MS": "soon"})


# ------------------------------------------- optional extra stays optional


def test_the_default_application_never_imports_the_postgres_stack() -> None:
    """A process that does not select PostgreSQL needs no SQLAlchemy and no driver."""
    program = (
        "import sys\n"
        "from dask.api.app import create_app\n"
        "from dask.composition_root import Settings\n"
        "app = create_app(Settings(environment='test', log_level='WARNING'))\n"
        "bad = [m for m in ('sqlalchemy', 'psycopg', 'alembic') if m in sys.modules]\n"
        "assert not bad, bad\n"
        "assert app.state.conversations is not None\n"
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", program],
        cwd=ROOT,
        env={"PYTHONPATH": str(ROOT / "src"), "PATH": ""},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stderr


def test_a_missing_postgres_extra_is_a_startup_error_not_a_fallback(monkeypatch) -> None:
    import builtins

    real_import = builtins.__import__

    def without_sqlalchemy(name, *args, **kwargs):
        if name.startswith("dask.infrastructure.persistence.postgres_conversations"):
            raise ImportError("No module named 'sqlalchemy'")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_sqlalchemy)
    with pytest.raises(ValueError, match="`postgres` extra is not installed") as caught:
        build_conversation_store(postgres_settings())
    assert PASSWORD not in str(caught.value)
    assert caught.value.__cause__ is None


# ------------------------------------- NUL / lone surrogate: one rule, 400


OWNER = "owner-1"
HEADERS = {"X-Owner-Id": OWNER}
BAD_VALUES = {
    "nul": "a\x00b",
    "lone-high-surrogate": "a\ud800b",
    "lone-low-surrogate": "a\udfffb",
}


@pytest.fixture
def client() -> TestClient:
    app = create_app(Settings(environment="test", log_level="WARNING"))
    result = TestClient(app, raise_server_exceptions=False)
    result.headers.update(TEST_ADMIN_HEADER)
    return result


def _assert_invalid_request(response) -> None:
    assert response.status_code == 400, response.text
    body = response.json()
    assert body["error"]["code"] == "INVALID_REQUEST"
    # The message is fixed text: the offending value is never echoed.
    assert "\x00" not in response.text
    assert set(body["error"]) == {"code", "message", "request_id"}


@pytest.mark.parametrize("bad", BAD_VALUES.values(), ids=BAD_VALUES.keys())
def test_a_bad_character_in_the_owner_header_is_400_on_every_conversation_route(
    client: TestClient, bad: str
) -> None:
    try:
        bad.encode("latin-1")
    except UnicodeEncodeError:
        # HTTP header values are latin-1; a surrogate cannot arrive over the wire. The
        # service-level rule below covers a caller that bypasses HTTP.
        pytest.skip("not representable in an HTTP header")
    headers = {"X-Owner-Id": bad}
    _assert_invalid_request(client.post("/api/v1/conversations", headers=headers))
    _assert_invalid_request(client.get("/api/v1/conversations", headers=headers))


@pytest.mark.parametrize("bad", ["a\x00b"], ids=["nul"])
def test_a_nul_in_the_path_conversation_id_is_400_not_a_database_error(
    client: TestClient, bad: str
) -> None:
    encoded = "a%00b"
    for method in (client.get, client.delete):
        _assert_invalid_request(method(f"/api/v1/conversations/{encoded}", headers=HEADERS))
    _assert_invalid_request(
        client.get(f"/api/v1/conversations/{encoded}/messages", headers=HEADERS)
    )


def _wire_json(payload: dict[str, str]) -> bytes:
    """The request body as it travels: JSON with `\\uXXXX` escapes, ASCII only.

    httpx cannot encode a lone surrogate on the client side, but a JSON text may
    carry one as an escape, and that is how it reaches the server.
    """
    import json

    return json.dumps(payload, ensure_ascii=True).encode("ascii")


@pytest.mark.parametrize("field", ["conversation_id", "turn_id", "query"])
@pytest.mark.parametrize("bad", BAD_VALUES.values(), ids=BAD_VALUES.keys())
def test_a_bad_character_in_the_chat_body_is_400_and_stores_nothing(
    client: TestClient, field: str, bad: str
) -> None:
    created = client.post("/api/v1/conversations", headers=HEADERS)
    conversation_id = created.json()["conversation_id"]
    payload = {"conversation_id": conversation_id, "turn_id": "t-1", "query": "정상 질문"}
    payload[field] = bad
    response = client.post(
        "/api/v1/chat",
        headers={**HEADERS, "Content-Type": "application/json"},
        content=_wire_json(payload),
    )
    _assert_invalid_request(response)
    # Nothing reached the store: no user message was left behind (§33).
    listed = client.get(f"/api/v1/conversations/{conversation_id}/messages", headers=HEADERS)
    assert listed.status_code == 200
    assert listed.json()["messages"] == []


def test_the_service_applies_the_same_rule_to_a_caller_that_bypasses_http() -> None:
    from dask.composition_root.wiring import build_conversation_service

    service = build_conversation_service()
    for bad in BAD_VALUES.values():
        with pytest.raises(RequestError):
            service.create(bad)
        with pytest.raises(RequestError):
            service.list_owned(bad)
        with pytest.raises(RequestError):
            service.get_owned(bad, OWNER)
        with pytest.raises(RequestError):
            service.begin_turn("conv_x", bad, "q", claim_token="claim_x")
    # A well-formed unknown id is still the 404 case, not a validation error.
    with pytest.raises(ConversationNotFound):
        service.get_owned("conv_unknown", OWNER)


def test_ordinary_text_including_emoji_and_korean_is_not_rejected(client: TestClient) -> None:
    created = client.post("/api/v1/conversations", headers=HEADERS)
    conversation_id = created.json()["conversation_id"]
    response = client.post(
        "/api/v1/chat",
        headers=HEADERS,
        json={"conversation_id": conversation_id, "turn_id": "t-ok", "query": "기숙사 규칙 😀"},
    )
    # Past validation. This composition has no LLM, so it reaches the §33 System
    # Failure (500) — not the 400 that a wrongly rejected character would give.
    assert response.status_code == 500, response.text
    assert response.json()["error"]["code"] == "INTERNAL_ERROR"
