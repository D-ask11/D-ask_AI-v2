"""NEIS client: shape validation, error classes, pagination, dedupe, key safety."""

from __future__ import annotations

import logging
import urllib.error

import pytest

from dask.structured_lookup import (
    NeisApiError,
    NeisClient,
    NeisConfig,
    NeisConfigError,
    NeisSchemaError,
    NeisTransportError,
)
from dask.structured_lookup import neis_client as client_module
from tests_app.neis_support import (
    KEY,
    FakeTransport,
    config,
    meal_row,
    ok,
    result_only,
    timeout_error,
)

EP = "mealServiceDietInfo"


def make(*answers, **cfg) -> tuple[NeisClient, FakeTransport, list[float]]:
    transport = FakeTransport(*answers)
    sleeps: list[float] = []
    return NeisClient(config(**cfg), transport=transport, sleep=sleeps.append), transport, sleeps


def test_a_normal_answer_returns_its_rows() -> None:
    rows = [meal_row("20261019", "1"), meal_row("20261019", "2")]
    client, transport, _ = make(ok(EP, rows))
    result = client.fetch(EP, {"MLSV_YMD": "20261019"})
    assert [r["MMEAL_SC_CODE"] for r in result.rows] == ["1", "2"]
    assert result.reported_total == 2 and result.pages == 1
    url = transport.urls[0]
    assert "MLSV_YMD=20261019" in url and "ATPT_OFCDC_SC_CODE=G10" in url
    assert "SD_SCHUL_CODE=7430310" in url and "Type=json" in url


def test_no_data_is_an_empty_value_not_an_error() -> None:
    client, _, _ = make(result_only("INFO-200", "해당하는 데이터가 없습니다."))
    result = client.fetch(EP, {})
    assert result.rows == () and result.reported_total == 0


@pytest.mark.parametrize("code", ["ERROR-290", "ERROR-300", "ERROR-337", "ERROR-500", "INFO-300"])
def test_a_neis_error_code_raises_with_the_code(code: str) -> None:
    client, _, _ = make(result_only(code, "message"))
    with pytest.raises(NeisApiError) as raised:
        client.fetch(EP, {})
    assert raised.value.result_code == code


def test_an_error_inside_the_head_block_also_raises() -> None:
    body = ok(EP, [meal_row("20261019")]).replace(b"INFO-000", b"ERROR-500")
    client, _, _ = make(body)
    with pytest.raises(NeisApiError):
        client.fetch(EP, {})


def test_a_timeout_is_a_transport_failure_not_an_empty_result() -> None:
    client, _, _ = make(timeout_error())
    with pytest.raises(NeisTransportError):
        client.fetch(EP, {})


def test_a_non_json_body_is_a_transport_failure() -> None:
    client, _, _ = make(b"<html>502 Bad Gateway</html>")
    with pytest.raises(NeisTransportError):
        client.fetch(EP, {})


@pytest.mark.parametrize(
    "body",
    [
        b'["not", "an", "object"]',
        b'{"mealServiceDietInfo": "nope"}',
        b'{"mealServiceDietInfo": [{"head": []}, {"row": []}]}',
        b'{"other": []}',
        b'{"mealServiceDietInfo": [{"head": [{"list_total_count": 1}, {"RESULT": {"CODE": '
        b'"INFO-000"}}]}, {"row": "x"}]}',
    ],
)
def test_a_wrongly_shaped_answer_is_a_schema_error(body: bytes) -> None:
    client, _, _ = make(body)
    with pytest.raises(NeisSchemaError):
        client.fetch(EP, {})


def test_pagination_collects_every_page_and_pauses_between_them() -> None:
    rows = [meal_row(f"202610{d:02d}") for d in range(1, 6)]
    client, transport, sleeps = make(
        ok(EP, rows[0:2], total=5), ok(EP, rows[2:4], total=5), ok(EP, rows[4:], total=5),
        page_size=2,
    )
    result = client.fetch(EP, {})
    assert [r["MLSV_YMD"] for r in result.rows] == [r["MLSV_YMD"] for r in rows]
    assert result.pages == 3
    assert [u.split("pIndex=")[1].split("&")[0] for u in transport.urls] == ["1", "2", "3"]
    assert len(sleeps) == 2  # not before the first page


def test_a_repeated_page_is_refused_not_trusted() -> None:
    """Keyless NEIS ignores pIndex and serves page 1 forever; that must not look like success."""
    page = [meal_row("20261001"), meal_row("20261002")]
    client, _, _ = make(ok(EP, page, total=6), ok(EP, page, total=6), page_size=2)
    with pytest.raises(NeisSchemaError, match="same page twice"):
        client.fetch(EP, {})


def test_an_empty_page_before_the_total_is_refused() -> None:
    client, _, _ = make(ok(EP, [meal_row("20261001")], total=3), ok(EP, [], total=3), page_size=1)
    with pytest.raises(NeisSchemaError):
        client.fetch(EP, {})


def test_a_changing_total_between_pages_is_refused() -> None:
    client, _, _ = make(
        ok(EP, [meal_row("20261001")], total=2), ok(EP, [meal_row("20261002")], total=3),
        page_size=1,
    )
    with pytest.raises(NeisSchemaError, match="changed"):
        client.fetch(EP, {})


def test_exceeding_max_pages_is_refused() -> None:
    answers = [ok(EP, [meal_row(f"202610{d:02d}")], total=9) for d in range(1, 4)]
    client, _, _ = make(*answers, page_size=1, max_pages=3)
    with pytest.raises(NeisSchemaError, match="max_pages"):
        client.fetch(EP, {})


def test_exact_duplicate_rows_are_removed_and_counted() -> None:
    row = meal_row("20261019")
    client, _, _ = make(ok(EP, [row, dict(row), meal_row("20261020")]))
    result = client.fetch(EP, {})
    assert len(result.rows) == 2 and result.duplicates_removed == 1


def test_more_rows_than_the_reported_total_is_refused() -> None:
    client, _, _ = make(ok(EP, [meal_row("20261019"), meal_row("20261020")], total=1))
    with pytest.raises(NeisSchemaError, match="does not match"):
        client.fetch(EP, {})


# -- school identity --------------------------------------------------------


def school_answer(name: str) -> bytes:
    return ok("schoolInfo", [{"SD_SCHUL_CODE": "7430310", "SCHUL_NM": name}])


def test_verify_school_accepts_the_configured_school() -> None:
    client, _, _ = make(school_answer("대덕소프트웨어마이스터고등학교"))
    client.verify_school()


def test_verify_school_rejects_a_different_school() -> None:
    client, _, _ = make(school_answer("다른고등학교"))
    with pytest.raises(NeisSchemaError, match="expected"):
        client.verify_school()


# -- configuration and key safety -------------------------------------------


def test_the_key_comes_from_the_environment_and_a_missing_key_fails_closed() -> None:
    with pytest.raises(NeisConfigError):
        NeisConfig.from_env({})
    with pytest.raises(NeisConfigError):
        NeisConfig.from_env({"NEIS_API_KEY": "   "})
    cfg = NeisConfig.from_env({"NEIS_API_KEY": KEY, "NEIS_TIMEOUT_SECONDS": "5"})
    assert cfg.timeout_seconds == 5 and cfg.atpt_code == "G10" and cfg.school_code == "7430310"


@pytest.mark.parametrize(
    "overrides",
    [{"timeout_seconds": 0}, {"page_size": 1001}, {"page_size": 0}, {"base_url": "http://x"}],
)
def test_an_invalid_setting_is_refused(overrides: dict) -> None:
    with pytest.raises(NeisConfigError):
        config(**overrides)


def test_the_key_is_not_in_the_config_repr() -> None:
    assert KEY not in repr(config())


def test_the_key_never_reaches_a_log_record(caplog: pytest.LogCaptureFixture) -> None:
    client, _, _ = make(ok(EP, [meal_row("20261019")]))
    with caplog.at_level(logging.DEBUG):
        client.fetch(EP, {})
    assert KEY not in caplog.text
    assert all(KEY not in str(vars(r)) for r in caplog.records)


def test_a_transport_error_does_not_chain_the_request_url(monkeypatch) -> None:
    def boom(request, timeout):  # noqa: ANN001
        raise urllib.error.HTTPError(request.full_url, 503, "Service Unavailable", {}, None)

    monkeypatch.setattr(client_module.urllib.request, "urlopen", boom)
    with pytest.raises(NeisTransportError) as raised:
        client_module.urllib_transport(f"https://open.neis.go.kr/hub/x?KEY={KEY}", 1.0)
    assert KEY not in str(raised.value) and KEY not in repr(raised.value)
    assert raised.value.__cause__ is None and raised.value.__suppress_context__


def test_a_urllib_timeout_is_reported_as_a_timeout(monkeypatch) -> None:
    def boom(request, timeout):  # noqa: ANN001
        raise urllib.error.URLError(TimeoutError("timed out"))

    monkeypatch.setattr(client_module.urllib.request, "urlopen", boom)
    with pytest.raises(NeisTransportError, match="timed out"):
        client_module.urllib_transport("https://open.neis.go.kr/hub/x?KEY=k", 1.0)
