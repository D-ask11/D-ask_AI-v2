"""Structured logging and correlation — NFR-O01 / NFR-O02 / NFR-S05."""

from __future__ import annotations

import json
import logging

from dask.log import JsonFormatter, bind_request_id, current_request_id, new_request_id


def _record(**extra: object) -> logging.LogRecord:
    record = logging.LogRecord(
        "dask.test", logging.INFO, __file__, 1, "retrieval completed", None, None
    )
    for key, value in extra.items():
        setattr(record, key, value)
    return record


def test_formatter_emits_one_json_object() -> None:
    payload = json.loads(JsonFormatter().format(_record()))
    assert payload["level"] == "INFO"
    assert payload["logger"] == "dask.test"
    assert payload["message"] == "retrieval completed"
    assert "timestamp" in payload and "request_id" in payload


def test_extra_fields_reach_the_payload() -> None:
    payload = json.loads(JsonFormatter().format(_record(outcome="COMPLETED", http_status=200)))
    assert payload["outcome"] == "COMPLETED"
    assert payload["http_status"] == 200


def test_bound_request_id_appears_in_the_record() -> None:
    request_id = new_request_id()
    token = bind_request_id(request_id)
    try:
        assert current_request_id() == request_id
        assert json.loads(JsonFormatter().format(_record()))["request_id"] == request_id
    finally:
        token.var.reset(token)


def test_exception_is_logged_without_a_stack_trace() -> None:
    try:
        raise RuntimeError("provider socket closed")
    except RuntimeError:
        record = _record()
        record.exc_info = logging.sys.exc_info()
    payload = json.loads(JsonFormatter().format(record))
    assert payload["error_type"] == "RuntimeError"
    assert "Traceback" not in json.dumps(payload)
