"""`scripts/latency_report.py` — aggregation and reliability checks for `dask.latency` logs.

The records the tests feed it are of two kinds: hand-written ones, where every number is
chosen so the expected statistic is known exactly, and the stream a real application
instance writes (`test_the_real_log_stream_...`), so the reader is checked against the
schema the server actually produces rather than against this file's idea of it.

Values here are test data. Nothing below is a measurement of the service.
"""

from __future__ import annotations

import dataclasses
import io
import json
import logging
import math
import random

import pytest

import dask.latency as latency
from scripts import latency_report as lr
from scripts import retrieval_latency
from tests_app.test_api_v1 import build_client, new_conversation
from tests_app.test_latency import Capture, post
from tests_app.turns import new_turn_id

STAGES = lr.STAGES


NULL = object()  # an explicit JSON null, as opposed to a field that is absent


def rec(request_id: str | None = None, *, drop: tuple[str, ...] = (), **fields) -> dict:
    """A valid record. `drop` removes fields, `NULL` writes a JSON null, `None` removes too."""
    base = {
        "timestamp": "2026-10-22T11:00:00+0900",
        "level": "INFO",
        "logger": "dask.latency",
        "message": "chat latency",
        "request_id": request_id if request_id is not None else f"rid-{random.random()!r}",
        "http_status": 200,
        "e2e_ms": 10.0,
        "chat_outcome": "GROUNDED_ANSWER",
    }
    base.update(fields)
    return {
        k: (None if v is NULL else v)
        for k, v in base.items()
        if k not in drop and (v is NULL or v is not None)
    }


def lines(*records) -> list[str]:
    return [r if isinstance(r, str) else json.dumps(r) for r in records]


def run(*records, expected: int | None = None) -> dict:
    return lr.analyze([("test", lines(*records))], expected_count=expected)


def metric(report: dict, name: str, population: str = "http_2xx") -> dict:
    return report["populations"][population]["metrics"][name]


def check(report: dict, name: str) -> dict:
    return report["validation"]["checks"][name]


# ---------------------------------------------------------- statistics


def test_nearest_rank_is_the_ceiling_rank_and_matches_the_repository_convention() -> None:
    sample = list(range(1, 101))
    assert [lr.nearest_rank(sample, p) for p in (50, 95, 99, 100)] == [50, 95, 99, 100]
    assert lr.nearest_rank([7], 95) == 7
    rng = random.Random(7)
    for _ in range(50):
        values = sorted(rng.randrange(10_000) for _ in range(rng.randrange(1, 300)))
        for p in (50, 95, 99):
            assert lr.nearest_rank(values, p) == retrieval_latency.nearest_rank(values, p)
    with pytest.raises(ValueError):
        lr.nearest_rank([], 50)


def test_known_values_give_exact_statistics() -> None:
    # e2e = 1.0 … 100.0 ms
    report = run(*[rec(e2e_ms=float(i)) for i in range(1, 101)])
    e2e = metric(report, "e2e_ms")
    assert e2e == {"count": 100, "mean": 50.5, "p50": 50.0, "p95": 95.0, "max": 100.0, "p95_note": None}
    assert report["unit"] == "ms"
    assert "nearest-rank" in report["percentile_method"]


def test_p95_is_withheld_below_twenty_samples_and_reported_from_twenty() -> None:
    nineteen = metric(run(*[rec(e2e_ms=float(i)) for i in range(1, 20)]), "e2e_ms")
    assert nineteen["count"] == 19 and nineteen["p95"] is None and "n < 20" in nineteen["p95_note"]
    assert nineteen["p50"] == 10.0 and nineteen["max"] == 19.0  # the rest is still reported
    twenty = metric(run(*[rec(e2e_ms=float(i)) for i in range(1, 21)]), "e2e_ms")
    assert twenty["p95"] == 19.0 and twenty["p95_note"] is None  # rank ceil(.95*20) = 19


def test_no_outlier_is_removed() -> None:
    values = [1.0] * 99 + [900.0]
    e2e = metric(run(*[rec(e2e_ms=v) for v in values]), "e2e_ms")
    assert e2e["max"] == 900.0 and e2e["p95"] == 1.0 and e2e["mean"] == 9.99


def test_a_missing_stage_is_excluded_from_its_sample_not_counted_as_zero() -> None:
    records = [rec(e2e_ms=10.0, retrieval_ms=4.0) for _ in range(3)] + [rec(e2e_ms=10.0)]
    report = run(*records)
    retrieval = metric(report, "retrieval_ms")
    assert retrieval["count"] == 3 and retrieval["mean"] == 4.0  # 4.0, not 3.0
    assert metric(report, "e2e_ms")["count"] == 4
    for stage in set(STAGES) - {"retrieval_ms"}:
        assert metric(report, stage) == {
            "count": 0, "mean": None, "p50": None, "p95": None, "max": None, "p95_note": "no samples",
        }


def test_a_genuine_zero_is_a_sample() -> None:
    retrieval = metric(run(rec(retrieval_ms=0.0), rec(retrieval_ms=2.0)), "retrieval_ms")
    assert retrieval["count"] == 2 and retrieval["mean"] == 1.0


def test_every_metric_has_its_own_count() -> None:
    records = [
        rec(e2e_ms=20.0, contextualize_ms=2.0, retrieval_ms=3.0, sufficiency_ms=0.1, generation_ms=9.0),
        rec(e2e_ms=15.0, retrieval_ms=3.0, sufficiency_ms=0.1, generation_ms=9.0),
        rec(e2e_ms=5.0, retrieval_ms=3.0, sufficiency_ms=0.1, chat_outcome="INSUFFICIENT_EVIDENCE"),
    ]
    report = run(*records)
    counts = {m: metric(report, m)["count"] for m in lr.METRICS}
    assert counts == {"e2e_ms": 3, "contextualize_ms": 1, "retrieval_ms": 3,
                      "sufficiency_ms": 3, "generation_ms": 2}


# ------------------------------------------------------- what is read


def test_only_dask_latency_chat_latency_records_are_used() -> None:
    other = [
        {"logger": "dask.api.request", "message": "request completed", "duration_ms": 5.0,
         "http_status": 200, "request_id": "x"},
        {"logger": "dask.api.request", "message": "chat latency", "request_id": "x",
         "http_status": 200, "e2e_ms": 1.0},  # right message, wrong logger
        {"logger": "dask.latency", "message": "something else", "request_id": "x"},
        [1, 2, 3],
        json.dumps("a json string"),  # valid JSON, but not an object
        42,
    ]
    report = run(rec("a"), *other, "INFO:     Started server process [1]", "", "   ", rec("b"))
    assert report["records"]["valid"] == 2 and report["records"]["invalid"] == 0
    assert report["lines"]["ignored_other_log"] == 6
    assert report["lines"]["ignored_non_json"] == 1 and report["lines"]["blank"] == 2
    assert check(report, "invalid_records")["status"] == "pass"
    assert report["validation"]["passed"] is True


# ------------------------------------------------------ invalid records

INVALID_CASES = [
    ('{"logger": "dask.latency", "message": "chat latency", "request_id": "r", "http_st', "malformed_json"),
    (rec(drop=("request_id",)), "missing_request_id"),
    (rec(drop=("http_status",)), "missing_http_status"),
    (rec(drop=("e2e_ms",)), "missing_e2e_ms"),
    (rec(request_id=""), "invalid_request_id"),
    (rec(request_id=123), "invalid_request_id"),
    (rec(http_status="200"), "invalid_http_status"),
    (rec(http_status=200.0), "invalid_http_status"),
    (rec(http_status=True), "invalid_http_status"),
    (rec(http_status=99), "invalid_http_status"),
    (rec(http_status=600), "invalid_http_status"),
    (rec(e2e_ms=-0.001), "negative_latency"),
    (rec(retrieval_ms=-5), "negative_latency"),
    (rec(e2e_ms="12.5"), "non_numeric_latency"),
    (rec(e2e_ms=NULL), "non_numeric_latency"),
    (rec(retrieval_ms=NULL), "non_numeric_latency"),
    (rec(e2e_ms=True), "non_numeric_latency"),
    (rec(generation_ms="fast"), "non_numeric_latency"),
    (rec(generation_ms=[1]), "non_numeric_latency"),
    (rec(chat_outcome="MAYBE"), "invalid_chat_outcome"),
    (rec(question="x"), "unexpected_field"),
]
# Python's json module reads these literals; the tool must not.
INVALID_RAW = [
    ('{"logger":"dask.latency","message":"chat latency","request_id":"r","http_status":200,"e2e_ms":NaN}',
     "non_finite_latency"),
    ('{"logger":"dask.latency","message":"chat latency","request_id":"r","http_status":200,"e2e_ms":Infinity}',
     "non_finite_latency"),
    ('{"logger":"dask.latency","message":"chat latency","request_id":"r","http_status":200,"e2e_ms":-Infinity}',
     "non_finite_latency"),
    ('{"logger":"dask.latency","message":"chat latency","request_id":"r","http_status":200,"e2e_ms":1,'
     '"retrieval_ms":NaN}', "non_finite_latency"),
]


@pytest.mark.parametrize(
    "record,reason",
    [*INVALID_CASES, *INVALID_RAW],
    ids=[f"{i}-{reason}" for i, (_, reason) in enumerate([*INVALID_CASES, *INVALID_RAW])],
)
def test_an_invalid_record_is_excluded_counted_and_fails_the_check(record, reason) -> None:
    report = run(rec("good-1"), record, rec("good-2"))
    assert report["records"]["valid"] == 2
    assert report["records"]["invalid"] == 1
    assert report["records"]["invalid_reasons"] == {reason: 1}
    assert report["records"]["invalid_examples"][reason] == ["1:2"]  # input 1, line 2
    assert metric(report, "e2e_ms")["count"] == 2  # not in any statistic
    assert check(report, "invalid_records")["status"] == "fail"
    assert report["validation"]["passed"] is False


def test_a_mixed_log_reports_each_reason_and_aggregates_only_the_valid_records() -> None:
    records = [
        rec(e2e_ms=10.0), rec(e2e_ms=30.0), rec(e2e_ms=-1.0), rec(e2e_ms="x"),
        rec(drop=("http_status",)), '{"truncated": "chat latency', "plain text",
        rec(http_status=503, e2e_ms=999.0, chat_outcome=None),
    ]
    report = run(*records)
    assert report["records"]["matched"] == 7  # the plain text is not a latency record
    assert report["records"]["valid"] == 3 and report["records"]["invalid"] == 4
    assert report["records"]["invalid_reasons"] == {
        "malformed_json": 1, "missing_http_status": 1, "negative_latency": 1, "non_numeric_latency": 1,
    }
    assert metric(report, "e2e_ms") == {
        "count": 2, "mean": 20.0, "p50": 10.0, "p95": None, "max": 30.0, "p95_note": "not reported: n < 20",
    }
    assert report["lines"]["ignored_non_json"] == 1


def test_unexpected_field_names_are_listed_only_if_they_look_like_identifiers() -> None:
    report = run(rec(user_query="x"), rec(**{"CANARY KEY!": "x"}))
    assert report["records"]["unexpected_field_names"] == {"user_query": 1, "<non-identifier>": 1}


# ------------------------------------------------------------ duplicates


def test_a_duplicate_request_id_fails_the_reliability_check() -> None:
    report = run(rec("dup"), rec("dup"), rec("dup"), rec("ok"))
    assert report["records"]["valid"] == 4
    assert check(report, "duplicate_request_ids") == {
        "status": "fail", "duplicated_ids": 1, "extra_records": 2,
    }
    assert report["validation"]["passed"] is False


def test_distinct_ids_pass() -> None:
    assert check(run(rec("a"), rec("b")), "duplicate_request_ids")["status"] == "pass"


# -------------------------------------------------------- expected count


def test_without_expected_count_log_loss_is_not_claimed_verified() -> None:
    report = run(*[rec() for _ in range(5)])
    assert check(report, "expected_count")["status"] == "not_checked"
    assert "NOT verified" in check(report, "expected_count")["note"]
    assert report["validation"]["log_loss_verified"] is False
    assert report["validation"]["passed"] is True  # nothing failed; nothing was proven either
    table = lr.render_table(report)
    assert "NOT verified" in table
    assert "RESULT: PASS (checks passed; log loss not verified)" in table
    assert "RESULT: PASS\n" not in table + "\n"  # never a bare PASS without --expected-count
    assert lr.render_table(run(rec(), expected=1)).endswith("RESULT: PASS")


def test_expected_count_match_passes_and_mismatch_fails_in_both_directions() -> None:
    five = [rec() for _ in range(5)]
    match = run(*five, expected=5)
    assert check(match, "expected_count") == {"status": "pass", "expected": 5, "valid": 5, "difference": 0}
    assert match["validation"]["log_loss_verified"] is True and match["validation"]["passed"] is True
    missing = run(*five, expected=6)
    assert check(missing, "expected_count")["difference"] == -1
    assert missing["validation"]["passed"] is False and missing["validation"]["log_loss_verified"] is False
    extra = run(*five, expected=4)
    assert check(extra, "expected_count")["difference"] == 1 and extra["validation"]["passed"] is False


def test_invalid_records_do_not_count_toward_the_expected_total() -> None:
    report = run(rec(), rec(), rec(e2e_ms=-1), expected=3)
    assert check(report, "expected_count")["status"] == "fail"  # 2 valid, 3 expected
    assert check(report, "expected_count")["valid"] == 2


def test_duplicates_cannot_hide_a_loss_behind_a_matching_count() -> None:
    report = run(rec("a"), rec("a"), expected=2)
    assert check(report, "expected_count")["status"] == "pass"
    assert report["validation"]["passed"] is False  # the duplicate check still fails it


# ------------------------------------------------------- counts and groups


def test_http_classes_and_outcomes_are_counted() -> None:
    report = run(
        rec(http_status=200), rec(http_status=200, chat_outcome="INSUFFICIENT_EVIDENCE"),
        rec(http_status=200, chat_outcome="REPLAYED"), rec(http_status=200, chat_outcome="STRUCTURED"),
        rec(http_status=404, chat_outcome=None), rec(http_status=403, chat_outcome=None),
        rec(http_status=500, chat_outcome=None), rec(http_status=302, chat_outcome=None),
    )
    assert report["requests"]["http"] == {"2xx": 4, "4xx": 2, "5xx": 1, "other": 1}
    assert report["requests"]["chat_outcome"] == {
        "(none)": 4, "GROUNDED_ANSWER": 1, "INSUFFICIENT_EVIDENCE": 1, "REPLAYED": 1, "STRUCTURED": 1,
    }


def test_the_default_population_is_http_2xx_and_all_includes_the_rest() -> None:
    report = run(
        rec(e2e_ms=100.0), rec(e2e_ms=200.0),
        rec(http_status=404, e2e_ms=1.0, chat_outcome=None),
        rec(http_status=500, e2e_ms=5000.0, chat_outcome=None),
    )
    assert report["populations"]["http_2xx"]["requests"] == 2
    assert metric(report, "e2e_ms")["max"] == 200.0  # the 5xx is not a served answer
    assert metric(report, "e2e_ms", "all_valid")["max"] == 5000.0
    table = lr.render_table(report)
    assert "HTTP 2xx records (n=2)" in table and "not in these statistics: 4xx 1, 5xx 1" in table
    assert "all valid records (n=4)" in lr.render_table(report, population="all")


def test_statistics_are_also_split_by_chat_outcome() -> None:
    report = run(
        rec(e2e_ms=10.0, chat_outcome="GROUNDED_ANSWER"), rec(e2e_ms=30.0, chat_outcome="GROUNDED_ANSWER"),
        rec(e2e_ms=2.0, chat_outcome="REPLAYED"),
    )
    groups = report["populations"]["http_2xx"]["by_chat_outcome"]
    assert groups["GROUNDED_ANSWER"]["requests"] == 2
    assert groups["GROUNDED_ANSWER"]["metrics"]["e2e_ms"]["mean"] == 20.0
    assert groups["REPLAYED"]["metrics"]["e2e_ms"]["max"] == 2.0
    assert "by chat_outcome = REPLAYED" in lr.render_table(report, by_outcome=True)
    assert "by chat_outcome" not in lr.render_table(report)


def test_stage_times_that_add_up_to_more_than_e2e_fail_the_check() -> None:
    bad = run(rec(e2e_ms=10.0, retrieval_ms=6.0, generation_ms=6.0))  # counted twice somewhere
    assert check(bad, "stage_sum_within_e2e")["violations"] == 1
    assert bad["validation"]["passed"] is False
    ok = run(rec(e2e_ms=10.0, retrieval_ms=6.0, generation_ms=4.0),
             rec(e2e_ms=10.0, retrieval_ms=5.0, generation_ms=5.003))  # rounding slack
    assert check(ok, "stage_sum_within_e2e")["status"] == "pass"


def test_empty_input_is_not_a_reliable_result() -> None:
    report = lr.analyze([("empty", [])])
    assert report["records"]["valid"] == 0
    assert check(report, "valid_records_present")["status"] == "fail"
    assert report["validation"]["passed"] is False
    assert metric(report, "e2e_ms")["count"] == 0
    assert "RESULT: FAIL" in lr.render_table(report)


# ---------------------------------------------------------------- output


CANARIES = ["CANARY-REQUEST-ID-7f3a", "CANARY-QUESTION-91b2", "CANARY-KEY-sk-0d9e"]


def _leaky_stream() -> list:
    return [
        rec(CANARIES[0], e2e_ms=10.0),
        rec(CANARIES[0], e2e_ms=11.0),  # duplicate id
        rec("CANARY-REQUEST-ID-other", e2e_ms=-1.0),  # invalid
        rec("CANARY-REQUEST-ID-extra", question=CANARIES[1]),  # unexpected field, secret value
        f'{{"message": "chat latency", "request_id": "{CANARIES[0]}", "q": "{CANARIES[1]}", "k": "{CANARIES[2]}"',
        f"INFO plain text with {CANARIES[1]}",
    ]


@pytest.mark.parametrize("fmt", ["table", "json"])
def test_no_request_id_or_raw_line_reaches_the_output(fmt, tmp_path, capsys) -> None:
    path = tmp_path / "run.jsonl"
    path.write_text("\n".join(lines(*_leaky_stream())) + "\n", encoding="utf-8")
    status = lr.main([str(path), "--format", fmt, "--by-outcome"])
    out = capsys.readouterr().out
    assert status == 1
    for canary in [*CANARIES, "CANARY-REQUEST-ID"]:
        assert canary not in out
    assert "duplicate_request_ids" in out  # the finding is reported without the value


def test_json_output_carries_units_counts_and_validation() -> None:
    report = run(*[rec(e2e_ms=float(i), retrieval_ms=1.0) for i in range(1, 25)], expected=24)
    text = json.dumps(report, allow_nan=False)  # strictly valid JSON: no NaN anywhere
    parsed = json.loads(text)
    assert parsed["unit"] == "ms" and parsed["schema_version"] == 1
    assert parsed["min_samples_for_p95"] == 20
    assert parsed["populations"]["http_2xx"]["metrics"]["retrieval_ms"]["count"] == 24
    assert parsed["validation"]["passed"] is True and parsed["validation"]["log_loss_verified"] is True
    assert set(parsed["validation"]["checks"]) == {
        "valid_records_present", "invalid_records", "duplicate_request_ids",
        "stage_sum_within_e2e", "expected_count",
    }
    assert parsed["validation"]["limitations"]


# ------------------------------------------------------------------ CLI


def test_cli_exit_status_follows_the_checks(tmp_path, capsys) -> None:
    good = tmp_path / "good.jsonl"
    good.write_text("\n".join(lines(*[rec(e2e_ms=float(i)) for i in range(1, 31)])), encoding="utf-8")
    assert lr.main([str(good)]) == 0
    assert "RESULT: PASS" in capsys.readouterr().out
    assert lr.main([str(good), "--expected-count", "30"]) == 0
    capsys.readouterr()
    assert lr.main([str(good), "--expected-count", "29", "--format", "json"]) == 1
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["validation"]["checks"]["expected_count"]["difference"] == 1


def test_cli_json_format_is_pure_json(tmp_path, capsys) -> None:
    path = tmp_path / "run.jsonl"
    path.write_text("\n".join(lines(rec("a"), rec("b"))), encoding="utf-8")
    assert lr.main([str(path), "--format", "json", "--expected-count", "2"]) == 0
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["records"]["valid"] == 2


def test_cli_reads_several_files_and_locates_a_bad_line(tmp_path, capsys) -> None:
    first, second = tmp_path / "a.jsonl", tmp_path / "b.jsonl"
    first.write_text("\n".join(lines(rec("a"))), encoding="utf-8")
    second.write_text("\n".join(lines(rec("b"), rec("c", e2e_ms=-3))), encoding="utf-8")
    assert lr.main([str(first), str(second), "--format", "json"]) == 1
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["records"]["valid"] == 2
    assert parsed["records"]["invalid_examples"]["negative_latency"] == ["2:2"]  # second input, line 2


def test_cli_reads_stdin(monkeypatch, capsys) -> None:
    monkeypatch.setattr("sys.stdin", io.StringIO("\n".join(lines(rec("a"), rec("b"))) + "\n"))
    assert lr.main(["-", "--format", "json"]) == 0
    assert json.loads(capsys.readouterr().out)["records"]["valid"] == 2


def test_cli_survives_undecodable_bytes(tmp_path, capsys) -> None:
    path = tmp_path / "run.jsonl"
    path.write_bytes(
        (lines(rec("a"))[0] + "\n").encode() + b'{"message": "chat latency", "request_id": "\xff\xfe"\n'
    )
    assert lr.main([str(path), "--format", "json"]) == 1
    parsed = json.loads(capsys.readouterr().out)
    assert parsed["records"]["valid"] == 1 and parsed["records"]["invalid_reasons"] == {"malformed_json": 1}


def test_cli_unreadable_input_is_status_2_without_a_traceback(tmp_path, capsys) -> None:
    assert lr.main([str(tmp_path / "missing.jsonl")]) == 2
    captured = capsys.readouterr()
    assert "cannot read input" in captured.err and "Traceback" not in captured.err
    assert captured.out == ""


def test_cli_rejects_a_bad_expected_count(tmp_path) -> None:
    for bad in ("-1", "many", "1.5"):
        with pytest.raises(SystemExit) as exc:
            lr.main(["--expected-count", bad])
        assert exc.value.code == 2


# ------------------------------------------ agreement with the server's schema


def test_the_allow_lists_equal_the_servers() -> None:
    assert lr.STAGES == latency._STAGES
    assert lr.ALLOWED == set(latency._FIELDS) | lr.ENVELOPE
    assert lr.OUTCOMES == set(latency._RESULT_TYPE_TO_OUTCOME.values()) | {latency._REPLAYED}
    assert (lr.LOGGER, lr.MESSAGE) == (latency.LOGGER_NAME, latency.MESSAGE)


def test_the_real_log_stream_is_read_without_a_single_invalid_record(settings, conversations) -> None:
    handler = Capture()
    parent = logging.getLogger("dask")
    parent.addHandler(handler)
    try:
        on = dataclasses.replace(
            settings, log_level="INFO", latency_log_enabled=True, public_rate_limit_requests=10_000
        )
        client = build_client(on, conversations)
        sent = 0
        for _ in range(25):
            cid = new_conversation(client)
            turn = new_turn_id()
            assert post(client, cid, turn_id=turn).status_code == 200
            assert post(client, cid, turn_id=turn).status_code == 200  # replay
            sent += 2
        assert post(client, "conv_" + "0" * 32).status_code == 404
        sent += 1
        client.get("/health")  # not a chat request
    finally:
        parent.removeHandler(handler)
        logging.getLogger(latency.LOGGER_NAME).setLevel(logging.NOTSET)

    # The whole captured stream: request completed, pipeline stage logs, httpx and all.
    report = lr.analyze([("real", handler.lines)], expected_count=sent)
    assert report["records"]["invalid"] == 0 and report["lines"]["ignored_other_log"] > sent
    assert report["records"]["valid"] == sent == 51  # 25 fresh + 25 replays + one 404
    assert report["validation"]["passed"] is True and report["validation"]["log_loss_verified"] is True
    assert report["requests"]["http"] == {"2xx": 50, "4xx": 1, "5xx": 0, "other": 0}
    assert report["requests"]["chat_outcome"] == {"(none)": 1, "GROUNDED_ANSWER": 25, "REPLAYED": 25}
    # Fresh answers ran the stages; replays and the rejection ran none and have no sample.
    assert metric(report, "retrieval_ms")["count"] == 25
    assert metric(report, "generation_ms")["count"] == 25
    assert metric(report, "contextualize_ms")["count"] == 0
    assert metric(report, "e2e_ms")["count"] == 50  # the 2xx population
    assert all(
        math.isfinite(metric(report, m)[k]) for m in ("e2e_ms", "retrieval_ms") for k in ("mean", "p50", "p95", "max")
    )
