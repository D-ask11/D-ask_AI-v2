"""scripts/neis_refresh.py: exit codes, key handling, and its three subcommands."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

from dask.structured_lookup import NeisClient
from tests_app.neis_support import KEY, FakeTransport, meal_row, ok, schedule_row, timeout_error

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "neis_refresh.py"


@pytest.fixture
def cli(monkeypatch):
    spec = importlib.util.spec_from_file_location("neis_refresh_cli", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    def install(*answers):
        transport = FakeTransport(*answers)
        monkeypatch.setattr(
            module, "NeisClient", lambda cfg: NeisClient(cfg, transport=transport, sleep=lambda _s: None)
        )
        return transport

    module.install = install
    return module


def test_refresh_without_a_key_exits_2_and_makes_no_request(cli, tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.delenv("NEIS_API_KEY", raising=False)
    transport = cli.install()
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 2
    assert transport.urls == [] and "NEIS_API_KEY" in capsys.readouterr().err


def test_refresh_all_writes_both_datasets_and_never_prints_the_key(cli, tmp_path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(
        ok("mealServiceDietInfo", [meal_row("20261019")]),
        ok("SchoolSchedule", [schedule_row("20261019", "신입생 원서접수")]),
    )
    assert cli.main(["refresh", "--cache-dir", str(tmp_path)]) == 0
    out = capsys.readouterr()
    assert KEY not in out.out + out.err
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "meals.json", "meals.status.json", "schedule.json", "schedule.status.json",
    ]
    assert [json.loads(line)["status"] for line in out.out.splitlines()] == ["UPDATED", "UPDATED"]


def test_a_failed_refresh_exits_1_and_keeps_the_cache(cli, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(ok("mealServiceDietInfo", [meal_row("20261019")]))
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "meals"]) == 0
    before = (tmp_path / "meals.json").read_bytes()
    cli.install(timeout_error())
    assert cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "meals"]) == 1
    assert (tmp_path / "meals.json").read_bytes() == before


def test_reconcile_needs_a_snapshot_and_then_reports(cli, tmp_path, monkeypatch, capsys) -> None:
    assert cli.main(["reconcile", "--cache-dir", str(tmp_path)]) == 2
    monkeypatch.setenv("NEIS_API_KEY", KEY)
    cli.install(ok("SchoolSchedule", [schedule_row("20261019", "신입생 원서접수")]))
    cli.main(["refresh", "--cache-dir", str(tmp_path), "--dataset", "schedule"])
    capsys.readouterr()
    assert cli.main(["reconcile", "--cache-dir", str(tmp_path), "--format", "json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["counts"]["MATCH"] == 1 and report["counts"]["PDF_ONLY"] > 0


def test_meals_prints_a_status_even_without_a_cache(cli, tmp_path, capsys) -> None:
    assert cli.main(["meals", "--cache-dir", str(tmp_path), "--date", "2026-10-19"]) == 0
    assert "CACHE_UNAVAILABLE" in capsys.readouterr().out
    assert cli.main(["meals", "--cache-dir", str(tmp_path), "--date", "19-10-2026"]) == 2
