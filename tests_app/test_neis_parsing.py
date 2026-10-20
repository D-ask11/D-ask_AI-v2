"""NEIS rows → records: dish/allergen parsing, meal types, and fail-closed validation."""

from __future__ import annotations

import datetime as dt

import pytest

from dask.structured_lookup import MealRecord, MealType, NeisSchemaError, ScheduleRecord
from dask.structured_lookup.models import Dish, parse_dish_line
from dask.structured_lookup.neis_parsing import parse_meal_rows, parse_schedule_rows
from tests_app.neis_support import config, meal_row, schedule_row


@pytest.mark.parametrize(
    "line,expected",
    [
        ("김치 (9)", Dish("김치", (9,))),
        ("갈릭버터볶음밥 (1.2.5.6.10.13.15.16.18)", Dish("갈릭버터볶음밥", (1, 2, 5, 6, 10, 13, 15, 16, 18))),
        ("땡초주먹밥(셀프) (1.5.6.13.16)", Dish("땡초주먹밥(셀프)", (1, 5, 6, 13, 16))),
        ("땡초주먹밥(셀프)", Dish("땡초주먹밥(셀프)")),  # a parenthesis that is not an allergen group
        ("미니사과 ", Dish("미니사과")),
        ("아몬드후레이크/첵스초코 (2.5.6)", Dish("아몬드후레이크/첵스초코", (2, 5, 6))),
    ],
)
def test_a_dish_line_splits_the_name_from_the_allergen_codes(line: str, expected: Dish) -> None:
    assert parse_dish_line(line) == expected


def test_a_blank_dish_line_is_dropped() -> None:
    assert parse_dish_line("  ") is None


def test_a_meal_row_keeps_the_source_fields() -> None:
    (record,) = parse_meal_rows([meal_row("20261019", "1", load="20261016")], config())
    assert record.date == dt.date(2026, 10, 19) and record.meal_type is MealType.BREAKFAST
    assert [d.name for d in record.dishes] == ["흑미밥", "돼지고기짜글이", "김치"]
    assert record.dishes[1].allergens == (5, 6, 10, 13)
    assert record.calories == "900.0 Kcal"
    assert record.nutrition["탄수화물(g)"] == "137.1"
    assert record.origins["쌀"] == "국내산" and record.origins["비고"] == ""
    assert record.neis_loaded_on == dt.date(2026, 10, 16)
    assert "<br/>" in record.dish_text_raw  # the raw text is preserved untouched


def test_meal_types_are_distinguished_and_ordered() -> None:
    rows = [meal_row("20261019", "3"), meal_row("20261019", "1"), meal_row("20261019", "2")]
    types = [r.meal_type for r in parse_meal_rows(rows, config())]
    assert types == [MealType.BREAKFAST, MealType.LUNCH, MealType.DINNER]


def test_a_meal_row_round_trips_through_its_dict() -> None:
    (record,) = parse_meal_rows([meal_row("20261019")], config())
    assert MealRecord.from_dict(record.to_dict()) == record


def test_a_schedule_row_keeps_grade_flags_and_day_type() -> None:
    (record,) = parse_schedule_rows(
        [schedule_row("20261103", "입학식", grades="YNN", day_type="휴업일")], config()
    )
    assert record.academic_year == 2026 and record.day_type == "휴업일"
    assert record.grade_flags[1] == "Y" and record.grade_flags[2] == "N" and record.grade_flags[4] == "*"
    assert ScheduleRecord.from_dict(record.to_dict()) == record


@pytest.mark.parametrize("bad", ["2026101", "2026-10-19", "20261340", "abcdefgh", ""])
def test_a_malformed_date_is_refused(bad: str) -> None:
    with pytest.raises(NeisSchemaError):
        parse_meal_rows([meal_row(bad)], config())
    with pytest.raises(NeisSchemaError):
        parse_schedule_rows([schedule_row(bad, "x")], config())


def test_an_unknown_meal_code_is_refused_rather_than_dropped() -> None:
    with pytest.raises(NeisSchemaError, match="meal code"):
        parse_meal_rows([meal_row("20261019", "4")], config())


def test_a_row_without_dishes_is_refused() -> None:
    with pytest.raises(NeisSchemaError, match="no dishes"):
        parse_meal_rows([meal_row("20261019", dishes=" <br/> ")], config())


def test_a_row_of_another_school_is_refused() -> None:
    with pytest.raises(NeisSchemaError, match="different school"):
        parse_meal_rows([meal_row("20261019", school="9999999")], config())
    with pytest.raises(NeisSchemaError, match="different school"):
        parse_schedule_rows([schedule_row("20261019", "x", school="9999999")], config())


def test_a_missing_required_field_is_refused() -> None:
    row = meal_row("20261019")
    del row["DDISH_NM"]
    with pytest.raises(NeisSchemaError):
        parse_meal_rows([row], config())
    bad = schedule_row("20261019", "x")
    bad["AY"] = "twenty"
    with pytest.raises(NeisSchemaError):
        parse_schedule_rows([bad], config())


def test_identical_rows_collapse_and_conflicting_rows_are_refused() -> None:
    a = meal_row("20261019")
    assert len(parse_meal_rows([a, dict(a)], config())) == 1
    with pytest.raises(NeisSchemaError, match="conflicting"):
        parse_meal_rows([a, meal_row("20261019", dishes="다른밥 (1)")], config())


def test_two_events_on_one_date_are_both_kept() -> None:
    rows = [schedule_row("20261024", "전국연합학력평가"), schedule_row("20261024", "취업역량강화캠프")]
    assert len(parse_schedule_rows(rows, config())) == 2
