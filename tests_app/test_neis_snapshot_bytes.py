"""The meals and schedule snapshots, byte for byte: the timetable work must not change them.

Each scenario is run with the real `refresh` and a fixed clock, and the sha256 (first 16 hex digits) of
every file left in the cache is compared with the value measured on `origin/main` (e1cdc6c) *before* the
timetable data layer existed — snapshot files, status files, counts, examples and error codes alike.

If this test fails, the format or the behaviour of the meals or schedule snapshot changed. That is only
ever done on purpose, in its own change, and then these pins are re-measured and updated with it.
"""

from __future__ import annotations

import datetime as dt
import hashlib

import pytest

from dask.structured_lookup import (
    MEALS,
    SCHEDULE,
    JsonSnapshotStore,
    NeisClient,
    academic_year_window,
    refresh,
)
from tests_app.neis_support import (
    SEOUL,
    FakeTransport,
    config,
    meal_row,
    ok,
    result_only,
    schedule_row,
    timeout_error,
)

T0 = dt.datetime(2026, 10, 19, 6, 0, tzinfo=SEOUL)

# measured on origin/main e1cdc6c, before the timetable data layer
EXPECTED = {'meals/api-error': {'counts': [0, 0, 0, 0],
                     'error': 'NEIS_API',
                     'examples': [],
                     'files': {'meals.json': '46299a058868f2e3', 'meals.status.json': '4a6718b95573b974'},
                     'status': 'FAILED'},
 'meals/changed': {'counts': [2, 1, 1, 0],
                   'error': None,
                   'examples': ['+ 2026-10-21 중식', '- 2026-10-20 중식'],
                   'files': {'meals.json': '46299a058868f2e3', 'meals.status.json': 'e51f4b6e38eefbab'},
                   'status': 'UPDATED'},
 'meals/empty-allowed': {'counts': [0, 0, 2, 0],
                         'error': None,
                         'examples': ['- 2026-10-19 중식', '- 2026-10-21 중식'],
                         'files': {'meals.json': '38e4bc51987ddc30', 'meals.status.json': '28f1a1b7e4639ce8'},
                         'status': 'UPDATED'},
 'meals/empty-refused': {'counts': [0, 0, 0, 0],
                         'error': 'EMPTY_REPLACEMENT_REFUSED',
                         'examples': [],
                         'files': {'meals.json': '46299a058868f2e3', 'meals.status.json': '2faaa93540bce955'},
                         'status': 'FAILED'},
 'meals/first': {'counts': [2, 2, 0, 0],
                 'error': None,
                 'examples': ['+ 2026-10-19 중식', '+ 2026-10-20 중식'],
                 'files': {'meals.json': 'b1f6904c542af0c7', 'meals.status.json': '5badcaa76a08dde1'},
                 'status': 'UPDATED'},
 'meals/new-load-date-only': {'counts': [2, 0, 0, 0],
                              'error': None,
                              'examples': [],
                              'files': {'meals.json': '554aeb84b05791af', 'meals.status.json': 'f09e4c554d9900b7'},
                              'status': 'UNCHANGED'},
 'meals/outage': {'counts': [0, 0, 0, 0],
                  'error': 'NEIS_TRANSPORT',
                  'examples': [],
                  'files': {'meals.json': '46299a058868f2e3', 'meals.status.json': '089e9d28cfb74386'},
                  'status': 'FAILED'},
 'meals/recovered': {'counts': [1, 1, 0, 0],
                     'error': None,
                     'examples': ['+ 2026-10-19 중식'],
                     'files': {'meals.json': 'a7b70d562da8e8e2', 'meals.status.json': '09cfff7c51dac089'},
                     'status': 'UPDATED'},
 'meals/unchanged': {'counts': [2, 0, 0, 0],
                     'error': None,
                     'examples': [],
                     'files': {'meals.json': 'f402d7305da0a1f5', 'meals.status.json': '59213a6a858fbaf8'},
                     'status': 'UNCHANGED'},
 'schedule/api-error': {'counts': [0, 0, 0, 0],
                        'error': 'NEIS_API',
                        'examples': [],
                        'files': {'schedule.json': '1c83c07ab23b61bd', 'schedule.status.json': '4a6718b95573b974'},
                        'status': 'FAILED'},
 'schedule/changed': {'counts': [2, 1, 1, 0],
                      'error': None,
                      'examples': ['+ 2026-10-21 신입생 원서접수', '- 2026-10-20 신입생 원서접수'],
                      'files': {'schedule.json': '1c83c07ab23b61bd', 'schedule.status.json': 'e51f4b6e38eefbab'},
                      'status': 'UPDATED'},
 'schedule/empty-allowed': {'counts': [0, 0, 2, 0],
                            'error': None,
                            'examples': ['- 2026-10-19 신입생 원서접수', '- 2026-10-21 신입생 원서접수'],
                            'files': {'schedule.json': '13fd6ad0513a8146',
                                      'schedule.status.json': '28f1a1b7e4639ce8'},
                            'status': 'UPDATED'},
 'schedule/empty-refused': {'counts': [0, 0, 0, 0],
                            'error': 'EMPTY_REPLACEMENT_REFUSED',
                            'examples': [],
                            'files': {'schedule.json': '1c83c07ab23b61bd',
                                      'schedule.status.json': '2faaa93540bce955'},
                            'status': 'FAILED'},
 'schedule/first': {'counts': [2, 2, 0, 0],
                    'error': None,
                    'examples': ['+ 2026-10-19 신입생 원서접수', '+ 2026-10-20 신입생 원서접수'],
                    'files': {'schedule.json': '19a2e14446b8d5d2', 'schedule.status.json': '5badcaa76a08dde1'},
                    'status': 'UPDATED'},
 'schedule/new-load-date-only': {'counts': [2, 0, 0, 0],
                                 'error': None,
                                 'examples': [],
                                 'files': {'schedule.json': '7967187bafe36ea7',
                                           'schedule.status.json': 'f09e4c554d9900b7'},
                                 'status': 'UNCHANGED'},
 'schedule/outage': {'counts': [0, 0, 0, 0],
                     'error': 'NEIS_TRANSPORT',
                     'examples': [],
                     'files': {'schedule.json': '1c83c07ab23b61bd', 'schedule.status.json': '089e9d28cfb74386'},
                     'status': 'FAILED'},
 'schedule/recovered': {'counts': [1, 1, 0, 0],
                        'error': None,
                        'examples': ['+ 2026-10-19 신입생 원서접수'],
                        'files': {'schedule.json': '2ddd32f828d8b5f3', 'schedule.status.json': '09cfff7c51dac089'},
                        'status': 'UPDATED'},
 'schedule/unchanged': {'counts': [2, 0, 0, 0],
                        'error': None,
                        'examples': [],
                        'files': {'schedule.json': '2f2fc3b893dbbe11', 'schedule.status.json': '59213a6a858fbaf8'},
                        'status': 'UNCHANGED'}}


def _steps(endpoint, make):
    return [
        ("first", ok(endpoint, [make("20261019"), make("20261020")]), T0, {}),
        ("unchanged", ok(endpoint, [make("20261019"), make("20261020")]), T0 + dt.timedelta(hours=12), {}),
        ("new-load-date-only", ok(endpoint, [make("20261019", load="20261101"), make("20261020", load="20261101")]),
         T0 + dt.timedelta(days=1), {}),
        ("changed", ok(endpoint, [make("20261019"), make("20261021")]), T0 + dt.timedelta(days=2), {}),
        ("outage", timeout_error(), T0 + dt.timedelta(days=3), {}),
        ("empty-refused", result_only("INFO-200"), T0 + dt.timedelta(days=4), {}),
        ("api-error", result_only("ERROR-500", "server error"), T0 + dt.timedelta(days=5), {}),
        ("empty-allowed", result_only("INFO-200"), T0 + dt.timedelta(days=6), {"allow_empty": True}),
        ("recovered", ok(endpoint, [make("20261019")]), T0 + dt.timedelta(days=7), {}),
    ]


def _observed(tmp_path, spec, endpoint, make):
    seen = {}
    for name, answer, now, kwargs in _steps(endpoint, make):
        client = NeisClient(config(), transport=FakeTransport(answer), sleep=lambda _s: None)
        outcome = refresh(client, JsonSnapshotStore(tmp_path, spec), spec, window=academic_year_window(now.date()), now=now, **kwargs)
        seen[f"{spec.name}/{name}"] = {
            "status": outcome.status.value,
            "files": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()[:16] for p in sorted(tmp_path.iterdir())},
            "counts": [outcome.record_count, outcome.added, outcome.removed, outcome.modified],
            "examples": list(outcome.changed_examples),
            "error": outcome.error_code,
        }
    return seen


@pytest.mark.parametrize(
    "spec, endpoint, make",
    [
        (MEALS, "mealServiceDietInfo", lambda d, **k: meal_row(d, **k)),
        (SCHEDULE, "SchoolSchedule", lambda d, **k: schedule_row(d, "신입생 원서접수", **k)),
    ],
    ids=["meals", "schedule"],
)
def test_the_older_datasets_leave_exactly_the_bytes_they_always_did(tmp_path, spec, endpoint, make) -> None:
    observed = _observed(tmp_path, spec, endpoint, make)
    assert observed == {k: v for k, v in EXPECTED.items() if k.startswith(spec.name + "/")}
