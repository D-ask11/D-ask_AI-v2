"""The operator procedure for R1 is written down, in order — M8-7-3 (ADR-017 §10.5).

The tool refuses to act on a live service, but it cannot make an operator stop it first or
tell them what the restart does. The runbook is `deploy/README.md`; this pins what an
operator must be able to read there: the eight steps, in the order the safety argument
needs, and the one fact that surprises people — a restart recovers every other stranded
turn on its own. Needs no database.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "deploy" / "README.md").read_text(encoding="utf-8")
HEADING = "### Releasing one stranded Conversation turn (ADR-017 R1)"


def runbook() -> str:
    start = README.index(HEADING)
    following = re.search(r"^#{1,3} ", README[start + len(HEADING):], re.MULTILINE)
    return README[start: start + len(HEADING) + (following.start() if following else len(README))]


def test_the_runbook_has_the_eight_steps_in_the_order_the_safety_argument_needs() -> None:
    text = runbook()
    markers = [
        ("stop", r"1\. \*\*Stop the service"),
        ("stopped and unlocked", r"2\. \*\*Confirm the process and the instance lock are gone"),
        ("dry run", r"3\. \*\*Dry run\*\*"),
        ("target and fingerprint", r"4\. \*\*Check the target and read the fingerprint"),
        ("explicit execute", r"5\. \*\*Execute, explicitly"),
        ("verify the database", r"6\. \*\*Verify the database state"),
        ("start", r"7\. \*\*Start the service"),
        ("verify the API", r"8\. \*\*Verify the API"),
    ]
    positions = []
    for label, pattern in markers:
        found = re.search(pattern, text)
        assert found, f"the runbook has no step: {label}"
        positions.append(found.start())
    assert positions == sorted(positions), "the steps are not in the required order"


def test_the_runbook_says_what_each_step_runs_and_expects() -> None:
    text = runbook()
    for required in (
        "systemctl stop dask",
        "systemctl is-active dask",
        "instance_lock_held_by_pid",
        "--execute --expect-claim-fingerprint",
        "claim_fingerprint",
        "NOTHING_TO_RECOVER",
        "systemctl start dask",
        "scripts/deploy/smoke.py",
        "409 TURN_IN_PROGRESS",
        "no force option",
    ):
        assert required in text, f"the runbook does not mention {required!r}"


def test_the_runbook_states_that_a_restart_recovers_every_remaining_processing_turn() -> None:
    text = runbook()
    step7 = text[text.index("7. **Start the service"): text.index("8. **Verify the API")]
    assert "Start-up recovery" in step7 and "every remaining `PROCESSING` turn" in step7
    assert "automatically" in step7


def test_the_runbook_lists_every_exit_status_of_the_tool() -> None:
    from dask.admin import recover_turn

    text = runbook()
    codes = {recover_turn.EXIT_DONE, recover_turn.EXIT_ERROR, 2, recover_turn.EXIT_NOTHING, recover_turn.EXIT_REFUSED}
    for code in codes:
        assert re.search(rf"^\| `{code}` \|", text, re.MULTILINE), f"exit status {code} is not documented"


def test_the_runbook_does_not_offer_a_way_around_the_stopped_service() -> None:
    text = runbook().lower()
    assert "no force option" in text
    assert "--force" not in text
