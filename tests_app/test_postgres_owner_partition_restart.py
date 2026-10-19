"""Owner partition after a real server restart, over real HTTP — M8 final (access).

What is verified, and what is not. Phase 1 has **no authentication**. `X-Owner-Id` is a
caller-provided logical partition key (`api-specification.md` §3.1, FR-C02, NFR-S02): a
request whose key differs from the conversation's owner is refused with 403
`CONVERSATION_FORBIDDEN`, and the list shows only the caller's partition. That is the
whole contract, and this file pins it on the PostgreSQL store *across a restart*, with
real uvicorn processes (the harness of `test_postgres_restart_persistence`):

    A  after a normal stop and a new process on the same database, the owner still reads
       the conversation, a *different* owner is refused on every conversation route
       (detail, messages, chat, replay of the owner's `turn_id`, delete), is shown only
       their own list, and nothing was written or deleted by the refused attempts;
    B  the refusal never carries the owner's question or answer;
    C  the limit, stated as a test so nobody reads A as security: a caller who sends the
       owner's key is the owner. There is no identity behind the header.

It does not add or imply authentication, and the 403-vs-404 disclosure (§3.1) is an
accepted Phase 1 risk, not something this file hides.

Needs `DASK_TEST_DATABASE_URL` (disposable `*_test` database); nothing here touches the
operating or Docker PostgreSQL services.
"""

from __future__ import annotations

import json
import signal

from tests_app.pg_support import requires_postgres
from tests_app.test_m2_e2e import (  # noqa: F401
    CURFEW,
    OTHER_OWNER,
    OWNER,
    headers,
    pdftotext,
)
from tests_app.test_postgres_api_integration import (  # noqa: F401 - shared module fixtures
    admin,
    pg,
)
from tests_app.test_postgres_restart_persistence import (  # noqa: F401
    CONVERSATIONS,
    QUESTION,
    Instance,
    instances,
)
from tests_app.turns import new_turn_id

NOT_THERE = "conv_does_not_exist"


def answered_conversation(instance: Instance, owner: str) -> tuple[str, str, dict]:
    created = instance.http.post(CONVERSATIONS, headers=headers(owner))
    assert created.status_code == 201, created.text
    cid = created.json()["conversation_id"]
    turn = new_turn_id()
    answered = instance.http.post(
        "/api/v1/chat",
        headers=headers(owner),
        json={"conversation_id": cid, "turn_id": turn, "query": QUESTION},
    )
    assert answered.status_code == 200, answered.text
    return cid, turn, answered.json()


def error_code(response) -> str:
    return response.json()["error"]["code"]


def stored_rows(engine) -> dict[str, int]:
    from sqlalchemy import text

    with engine.connect() as connection:
        return {
            table: connection.execute(text(f"SELECT count(*) FROM {table}")).scalar_one()
            for table in ("conversations", "messages", "turns", "citation_snapshots")
        }


@requires_postgres
def test_the_owner_partition_holds_after_a_real_restart(pdftotext, pg, instances) -> None:
    first = instances("postgres", pg)
    first.register_document()
    a_cid, a_turn, a_answer = answered_conversation(first, OWNER)
    b_cid, _, _ = answered_conversation(first, OTHER_OWNER)
    before = first.read(a_cid)
    assert first.stop(signal.SIGTERM) in (0, -signal.SIGTERM)

    second = instances("postgres", pg)
    calls_before_attempts = second.ai_calls
    rows_before_attempts = stored_rows(pg)

    # The owner: everything is back, byte for byte as the API showed it before the stop.
    assert second.read(a_cid) == before
    assert second.http.get(CONVERSATIONS, headers=headers(OWNER)).json()["conversations"][0][
        "conversation_id"
    ] == a_cid

    # The other owner is refused on every route that takes the conversation's id.
    other = headers(OTHER_OWNER)
    refused = {
        "detail": second.http.get(f"{CONVERSATIONS}/{a_cid}", headers=other),
        "messages": second.http.get(f"{CONVERSATIONS}/{a_cid}/messages", headers=other),
        "chat, new turn": second.http.post(
            "/api/v1/chat",
            headers=other,
            json={"conversation_id": a_cid, "turn_id": new_turn_id(), "query": QUESTION},
        ),
        "chat, the owner's turn replayed": second.http.post(
            "/api/v1/chat",
            headers=other,
            json={"conversation_id": a_cid, "turn_id": a_turn, "query": QUESTION},
        ),
        "delete": second.http.delete(f"{CONVERSATIONS}/{a_cid}", headers=other),
    }
    for route, response in refused.items():
        assert response.status_code == 403, route
        assert error_code(response) == "CONVERSATION_FORBIDDEN", route

    # B: a refusal carries neither the question nor any text of the answer.
    answer_text = a_answer["answer"]
    assert answer_text
    for route, response in refused.items():
        assert QUESTION not in response.text, route
        assert answer_text not in response.text, route
        assert a_cid not in json.dumps(response.json().get("error", {}).get("message", "")), route

    # Each list shows only its own partition.
    own = {
        owner: {c["conversation_id"] for c in second.http.get(CONVERSATIONS, headers=headers(owner)).json()["conversations"]}
        for owner in (OWNER, OTHER_OWNER)
    }
    assert own == {OWNER: {a_cid}, OTHER_OWNER: {b_cid}}

    # The refused attempts changed nothing: no row, no AI call, and the owner's data reads the same.
    assert stored_rows(pg) == rows_before_attempts
    assert second.ai_calls == calls_before_attempts
    assert second.read(a_cid) == before

    # Not-found and malformed identity are different answers from "forbidden".
    assert second.http.get(f"{CONVERSATIONS}/{NOT_THERE}", headers=other).status_code == 404
    assert second.http.get(f"{CONVERSATIONS}/{a_cid}").status_code == 400  # no X-Owner-Id
    assert second.http.get(f"{CONVERSATIONS}/{a_cid}", headers={"X-Owner-Id": ""}).status_code == 400

    # The owner can still use and remove their own; the other partition is untouched by it.
    assert second.http.delete(f"{CONVERSATIONS}/{a_cid}", headers=headers(OWNER)).status_code == 204
    assert second.http.get(f"{CONVERSATIONS}/{a_cid}", headers=headers(OWNER)).status_code == 404
    assert second.http.get(f"{CONVERSATIONS}/{b_cid}", headers=other).status_code == 200


@requires_postgres
def test_the_partition_is_a_header_value_and_not_an_identity(pdftotext, pg, instances) -> None:
    """The documented Phase 1 limit (api-specification §3.1), pinned so it cannot be mistaken for security.

    Anyone who sends the owner's key reads, continues and deletes that owner's conversation:
    nothing authenticates the caller. Replacing this with a verified identity is a separate
    milestone (api-specification §10 A1); when it lands, this test is the one to rewrite.
    """
    first = instances("postgres", pg)
    first.register_document()
    cid, _, _ = answered_conversation(first, OWNER)
    first.stop(signal.SIGTERM)

    second = instances("postgres", pg)
    # A fresh HTTP client that has nothing but the key — no cookie, no credential of any kind.
    import httpx

    with httpx.Client(base_url=f"http://127.0.0.1:{second.port}", timeout=30) as stranger:
        read = stranger.get(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER))
        assert read.status_code == 200
        assert stranger.delete(f"{CONVERSATIONS}/{cid}", headers=headers(OWNER)).status_code == 204
