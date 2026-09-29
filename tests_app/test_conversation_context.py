"""UC-002 follow-up context — F-003, System-Architecture §9 / §33 / §34 / §42.2.

    Conversation → Context Selection → AIInput → contextualization
      → QueryContext → retrieval → generation → Message Persistence

The subject is the whole path, on the production wiring with two deterministic
stand-ins (the hash embedding and scripted LLM of `test_api_v1.py`). The
embedding is wrapped so the test can see which query text retrieval actually
embedded — that is what "the contextualization contract is really applied"
means, as opposed to a `QueryContext` field merely being set.
"""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from tests_app.turns import new_turn_id, turns_for
from dask.ai.input import ConversationContext, Turn, TurnRole
from dask.ai.query import ContextUsageReason
from dask.application.context_selection import select_conversation_context
from dask.composition_root import Settings
from dask.composition_root.wiring import build_chat_use_case, build_stack
from dask.conversation.errors import ConversationAccessDenied, ConversationNotFound
from dask.conversation.models import (
    AssistantResult,
    Conversation,
    Message,
    MessageRole,
    ResultType,
)
from dask.errors import FailedComponent, SystemFailure
from dask.infrastructure.search.in_memory_exact import InMemoryExactSearchIndex

from tests_app.test_api_v1 import (
    CONTEXTUALIZATION_PROMPT_PREFIX,
    OTHER_OWNER,
    OWNER,
    PDF_ENTRY,
    HashEmbedding,
    ScriptedLLM,
)


# The smallest valid stored result. These tests are about ordering, linking and
# ownership, not about what an answer returned.
RESULT = AssistantResult(ResultType.INSUFFICIENT_EVIDENCE)

FIRST = "생활관 귀사 시간이 언제야?"
FOLLOW_UP = "주말에는?"
REWRITTEN = "생활관 주말 귀사 시간"
ANSWER = "귀사 시간은 오후 10시입니다."


# ------------------------------------------------------------------ doubles


class RecordingEmbedding(HashEmbedding):
    """Records every query text retrieval embedded."""

    def __init__(self) -> None:
        self.queries: list[str] = []

    def embed_query(self, text: str):
        self.queries.append(text)
        return super().embed_query(text)


class FailOnceLLM(ScriptedLLM):
    """Fails the first call the way §31 says a provider failure surfaces."""

    def __init__(self, **kwargs) -> None:
        super().__init__(**kwargs)
        self.failed = False

    def generate(self, prompt: str) -> str:
        if not self.failed:
            self.failed = True
            raise SystemFailure(FailedComponent.LLM, "provider timeout after 30s")
        return super().generate(prompt)


def build_chat(settings: Settings, conversations, *, llm=None):
    embedding = RecordingEmbedding()
    index = InMemoryExactSearchIndex()
    provider = llm if llm is not None else ScriptedLLM()
    stack = build_stack(settings, embedding=embedding, search_index=index, llm=provider)
    chunk, metadata = PDF_ENTRY
    index.index([chunk], HashEmbedding().embed_documents([chunk.content]), [metadata])
    index.mark_ready()
    chat = build_chat_use_case(conversations, stack.pipeline, settings=settings)
    return chat, provider, embedding


def _prompt_input(prompt: str) -> dict:
    """The JSON data line of a contextualization prompt."""
    return json.loads(prompt.rsplit("\n", 1)[1])


def _generation_question(prompt: str) -> dict:
    """The [질문] JSON line of a grounded generation prompt."""
    return json.loads(prompt.split("\n\n[질문]\n", 1)[1].split("\n", 1)[0])


def _history_section(prompt: str) -> str:
    """The history of a contextualization prompt, as text for `in` checks."""
    return "\n".join(turn["content"] for turn in _prompt_input(prompt)["history"])


# ------------------------------------------------------ A. first question


def test_a_first_question_has_no_context_and_no_contextualization_call(
    settings, conversations
) -> None:
    chat, llm, embedding = build_chat(settings, conversations)
    conversation = conversations.create(OWNER)

    result = chat.ask(conversation_id=conversation.conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)

    usage = result.execution.query_context.context_usage
    assert usage.reason is ContextUsageReason.NO_CONTEXT
    assert result.execution.query_context.contextualized_query is None
    assert llm.contextualization_prompts == []
    assert embedding.queries == [FIRST]
    assert result.execution.response.content == ANSWER


# ------------------------------------------------------- B. real follow-up


def test_a_follow_up_sees_the_previous_exchange_and_retrieves_the_rewrite(
    settings, conversations
) -> None:
    chat, llm, embedding = build_chat(settings, conversations)
    conversation_id = conversations.create(OWNER).conversation_id
    chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)

    llm.contextualized = REWRITTEN
    result = chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FOLLOW_UP)

    # The previous completed turn reached the AI input …
    [prompt] = llm.contextualization_prompts
    history = _history_section(prompt)
    assert FIRST in history
    assert ANSWER in history
    # … and the current question did not enter its own history.
    assert FOLLOW_UP not in history
    assert _prompt_input(prompt)["current_question"] == FOLLOW_UP
    assert prompt.count(FOLLOW_UP) == 1

    # §34 Case B, applied — retrieval embedded the rewrite, not "주말에는?".
    query_context = result.execution.query_context
    assert query_context.context_usage.reason is ContextUsageReason.CONTEXT_USED
    assert query_context.original_query == FOLLOW_UP
    assert query_context.effective_retrieval_query == REWRITTEN
    assert embedding.queries[-1] == REWRITTEN

    # Generation keeps the user's words first and reads them through the rewrite.
    assert _generation_question(llm.generation_prompts[-1]) == {
        "original_query": FOLLOW_UP,
        "contextualized_query": REWRITTEN,
    }


# --------------------------------------------------- C. independent question


def test_an_independent_question_keeps_context_structural_only(
    settings, conversations
) -> None:
    chat, llm, embedding = build_chat(settings, conversations)
    conversation_id = conversations.create(OWNER).conversation_id
    chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)

    llm.contextualized = None
    result = chat.ask(
        conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query="오늘 급식 메뉴 뭐야?"
    )

    usage = result.execution.query_context.context_usage
    assert usage.reason is ContextUsageReason.IRRELEVANT_CONTEXT
    assert usage.structural_context_present is True
    assert usage.semantic_context_used is False
    assert embedding.queries[-1] == "오늘 급식 메뉴 뭐야?"
    assert _generation_question(llm.generation_prompts[-1])["contextualized_query"] is None


# ------------------------------------------------------------ D. ordering


def _message(message_id: str, role: MessageRole, minute: int, reply_to=None) -> Message:
    return Message(
        message_id=message_id,
        role=role,
        content=message_id,
        created_at=datetime(2026, 9, 24, 9, tzinfo=UTC) + timedelta(minutes=minute),
        reply_to=reply_to,
        result=RESULT if role is MessageRole.ASSISTANT else None,
    )


def _conversation(*messages: Message) -> Conversation:
    """A stored conversation: store order is the argument order (§6)."""
    stored = tuple(
        replace(message, sequence=position)
        for position, message in enumerate(messages, start=1)
    )
    return Conversation(
        conversation_id="conv_1",
        owner_id=OWNER,
        created_at=datetime(2026, 9, 24, tzinfo=UTC),
        messages=stored,
        turns=turns_for(stored),
    )


TWO_EXCHANGES = _conversation(
    _message("u1", MessageRole.USER, 1),
    _message("a1", MessageRole.ASSISTANT, 2, reply_to="u1"),
    _message("u2", MessageRole.USER, 3),
    _message("a2", MessageRole.ASSISTANT, 4, reply_to="u2"),
)


def _now_asking(conversation: Conversation) -> Message:
    """The current question, stored right after everything in `conversation`."""
    return replace(
        _message("u-now", MessageRole.USER, 99), sequence=len(conversation.messages) + 1
    )


def _roles_and_contents(context: ConversationContext):
    return [(turn.role, turn.content) for turn in context.recent_turns]


def test_selected_turns_keep_canonical_order(settings) -> None:
    context = select_conversation_context(
        TWO_EXCHANGES, max_exchanges=2, asked_before=_now_asking(TWO_EXCHANGES)
    )
    assert _roles_and_contents(context) == [
        (TurnRole.USER, "u1"),
        (TurnRole.ASSISTANT, "a1"),
        (TurnRole.USER, "u2"),
        (TurnRole.ASSISTANT, "a2"),
    ]
    assert context.summary is None


def test_the_default_n_selects_the_most_recent_exchange_only() -> None:
    context = select_conversation_context(
        TWO_EXCHANGES,
        max_exchanges=Settings().conversation_context_max_exchanges,
        asked_before=_now_asking(TWO_EXCHANGES),
    )
    assert _roles_and_contents(context) == [
        (TurnRole.USER, "u2"),
        (TurnRole.ASSISTANT, "a2"),
    ]


def test_answers_stored_out_of_order_still_pair_with_their_questions() -> None:
    # A domain check on a *given* store order U1, U2, A2, A1 — the order two
    # turns in flight can produce. Adjacency would pair U2 with A2 by luck and
    # U1 with nothing; the reply link pairs both right and orders them the way
    # the questions were asked. Producing that order through real concurrent
    # appends is `test_conversation_concurrency.py`'s subject.
    interleaved = _conversation(
        _message("u1", MessageRole.USER, 1),
        _message("u2", MessageRole.USER, 2),
        _message("a2", MessageRole.ASSISTANT, 3, reply_to="u2"),
        _message("a1", MessageRole.ASSISTANT, 4, reply_to="u1"),
    )
    context = select_conversation_context(
        interleaved, max_exchanges=2, asked_before=_now_asking(interleaved)
    )
    assert _roles_and_contents(context) == [
        (TurnRole.USER, "u1"),
        (TurnRole.ASSISTANT, "a1"),
        (TurnRole.USER, "u2"),
        (TurnRole.ASSISTANT, "a2"),
    ]


def test_exchanges_asked_after_the_current_question_are_not_its_context() -> None:
    # u2 was stored after the current question (sequence 2 < 3 is the current
    # one's position here), and its answer landed before the context was
    # read. It is a later question, not prior conversation.
    stored = _conversation(
        _message("u1", MessageRole.USER, 1),
        _message("u-now", MessageRole.USER, 2),
        _message("u2", MessageRole.USER, 3),
        _message("a2", MessageRole.ASSISTANT, 4, reply_to="u2"),
        _message("a1", MessageRole.ASSISTANT, 5, reply_to="u1"),
    )
    current = stored.messages[1]
    context = select_conversation_context(stored, max_exchanges=5, asked_before=current)
    assert _roles_and_contents(context) == [
        (TurnRole.USER, "u1"),
        (TurnRole.ASSISTANT, "a1"),
    ]


def test_an_unstored_current_question_is_refused() -> None:
    with pytest.raises(ValueError):
        select_conversation_context(
            TWO_EXCHANGES,
            max_exchanges=1,
            asked_before=_message("u-now", MessageRole.USER, 99),
        )


def test_ordering_holds_end_to_end(settings, conversations) -> None:
    wide = Settings(
        app_name="d-ask-test",
        environment="test",
        log_level="WARNING",
        conversation_context_max_exchanges=2,
    )
    chat, llm, _ = build_chat(wide, conversations)
    conversation_id = conversations.create(OWNER).conversation_id
    for query in ("질문 하나", "질문 둘"):
        chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=query)
    chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query="질문 셋")

    history = _history_section(llm.contextualization_prompts[-1])
    positions = [history.index(text) for text in ("질문 하나", "질문 둘")]
    assert positions == sorted(positions)
    assert history.count(ANSWER) == 2
    assert "질문 셋" not in history


def test_zero_exchanges_is_refused() -> None:
    with pytest.raises(ValueError):
        select_conversation_context(
            TWO_EXCHANGES, max_exchanges=0, asked_before=_now_asking(TWO_EXCHANGES)
        )
    with pytest.raises(ValueError):
        Settings(conversation_context_max_exchanges=0)


# -------------------------------------------------------- E. owner isolation


def test_another_owner_cannot_use_a_conversation_as_context(
    settings, conversations
) -> None:
    chat, llm, _ = build_chat(settings, conversations)
    conversation_id = conversations.create(OWNER).conversation_id
    chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)
    calls = llm.calls

    with pytest.raises(ConversationAccessDenied):
        chat.ask(conversation_id=conversation_id, owner_id=OTHER_OWNER, turn_id=new_turn_id(), query=FOLLOW_UP)

    # Refused before anything ran or was stored.
    assert llm.calls == calls
    assert len(conversations.get_owned(conversation_id, OWNER).messages) == 2


def test_context_never_crosses_conversations(settings, conversations) -> None:
    # F-003 AC: two conversations of the *same* owner still do not mix.
    chat, llm, _ = build_chat(settings, conversations)
    first = conversations.create(OWNER).conversation_id
    second = conversations.create(OWNER).conversation_id
    chat.ask(conversation_id=first, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)

    chat.ask(conversation_id=second, owner_id=OWNER, turn_id=new_turn_id(), query=FOLLOW_UP)

    # The second conversation has no history, so no contextualization happened.
    assert llm.contextualization_prompts == []


# ---------------------------------------------------- F. failed execution


def test_a_failed_turn_keeps_its_user_message_and_never_becomes_context(
    settings, conversations, repository
) -> None:
    chat, llm, _ = build_chat(settings, conversations, llm=FailOnceLLM())
    conversation_id = conversations.create(OWNER).conversation_id

    with pytest.raises(SystemFailure):
        chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query="실패한 질문")
    # §33 / Invariants 21 and 22.
    stored = repository.get(conversation_id).messages
    assert [message.role for message in stored] == [MessageRole.USER]

    result = chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)

    # The orphaned question is not a completed exchange: the next turn is Case A.
    assert result.execution.query_context.context_usage.reason is (
        ContextUsageReason.NO_CONTEXT
    )
    assert llm.contextualization_prompts == []


def test_a_contextualization_failure_is_a_system_failure_that_stores_no_answer(
    settings, conversations, repository
) -> None:
    chat, llm, _ = build_chat(settings, conversations)
    conversation_id = conversations.create(OWNER).conversation_id
    chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)

    class BrokenContextualization(ScriptedLLM):
        def generate(self, prompt: str) -> str:
            if prompt.startswith(CONTEXTUALIZATION_PROMPT_PREFIX):
                return "not json"
            return super().generate(prompt)

    broken_chat, _, embedding = build_chat(
        settings, conversations, llm=BrokenContextualization()
    )
    with pytest.raises(SystemFailure) as caught:
        broken_chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FOLLOW_UP)

    assert caught.value.component is FailedComponent.LLM
    # Never degraded into Case C: retrieval did not run at all.
    assert embedding.queries == []
    stored = repository.get(conversation_id).messages
    assert [message.role for message in stored] == [
        MessageRole.USER,
        MessageRole.ASSISTANT,
        MessageRole.USER,
    ]


# ---------------------------------------------------------------- G. delete


def test_a_deleted_conversation_cannot_be_used_again(settings, conversations) -> None:
    chat, llm, _ = build_chat(settings, conversations)
    conversation_id = conversations.create(OWNER).conversation_id
    chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FIRST)
    calls = llm.calls

    conversations.delete_owned(conversation_id, OWNER)

    with pytest.raises(ConversationNotFound):
        chat.ask(conversation_id=conversation_id, owner_id=OWNER, turn_id=new_turn_id(), query=FOLLOW_UP)
    with pytest.raises(ConversationNotFound):
        conversations.get_owned(conversation_id, OWNER)
    assert llm.calls == calls


def test_a_delete_during_a_turn_is_not_found_not_a_store_failure(
    conversations,
) -> None:
    # The race the turn writes report as absence: a turn that looked the
    # conversation up, then found it deleted, gets what a later caller gets.
    conversation = conversations.create(OWNER)
    conversations.delete_owned(conversation.conversation_id, OWNER)
    with pytest.raises(ConversationNotFound):
        conversations.begin_turn(conversation.conversation_id, new_turn_id(), "질문", claim_token="claim-1")


# ------------------------------------------------------- the domain link


@pytest.mark.parametrize(
    "messages",
    [
        # An answer that names no question.
        (_message("u1", MessageRole.USER, 1), _message("a1", MessageRole.ASSISTANT, 2, "u9")),
        # A question answered twice.
        (
            _message("u1", MessageRole.USER, 1),
            _message("a1", MessageRole.ASSISTANT, 2, "u1"),
            _message("a2", MessageRole.ASSISTANT, 3, "u1"),
        ),
        # An answer before its question.
        (_message("a1", MessageRole.ASSISTANT, 1, "u1"), _message("u1", MessageRole.USER, 2)),
    ],
)
def test_the_reply_link_is_validated(messages) -> None:
    with pytest.raises(ValueError):
        _conversation(*messages)


def test_reply_to_belongs_to_assistant_messages_only() -> None:
    with pytest.raises(ValueError):
        _message("a1", MessageRole.ASSISTANT, 1)
    with pytest.raises(ValueError):
        _message("u1", MessageRole.USER, 1, reply_to="u0")


def test_the_selected_context_carries_no_identity() -> None:
    # §7: role and content only.
    assert set(Turn.__dataclass_fields__) == {"role", "content"}
