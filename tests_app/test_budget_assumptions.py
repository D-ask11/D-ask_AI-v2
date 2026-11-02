"""The assumption checks as pure policy (M11-4 S6, ADR-023 §3.3.1 item 7e, §3.3.2).

No database: the facts are built by hand. What is pinned is the decision itself —

    evidence    missing / another set / another tier policy than the adapter's / dated in the future:
                `ASSUMPTION_UNVERIFIED`; older than the limit: `ASSUMPTION_STALE`, and the boundary is closed
                (exactly 35 days is already stale, one microsecond less is not);
    invariants  a violation blocks with `ASSUMPTION_VIOLATED` and the *names* travel with the refusal;
                a model with no evidence is unverified, not "violated";
    groups      the ASSUMPTIONS group is what applies these, CORE alone does not look.

The PostgreSQL side (what is read, the SQL of I1–I4, restarts, concurrency) is `test_postgres_budget_assumptions.py`.
"""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace

import pytest

from dask.budget import (
    BlockReason,
    BudgetBlocked,
    BudgetGuardedLLM,
    CheckGroup,
    GuardState,
    Invariant,
    PriceFacts,
    decide,
)
from dask.infrastructure.persistence.postgres_budget_guard import PostgresBudgetGuard
from dask.usage import UsagePurpose
from tests_app.test_budget_policy import CFG, DAY, MODEL, PRICE, T0, evidence, make_facts

CORE_AND_ASSUMPTIONS = frozenset({CheckGroup.CORE, CheckGroup.ASSUMPTIONS})
LIMIT = timedelta(days=CFG.assumption_max_age_days)  # 35 days
TICK = timedelta(microseconds=1)


def reasons_of(facts, *, checks=CORE_AND_ASSUMPTIONS):
    return decide(facts, CFG, state=GuardState.ENFORCE, checks=checks).reasons


def with_evidence(checked_at, **over):
    # the price itself is fresh, so only the attestation can be what ages
    return make_facts(price=PriceFacts(PRICE, T0 - DAY, evidence(checked_at, **over)))


# ------------------------------------------------------------------------- the age boundary


def test_an_attestation_one_microsecond_short_of_the_limit_is_fresh():
    assert reasons_of(with_evidence(T0 - LIMIT + TICK)) == ()


def test_an_attestation_exactly_at_the_limit_is_stale():
    assert reasons_of(with_evidence(T0 - LIMIT)) == (BlockReason.ASSUMPTION_STALE,)


def test_an_attestation_past_the_limit_is_stale():
    assert reasons_of(with_evidence(T0 - LIMIT - TICK)) == (BlockReason.ASSUMPTION_STALE,)


def test_an_attestation_made_this_instant_is_fresh_and_one_dated_after_it_is_not_believed():
    assert reasons_of(with_evidence(T0)) == ()
    assert reasons_of(with_evidence(T0 + TICK)) == (BlockReason.ASSUMPTION_UNVERIFIED,)
    assert reasons_of(with_evidence(T0 + timedelta(days=400))) == (BlockReason.ASSUMPTION_UNVERIFIED,)


# ---------------------------------------------------------------------- missing and wrong


def test_no_attestation_is_unverified():
    assert reasons_of(make_facts(price=PriceFacts(PRICE, T0 - DAY, None))) == (BlockReason.ASSUMPTION_UNVERIFIED,)


@pytest.mark.parametrize(
    "over",
    [
        dict(assumption_set="budget-assumptions-v0"),
        dict(assumption_set="budget-assumptions-v2"),
        dict(assumption_set=""),
        dict(service_tier_policy="UNSPECIFIED"),
        dict(service_tier_policy="AUTO"),
        dict(dedicated_key_attested=False),
        dict(regional_processing="EU"),
    ],
)
def test_an_attestation_for_another_version_or_another_claim_is_unverified(over):
    assert reasons_of(with_evidence(T0 - DAY, **over)) == (BlockReason.ASSUMPTION_UNVERIFIED,)


def test_an_attestation_that_accepts_the_regional_uplift_is_still_an_attestation():
    assert reasons_of(with_evidence(T0 - DAY, regional_processing="UPLIFT_ACCEPTED")) == ()


def test_an_unverified_attestation_does_not_also_report_it_as_stale():
    # unverified is the stronger statement: it is reported alone, however old the row is
    assert reasons_of(with_evidence(T0 - 2 * LIMIT, assumption_set="other")) == (BlockReason.ASSUMPTION_UNVERIFIED,)


# ------------------------------------------------------- the adapter's tier policy (§3.3.1 7e)


@pytest.mark.parametrize(
    ("attested", "adapter", "blocked"),
    [
        ("PINNED_DEFAULT", "PINNED_DEFAULT", False),
        ("PROJECT_ATTESTED_DEFAULT", "PROJECT_ATTESTED_DEFAULT", False),
        ("PINNED_DEFAULT", "PROJECT_ATTESTED_DEFAULT", True),
        ("PROJECT_ATTESTED_DEFAULT", "PINNED_DEFAULT", True),
        ("PINNED_DEFAULT", "UNSPECIFIED", True),  # an adapter that asks for no tier is not what was attested
        ("PINNED_DEFAULT", None, False),  # the caller did not say: nothing to compare
    ],
)
def test_the_attested_tier_policy_must_be_the_adapters(attested, adapter, blocked):
    facts = make_facts(
        price=PriceFacts(PRICE, T0 - DAY, evidence(T0 - DAY, service_tier_policy=attested)),
        adapter_service_tier_policy=adapter,
    )
    assert reasons_of(facts) == ((BlockReason.ASSUMPTION_UNVERIFIED,) if blocked else ())


# --------------------------------------------------------------------------- the invariants


@pytest.mark.parametrize("invariant", list(Invariant))
def test_each_invariant_blocks_on_its_own_and_is_named(invariant):
    decision = decide(
        make_facts(violated_invariants=(invariant,)), CFG, state=GuardState.ENFORCE, checks=CORE_AND_ASSUMPTIONS
    )
    assert decision.reasons == (BlockReason.ASSUMPTION_VIOLATED,)
    assert decision.invariants == (invariant,)
    assert not decision.admit
    with pytest.raises(BudgetBlocked) as caught:
        decision.require_admitted()
    assert caught.value.invariants == (invariant,)
    assert caught.value.reasons == (BlockReason.ASSUMPTION_VIOLATED,)


def test_several_invariants_are_all_named_in_the_order_given():
    both = (Invariant.I3_SERVICE_TIER_NOT_VERIFIED, Invariant.I4_RESPONSE_NOT_VERIFIED)
    decision = decide(make_facts(violated_invariants=both), CFG, state=GuardState.ENFORCE, checks=CORE_AND_ASSUMPTIONS)
    assert decision.invariants == both


def test_no_violation_carries_no_invariant_names():
    decision = decide(make_facts(), CFG, state=GuardState.ENFORCE, checks=CORE_AND_ASSUMPTIONS)
    assert decision.admit and decision.invariants == ()


def test_a_stale_and_violated_model_reports_both_and_names_the_invariant():
    facts = make_facts(
        price=PriceFacts(PRICE, T0 - DAY, evidence(T0 - LIMIT)),
        violated_invariants=(Invariant.I1_INPUT_ABOVE_BOUND,),
    )
    decision = decide(facts, CFG, state=GuardState.ENFORCE, checks=CORE_AND_ASSUMPTIONS)
    assert decision.reasons == (BlockReason.ASSUMPTION_STALE, BlockReason.ASSUMPTION_VIOLATED)
    assert decision.invariants == (Invariant.I1_INPUT_ABOVE_BOUND,)


def test_a_model_with_no_attestation_is_unverified_not_violated():
    facts = make_facts(
        price=PriceFacts(PRICE, T0 - DAY, None), violated_invariants=(Invariant.I2_OUTPUT_ABOVE_BOUND,)
    )
    decision = decide(facts, CFG, state=GuardState.ENFORCE, checks=CORE_AND_ASSUMPTIONS)
    assert decision.reasons == (BlockReason.ASSUMPTION_UNVERIFIED,)
    assert decision.invariants == ()


# ------------------------------------------------------------------------------- the groups


def test_core_alone_does_not_look_at_the_attestation_and_the_assumptions_group_does():
    unattested = make_facts(price=PriceFacts(PRICE, T0 - DAY, None), violated_invariants=(Invariant.I3_SERVICE_TIER_NOT_VERIFIED,))
    assert reasons_of(unattested, checks=frozenset({CheckGroup.CORE})) == ()
    assert reasons_of(unattested) == (BlockReason.ASSUMPTION_UNVERIFIED,)


def test_core_and_assumptions_are_still_not_a_ready_guard():
    decision = decide(make_facts(), CFG, state=GuardState.ENFORCE, checks=CORE_AND_ASSUMPTIONS)
    assert decision.admit and not decision.ready and not decision.complete  # CONTINUITY (S7) is still missing


def test_the_readiness_reasons_include_the_assumptions_so_an_unready_guard_lets_nothing_out():
    decision = decide(
        make_facts(price=PriceFacts(PRICE, T0 - DAY, None)), CFG, state=GuardState.ENFORCE, checks=CORE_AND_ASSUMPTIONS
    )
    assert BlockReason.ASSUMPTION_UNVERIFIED in decision.readiness_reasons


# --------------------------------------------------------------- the PG guard's evidence reader


def row(**over):
    fields = dict(
        budget_assumption_set="budget-assumptions-v1",
        service_tier_policy="PINNED_DEFAULT",
        dedicated_key_attested=True,
        regional_processing="NONE",
        assumption_checked_at=T0,
    )
    fields.update(over)
    return SimpleNamespace(**fields)


def test_a_complete_row_is_read_as_evidence_and_an_empty_one_as_none():
    evidence_ = PostgresBudgetGuard._evidence(row())
    assert (evidence_.assumption_set, evidence_.service_tier_policy, evidence_.checked_at) == (
        "budget-assumptions-v1", "PINNED_DEFAULT", T0,
    )
    empty = row(**{k: None for k in vars(row())})
    assert PostgresBudgetGuard._evidence(empty) is None


@pytest.mark.parametrize(
    "missing",
    ["budget_assumption_set", "service_tier_policy", "dedicated_key_attested", "regional_processing", "assumption_checked_at"],
)
def test_a_row_with_any_column_missing_is_not_half_trusted(missing):
    assert PostgresBudgetGuard._evidence(row(**{missing: None})) is None


# ------------------------------------------------------------ the wrapper and the tier policy


class Reserver:
    def __init__(self, policy=None):
        if policy is not None:
            self.service_tier_policy = policy

    def reserve(self, **kwargs):
        return SimpleNamespace(**kwargs)


class Adapter:
    model = MODEL
    max_output_tokens = CFG.max_output_tokens

    def __init__(self, policy):
        self.service_tier_policy = policy

    def generate(self, prompt):
        return "답"


class PolicyEnum:
    def __init__(self, value):
        self.value = value


def wrap(adapter, reserver):
    return BudgetGuardedLLM(adapter, UsagePurpose.GENERATION, reserver, config=CFG, clock=lambda: T0)


def test_an_adapter_using_the_policy_the_guard_checked_is_accepted():
    wrap(Adapter(PolicyEnum("PINNED_DEFAULT")), Reserver("PINNED_DEFAULT"))
    wrap(Adapter("PROJECT_ATTESTED_DEFAULT"), Reserver("PROJECT_ATTESTED_DEFAULT"))


@pytest.mark.parametrize(
    "adapter_policy", ["PROJECT_ATTESTED_DEFAULT", "UNSPECIFIED", None, PolicyEnum("UNSPECIFIED"), 7]
)
def test_an_adapter_using_another_policy_than_the_guard_checked_is_refused_at_construction(adapter_policy):
    with pytest.raises(ValueError, match="service tier policy"):
        wrap(Adapter(adapter_policy), Reserver("PINNED_DEFAULT"))


def test_a_guard_that_declares_no_policy_compares_nothing():
    wrap(Adapter("UNSPECIFIED"), Reserver())  # the pure stand-ins of the earlier stages keep working
