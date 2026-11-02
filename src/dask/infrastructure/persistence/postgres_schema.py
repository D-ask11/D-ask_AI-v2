"""What the PostgreSQL Conversation store requires of its schema — ADR-016 §10.10.

`schema_problems` compares the live catalog with the schema Alembic revision `0004`
leaves (`migrations/versions/0001_conversation_persistence.py` through
`0004_llm_budget_guard.py`) and returns what is wrong, so that start-up can
refuse a database that merely *claims* the revision.

Scope — what is checked, per table of `public`:
    * the table exists as an ordinary table;
    * every column: name, type, nullability, and "stored generated" for the three
      constant role columns the composite foreign keys depend on;
    * no unexpected column that is NOT NULL without a default (an insert would fail);
    * every primary key, UNIQUE and FOREIGN KEY constraint by name, with its table,
      columns, and for a foreign key the referenced table/columns and its ON DELETE
      action (CASCADE vs NO ACTION);
    * every CHECK constraint by name and on the right table, and that it is validated;
    * the adapter's unqualified table names resolve to those `public` tables, so a
      shadowing table earlier on `search_path` cannot pass verification of `public`
      while the adapter's SQL reads another table;
    * (0003, 0004) the six usage-ledger and budget-guard tables carry their `dask_forbid_modify()`
      triggers —
      present, enabled (`tgenabled = 'O'`) and calling that function — because the
      ledger's immutability is a promise a dropped or disabled trigger would break
      silently.

One CHECK expression *is* inspected, and only by substring: `ck_messages_result_type`
must mention `STRUCTURED_ANSWER` (what revision 0002 changed in it). A database that
claims 0002 but kept the 0001 constraint would refuse every structured answer at write
time; this finds it at start-up instead. A substring survives the formatting differences
of `pg_get_constraintdef` between PostgreSQL versions.

Not checked (so a pass is NOT a proof of schema integrity):
    * the rest of any CHECK expression — only its name, table and validation. A check
      dropped and re-created under the same name with a different condition passes.
      (`pg_get_constraintdef` formatting differs between PostgreSQL versions, so a
      pinned comparison would reject healthy databases);
    * secondary indexes (`ix_conversations_owner_created` is performance only; the partial
      unique indexes on the price and rate tables are not looked at either),
      rules, policies, grants, ownership, tablespaces, column defaults, and any trigger
      other than the six named above;
    * extra tables, extra nullable columns or extra constraints (tolerated);
    * the rows themselves.

Read-only: this module issues SELECTs against the catalogs and nothing else. It never
creates, alters or repairs anything (migrations are an explicit operator step).

Messages carry table, column and constraint names from this module's own table below
and catalog type names only — never a URL, host, user or a stored value (NFR-S05).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from sqlalchemy import Connection, text

__all__ = [
    "APPEND_ONLY_TABLES",
    "CONVERSATION_TABLES",
    "READ_ONLY_TABLES",
    "REQUIRED_TABLES",
    "describe",
    "schema_problems",
]

SCHEMA = "public"
_TEXT = "text"
_TIMESTAMPTZ = "timestamp with time zone"
_INTEGER = "integer"
_JSONB = "jsonb"
_BIGINT = "bigint"
_NUMERIC_20_10 = "numeric(20,10)"
_NUMERIC_20_8 = "numeric(20,8)"
_NUMERIC_20_4 = "numeric(20,4)"
_NUMERIC_6_4 = "numeric(6,4)"
_BOOLEAN = "boolean"
_TEXT_ARRAY = "text[]"


@dataclass(frozen=True, slots=True)
class _Column:
    name: str
    type: str
    not_null: bool
    generated: bool = False


@dataclass(frozen=True, slots=True)
class _Key:
    name: str
    table: str
    columns: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class _ForeignKey:
    name: str
    table: str
    columns: tuple[str, ...]
    ref_table: str
    ref_columns: tuple[str, ...]
    on_delete: str  # pg_constraint.confdeltype: 'c' CASCADE, 'a' NO ACTION


def _required(*names: str) -> tuple[_Column, ...]:
    return tuple(_Column(n, _TEXT, True) for n in names)


_COLUMNS: dict[str, tuple[_Column, ...]] = {
    "conversations": (
        *_required("conversation_id", "owner_id"),
        _Column("created_at", _TIMESTAMPTZ, True),
    ),
    "messages": (
        *_required("message_id", "conversation_id"),
        _Column("sequence", _INTEGER, True),
        *_required("role", "content"),
        _Column("created_at", _TIMESTAMPTZ, True),
        _Column("reply_to", _TEXT, False),
        _Column("result_type", _TEXT, False),
        _Column("reply_to_role", _TEXT, False, generated=True),
    ),
    "turns": (
        *_required("conversation_id", "turn_id", "user_message_id", "status"),
        _Column("claim_token", _TEXT, False),
        _Column("user_role", _TEXT, False, generated=True),
    ),
    "citation_snapshots": (
        _Column("message_id", _TEXT, True),
        _Column("position", _INTEGER, True),
        *_required("title", "source_name", "source_type"),
        _Column("source_uri", _TEXT, False),
        _Column("page", _INTEGER, False),
        _Column("evidence_text", _TEXT, True),
        _Column("owner_role", _TEXT, False, generated=True),
    ),
    "structured_result_snapshots": (
        _Column("message_id", _TEXT, True),
        _Column("schema_version", _INTEGER, True),
        *_required("kind", "status", "source_kind", "source_name"),
        _Column("source_organization", _TEXT, False),
        _Column("as_of", _TIMESTAMPTZ, True),
        _Column("freshness", _TEXT, True),
        _Column("query", _JSONB, True),
        _Column("cross_check", _JSONB, False),
        _Column("data", _JSONB, True),
        _Column("owner_role", _TEXT, False, generated=True),
    ),
    "llm_usage_ledger": (
        *_required("call_id"),
        _Column("occurred_at", _TIMESTAMPTZ, True),
        _Column("recorded_at", _TIMESTAMPTZ, True),
        _Column("request_id", _TEXT, False),
        *_required("purpose"),
        _Column("model", _TEXT, False),
        *_required("outcome", "usage_status"),
        _Column("input_tokens", _BIGINT, False),
        _Column("output_tokens", _BIGINT, False),
        _Column("cached_tokens", _BIGINT, False),
        # 0004 (ADR-023 P-21): nullable on purpose. NULL = never verified (a row from before 0004).
        _Column("response_model", _TEXT, False),
        _Column("service_tier", _TEXT, False),
        _Column("response_check", _TEXT, False),
        _Column("unverified_reasons", _TEXT_ARRAY, False),
    ),
    "llm_price_versions": (
        *_required("price_id", "model"),
        _Column("effective_from", _TIMESTAMPTZ, True),
        _Column("input_usd_per_mtok", _NUMERIC_20_10, True),
        _Column("cached_input_usd_per_mtok", _NUMERIC_20_10, False),
        _Column("output_usd_per_mtok", _NUMERIC_20_10, True),
        _Column("supersedes_price_id", _TEXT, False),
        _Column("correction_reason", _TEXT, False),
        *_required("source_url"),
        _Column("source_checked_at", _TIMESTAMPTZ, True),
        _Column("entered_at", _TIMESTAMPTZ, True),
        # 0004 (ADR-023 §3.3.2): all six NULL (never attested) or all six set.
        _Column("budget_assumption_set", _TEXT, False),
        _Column("service_tier_policy", _TEXT, False),
        _Column("dedicated_key_attested", _BOOLEAN, False),
        _Column("regional_processing", _TEXT, False),
        _Column("assumption_evidence_urls", _TEXT, False),
        _Column("assumption_checked_at", _TIMESTAMPTZ, False),
    ),
    "fx_rate_versions": (
        *_required("rate_id"),
        _Column("krw_per_usd", _NUMERIC_20_8, True),
        _Column("effective_from", _TIMESTAMPTZ, True),
        _Column("supersedes_rate_id", _TEXT, False),
        _Column("correction_reason", _TEXT, False),
        *_required("source_url"),
        _Column("source_checked_at", _TIMESTAMPTZ, True),
        _Column("entered_at", _TIMESTAMPTZ, True),
    ),
    # 0004 (ADR-023 §3.10)
    "llm_budget_epochs": (
        *_required("epoch_id"),
        _Column("started_at", _TIMESTAMPTZ, True),
        *_required("environment", "schema_revision", "guard_mode"),
        _Column("ledger_enabled", _BOOLEAN, True),
        _Column("model", _TEXT, False),
        *_required("config_fingerprint"),
        _Column("budget_krw", _NUMERIC_20_4, True),
        _Column("usable_ratio", _NUMERIC_6_4, True),
    ),
    "llm_budget_reservations": (
        *_required("call_id"),
        _Column("occurred_at", _TIMESTAMPTZ, True),
        _Column("reserved_at", _TIMESTAMPTZ, True),
        *_required("purpose", "model", "price_id"),
        _Column("reserved_usd", _NUMERIC_20_10, True),
        _Column("input_bound_tokens", _BIGINT, True),
        _Column("output_bound_tokens", _BIGINT, True),
        *_required("epoch_id"),
        _Column("limit_usd", _NUMERIC_20_10, True),
        _Column("spent_before_usd", _NUMERIC_20_10, True),
    ),
    "llm_budget_observations": (
        *_required("observation_id", "month", "purpose"),
        _Column("cutoff_at", _TIMESTAMPTZ, True),
        _Column("external_spend_usd", _NUMERIC_20_10, True),
        _Column("observed_at", _TIMESTAMPTZ, True),
        *_required("provider_view", "scope_description", "evidence_ref", "source_note"),
        _Column("key_scope_attested", _BOOLEAN, True),
        _Column("entered_at", _TIMESTAMPTZ, True),
    ),
}

# Every table this revision defines, in definition order (what `schema_problems` checks).
REQUIRED_TABLES = tuple(_COLUMNS)

# What the runtime role may do to each table (ADR-016 §10.10 item 3, ADR-022 §3). The
# classes, not `REQUIRED_TABLES`, decide the required and forbidden privileges.
CONVERSATION_TABLES = (
    "conversations",
    "messages",
    "turns",
    "citation_snapshots",
    "structured_result_snapshots",
)  # SELECT / INSERT / UPDATE / DELETE
# SELECT / INSERT. The epochs and the reservations are written by the runtime role (ADR-023 §3.10).
APPEND_ONLY_TABLES = ("llm_usage_ledger", "llm_budget_epochs", "llm_budget_reservations")
# SELECT; written by the owner role.
READ_ONLY_TABLES = ("llm_price_versions", "fx_rate_versions", "llm_budget_observations")
assert set(REQUIRED_TABLES) == {*CONVERSATION_TABLES, *APPEND_ONLY_TABLES, *READ_ONLY_TABLES}

_PRIMARY_KEYS = (
    _Key("pk_conversations", "conversations", ("conversation_id",)),
    _Key("pk_messages", "messages", ("message_id",)),
    _Key("pk_turns", "turns", ("conversation_id", "turn_id")),
    _Key("pk_citation_snapshots", "citation_snapshots", ("message_id", "position")),
    _Key("pk_structured_result_snapshots", "structured_result_snapshots", ("message_id",)),
    _Key("pk_llm_usage_ledger", "llm_usage_ledger", ("call_id",)),
    _Key("pk_llm_price_versions", "llm_price_versions", ("price_id",)),
    _Key("pk_fx_rate_versions", "fx_rate_versions", ("rate_id",)),
    _Key("pk_llm_budget_epochs", "llm_budget_epochs", ("epoch_id",)),
    _Key("pk_llm_budget_reservations", "llm_budget_reservations", ("call_id",)),
    _Key("pk_llm_budget_observations", "llm_budget_observations", ("observation_id",)),
)

_UNIQUES = (
    _Key("uq_messages_conversation_sequence", "messages", ("conversation_id", "sequence")),
    _Key(
        "uq_messages_conversation_message_role",
        "messages",
        ("conversation_id", "message_id", "role"),
    ),
    _Key("uq_messages_message_role", "messages", ("message_id", "role")),
    _Key("uq_messages_conversation_reply_to", "messages", ("conversation_id", "reply_to")),
    _Key(
        "uq_turns_conversation_user_message", "turns", ("conversation_id", "user_message_id")
    ),
    _Key("uq_llm_budget_observations_cutoff", "llm_budget_observations", ("month", "cutoff_at")),
)

_FOREIGN_KEYS = (
    _ForeignKey(
        "fk_messages_conversation", "messages", ("conversation_id",),
        "conversations", ("conversation_id",), "c",
    ),
    _ForeignKey(
        "fk_messages_reply_to", "messages", ("conversation_id", "reply_to", "reply_to_role"),
        "messages", ("conversation_id", "message_id", "role"), "a",
    ),
    _ForeignKey(
        "fk_turns_conversation", "turns", ("conversation_id",),
        "conversations", ("conversation_id",), "c",
    ),
    _ForeignKey(
        "fk_turns_user_message", "turns", ("conversation_id", "user_message_id", "user_role"),
        "messages", ("conversation_id", "message_id", "role"), "a",
    ),
    _ForeignKey(
        "fk_citation_snapshots_message", "citation_snapshots", ("message_id", "owner_role"),
        "messages", ("message_id", "role"), "c",
    ),
    _ForeignKey(
        "fk_structured_result_snapshots_message", "structured_result_snapshots",
        ("message_id", "owner_role"), "messages", ("message_id", "role"), "c",
    ),
    _ForeignKey(
        "fk_llm_price_versions_supersedes", "llm_price_versions",
        ("supersedes_price_id", "model", "effective_from"),
        "llm_price_versions", ("price_id", "model", "effective_from"), "a",
    ),
    _ForeignKey(
        "fk_fx_rate_versions_supersedes", "fx_rate_versions",
        ("supersedes_rate_id", "effective_from"),
        "fx_rate_versions", ("rate_id", "effective_from"), "a",
    ),
    _ForeignKey(
        "fk_llm_budget_reservations_price", "llm_budget_reservations", ("price_id",),
        "llm_price_versions", ("price_id",), "a",
    ),
    _ForeignKey(
        "fk_llm_budget_reservations_epoch", "llm_budget_reservations", ("epoch_id",),
        "llm_budget_epochs", ("epoch_id",), "a",
    ),
)

# name -> table. The expression is deliberately not compared (module docstring).
_CHECKS = {
    "ck_conversations_conversation_id_not_blank": "conversations",
    "ck_conversations_owner_id_not_blank": "conversations",
    "ck_messages_message_id_not_blank": "messages",
    "ck_messages_sequence_positive": "messages",
    "ck_messages_role": "messages",
    "ck_messages_content_not_blank": "messages",
    "ck_messages_reply_to_not_blank": "messages",
    "ck_messages_result_type": "messages",
    "ck_messages_role_columns": "messages",
    "ck_turns_turn_id_not_blank": "turns",
    "ck_turns_status": "turns",
    "ck_turns_claim_token_not_blank": "turns",
    "ck_turns_claim_token_iff_processing": "turns",
    "ck_citation_snapshots_position": "citation_snapshots",
    "ck_citation_snapshots_page": "citation_snapshots",
    "ck_citation_snapshots_title_not_blank": "citation_snapshots",
    "ck_citation_snapshots_source_name_not_blank": "citation_snapshots",
    "ck_citation_snapshots_source_type_not_blank": "citation_snapshots",
    "ck_citation_snapshots_evidence_text_not_blank": "citation_snapshots",
    "ck_structured_result_snapshots_schema_version": "structured_result_snapshots",
    "ck_structured_result_snapshots_kind_not_blank": "structured_result_snapshots",
    "ck_structured_result_snapshots_status_not_blank": "structured_result_snapshots",
    "ck_structured_result_snapshots_source_kind_not_blank": "structured_result_snapshots",
    "ck_structured_result_snapshots_source_name_not_blank": "structured_result_snapshots",
    "ck_structured_result_snapshots_source_organization_not_blank": "structured_result_snapshots",
    "ck_structured_result_snapshots_freshness_not_blank": "structured_result_snapshots",
    "ck_structured_result_snapshots_query_object": "structured_result_snapshots",
    "ck_structured_result_snapshots_data_object": "structured_result_snapshots",
    "ck_structured_result_snapshots_cross_check_object": "structured_result_snapshots",
    "ck_llm_usage_ledger_call_id": "llm_usage_ledger",
    "ck_llm_usage_ledger_request_id_not_blank": "llm_usage_ledger",
    "ck_llm_usage_ledger_purpose": "llm_usage_ledger",
    "ck_llm_usage_ledger_model_name": "llm_usage_ledger",
    "ck_llm_usage_ledger_outcome": "llm_usage_ledger",
    "ck_llm_usage_ledger_usage_status_0004": "llm_usage_ledger",  # (0003's `…_usage_status`, replaced: NOT_SENT)
    "ck_llm_usage_ledger_tokens_shape": "llm_usage_ledger",
    "ck_llm_usage_ledger_tokens_non_negative": "llm_usage_ledger",
    "ck_llm_usage_ledger_cached_within_input": "llm_usage_ledger",
    "ck_llm_price_versions_price_id": "llm_price_versions",
    "ck_llm_price_versions_model_name": "llm_price_versions",
    "ck_llm_price_versions_rates_non_negative": "llm_price_versions",
    "ck_llm_price_versions_correction_reason": "llm_price_versions",
    "ck_llm_price_versions_source_url": "llm_price_versions",
    "ck_fx_rate_versions_rate_id": "fx_rate_versions",
    "ck_fx_rate_versions_rate_positive": "fx_rate_versions",
    "ck_fx_rate_versions_correction_reason": "fx_rate_versions",
    "ck_fx_rate_versions_source_url": "fx_rate_versions",
    # 0004
    "ck_llm_usage_ledger_response_model_name": "llm_usage_ledger",
    "ck_llm_usage_ledger_service_tier": "llm_usage_ledger",
    "ck_llm_usage_ledger_response_check": "llm_usage_ledger",
    "ck_llm_usage_ledger_unverified_reasons": "llm_usage_ledger",
    "ck_llm_usage_ledger_verification_shape": "llm_usage_ledger",
    "ck_llm_price_versions_assumption_all_or_none": "llm_price_versions",
    "ck_llm_price_versions_assumption_values": "llm_price_versions",
    "ck_llm_budget_epochs_epoch_id": "llm_budget_epochs",
    "ck_llm_budget_epochs_environment": "llm_budget_epochs",
    "ck_llm_budget_epochs_schema_revision": "llm_budget_epochs",
    "ck_llm_budget_epochs_guard_mode": "llm_budget_epochs",
    "ck_llm_budget_epochs_model_name": "llm_budget_epochs",
    "ck_llm_budget_epochs_fingerprint": "llm_budget_epochs",
    "ck_llm_budget_epochs_budget": "llm_budget_epochs",
    "ck_llm_budget_epochs_ratio": "llm_budget_epochs",
    "ck_llm_budget_reservations_call_id": "llm_budget_reservations",
    "ck_llm_budget_reservations_purpose": "llm_budget_reservations",
    "ck_llm_budget_reservations_model_name": "llm_budget_reservations",
    "ck_llm_budget_reservations_amounts": "llm_budget_reservations",
    "ck_llm_budget_reservations_bounds": "llm_budget_reservations",
    "ck_llm_budget_observations_observation_id": "llm_budget_observations",
    "ck_llm_budget_observations_month": "llm_budget_observations",
    "ck_llm_budget_observations_purpose": "llm_budget_observations",
    "ck_llm_budget_observations_amount": "llm_budget_observations",
    "ck_llm_budget_observations_order": "llm_budget_observations",
    "ck_llm_budget_observations_text_not_blank": "llm_budget_observations",
    "ck_llm_budget_observations_key_scope": "llm_budget_observations",
}

# The immutability triggers (migrations 0003 and 0004): (table, trigger) -> expected firing.
# All call `dask_forbid_modify()` and must be enabled for every session role (`tgenabled='O'`).
_TRIGGER_FUNCTION = "dask_forbid_modify"
_TRIGGERS = tuple(
    (table, f"trg_{table}_{suffix}")
    for table in (*APPEND_ONLY_TABLES, *READ_ONLY_TABLES)
    for suffix in ("no_modify", "no_truncate")
)
_TRIGGERS_SQL = text(
    """
    SELECT c.relname, t.tgname, t.tgenabled::text, p.proname
    FROM pg_trigger t
    JOIN pg_class c ON c.oid = t.tgrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_proc p ON p.oid = t.tgfoid
    WHERE n.nspname = :schema AND NOT t.tgisinternal
      AND c.relname = ANY(CAST(:tables AS text[]))
    """
)

# The one CHECK whose expression is inspected (by substring); see the module docstring.
_RESULT_TYPE_CHECK = "ck_messages_result_type"
_RESULT_TYPE_ADMITS = "STRUCTURED_ANSWER"
_RESULT_TYPE_SQL = text(
    """
    SELECT pg_get_constraintdef(k.oid)
    FROM pg_constraint k
    JOIN pg_class c ON c.oid = k.conrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = :schema AND c.relname = 'messages' AND k.conname = :name
      AND k.contype = 'c'
    """
)

_COLUMNS_SQL = text(
    """
    SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod),
           a.attnotnull, a.attgenerated::text = 's', a.atthasdef
    FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = :schema AND c.relkind = 'r' AND c.relname = ANY(CAST(:tables AS text[]))
      AND a.attnum > 0 AND NOT a.attisdropped
    """
)

_CONSTRAINTS_SQL = text(
    """
    SELECT c.relname, k.conname, k.contype::text, k.convalidated,
           (SELECT array_agg(a.attname ORDER BY u.ord)
              FROM unnest(k.conkey) WITH ORDINALITY u(attnum, ord)
              JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = u.attnum),
           rc.relname, rn.nspname,
           (SELECT array_agg(a.attname ORDER BY u.ord)
              FROM unnest(k.confkey) WITH ORDINALITY u(attnum, ord)
              JOIN pg_attribute a ON a.attrelid = k.confrelid AND a.attnum = u.attnum),
           k.confdeltype::text
    FROM pg_constraint k
    JOIN pg_class c ON c.oid = k.conrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_class rc ON rc.oid = k.confrelid
    LEFT JOIN pg_namespace rn ON rn.oid = rc.relnamespace
    WHERE n.nspname = :schema AND c.relname = ANY(CAST(:tables AS text[]))
    """
)

# What the adapter's unqualified names resolve to, against what was verified above.
_RESOLUTION_SQL = text(
    """
    SELECT t, CAST(to_regclass(quote_ident(t)) AS oid) = CAST(to_regclass(:schema || '.' || quote_ident(t)) AS oid)
    FROM unnest(CAST(:tables AS text[])) AS t
    """
)

_MAX_REPORTED = 12


def schema_problems(connection: Connection) -> list[str]:
    """Everything that differs from revision 0004, in a stable order; empty when none.

    Issues SELECTs only. The caller decides the transaction (start-up uses a
    read-only one) and what to do with a non-empty result.
    """
    params = {"schema": SCHEMA, "tables": list(REQUIRED_TABLES)}
    problems: list[str] = []

    live: dict[str, dict[str, tuple[str, bool, bool, bool]]] = {}
    for table, column, type_, not_null, generated, has_default in connection.execute(
        _COLUMNS_SQL, params
    ):
        live.setdefault(table, {})[column] = (type_, not_null, generated, has_default)

    for table, columns in _COLUMNS.items():
        if table not in live:
            problems.append(f"table {table} is missing")
            continue
        expected_names = set()
        for column in columns:
            expected_names.add(column.name)
            found = live[table].get(column.name)
            if found is None:
                problems.append(f"column {table}.{column.name} is missing")
                continue
            type_, not_null, generated, _ = found
            if type_ != column.type:
                problems.append(
                    f"column {table}.{column.name} has type {type_}, expected {column.type}"
                )
            if not_null != column.not_null:
                problems.append(
                    f"column {table}.{column.name} should be "
                    f"{'NOT NULL' if column.not_null else 'nullable'}"
                )
            if column.generated and not generated:
                problems.append(f"column {table}.{column.name} should be a stored generated column")
        for name, (_, not_null, generated, has_default) in live[table].items():
            if name not in expected_names and not_null and not has_default and not generated:
                problems.append(f"table {table} has an unexpected required column {name}")

    constraints: dict[tuple[str, str], tuple] = {
        (row[0], row[1]): row[2:] for row in connection.execute(_CONSTRAINTS_SQL, params)
    }

    def column_tuple(value: Sequence[str] | None) -> tuple[str, ...]:
        return tuple(value or ())

    for kind, label, keys in (("p", "primary key", _PRIMARY_KEYS), ("u", "unique", _UNIQUES)):
        for key in keys:
            if key.table not in live:
                continue  # the missing table is already reported
            found = constraints.get((key.table, key.name))
            if found is None or found[0] != kind or column_tuple(found[2]) != key.columns:
                problems.append(f"{label} constraint {key.name} on {key.table} is missing or differs")
    for fk in _FOREIGN_KEYS:
        if fk.table not in live:
            continue
        found = constraints.get((fk.table, fk.name))
        if (
            found is None
            or found[0] != "f"
            or column_tuple(found[2]) != fk.columns
            or found[3:5] != (fk.ref_table, SCHEMA)
            or column_tuple(found[5]) != fk.ref_columns
            or found[6] != fk.on_delete
        ):
            problems.append(f"foreign key {fk.name} on {fk.table} is missing or differs")
    for name, table in _CHECKS.items():
        if table not in live:
            continue
        found = constraints.get((table, name))
        if found is None or found[0] != "c":
            problems.append(f"check constraint {name} on {table} is missing")
    if "messages" in live and (("messages", _RESULT_TYPE_CHECK) in constraints):
        definition = connection.execute(
            _RESULT_TYPE_SQL, {"schema": SCHEMA, "name": _RESULT_TYPE_CHECK}
        ).scalar()
        if definition is None or _RESULT_TYPE_ADMITS not in definition:
            problems.append(
                f"check constraint {_RESULT_TYPE_CHECK} on messages does not admit "
                f"{_RESULT_TYPE_ADMITS} (revision 0001's constraint)"
            )
    for (table, name), found in constraints.items():
        if table in _COLUMNS and found[1] is False:  # convalidated
            problems.append(f"constraint {name} on {table} is not validated")

    triggers = {
        (table, name): (enabled, function)
        for table, name, enabled, function in connection.execute(_TRIGGERS_SQL, params)
    }
    for table, name in _TRIGGERS:
        if table not in live:
            continue
        found_trigger = triggers.get((table, name))
        if found_trigger is None:
            problems.append(f"trigger {name} on {table} is missing")
        elif found_trigger != ("O", _TRIGGER_FUNCTION):
            problems.append(f"trigger {name} on {table} is disabled or calls another function")

    for table, same in connection.execute(_RESOLUTION_SQL, params):
        if table in live and not same:
            problems.append(
                f"unqualified name {table} does not resolve to {SCHEMA}.{table} (search_path)"
            )

    return problems


def describe(problems: Sequence[str]) -> str:
    """One line for an error message; bounded so a wrecked schema stays short."""
    shown = "; ".join(problems[:_MAX_REPORTED])
    extra = len(problems) - _MAX_REPORTED
    return shown + (f"; and {extra} more" if extra > 0 else "")
