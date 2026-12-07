//! Which log records use a feature XTDB does not implement, and so are framed for XTDB to refuse.
//! Every field the fork adds to a message XTDB shares is classified here or named in `tests/xtdb_refusal.rs` as an
//! annotation that XTDB loses nothing by ignoring.
//! Behavioural spec: dev/doc/db.allium (XtdbRefusesRtdbExtensionRecords).

use rtdb_value::id::TableRef;

use super::{ADMITTED_OFFLOAD_STORAGE, ReplicaBody, SourceBody};
use rtdb_columnar::object_keys::TrieKey;
use crate::log::proto::{ResolvedTx, Tx};

/// A source record XTDB would otherwise skip or apply without the feature it carries:
/// a native rtdb.v1 transaction, or a transaction with an RTDB-only field.
pub fn source_uses_extension(body: &SourceBody) -> bool {
    match body {
        SourceBody::ServingTransact(_) => true,
        SourceBody::Tx(tx) => tx_uses_extension(tx),
        SourceBody::FlushBlock(_) => false,
    }
}

/// A transaction with an idempotency, replay or bounded-retry guard, or a placed attempt seed.
pub fn tx_uses_extension(tx: &Tx) -> bool {
    tx.idempotency_guard.is_some() || tx.replay_submission.is_some() || tx.bounded_retry.is_some()
        || tx.placed_attempt_seed.is_some() || tx.direct_placed_commit.is_some()
}

/// Replica records carrying RTDB-only fields or writing RTDB-only tables need extension framing.
/// This also covers
/// the deletion of a trie of a later naming epoch, of an RTDB-only table or of an L0 trie,
/// or an offload bound to an object publication.
pub fn replica_uses_extension(body: &ReplicaBody) -> bool {
    match body {
        ReplicaBody::ResolvedTx(tx) => resolved_uses_extension(tx),
        ReplicaBody::NoOp(noop) => noop.placed_slot_reservation.is_some() || noop.serving_record.is_some(),
        ReplicaBody::TriesDeleted(deleted) => deleted.table_name.as_deref().is_some_and(rtdb_only_table)
            || deleted.trie_keys.iter().any(|key| rtdb_only_trie_key(key, |key| key.level() == 0)),
        ReplicaBody::OversizedMessage(oversized) => oversized.publication.is_some()
            || oversized.storage_version == Some(ADMITTED_OFFLOAD_STORAGE),
    }
}

fn resolved_uses_extension(tx: &ResolvedTx) -> bool {
    tx.placed_attempt.is_some() || tx.acceptance_stage.is_some()
        || tx.placed_slot_terminal.is_some() || tx.placed_direct_admission.is_some()
        || tx.table_data.keys().any(|table| rtdb_only_table(table))
}

/// A trie key of a later naming epoch, one `also` picks out, or one that does not parse: XTDB parses every trie key it reads,
/// so it must refuse a record naming a key it cannot parse rather than be let through by default.
fn rtdb_only_trie_key(key: &str, also: impl FnOnce(&TrieKey) -> bool) -> bool {
    key.parse::<TrieKey>().map_or(true, |key| key.epoch() != 0 || also(&key))
}

/// A `schema/table` name, as log records spell it, of a table only RTDB writes.
fn rtdb_only_table(name: &str) -> bool {
    let (schema, table) = name.split_once('/').unwrap_or(("public", name));
    rtdb_only_table_ref(&TableRef::new(schema, table))
}

/// Legacy XTDB-refused metadata tables and retired RTDB-only namespaces.
fn rtdb_only_table_ref(table: &TableRef) -> bool {
    let legacy_metadata = table.schema == "xt"
        && matches!(
            table.table.as_str(),
            "idempotency_receipts" | "bounded_retry_receipts" | "rtdb_replay_keys" | "placed_attempt_outcomes"
        );
    legacy_metadata || TableRef::retired_owned_schema(&table.schema)
}
