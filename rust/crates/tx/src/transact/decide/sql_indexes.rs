//! SQL definition activation at the guarded transaction's decision basis.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{history::DbHead, index::sql};
use rtdb_value::error::{BusyKind, Kind};
use sha2::{Digest, Sha256};

use super::{Decided, View};
use crate::transact::{Basis, BranchTable, Effect, Metadata, Outcome, ResolvedTransact, Result, invalid_record};

pub(in crate::transact) enum Activation {
    Ready,
    Pending,
    Stage(Metadata),
}

/// Checks every new projection in the selected branch at the same basis as its guards.
/// A stage installs only declarations of that branch, leaving all its ordinary changes for activation.
pub(in crate::transact) fn plan(view: &View<'_>, decided: &Decided) -> Result<Activation> {
    let meta = view.meta();
    let final_definitions: BTreeMap<_, _> = decided.metadata.defines().iter().map(|(table, definition)| (table, definition)).collect();
    let mut pending = Vec::new();
    let mut placed_activation = false;
    for (table, next) in final_definitions {
        if next.dropped { continue; }
        let current = meta.table(table).filter(|definition| !definition.dropped);
        for declaration in next.side_indexes.values().filter(|declaration| sql::maintained_kind(&declaration.kind)) {
            if current.is_some_and(|definition| definition.generation == next.generation
                && definition.side_indexes.get(&declaration.name).is_some_and(|held| held.same_definition(declaration)))
            {
                continue;
            }
            placed_activation |= !view.head.snapshot().placement(table).is_home()
                || decided.effects.iter().any(|effect| matches!(effect, Effect::Place { table: placed, placement } if placed == table && !placement.is_home()));
            pending.push((current, declaration, sql::targets(declaration, next.generation)?));
        }
    }

    let keys: BTreeSet<_> = pending.iter().flat_map(|(_, _, targets)| targets.iter().map(|target| &target.key)).collect();
    let answers = crate::transact::adapter_resolve::all_read(keys.into_iter().map(|key| {
        let coverage = view.reads.coverage(&key.table, key.identity, key.generation)?;
        Ok((key, coverage.complete()))
    }))?;
    let coverage: BTreeMap<_, _> = answers.into_iter().collect();
    let mut incomplete = false;
    let mut staged = BTreeMap::<_, BranchTable>::new();
    for (current, declaration, targets) in &pending {
        if targets.iter().all(|target| coverage[&target.key]) { continue; }
        incomplete = true;
        if current.is_some_and(|definition| definition.staged_side_indexes.contains_key(&declaration.name)) {
            continue;
        }
        let definition = staged.entry(declaration.table.clone()).or_insert_with(|| current.cloned().unwrap_or_default());
        definition.staged_side_indexes.insert(declaration.name.clone(), (**declaration).clone());
    }
    if !incomplete {
        if placed_activation {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::SQL_INDEX_PLACEMENT,
                "The placed SQL index requires a pinned owner read"));
        }
        return Ok(Activation::Ready);
    }
    if staged.is_empty() { return Ok(Activation::Pending); }
    let mut stage = Metadata::default();
    for (table, definition) in staged { stage.define(table, definition); }
    Ok(Activation::Stage(stage))
}

/// A stage has its own receipt identity at its committed position.
/// The request retry key still addresses the eventual release receipt.
pub(in crate::transact) fn namespace(basis: Basis) -> [u8; 32] {
    Sha256::new_with_prefix(b"rtdb.sql/index-stage-receipt/v1\0").chain_update(basis.to_bytes()).finalize().into()
}

impl ResolvedTransact {
    /// Whether this record is a validated SQL stage-only record (SHARD-v2 ix-stage): a refused `index-building` receipt in
    /// the stage's own namespace carrying only strictly additive hidden declarations. Such a record is global metadata and
    /// propagates to every owner on its decision basis although its release answers the retryable refusal.
    /// Refuses a record that names the stage namespace but is no stage.
    pub fn is_sql_stage(&self, head: &DbHead) -> Result<bool> { validate_stage(self, head) }
}

/// Validates the only SQL refusal that can carry metadata: strictly additive hidden stages.
pub(in crate::transact) fn validate_stage(tx: &ResolvedTransact, head: &DbHead) -> Result<bool> {
    let receipt = tx.receipt();
    if tx.receipt_namespace() != Some(namespace(receipt.basis)) { return Ok(false); }
    if tx.adapter_frame.is_some() || !tx.effects().is_empty() || !tx.metadata.defines_only()
        || !matches!(&receipt.outcome, Outcome::Refused { error } if error.is(&Kind::Busy(BusyKind::Busy)))
    {
        return Err(invalid_record());
    }
    let mut seen = BTreeSet::new();
    for (table, proposed) in tx.metadata.defines() {
        let mut current = head.table(table).cloned().unwrap_or_default();
        if current.dropped || !seen.insert(table) || current.staged_side_indexes.len() >= proposed.staged_side_indexes.len()
            || current.staged_side_indexes.iter().any(|(name, declaration)| proposed.staged_side_indexes.get(name) != Some(declaration))
        {
            return Err(invalid_record());
        }
        for (name, declaration) in &proposed.staged_side_indexes {
            if !current.staged_side_indexes.contains_key(name)
                && (declaration.table != *table || declaration.name != *name || declaration.generation != receipt.basis.position()
                    || !sql::maintained_kind(&declaration.kind)
                    || current.side_indexes.contains_key(name) || current.indexes.contains_key(name))
            {
                return Err(invalid_record());
            }
        }
        current.staged_side_indexes.clone_from(&proposed.staged_side_indexes);
        if current != *proposed { return Err(invalid_record()); }
    }
    Ok(true)
}
