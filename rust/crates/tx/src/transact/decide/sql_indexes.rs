//! Admits new SQL projections at the guarded transaction's decision basis.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::index::sql;
use rtdb_index::lifecycle::Preparation;
use rtdb_value::{error::Anomaly, timestamp::Timestamp};

use super::{Decided, View};
use crate::transact::Result;

/// An empty generation can activate directly. A populated generation needs both a matching live stage
/// and complete section coverage at every owner.
pub(in crate::transact) fn check(view: &View<'_>, decided: &Decided, time: Timestamp) -> Result<()> {
    let meta = view.meta();
    let definitions: BTreeMap<_, _> = decided.metadata.defines().iter()
        .map(|(table, definition)| (table, definition)).collect();
    let mut pending = Vec::new();
    for (table, next) in definitions {
        if next.dropped { continue; }
        let current = meta.table(table).filter(|definition| !definition.dropped && definition.generation == next.generation);
        for declaration in next.side_indexes.values().filter(|declaration| sql::maintained_kind(&declaration.kind)) {
            if current.is_some_and(|definition| definition.side_indexes.get(&declaration.name)
                .is_some_and(|held| held.same_definition(declaration)))
            {
                continue;
            }
            let staged = current.and_then(|definition| definition.staged_side_indexes.get(&declaration.name))
                .is_some_and(|stage| stage.lease.valid_at(time.0) && stage.declaration.same_definition(declaration));
            let preparation = if staged {
                Preparation::MatchingLiveStage
            } else {
                Preparation::SqlDeclarationWithoutStage
            };
            pending.push((preparation, sql::targets(declaration, next.generation)?));
        }
    }
    let keys: BTreeSet<_> = pending.iter().flat_map(|(_, targets)| targets.iter().map(|target| &target.key)).collect();
    let answers = crate::transact::adapter_resolve::all_read(keys.into_iter().map(|key| {
        let coverage = view.reads.coverage(&key.table, key.identity, key.generation)?;
        Ok((key, coverage))
    }))?;
    let coverage: BTreeMap<_, _> = answers.into_iter().collect();
    for (preparation, targets) in &pending {
        if targets.iter().any(|target| coverage.get(&target.key).is_none_or(|held| !preparation.allows_activation(held.counts()))) {
            return Err(Anomaly::from_code(crate::errors::SQL_INDEX_BUILDING, "The SQL index needs a live matching stage and complete owner coverage"));
        }
    }
    Ok(())
}
