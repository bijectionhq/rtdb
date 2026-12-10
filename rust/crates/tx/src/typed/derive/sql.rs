//! Apply of SQL indexes over prefetched changed-row histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{
    index::sql,
    history::DbHead,
    live::StagedWrite,
    snapshot::Snapshot,
};
use rtdb_typed::{derive::IndexTarget, index::{router::CommittedRouter, section::{IndexDelta, SectionKey}}};
use rtdb_value::error::Result;

use super::RowHistories;

/// Derives SQL entries at apply over the same row history used by file repair.
pub(super) fn derive_write<'a>(
    write: &StagedWrite, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &DbHead, routers: &'a [CommittedRouter],
) -> Result<IndexDelta> {
    let mut delta = IndexDelta::new();
    for (table, written) in write.tables() {
        if !snapshot.placement(table).is_home() { continue; }
        let Some(definition) = meta.table(table).filter(|definition| !definition.dropped) else { continue; };
        let mut targets = BTreeMap::new();
        for declaration in definition.maintained_sql_indexes() {
            for target in sql::targets(declaration, definition.generation)? {
                targets.insert(target.key.clone(), target);
            }
        }
        let Some(batch) = written.batch().filter(|_| !targets.is_empty()) else { continue; };
        let mut routed = Vec::new();
        for router in routers {
            let scope = &router.generation.id().scope;
            if scope.table != *table || scope.table_generation != definition.generation || !scope.place.is_empty() {
                continue;
            }
            let base = SectionKey { table: table.clone(), identity: scope.projection, generation: definition.generation };
            if let Some(target) = targets.get(&base) {
                routed.push(target.with_router(router)?);
            }
        }
        let targets: Vec<_> = targets.into_values().map(|target| -> IndexTarget<'a> { target }).chain(routed).collect();
        let events = (0..batch.len()).map(|row| batch.view().read_event(row)).collect::<Result<Vec<_>>>()?;
        let iids: BTreeSet<_> = events.iter().map(|event| event.iid).collect();
        let histories = iids.into_iter().map(|iid| histories.history(table, iid)).collect::<Result<Vec<_>>>()?;
        let table_delta = sql::write_entries(&targets, &events, &histories, definition.generation)?;
        delta.extend(table_delta);
    }
    Ok(delta)
}
