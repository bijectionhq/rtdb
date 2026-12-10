//! Apply of SQL indexes over prefetched changed-row histories.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{
    history::DbHead,
    index::{sql::write_entries, sql_ordered_target},
    live::StagedWrite,
    snapshot::Snapshot,
};
use rtdb_typed::index::section::IndexDelta;
use rtdb_value::error::Result;

use super::RowHistories;

/// Derives SQL entries at apply over the same row history used by file repair.
pub(super) fn derive_write(write: &StagedWrite, histories: &dyn RowHistories, snapshot: &Snapshot, meta: &DbHead) -> Result<IndexDelta> {
    let mut delta = IndexDelta::new();
    for (table, written) in write.tables() {
        if !snapshot.placement(table).is_home() { continue; }
        let Some(definition) = meta.table(table).filter(|definition| !definition.dropped) else { continue; };
        let mut targets = BTreeMap::new();
        for declaration in definition.side_indexes.values() {
            if let Some(target) = sql_ordered_target(declaration, definition.generation)? {
                targets.insert(target.key.clone(), target);
            }
        }
        let Some(batch) = written.batch().filter(|_| !targets.is_empty()) else { continue; };
        let targets: Vec<_> = targets.into_values().collect();
        let events = (0..batch.len()).map(|row| batch.view().read_event(row)).collect::<Result<Vec<_>>>()?;
        let iids: BTreeSet<_> = events.iter().map(|event| event.iid).collect();
        let histories = iids.into_iter().map(|iid| histories.history(table, iid)).collect::<Result<Vec<_>>>()?;
        let table_delta = write_entries(&targets, &events, &histories, definition.generation)?;
        delta.extend(table_delta);
    }
    Ok(delta)
}
