//! The selected rows and total row count a test reads at one captured cut, over the production prefetch.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::event::StoredOperation;
use rtdb_fold_persisted::read::Read;
use rtdb_fold_persisted::persisted::{CountRange, ReadKey, prefetch};
use rtdb_fold_persisted::catalog::{Limits, UnpublishedBudget};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, ordered::StructFields, value::Value};

/// The selected rows and total row count at one captured cut.
pub async fn visible_rows(
    read: &Read, cut: Cut, files: &Arc<BufferPool>, table: &TableRef, ids: &[EntityId],
) -> Result<(Vec<(EntityId, Arc<StructFields<Value>>)>, u64)> {
    let iids = read.snapshot().iids(table);
    let points = ids.iter().map(|id| (id.clone(), iids.of(id))).collect::<Vec<_>>();
    let count = ReadKey::Count { table: table.clone(), range: CountRange::Present { columns: vec!["_id".into()], valid_at: None } };
    let keys = points.iter().map(|(_, iid)| ReadKey::Point { table: table.clone(), iid: *iid })
        .chain(std::iter::once(count.clone())).collect::<BTreeSet<_>>();
    let budget = UnpublishedBudget::new(Limits { unpublished_bytes: 64 << 20, l0_files_per_table: u32::MAX })?;
    let reads = prefetch(read.head(), files, &keys, cut, &mut budget.admit(0, 0)?).await?;
    let mut rows = Vec::new();
    for (id, iid) in points {
        let history = reads.point(table, iid)?;
        let Some(event) = history.iter().find(|event| event.valid_time.contains(cut.system_time)) else { continue; };
        if let StoredOperation::Put(cells) = &event.operation {
            rows.push((id, Arc::new(cells.clone())));
        }
    }
    let total = reads.count(&count).ok_or_else(|| Anomaly::fault("rtdb/read-set-miss", "The count was not prefetched"))?;
    Ok((rows, total))
}
