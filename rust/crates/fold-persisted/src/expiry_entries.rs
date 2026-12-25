//! Reads the entries of an `expires` table, and the ends that the rows show which such entries name.
//!
//! An entry names the key of a row and an end. It belongs to a version of the row that has this end, so whoever judges an entry
//! asks the row. A cell that no reader decodes is told apart from a row without an end.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_columnar::ArrowCell;
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use rtdb_typed::{erase::row_ends::ShownEnd, filter::ValidSelect, model::EXPIRES, seek as index};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    coord::TimedCut, error::{Anomaly, Result}, id::{EntityId, TableRef, TypedRange}, timestamp::Timestamp,
};

use crate::{HeadState, persisted::{KeySeek, seek_projected_with_zone_map, seek_ranges}};

/// The end that a version has. `Err` says that its cell cannot be read, with the refusal of the cell where there is one, and
/// none where the cell holds no instant.
pub fn event_end(event: &EventRef<'_>) -> std::result::Result<Option<i64>, Option<Anomaly>> {
    let Some((field, array, row)) = event.put_column(EXPIRES) else { return Ok(None) };
    let cell = ArrowCell { field, array, row };
    if cell.is_null().map_err(Some)? { return Ok(None); }
    cell.timestamp_micros().map(Some).ok_or(None)
}

/// The keys of `table` in `[from, to)`, at most `wanted`, each with whether a version of it is visible at `cut`.
pub async fn expiry_keys(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef,
    cut: TimedCut, from: &[u8], to: &[u8], wanted: usize,
) -> Result<Vec<(Vec<u8>, bool)>> {
    let end = (!to.is_empty()).then(|| EntityId::Binary(to.to_vec()));
    let range = TypedRange::between(&EntityId::Binary(from.to_vec()), end.as_ref())?;
    let seek = KeySeek { range: &range, reverse: false, wanted: Some(wanted) };
    let mut admission = Admission::read(memory)?;
    // Count every resolved key, including retired ones, so tombstones cannot make a page unbounded.
    let found = seek_ranges(head, buffers, table, cut, &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
    found.entries.into_iter().flatten().map(|(id, events)| match id {
        EntityId::Binary(key) => Ok((key, events.iter().any(|e| matches!(e.operation, StoredOperation::Put(_))))),
        _ => Err(corrupt("A typed expiry index contains a non-binary key")),
    }).collect()
}

/// The ends of the versions that each row of `keys` of the typed table `table` shows at `cut`, whatever valid time they hold for.
/// `head` holds the table resident.
pub async fn shown_ends(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef,
    cut: TimedCut, keys: BTreeSet<Vec<u8>>,
) -> Result<BTreeMap<Vec<u8>, Vec<ShownEnd>>> {
    let ranges = keys.into_iter().map(|key| {
        let (lower, upper) = index::row_point(&key);
        TypedRange::between(&EntityId::Binary(lower), Some(&EntityId::Binary(upper)))
    }).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| KeySeek { range, reverse: false, wanted: Some(1) }).collect();
    let mut admission = Admission::read(memory)?;
    let found = seek_projected_with_zone_map(
        head, buffers, table, cut, &seeks, ValidSelect::All, Timestamp::MIN, &|_| true, None, &mut admission, None, None,
        |event| Ok(Some(match event_end(event) {
            Ok(None) => ShownEnd::Never,
            Ok(Some(at)) => ShownEnd::At(at),
            Err(_) => ShownEnd::Unread,
        })),
        |_| std::mem::size_of::<ShownEnd>(),
    ).await?;
    found.entries.into_iter().flatten().map(|(id, events)| match id {
        EntityId::Binary(key) => Ok((key, events.into_iter().filter_map(|event| event.put).collect())),
        _ => Err(corrupt("A typed table contains a non-binary key")),
    }).collect()
}

fn corrupt(message: &'static str) -> Anomaly { Anomaly::from_code(crate::errors::CORRUPT_PAGE, message) }
