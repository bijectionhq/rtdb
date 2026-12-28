//! Reads the entries of an `expires` table, and the ends that the rows show which such entries name.
//!
//! An entry names the key of a row and an end. It belongs to a version of the row that has this end, so whoever judges an entry
//! asks the row. A cell that no reader decodes is told apart from a row without an end.

#[path = "expiry_entries_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expiry_entries_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::Admission;
use rtdb_columnar::ArrowCell;
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use rtdb_domain::row_ends::ShownEnd;
use rtdb_typed_model::{filter::ValidSelect, seek as index};
use rtdb_schema::model::EXPIRES;
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::coord::TimedCut;
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::{EntityId, TableRef, TypedRange}};

use crate::{HeadState, persisted::{KeySeek, seek_projected_with_zone_map, seek_ranges}};
use expiry_entries_step::{EndSeen, end_seen, is_bounded, page_bound, row_bound, stated_end, states_end, typed_key, visible_with};

/// The end that a version has. `Err` says that its cell cannot be read, with the refusal of the cell where there is one, and
/// none where the cell holds no instant.
pub fn event_end(event: &EventRef<'_>) -> std::result::Result<Option<i64>, Option<Anomaly>> {
    let Some((field, array, row)) = event.put_column(EXPIRES) else { return Ok(None) };
    let cell = ArrowCell { field, array, row };
    if !states_end(cell.is_null().map_err(Some)?) { return Ok(None); }
    stated_end(cell.timestamp_micros()).map_err(|()| None)
}

fn shown_end(event: &EventRef<'_>) -> ShownEnd {
    match end_seen(event_end(event)) {
        EndSeen::Never => ShownEnd::Never,
        EndSeen::At(at) => ShownEnd::At(at),
        EndSeen::Unread => ShownEnd::Unread,
    }
}

/// The bytes of the key of a typed index. `refused` says what is wrong with an index that holds another one.
fn binary_key(id: EntityId, refused: &'static str) -> Result<Vec<u8>> {
    let key = match id { EntityId::Binary(key) => Some(key), _ => None };
    typed_key(key).map_err(|()| corrupt(refused))
}

fn is_put(event: &StoredEvent) -> bool { matches!(event.operation, StoredOperation::Put(_)) }

/// The keys in `[from, to)`, without an upper end where `to` is empty.
fn key_range(from: &[u8], to: &[u8]) -> Result<TypedRange> {
    let end = is_bounded(to.len()).then(|| EntityId::Binary(to.to_vec()));
    TypedRange::between(&EntityId::Binary(from.to_vec()), end.as_ref())
}

fn row_range(key: Vec<u8>) -> Result<TypedRange> {
    let (lower, upper) = index::row_point(&key);
    TypedRange::between(&EntityId::Binary(lower), Some(&EntityId::Binary(upper)))
}

/// The keys of `table` in `[from, to)`, at most `wanted`, each with whether a version of it is visible at `cut`.
pub async fn expiry_keys(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef,
    cut: TimedCut, from: &[u8], to: &[u8], wanted: usize,
) -> Result<Vec<(Vec<u8>, bool)>> {
    let range = key_range(from, to)?;
    let seek = KeySeek { range: &range, reverse: false, wanted: page_bound(wanted) };
    let mut admission = Admission::read(memory)?;
    // Count every resolved key, including retired ones, so tombstones cannot make a page unbounded.
    let found = seek_ranges(head, buffers, table, cut, &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
    found.entries.into_iter().flatten().map(|(id, events)| {
        let key = binary_key(id, "A typed expiry index contains a non-binary key")?;
        Ok((key, events.iter().fold(false, |visible, event| visible_with(visible, is_put(event)))))
    }).collect()
}

/// The ends of the versions that each row of `keys` of the typed table `table` shows at `cut`, whatever valid time they hold for.
/// `head` holds the table resident.
pub async fn shown_ends(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &TableRef,
    cut: TimedCut, keys: BTreeSet<Vec<u8>>,
) -> Result<BTreeMap<Vec<u8>, Vec<ShownEnd>>> {
    let ranges = keys.into_iter().map(row_range).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| KeySeek { range, reverse: false, wanted: row_bound() }).collect();
    let mut admission = Admission::read(memory)?;
    let found = seek_projected_with_zone_map(
        head, buffers, table, cut, &seeks, ValidSelect::All, Timestamp::MIN, &|_| true, None, &mut admission, None, None,
        |event| Ok(Some(shown_end(event))),
        |_| std::mem::size_of::<ShownEnd>(),
    ).await?;
    found.entries.into_iter().flatten().map(|(id, events)| {
        let key = binary_key(id, "A typed table contains a non-binary key")?;
        Ok((key, events.into_iter().filter_map(|event| event.put).collect()))
    }).collect()
}

fn corrupt(message: &'static str) -> Anomaly { Anomaly::from_code(crate::errors::CORRUPT_PAGE, message) }

/// The storage key of a typed row with a recorded expiry.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct RowAddress {
    pub table: rtdb_storage_encoding::id::TableRef,
    pub row_key: Vec<u8>,
}

/// Ordered by time across all folded expiry tables.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct ExpiryDeadline {
    pub at_micros: i64,
    pub row: RowAddress,
}

impl ExpiryDeadline {
    pub fn row(row: RowAddress, at_micros: i64) -> Self { Self { at_micros, row } }
}
