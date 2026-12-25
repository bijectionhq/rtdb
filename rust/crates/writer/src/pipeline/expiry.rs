//! Automatic expiry for the unsharded writer, and the arming clock a shard's sweep timer reads (SHARD-v2 R69: every owner
//! nominates from its own ordered deadline index; no owner walks a head's expiry index to serve).

mod invitation;
mod invitation_step;
mod owner;
pub use invitation::ExpiryInvitation;
pub(super) use owner::{OwnerExpiry, STUCK_RETRY, never_fits};

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::Admission;
use rtdb_fold_persisted::{HeadState, persisted::{KeySeek, seek_projected_with_zone_map, seek_ranges}};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_unit_store::cache::BufferPool;
use rtdb_typed::{erase::row_ends::ShownEnd, filter::ValidSelect, seek as index};
use rtdb_value::{
    error::{Anomaly, Result},
    id::{EntityId, TableRef, TypedRange},
    timestamp::Timestamp,
};

use super::WriterCore;

impl WriterCore {
}

/// Delay before retrying a failed seek/append or checking a keeper clock behind the local wall clock.
pub(super) const CLOCK_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

pub fn expiry_indexes(head: &HeadState) -> impl Iterator<Item = &TableRef> {
    let snapshot = head.snapshot();
    head.meta.tables(head.cut().basis)
        .map(|(table, _)| table)
        .filter(move |table| index::expiry_table(table).is_some() && (
            snapshot.iter_segments(table).next().is_some()
                || head.catalog().flushed(table).is_some()
                || snapshot.trie_catalog().has_current_tries(table)
        ))
}

pub(super) fn has_expiry_indexes(head: &HeadState, cut: rtdb_value::coord::TimedCut) -> bool {
    head.meta.tables(cut.basis).any(|(table, _)| index::expiry_table(table).is_some())
}

/// The keys of `table` in `[from, to)`, at most `wanted`, each with whether a version of it is visible at `cut`.
pub(super) async fn expiry_keys(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>, table: &TableRef,
    cut: rtdb_value::coord::TimedCut, from: &[u8], to: &[u8], wanted: usize,
) -> Result<Vec<(Vec<u8>, bool)>> {
    let end = (!to.is_empty()).then(|| EntityId::Binary(to.to_vec()));
    let range = TypedRange::between(&EntityId::Binary(from.to_vec()), end.as_ref())?;
    let seek = KeySeek { range: &range, reverse: false, wanted: Some(wanted) };
    let mut admission = Admission::read(memory)?;
    // Count every resolved key, including retired ones, so tombstones cannot make a page unbounded.
    let found = seek_ranges(head, buffers, table, cut, &[seek], &|_: &[StoredEvent]| true, &mut admission).await?;
    found.entries.into_iter().flatten().map(|(id, events)| match id {
        EntityId::Binary(key) => Ok((key, events.iter().any(|e| matches!(e.operation, StoredOperation::Put(_))))),
        _ => Err(sweep_error("A typed expiry index contains a non-binary key")),
    }).collect()
}

/// The ends of the versions that each row of `keys` of the typed table `table` shows at `cut`, whatever valid time they hold for.
/// `head` holds the table resident.
pub(super) async fn shown_ends(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<rtdb_budget::memory::MemoryBudget>, table: &TableRef,
    cut: rtdb_value::coord::TimedCut, keys: BTreeSet<Vec<u8>>,
) -> Result<BTreeMap<Vec<u8>, Vec<ShownEnd>>> {
    let ranges = keys.into_iter().map(|key| {
        let (lower, upper) = index::row_point(&key);
        TypedRange::between(&EntityId::Binary(lower), Some(&EntityId::Binary(upper)))
    }).collect::<Result<Vec<_>>>()?;
    let seeks: Vec<_> = ranges.iter().map(|range| KeySeek { range, reverse: false, wanted: Some(1) }).collect();
    let mut admission = Admission::read(memory)?;
    let found = seek_projected_with_zone_map(
        head, buffers, table, cut, &seeks, ValidSelect::All, Timestamp::MIN, &|_| true, None, &mut admission, None, None,
        |event| Ok(Some(match rtdb_tx::typed::cells::event_expiry(event) {
            Ok(None) => ShownEnd::Never,
            Ok(Some(at)) => ShownEnd::At(at),
            Err(_) => ShownEnd::Unread,
        })),
        |_| std::mem::size_of::<ShownEnd>(),
    ).await?;
    found.entries.into_iter().flatten().map(|(id, events)| match id {
        EntityId::Binary(key) => Ok((key, events.into_iter().filter_map(|event| event.put).collect())),
        _ => Err(sweep_error("A typed table contains a non-binary key")),
    }).collect()
}

pub fn sweep_error(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::EXPIRY_SWEEP, message)
}
