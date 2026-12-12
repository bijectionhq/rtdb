//! Automatic expiry for the unsharded writer, and the arming clock a shard's sweep timer reads (SHARD-v2 R69: every owner
//! nominates from its own ordered deadline index; no owner walks a head's expiry index to serve).

mod owner;
pub(super) use owner::OwnerExpiry;

use std::sync::Arc;

use rtdb_fold_persisted::{
    catalog::Admission,
    HeadState,
    persisted::{KeySeek, seek_ranges},
};
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_unit_store::cache::BufferPool;
use rtdb_typed::seek as index;
use rtdb_value::{
    error::{Anomaly, Result},
    id::{EntityId, TableRef, TypedRange},
};

use super::WriterCore;

/// Reads the wall in microseconds, to arm a timer and bound what a pass nominates; no decision reads it (SHARD-v2 §6). A
/// shard holds this reading and never the wall clock itself.
pub type ArmingClock = Arc<dyn Fn() -> i64 + Send + Sync>;

impl WriterCore {
    /// The arming clock of the shards this writer runs: this node's wall.
    pub fn arming_clock(&self) -> ArmingClock {
        let wall = Arc::clone(&self.options.wall);
        Arc::new(move || wall.now().as_micros())
    }
}

/// Delay before retrying a failed seek/append or checking a keeper clock behind the local wall clock.
pub const CLOCK_RETRY_MICROS: i64 = 1_000_000;

pub fn expiry_indexes(head: &HeadState) -> impl Iterator<Item = &TableRef> {
    let snapshot = head.snapshot();
    head.meta.tables(head.cut().basis)
        .map(|(table, _)| table)
        .filter(move |table| index::expiry_table(table).is_some() && (
            snapshot.iter_segments(table).next().is_some()
                || head.catalog().flushed(table).is_some()
                || !snapshot.trie_entries(table).is_empty()
        ))
}

pub(super) fn has_expiry_indexes(head: &HeadState, cut: rtdb_value::coord::TimedCut) -> bool {
    head.meta.tables(cut.basis).any(|(table, _)| index::expiry_table(table).is_some())
}

async fn expiry_keys(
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

pub fn sweep_error(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::EXPIRY_SWEEP, message)
}
