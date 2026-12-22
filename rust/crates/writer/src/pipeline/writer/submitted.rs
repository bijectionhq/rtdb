//! The writer's prepared append and the entry it lends for staged promotion.

#![allow(unexpected_cfgs)]

use super::{Admission, Arc, BTreeMap, Entry, Lsn, Record, Timestamp, Version};
use crate::acknowledged::{self, Frame};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Append {
    pub(super) witness_ceiling: Option<i64>,
    pub(super) decided_wall_us: Option<i64>,
    pub(super) genesis: Option<rtdb_tx::log_entry::GenesisAppend>,
    pub(super) idle_time: Option<rtdb_log::segment_log::IdleTimeSample>,
    /// The version the grant gave the frame, which its entry carries to the append (SHARD-v1 A17).
    pub(in crate::pipeline) version: Version,
    /// The log position the frame is appended at: today the stream's position of `version`, checked again at append.
    pub(in crate::pipeline) at: Lsn,
    pub(in crate::pipeline) entry: Entry<Record>,
    /// Rows removed by this control decision's head transition.
    pub(super) head_removals: rtdb_row_deadlines::RowRemovals,
    /// What the restore this record decides returns the row deadlines to, reserved with the record.
    pub(super) rewind: Option<Arc<rtdb_row_deadlines::RestoredDeadlines>>,
    pub(super) automatic_expiries: BTreeMap<rtdb_row_deadlines::ExpiryDeadline, bool>,
    pub(super) reaction_edits: bool,
    pub(super) reaction_receipts: Option<Arc<rtdb_fold_persisted::history::IndexHead>>,
    /// An earlier automatic deadline armed by the exact acknowledged record.
    pub(super) armed_expiry_micros: Option<i64>,
    pub(in crate::pipeline) admit_before: Option<Timestamp>,
    /// Every chain ledger's mark the decision read, an ancestor absent reading as never published (§2.10-H.19 G8).
    pub(super) family_mask_read: rtdb_fold_core::erasure::LedgerMark,
    /// True when the staged transaction is a plain SQL put with no removals, adapter frame,
    /// automatic expiries, or reaction retirements, allowing `DeadlineBatch::from_writes` to skip
    /// re-decoding `TxBatch` when no reaction enrollments are active.
    pub(super) skip_deadline_decode: bool,
    /// Deferred `TxBatch` protobuf encoding and SHA-256 binding digest, materialized in parallel inside `encode_group`.
    pub(super) deferred_entry: Option<rtdb_tx::replay::DeferredEntry>,
    /// In-memory resolved transaction for this append, avoiding redundant `TxBatch` protobuf decodes on the write path.
    pub(super) staged_tx: Option<Arc<rtdb_tx::transact::ResolvedTransact>>,
    /// The unpublished bytes this batch reserved at admission, released once it applies.
    pub(in crate::pipeline) _admission: Option<Admission>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Append {
        pub(crate) closed spec fn opened(self) -> (Lsn, Version, Entry<Record>) {
            (self.at, self.version, self.entry)
        }

        pub(crate) closed spec fn replacing(self, entry: Entry<Record>) -> Self {
            Append { entry, ..self }
        }
    }
}

impl Append {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.opened().0.0, self.opened().2.epoch.0),
    ))]
    pub(super) fn stamp(&self) -> (u64, u64) { (self.at.0, self.entry.epoch.0) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            old(self).opened() == (out.0, out.1, *out.2),
            final(self).opened() == (out.0, out.1, *final(out.2)),
            *final(self) == old(self).replacing(*final(out.2)),
            *final(out.2) == *out.2 ==> *final(self) == *old(self),
    ))]
    pub(crate) fn promotion_entry(&mut self) -> (Lsn, Version, &mut Entry<Record>) {
        (self.at, self.version, &mut self.entry)
    }
}

/// Binds the log's settled head to exactly this prepared interval, reading each position and writer epoch
/// from the append and its own entry. `records` are the records the log settled through `head`: each must be the one
/// sealed from the frame at its place, so the entry acknowledged is the entry judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(model): Ghost<spec_fn(R) -> (u64, [u8; 32])>
    requires acknowledged::reads(records@, read, model),
    ensures
        out.is_some() == (frames@.len() == records@.len()
            && (forall|i: int| 0 <= i < frames@.len() ==>
                model(#[trigger] records@[i]) == (frames@[i].write.opened().0.0, frames@[i].commit))
            && head.0 == cut.through && 0 < frames@.len() <= cut.through
            && forall|i: int| 0 <= i < frames@.len() ==> {
                &&& (#[trigger] frames@[i]).write.opened().0.0 + frames@.len() == cut.through + i + 1
                &&& frames@[i].write.opened().2.epoch.0 == cut.epoch
            }),
        out matches Some(batch) ==> batch.cut_value() == cut
            && batch.frame_values() == frames@ && batch.tail_bytes() == tail@,
))]
pub(super) fn bind_settled<R, Read: Fn(&R) -> (u64, [u8; 32])>(
    cut: acknowledged::Cut, head: Lsn, frames: Vec<Frame<Append>>, tail: [u8; 32], records: &[R], read: Read,
) -> Option<acknowledged::Acknowledged<Append>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost stamps = Seq::new(frames@.len(), |i: int|
            (frames@[i].write.opened().0.0, frames@[i].write.opened().2.epoch.0));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < frames@.len() implies stamps[i]
            == ((#[trigger] frames@[i]).write.opened().0.0, frames@[i].write.opened().2.epoch.0) by {}
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(stamps), Ghost(model) }
    let same = acknowledged::stored(frames.as_slice(), records, Append::stamp, read);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(same == (frames@.len() == records@.len() && forall|i: int| 0 <= i < frames@.len() ==>
            model(#[trigger] records@[i]) == (frames@[i].write.opened().0.0, frames@[i].commit)));
    }
    if !same { return None; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(stamps) }
    acknowledged::bind(cut, head.0, frames, tail, Append::stamp)
}
