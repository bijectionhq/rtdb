//! The writer's prepared append and the entry it lends for staged promotion.

#![allow(unexpected_cfgs)]

use super::{Admission, Arc, BTreeMap, Entry, Lsn, Record, Timestamp, Version, WriterEpoch};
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
    pub(super) rewind: Option<Arc<rtdb_row_deadline_store::RestoredDeadlines>>,
    pub(super) automatic_expiries: BTreeMap<rtdb_row_deadlines::ExpiryDeadline, bool>,
    /// Whether the request can declare or withdraw a change interest.
    pub(super) interest_edits: bool,
    /// The places of instant series that lost a sample to this transaction's erase. Its effects name none of them.
    pub(super) erased_series: std::collections::BTreeSet<(rtdb_value::id::TableRef, Vec<u8>)>,
    /// The rows that this transaction's erase leaves without a version although it ends none that was visible.
    pub(super) emptied_rows: std::collections::BTreeSet<rtdb_history::row_deadline::RowAddress>,
    /// What the lineage mask of this record takes from the places that interests follow.
    pub(super) masked: super::row_deadlines::MaskedPlaces,
    /// An earlier automatic deadline armed by the exact acknowledged record.
    pub(super) armed_expiry_micros: Option<i64>,
    pub(in crate::pipeline) admit_before: Option<Timestamp>,
    /// When a collector may take the objects that the record names. The keepers refuse the record from then on.
    pub(super) claim_end: Option<Timestamp>,
    /// Every chain ledger's mark the decision read, an ancestor absent reading as never published (§2.10-H.19 G8).
    pub(super) family_mask_read: rtdb_fold_core::erasure::LedgerMark,
    /// True when the staged transaction is a plain SQL put with no removals, adapter frame
    /// or automatic expiries, allowing `DeadlineBatch::from_writes` to skip
    /// re-decoding `TxBatch` when no interest is declared.
    pub(super) skip_deadline_decode: bool,
    /// The transaction this append records, with its body until the frame takes it. `entry.sections` is empty until then.
    pub(in crate::pipeline) decision: Option<crate::speculation::HeadDecision>,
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

    /// The append's position holds the version its grant gave it, on the line `offset`.
    pub(crate) open spec fn placed(write: Append, offset: i64) -> bool {
        write.opened().0.0 + offset == write.opened().1.0
    }
}

impl Append {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.opened().0, self.opened().2.epoch),
    ))]
    pub(super) fn stamp(&self) -> (Lsn, WriterEpoch) { (self.at, self.entry.epoch) }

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

/// Whether every frame's position holds its granted version on the line `offset`. The writer asks the same before it seals a
/// frame. Asked again here, a version of the group names the entry at its own position, whatever the caller prepared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < frames@.len() ==> placed((#[trigger] frames@[i]).write, offset)),
))]
fn on_line(frames: &[Frame<Append>], offset: i64) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= frames@.len(),
            forall|j: int| 0 <= j < i ==> placed((#[trigger] frames@[j]).write, offset),
        decreases frames@.len() - i,
    ))]
    while i < frames.len() {
        let write = &frames[i].write;
        if write.at.0 as i128 + offset as i128 != write.version.0 as i128 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!placed(frames@[i as int].write, offset)); }
            return false;
        }
        i += 1;
    }
    true
}

/// Binds the log's settled head to exactly this prepared interval, reading each position and writer epoch
/// from the append and its own entry. `records` are the records the log settled through `head`: each must be the one
/// sealed from the frame at its place, so the entry acknowledged is the entry judged. Each frame must also hold its granted
/// version on the cut's own line.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < records@.len() ==> #[trigger] call_requires(read, (&records@[i],)),
    ensures
        forall|model: acknowledged::RecordReader<R>| #[trigger] acknowledged::reads(records@, read, model) ==>
            out.is_some() == (frames@.len() == records@.len()
                && (forall|i: int| 0 <= i < frames@.len() ==>
                    model(#[trigger] records@[i]) == (frames@[i].write.opened().0, frames@[i].commit))
                && head == cut.through && 0 < frames@.len() <= cut.through.0
                && forall|i: int| 0 <= i < frames@.len() ==> {
                    &&& (#[trigger] frames@[i]).write.opened().0.0 + frames@.len() == cut.through.0 + i + 1
                    &&& frames@[i].write.opened().2.epoch == cut.epoch
                    &&& placed(frames@[i].write, cut.offset)
                }),
        out matches Some(batch) ==> batch.cut_value() == cut
            && batch.frame_values() == frames@ && batch.tail_bytes() == tail@,
))]
pub(super) fn bind_settled<R, Read: Fn(&R) -> (Lsn, [u8; 32])>(
    cut: acknowledged::Cut, head: Lsn, frames: Vec<Frame<Append>>, tail: [u8; 32], records: &[R], read: Read,
) -> Option<acknowledged::Acknowledged<Append>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost stamps = Seq::new(frames@.len(), |i: int|
            (frames@[i].write.opened().0, frames@[i].write.opened().2.epoch));
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < frames@.len() implies stamps[i]
            == ((#[trigger] frames@[i]).write.opened().0, frames@[i].write.opened().2.epoch) by {}
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(stamps) }
    let same = acknowledged::stored(frames.as_slice(), records, Append::stamp, read);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|model: acknowledged::RecordReader<R>| #[trigger] acknowledged::reads(records@, read, model) implies
            same == (frames@.len() == records@.len() && forall|i: int| 0 <= i < frames@.len() ==>
                model(#[trigger] records@[i]) == (frames@[i].write.opened().0, frames@[i].commit)) by {}
    }
    if !same { return None; }
    if !on_line(frames.as_slice(), cut.offset) { return None; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(stamps) }
    acknowledged::bind(cut, head, frames, tail, Append::stamp)
}
