//! The writer's prepared append and the entry it lends for staged promotion.

#![allow(unexpected_cfgs)]

use rtdb_catalog::Admission;
use rtdb_format_keys::log_record::ContinuingRecord as Record;
pub(crate) use rtdb_tx::record_codec::Entry;
use rtdb_storage_encoding::coord::{Lsn, Version, WriterEpoch};
use rtdb_value::timestamp::Timestamp;
use crate::acknowledged::{self, Frame};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
type DefaultFork = rtdb_history::lineage::ForkedBirth;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
type DefaultFork = crate::ForkedBirth;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
type DefaultSections = rtdb_history::Entry;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
type DefaultSections = crate::Sections;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
type DefaultWitness = rtdb_tx::record_codec::FoldedWitness;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
type DefaultWitness = crate::FoldedWitness;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
type DefaultCoordinates = rtdb_frame_evidence::frame_header::FrameCoordinates;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
type DefaultCoordinates = crate::FrameCoordinates;

pub(crate) struct Append<
    D,
    G = rtdb_tx::log_entry::GenesisAppend,
    Rec = Record,
    F = DefaultFork,
    S = DefaultSections,
    W = DefaultWitness,
    C = DefaultCoordinates,
    A = Admission,
> {
    pub(crate) genesis: Option<G>,
    /// The version the grant gave the frame, which its entry carries to the append (SHARD-v1 A17).
    pub(crate) version: Version,
    /// The log position the frame is appended at: today the stream's position of `version`, checked again at append.
    pub(crate) at: Lsn,
    pub(crate) entry: Entry<Rec, F, S, W, C>,
    /// An earlier automatic deadline armed by the exact acknowledged record.
    pub(crate) armed_expiry_micros: Option<i64>,
    pub(crate) admit_before: Option<Timestamp>,
    /// When a collector may take the objects that the record names. The writer sends no record, and acknowledges none, from
    /// then on.
    pub(crate) claim_end: Option<Timestamp>,
    /// Every chain ledger's mark the decision read, an ancestor absent reading as never published (§2.10-H.19 G8).
    pub(crate) family_mask_read: rtdb_fold_core::erasure::LedgerMark,
    /// The transaction this append records, with its body until the frame takes it. `entry.sections` is empty until then.
    pub(crate) decision: Option<D>,
    /// The unpublished bytes this batch reserved at admission, released once it applies.
    pub(crate) _admission: Option<A>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<D, G, Rec, F, S, W, C, A> Append<D, G, Rec, F, S, W, C, A> {
        pub(crate) closed spec fn opened(self) -> (Lsn, Version, Entry<Rec, F, S, W, C>) {
            (self.at, self.version, self.entry)
        }

        pub(crate) closed spec fn replacing(self, entry: Entry<Rec, F, S, W, C>) -> Self {
            Append { entry, ..self }
        }
    }

    /// The append's position holds the version its grant gave it, on the line `offset`.
    pub(crate) open spec fn placed<D, G, Rec, F, S, W, C, A>(
        write: Append<D, G, Rec, F, S, W, C, A>, offset: i64,
    ) -> bool {
        write.opened().0.0 + offset == write.opened().1.0
    }
}

impl<D, G, Rec, F, S, W, C, A> Append<D, G, Rec, F, S, W, C, A> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.opened().0, self.opened().2.epoch),
    ))]
    pub(crate) fn stamp(&self) -> (Lsn, WriterEpoch) { (self.at, self.entry.epoch) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            old(self).opened() == (out.0, out.1, *out.2),
            final(self).opened() == (out.0, out.1, *final(out.2)),
            *final(self) == old(self).replacing(*final(out.2)),
            *final(out.2) == *out.2 ==> *final(self) == *old(self),
    ))]
    pub(crate) fn promotion_entry(&mut self) -> (Lsn, Version, &mut Entry<Rec, F, S, W, C>) {
        (self.at, self.version, &mut self.entry)
    }
}

/// Whether every frame's position holds its granted version on the line `offset`. The writer asks the same before it seals a
/// frame. Asked again here, a version of the group names the entry at its own position, whatever the caller prepared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (forall|i: int| 0 <= i < frames@.len() ==> placed((#[trigger] frames@[i]).write, offset)),
))]
fn on_line<D, G, Rec, F, S, W, C, A>(frames: &[Frame<Append<D, G, Rec, F, S, W, C, A>>], offset: i64) -> bool {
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
                    model(#[trigger] records@[i]) == (frames@[i].write.opened().0, frames@[i].digest))
                && head == cut.through && 0 < frames@.len() <= cut.through.0
                && forall|i: int| 0 <= i < frames@.len() ==> {
                    &&& (#[trigger] frames@[i]).write.opened().0.0 + frames@.len() == cut.through.0 + i + 1
                    &&& frames@[i].write.opened().2.epoch == cut.epoch
                    &&& placed(frames@[i].write, cut.offset)
                }),
        out matches Some(batch) ==> batch.cut_value() == cut
            && batch.frame_values() == frames@ && batch.tail_bytes() == tail@,
))]
pub(crate) fn bind_settled<D, G, Rec, F, S, W, C, A, R, Read: Fn(&R) -> (Lsn, [u8; 32])>(
    cut: acknowledged::Cut, head: Lsn, frames: Vec<Frame<Append<D, G, Rec, F, S, W, C, A>>>, tail: [u8; 32],
    records: &[R], read: Read,
) -> Option<acknowledged::Acknowledged<Append<D, G, Rec, F, S, W, C, A>>> {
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
                model(#[trigger] records@[i]) == (frames@[i].write.opened().0, frames@[i].digest)) by {}
    }
    if !same { return None; }
    if !on_line(frames.as_slice(), cut.offset) { return None; }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(stamps) }
    acknowledged::bind(cut, head, frames, tail, Append::stamp)
}
