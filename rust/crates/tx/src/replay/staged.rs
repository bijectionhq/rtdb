//! The frames of one acknowledged group beside the decisions they were sealed from, and the rows the group may install.
//! A decision carries the rows staged from it, so no frame names rows of its own.

#![allow(unexpected_cfgs)]

use super::{Arc, Binding, DbHead, Lsn, Record, ResolvedTransact, StagedBatch, StagedWrite};
use crate::record_codec::Entry;
#[cfg(verus_keep_ghost)]
use {crate::transact::judged::staged_from, vstd::prelude::*};

/// A writer's staged application and the acknowledged frame it proposes to promote.
pub struct StagedFrame<'a, E = Entry<Record>, R = ResolvedTransact, W = StagedWrite, B = Binding, H = DbHead> {
    pub at: Lsn,
    pub entry: &'a mut E,
    pub charge: u64,
    pub batch: &'a StagedBatch<R, W, B>,
    pub meta: &'a Arc<H>,
}

/// The staged rows a group installs: one write for each frame, in frame order. Only [`bound`] forms it, so every frame of
/// the group, not only its last one, carries exactly the sections its own decision emitted, and each write was staged from
/// that decision.
pub(crate) struct BoundRows<'a, W = StagedWrite> {
    writes: Vec<&'a W>,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub type BatchMatcher<E = Entry<Record>, R = ResolvedTransact, W = StagedWrite, B = Binding> =
        spec_fn(StagedBatch<R, W, B>, E) -> bool;

    pub open spec fn matches_frames<'a, E, R, W, B, H, Matches: Fn(&StagedFrame<'a, E, R, W, B, H>) -> bool>(
        frames: Seq<StagedFrame<'a, E, R, W, B, H>>, matches: Matches, model: BatchMatcher<E, R, W, B>,
    ) -> bool {
        forall|i: int, same: bool| 0 <= i < frames.len()
            && #[trigger] call_ensures(matches, (&frames[i],), same)
            ==> same == model(*frames[i].batch, *frames[i].entry)
    }

    impl<'a, W> BoundRows<'a, W> {
        pub(crate) closed spec fn rows(&self) -> Seq<&'a W> { self.writes@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, W> BoundRows<'a, W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.rows()))]
    pub(crate) fn as_slice(&self) -> &[&'a W] { self.writes.as_slice() }
}

/// Lends each frame's own staged rows when every frame's entry matches the decision beside it and that decision still holds
/// the rows staged from it. `matches` compares the entry's exact sections with those the decision emitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|i: int| 0 <= i < frames@.len() ==> #[trigger] call_requires(matches, (&frames@[i],)),
    ensures
        forall|model: BatchMatcher<E, R, W, B>| #[trigger] matches_frames(frames@, matches, model) ==>
            (out.is_some() == forall|i: int| 0 <= i < frames@.len() ==>
                (#[trigger] frames@[i]).batch.current() && model(*frames@[i].batch, *frames@[i].entry)),
        out matches Some(bound) ==> bound.rows().len() == frames@.len()
            && forall|i: int| 0 <= i < frames@.len() ==> *(#[trigger] bound.rows()[i]) == *frames@[i].batch.staged()
                && staged_from(frames@[i].batch.record(), frames@[i].batch.staged()),
))]
pub(super) fn bound<'a, E, R, W, B, H, Matches: Fn(&StagedFrame<'a, E, R, W, B, H>) -> bool>(
    frames: &[StagedFrame<'a, E, R, W, B, H>], matches: Matches,
) -> Option<BoundRows<'a, W>> {
    let mut writes: Vec<&'a W> = Vec::with_capacity(frames.len());
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= frames@.len(),
            writes@.len() == i,
            forall|j: int| 0 <= j < frames@.len() ==> #[trigger] call_requires(matches, (&frames@[j],)),
            forall|model: BatchMatcher<E, R, W, B>| #[trigger] matches_frames(frames@, matches, model) ==>
                forall|j: int| 0 <= j < i ==>
                    (#[trigger] frames@[j]).batch.current() && model(*frames@[j].batch, *frames@[j].entry),
            forall|j: int| 0 <= j < i ==> *(#[trigger] writes@[j]) == *frames@[j].batch.staged()
                && staged_from(frames@[j].batch.record(), frames@[j].batch.staged()),
        decreases frames@.len() - i,
    ))]
    while i < frames.len() {
        let frame = &frames[i];
        let same = matches(frame);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(matches, (&frames@[i as int],), same));
            assert forall|model: BatchMatcher<E, R, W, B>| #[trigger] matches_frames(frames@, matches, model) implies
                same == model(*frames@[i as int].batch, *frames@[i as int].entry) by {
            }
        }
        if !same { return None; }
        let Some(write) = frame.batch.installable() else { return None; };
        let write: &W = write;
        writes.push(write);
        i += 1;
    }
    Some(BoundRows { writes })
}
