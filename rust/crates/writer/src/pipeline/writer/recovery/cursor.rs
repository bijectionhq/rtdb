#![allow(unexpected_cfgs)]

//! The decisions a recovering writer takes on its fresh head, in the order `recover_prefix` takes them.
//! Reservation distance is the same in physical and logical coordinates.
//! The caller maps the head and the selected successor on the same line.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (head < u64::MAX && head + through < current + u64::MAX),
        out matches Some((decided, next)) ==> {
            &&& decided == if through > current { through } else { current }
            &&& next + current == head + decided + 1
            &&& head < next
        },
))]
pub(super) fn after(head: u64, current: u64, through: u64) -> Option<(u64, u64)> {
    let decided = through.max(current);
    let next = head.checked_add(decided - current)?.checked_add(1)?;
    Some((decided, next))
}

/// The end a fresh head lost: the larger of the acknowledged end and a settled installation, when the head falls below
/// it. Recovery withdraws before replay whenever this is `Some`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (acknowledged <= head && (installed matches Some(end) ==> end <= head)),
        out matches Some(protected) ==> head < protected
            && (protected == acknowledged || installed == Some(protected))
            && acknowledged <= protected
            && (installed matches Some(end) ==> end <= protected),
))]
pub(super) fn lost(acknowledged: u64, installed: Option<u64>, head: u64) -> Option<u64> {
    let protected = match installed {
        Some(end) => end.max(acknowledged),
        None => acknowledged,
    };
    if head < protected { Some(protected) } else { None }
}

/// Whether a replayed prefix may serve the recovering writer: written under no newer authority, and retaining every
/// position above the writer's acknowledged end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix_epoch <= writer_epoch && floor <= acknowledged + 1),
))]
pub(super) fn serves(writer_epoch: u64, prefix_epoch: u64, acknowledged: u64, floor: u64) -> bool {
    prefix_epoch <= writer_epoch && floor <= acknowledged.saturating_add(1)
}

/// A fresh head that keeps the writer's acknowledged end and any settled installation. Only [`kept`] forms it, so the
/// replay a recovering writer runs through its head follows the loss check.
pub(super) struct Kept {
    acknowledged: u64,
    head: u64,
}

/// A kept head whose replayed prefix may serve the recovering writer. Only [`Kept::serving`] forms it, and the successor
/// takes its acknowledged end and cursor from it alone.
pub(super) struct Serving {
    acknowledged: u64,
    head: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Kept {
        pub(super) closed spec fn ends(self) -> (u64, u64) { (self.acknowledged, self.head) }
    }

    impl Serving {
        pub(super) closed spec fn ends(self) -> (u64, u64) { (self.acknowledged, self.head) }
    }
}

/// The fresh head `head` kept by a writer that acknowledged through `acknowledged` and settled an installation through
/// `installed`, or the end it lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Ok) == (acknowledged <= head && (installed matches Some(end) ==> end <= head)),
        out matches Ok(kept) ==> kept.ends() == (acknowledged, head),
        out matches Err(protected) ==> head < protected
            && (protected == acknowledged || installed == Some(protected))
            && acknowledged <= protected
            && (installed matches Some(end) ==> end <= protected),
))]
pub(super) fn kept(acknowledged: u64, installed: Option<u64>, head: u64) -> Result<Kept, u64> {
    match lost(acknowledged, installed, head) {
        Some(protected) => Err(protected),
        None => Ok(Kept { acknowledged, head }),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kept {
    /// The kept head, which the writer replays through.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends().1))]
    pub(super) fn head(&self) -> u64 { self.head }

    /// Serves the prefix replayed through `prefix_head`, written under `prefix_epoch` with its floor at `floor`, only
    /// when the replay reached exactly the kept head and the writer at `writer_epoch` may serve it. Every receipt a
    /// successor's retry reads then lies in a state that holds each position the fresh head keeps.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (prefix_head == self.ends().1 && prefix_epoch <= writer_epoch
                && floor <= self.ends().0 + 1),
            out matches Some(serving) ==> serving.ends() == self.ends(),
    ))]
    pub(super) fn serving(self, writer_epoch: u64, prefix_epoch: u64, prefix_head: u64, floor: u64) -> Option<Serving> {
        if prefix_head == self.head && serves(writer_epoch, prefix_epoch, self.acknowledged, floor) {
            Some(Serving { acknowledged: self.acknowledged, head: self.head })
        } else {
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Serving {
    /// The successor's acknowledged end: the kept head.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.ends().1))]
    pub(super) fn head(&self) -> u64 { self.head }
}
