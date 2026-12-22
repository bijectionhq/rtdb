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

/// Whether a fresh head keeps the writer's acknowledged end and any settled installation: Lean
/// `Schedule.recoveryAdmits`, bound by the `writer_recovery` link area. Recovery replays only through a head it admits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (acknowledged <= head && match installed { Some(last) => last <= head, None => true }),
))]
fn admits(acknowledged: u64, installed: Option<u64>, head: u64) -> bool {
    acknowledged <= head && match installed { Some(last) => last <= head, None => true }
}

/// Whether a replayed prefix may serve the recovering writer: written under no newer authority, and retaining every
/// position above the writer's acknowledged end. Lean `SeatRecovery.Recovery.prefixAdmits`, bound by the
/// `writer_recovery` link area.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (prefix_epoch <= writer_epoch && floor <= acknowledged + 1),
))]
fn serves(writer_epoch: u64, prefix_epoch: u64, acknowledged: u64, floor: u64) -> bool {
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
/// `installed`, or the end it lost: the larger of the acknowledged end and the installation. Recovery withdraws
/// before replay on the lost end.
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
    if admits(acknowledged, installed, head) {
        Ok(Kept { acknowledged, head })
    } else {
        Err(match installed {
            Some(end) => end.max(acknowledged),
            None => acknowledged,
        })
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

    /// Whether the prefix at `prefix_head` may become the successor's durable state: only the prefix at the serving head
    /// does, so the successor's pipeline starts exactly where the serving check admitted the replay.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (prefix_head == self.ends().1)))]
    pub(super) fn captures(&self, prefix_head: u64) -> bool { prefix_head == self.head }
}
