//! Which seal packs a commit makes due, and the evidence that they were kept. Only the evidence calls of
//! `cut_evidence` construct the evidence, so a publication that requires it has awaited the call that kept the packs, for
//! the writer and end it names.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Records per seal pack.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const PACK_RECORDS: u64 = 256;

#[cfg(verus_keep_ghost)]
verus! {
    /// The records of a segment whose records start after `base`, through `end`.
    pub(crate) open spec fn into_segment(end: u64, base: u64) -> u64 {
        if end > base { (end - base) as u64 } else { 0 }
    }

    /// The pack obligations of a commit moving the acknowledged head from `before` to `through` on a segment whose
    /// records start after `base`: the fenced segments' once the seat rolled since `before`, and the seat's own full
    /// packs once the commit crossed a pack boundary.
    pub(crate) open spec fn obligations(before: u64, through: u64, base: u64) -> (bool, bool) {
        (before <= base, into_segment(before, base) / PACK_RECORDS < into_segment(through, base) / PACK_RECORDS)
    }
}

/// The packs a commit that moved a seat's acknowledged head from `before` to `through`, on a segment whose records start
/// after `segment_base`, makes due: the fenced segments' once the seat rolled since `before`, and the seat's own full
/// packs once the commit crossed a pack boundary. Home's writer and every owner writer decide by it (R79 §3.2).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == obligations(before, through, segment_base)))]
pub(crate) fn packs_due(before: u64, through: u64, segment_base: u64) -> (bool, bool) {
    let rolled = before <= segment_base;
    let from = if before > segment_base { before - segment_base } else { 0 };
    let to = if through > segment_base { through - segment_base } else { 0 };
    (rolled, from / PACK_RECORDS < to / PACK_RECORDS)
}

/// How many times the retained-log quota the archive may keep below the history floor before client writes wait.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const KEPT_EVIDENCE_QUOTAS: u64 = 48;

/// Whether a database that keeps `kept` bytes of evidence below its history floor may take client writes under the retained-log
/// quota `quota`. Without a quota nothing is limited.
///
/// The answer is about new writes only. It never lets evidence go: a pack leaves when `Archive::evidence_bound` says that no
/// retry can need it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (quota matches Some(quota) ==> kept < KEPT_EVIDENCE_QUOTAS * quota),
))]
pub(crate) fn evidence_has_room(kept: u64, quota: Option<u64>) -> bool {
    match quota {
        None => true,
        Some(quota) => kept / KEPT_EVIDENCE_QUOTAS < quota,
    }
}

/// The fenced predecessor segments' packs were kept, under the writer at `epoch`.
pub(crate) struct RolledEvidence {
    epoch: u64,
}

/// The seat's own full packs through `through` were kept, or are held by the work that keeps them, under the writer at
/// `epoch`.
pub(crate) struct FullEvidence {
    epoch: u64,
    through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl RolledEvidence {
        pub(crate) closed spec fn writer(self) -> u64 { self.epoch }
    }

    impl FullEvidence {
        pub(crate) closed spec fn covers(self) -> (u64, u64) { (self.epoch, self.through) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RolledEvidence {
    /// Called by the rolled-evidence call once every fenced segment's packs are kept.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.writer() == epoch))]
    pub(super) fn kept(epoch: u64) -> Self { Self { epoch } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.writer()))]
    pub(crate) fn epoch(&self) -> u64 { self.epoch }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FullEvidence {
    /// Called by the full-pack evidence calls once the packs through `through` are kept or their work holds them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.covers() == (epoch, through)))]
    pub(super) fn kept(epoch: u64, through: u64) -> Self { Self { epoch, through } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.covers().0))]
    pub(crate) fn epoch(&self) -> u64 { self.epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.covers().1))]
    pub(crate) fn through(&self) -> u64 { self.through }
}
