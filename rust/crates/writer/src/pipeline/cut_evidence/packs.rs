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

/// How many times the retained-log quota the archive may keep below the history floor before client writes other than erasures wait.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const KEPT_EVIDENCE_QUOTAS: u64 = 48;

/// Whether a database that keeps `kept` bytes of evidence below its history floor may take any client write under the
/// retained-log quota `quota`. Without a quota nothing is limited.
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

/// How many erasure records a database may append while the evidence below its floor is at the limit.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ERASURE_RESERVE_RECORDS: u64 = 1 << 24;

#[cfg(verus_keep_ghost)]
verus! {
    /// Lean `RTDB.Writer.LogHeadroom.past`.
    pub(crate) open spec fn past(room: bool, erasures: Option<u64>, spent: u64) -> Option<u64> {
        if room {
            Some(0u64)
        } else {
            match erasures {
                Some(records) => if spent + records <= ERASURE_RESERVE_RECORDS { Some((spent + records) as u64) } else { None::<u64> },
                None => None::<u64>,
            }
        }
    }
}

/// Whether a record may draw on the erasure reserve. `beyond` says that it commits more than erasure
/// (`rtdb_tx::log_entry::commits_beyond_erasure`), and `erases` that it erases a version the database stores
/// (`rtdb_tx::log_entry::erases_stored_versions`). A submit is atomic, so one with an effective erase draws whole. An erase
/// that selects nothing carries no other work through.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (beyond ==> erases)))]
pub(crate) fn takes_reserve(beyond: bool, erases: bool) -> bool {
    !beyond || erases
}

/// The erasure records appended past the limit once a group of client work is admitted, or `None` when the group waits.
///
/// `room` is [`evidence_has_room`]. `erasures` counts the group's records when each of them [`takes_reserve`], and is `None`
/// for any other client work. `spent` is the count before the group. Work that carries no effective erase, however much
/// evidence it left, takes nothing from what erasures may still append.
/// The count bounds bytes too: the evidence of a record holds its header and one digest of its body, so its size does not
/// depend on the operations of the submit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == past(room, erasures, spent)))]
pub(crate) fn spent_past_limit(room: bool, erasures: Option<u64>, spent: u64) -> Option<u64> {
    if room { return Some(0); }
    match erasures {
        Some(records) => {
            if spent <= ERASURE_RESERVE_RECORDS && records <= ERASURE_RESERVE_RECORDS - spent { Some(spent + records) } else { None }
        }
        None => None,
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
