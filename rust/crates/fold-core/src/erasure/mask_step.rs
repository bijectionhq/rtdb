//! What an erase leaves of one version, and what a rewrite that applied it may publish.
//!
//! Readers, frozen flushes and merges take this one decision, so a file rewritten under a mask reads as its inputs do under
//! that mask and under every later one. `verification/verus/compaction_step` mounts this file. Its law
//! `a_masked_version_never_comes_back` says so.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::time::EventOp;

/// What a physical pass leaves in place of an erased version, so the page keeps its row count and every address into it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Slot {
    /// A payload-free erase over all valid time: the version's whole entity is erased through it.
    Erased,
    /// A payload-free delete over the version's own valid-time slice: the version alone is erased, and what it overlaid
    /// stays overlaid.
    Tombstone,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Slot {
    /// A whole-row erase wins even if a unit also names this exact version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == Some(Slot::Erased) <==> whole,
        out == Some(Slot::Tombstone) <==> !whole && exact,
        out is None <==> !whole && !exact,
    ))]
    pub(super) fn for_version(whole: bool, exact: bool) -> Option<Slot> {
        if whole {
            Some(Slot::Erased)
        } else if exact {
            Some(Slot::Tombstone)
        } else {
            None
        }
    }
}

/// What a mask makes of one version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EventMask {
    /// It stays whole.
    Retain,
    /// It goes, with every older version of its row.
    Erase,
    /// It stays a delete over its own slice, without what it carried.
    Delete,
    /// It stays an assertion over its own slice, without its payload.
    Redact,
}

/// Whether a rewrite may publish, for one erase ledger or for all of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PublicationAdmission {
    Admit,
    Overtaken,
    /// The job applied an entry of an issuer that does not count now: one its database never acknowledged.
    Uncounted,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a reader resolves of a version of `op`: nothing, or the operation that stays. `slot` is what an erase that names the
/// version leaves, and `closed` says that a unit the version carries is closed.
pub open spec fn reads(op: EventOp, slot: Option<Slot>, closed: bool) -> Option<EventOp> {
    match (op, slot) {
        (EventOp::Erase, _) => Some(EventOp::Erase),
        (_, Some(Slot::Erased)) => None,
        (EventOp::Delete, _) => Some(EventOp::Delete),
        (EventOp::Put, None) => if closed { Some(EventOp::Redacted) } else { Some(EventOp::Put) },
        _ => Some(EventOp::Redacted),
    }
}

/// A mask only grows: an erase by name stays, and an erase of the whole row may follow it.
pub open spec fn grown(slot: Option<Slot>, later: Option<Slot>) -> bool {
    match slot {
        None => true,
        Some(Slot::Tombstone) => later is Some,
        Some(Slot::Erased) => later matches Some(left) && left is Erased,
    }
}

impl EventMask {
    pub open spec fn leaves(self, op: EventOp) -> Option<EventOp> {
        match self {
            EventMask::Retain => Some(op),
            EventMask::Erase => None,
            EventMask::Delete => Some(EventOp::Delete),
            EventMask::Redact => Some(EventOp::Redacted),
        }
    }
}

/// `later` is a newer entry of a ledger than `held`, where `None` is a ledger without one.
pub open spec fn newer(later: Option<u64>, held: Option<u64>) -> bool {
    match (later, held) { (Some(a), Some(b)) => a > b, (Some(_), None) => true, (None, _) => false }
}

/// A reading that found `now` as a ledger's newest entry has every entry of one that found `applied`.
// lean-link: ledger_reach = RTDB.System.ReceiptFinish.covers
pub open spec fn reaching(now: Option<u64>, applied: Option<u64>) -> bool {
    match applied {
        None => true,
        Some(newest) => match now {
            Some(later) => newest <= later,
            None => false,
        },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EventMask {
    /// The mask of a version of `op`. It leaves out only what an erase of the whole row covers, and a version keeps its
    /// payload only where no erase and no closed unit reaches it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.leaves(op) == reads(op, slot, closed),
        out is Erase <==> !(op is Erase) && (slot matches Some(left) && left is Erased),
        out is Retain <==> op is Erase || (slot is None && !(closed && (op is Put || op is Delete))),
    ))]
    pub fn of(op: EventOp, slot: Option<Slot>, closed: bool) -> EventMask {
        match (op, slot) {
            (EventOp::Erase, _) => EventMask::Retain,
            (_, Some(Slot::Erased)) => EventMask::Erase,
            (EventOp::Delete, Some(Slot::Tombstone)) => EventMask::Delete,
            (EventOp::Put, Some(Slot::Tombstone)) => EventMask::Redact,
            (EventOp::Redacted, Some(Slot::Tombstone)) => EventMask::Redact,
            (EventOp::Put, None) => if closed { EventMask::Redact } else { EventMask::Retain },
            (EventOp::Delete, None) => if closed { EventMask::Delete } else { EventMask::Retain },
            (EventOp::Redacted, None) => EventMask::Retain,
        }
    }
}

/// Whether a reading of a ledger that found `now` has every entry of one that found `applied`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == reaching(now, applied),
    out <==> !newer(applied, now),
))]
pub(super) fn reaches(now: Option<u64>, applied: Option<u64>) -> bool {
    match (now, applied) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(later), Some(newest)) => newest <= later,
    }
}

/// Whether a job that applied one ledger through `planned` may publish where the ledger now counts through `current`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admit <==> planned == current,
    out is Overtaken <==> newer(current, planned),
))]
pub(super) fn admits(planned: Option<u64>, current: Option<u64>) -> PublicationAdmission {
    match (planned, current) {
        (None, None) => PublicationAdmission::Admit,
        (None, Some(_)) => PublicationAdmission::Overtaken,
        (Some(_), None) => PublicationAdmission::Uncounted,
        (Some(applied), Some(counted)) => if counted > applied {
            PublicationAdmission::Overtaken
        } else if counted < applied {
            PublicationAdmission::Uncounted
        } else {
            PublicationAdmission::Admit
        },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_whole_erase_takes_precedence_over_a_named_version() {
        assert_eq!(Slot::for_version(true, true), Some(Slot::Erased));
        assert_eq!(Slot::for_version(true, false), Some(Slot::Erased));
        assert_eq!(Slot::for_version(false, true), Some(Slot::Tombstone));
        assert_eq!(Slot::for_version(false, false), None);
    }

    #[test]
    fn a_mask_drops_only_what_a_whole_erase_covers() {
        for op in [EventOp::Put, EventOp::Delete, EventOp::Redacted] {
            for closed in [false, true] {
                assert_eq!(EventMask::of(op, Some(Slot::Erased), closed), EventMask::Erase);
                assert_ne!(EventMask::of(op, Some(Slot::Tombstone), closed), EventMask::Erase);
                assert_ne!(EventMask::of(op, None, closed), EventMask::Erase);
            }
        }
        assert_eq!(EventMask::of(EventOp::Erase, Some(Slot::Erased), true), EventMask::Retain, "a marker stays");
        assert_eq!(EventMask::of(EventOp::Put, None, true), EventMask::Redact);
        assert_eq!(EventMask::of(EventOp::Delete, None, true), EventMask::Delete);
        assert_eq!(EventMask::of(EventOp::Put, None, false), EventMask::Retain);
    }
}
