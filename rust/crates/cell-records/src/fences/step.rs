//! What a fence register tells of a failure, and which lineage a rebuild leaves. Verus area `fence_step`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What was asked of the store.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked { Read, Write }

/// How the store failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Failure {
    /// It is busy or away. A write did not land.
    Passing,
    /// It gave no answer, so a write may have landed.
    Unanswered,
    /// Trying again does not help. A write did not land.
    Lasting,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    /// The failure in its own words. One without an answer says there that it may have applied.
    AsItIs,
    /// The registers are unavailable, and nothing was applied.
    Unavailable,
    /// The failure, marked as one that follows a write of the same call.
    AfterWrite,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The caller learns that something may have been applied.
pub(super) open spec fn leaves_open(told: Told, failure: Failure) -> bool {
    told is AfterWrite || (told is AsItIs && failure is Unanswered)
}

/// Something may have been applied: this write has no answer, or an earlier write of the call landed or may have.
pub(super) open spec fn may_stand(asked: Asked, failure: Failure, wrote: bool) -> bool {
    wrote || (asked is Write && failure is Unanswered)
}

}

/// What to tell of `failure`. `wrote` says that an earlier write of the same call landed, or may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    leaves_open(out, failure) == may_stand(asked, failure, wrote),
    out is Unavailable ==> !(failure is Lasting),
))]
pub(super) fn told(asked: Asked, failure: Failure, wrote: bool) -> Told {
    match (failure, asked) {
        (Failure::Unanswered, Asked::Write) => Told::AsItIs,
        _ if wrote => Told::AfterWrite,
        (Failure::Lasting, _) => Told::AsItIs,
        (Failure::Passing | Failure::Unanswered, _) => Told::Unavailable,
    }
}

/// Whether a rebuild writes the lineage that it recovered. Both arguments are store epochs: of the lineage that stands, and
/// of the one that the ledgers gave, which is one above the highest that any ledger recorded.
///
/// Only an older lineage gives way. One at the same or a later epoch was issued after everything that a ledger recorded, so it
/// is not lost, and the rebuild ends with it. So does a rebuild of a lineage that no ledger recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Write(_) => recovered matches Some(new) && (standing matches Some(old) ==> old < new),
    Ruling::Keep => standing matches Some(old) && (recovered matches Some(new) ==> new <= old),
    Ruling::Refuse(_) => standing is None && recovered is None,
}))]
pub(super) fn rebuilt(standing: Option<u64>, recovered: Option<u64>) -> Ruling<(), ()> {
    match (standing, recovered) {
        (None, None) => Ruling::Refuse(()),
        (None, Some(_)) => Ruling::Write(()),
        (Some(old), Some(new)) if old < new => Ruling::Write(()),
        (Some(_), _) => Ruling::Keep,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_write_without_an_answer_or_an_earlier_write_leaves_the_outcome_open() {
        assert_eq!(told(Asked::Read, Failure::Unanswered, false), Told::Unavailable);
        assert_eq!(told(Asked::Write, Failure::Passing, false), Told::Unavailable);
        assert_eq!(told(Asked::Write, Failure::Unanswered, false), Told::AsItIs);
        assert_eq!(told(Asked::Read, Failure::Passing, true), Told::AfterWrite);
    }

    #[test]
    fn a_rebuild_writes_only_over_an_older_lineage() {
        assert!(matches!(rebuilt(Some(7), Some(8)), Ruling::Write(())));
        assert!(matches!(rebuilt(Some(8), Some(8)), Ruling::Keep));
        assert!(matches!(rebuilt(Some(9), Some(8)), Ruling::Keep));
        assert!(matches!(rebuilt(Some(7), None), Ruling::Keep));
        assert!(matches!(rebuilt(None, None), Ruling::Refuse(())));
    }
}
