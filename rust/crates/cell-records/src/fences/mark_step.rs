//! Which lineage of a fence may follow the one that stands, and which rebuild may mark it. Verus area `fence_marks`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a proposed lineage relates to the one that stands.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Proposed {
    Same,
    /// On the ledger that stands. `later` compares its marker and epoch.
    SameLedger { later: bool },
    /// On a ledger that a switch left. It is sealed for good.
    SealedLedger,
    OtherLedger,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Swap {
    /// The proposal stands already.
    Done,
    /// What stands stays, and the caller learns it.
    Refused,
    Switch,
    /// An installation may switch only to a ledger that descends from the one that stands.
    IfDescendant,
}

/// Judges a proposed lineage. An operator needs no descent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Done <==> proposed is Same,
    proposed is SealedLedger ==> out is Refused,
    proposed matches Proposed::SameLedger { later } ==> out == (if later { Swap::Switch } else { Swap::Refused }),
    proposed is OtherLedger ==> out == (if operator { Swap::Switch } else { Swap::IfDescendant }),
))]
pub(super) fn swapping(proposed: Proposed, operator: bool) -> Swap {
    match proposed {
        Proposed::Same => Swap::Done,
        Proposed::SealedLedger => Swap::Refused,
        Proposed::SameLedger { later } => if later { Swap::Switch } else { Swap::Refused },
        Proposed::OtherLedger => if operator { Swap::Switch } else { Swap::IfDescendant },
    }
}

/// The mark of a rebuild, with the rebuild by its number.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Mark {
    Draining(u128),
    Published(u128),
}

/// Another rebuild drains the lineage.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct OtherRebuild;

/// Rules over the mark for `rebuild`. The value to write is the mark that drains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Write(drains) => drains == rebuild && match held {
        None => true,
        Some(Mark::Published(prior)) => prior != rebuild,
        Some(Mark::Draining(_)) => false,
    },
    Ruling::Keep => held == Some(Mark::Draining(rebuild)) || held == Some(Mark::Published(rebuild)),
    Ruling::Refuse(_) => held matches Some(Mark::Draining(other)) && other != rebuild,
}))]
pub(super) fn marking(held: Option<Mark>, rebuild: u128) -> Ruling<u128, OtherRebuild> {
    match held {
        None => Ruling::Write(rebuild),
        Some(Mark::Draining(active)) => if active == rebuild { Ruling::Keep } else { Ruling::Refuse(OtherRebuild) },
        Some(Mark::Published(prior)) => if prior == rebuild { Ruling::Keep } else { Ruling::Write(rebuild) },
    }
}

/// Whether the lineage may be read, switched and joined.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(held matches Some(Mark::Draining(_)))))]
pub(super) fn usable(held: Option<Mark>) -> bool {
    !matches!(held, Some(Mark::Draining(_)))
}

/// A repeat can resume either stage, but never a different rebuild of this lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held == Some(Mark::Draining(rebuild)) || held == Some(Mark::Published(rebuild)),
))]
pub(super) fn began(held: Option<Mark>, rebuild: u128) -> bool {
    match held {
        Some(Mark::Draining(active)) => active == rebuild,
        Some(Mark::Published(prior)) => prior == rebuild,
        None => false,
    }
}

/// The rebuilds that still block use of a lineage are the ones to report.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (held matches Some(Mark::Draining(_))),
    out matches Some(active) ==> held == Some(Mark::Draining(active)),
))]
pub(super) fn open_rebuild(held: Option<Mark>) -> Option<u128> {
    match held {
        Some(Mark::Draining(active)) => Some(active),
        Some(Mark::Published(_)) | None => None,
    }
}

/// A page with missing or unreadable names could omit a draining lineage.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unreadable == 0 && !missing_names))]
pub(super) fn complete_names(unreadable: u64, missing_names: bool) -> bool {
    unreadable == 0 && !missing_names
}

/// A published mark settles a lost reply only for the exact rebuild and issued stamp.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> published == rebuild && same_lineage))]
pub(super) fn confirms_publication(published: u128, rebuild: u128, same_lineage: bool) -> bool {
    published == rebuild && same_lineage
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_drain_still_blocks_the_lineage_and_both_stages_repeat_by_identity() {
        let id = u128::MAX;
        for held in [None, Some(Mark::Draining(id)), Some(Mark::Published(id))] {
            assert_eq!(began(held, id), held.is_some());
            assert!(!began(held, id - 1));
            assert_eq!(open_rebuild(held).is_none(), usable(held));
        }
        assert_eq!(open_rebuild(Some(Mark::Draining(id))), Some(id));
        assert!(complete_names(0, false));
        assert!(!complete_names(1, false));
        assert!(!complete_names(0, true));
    }

    #[test]
    fn neither_the_rebuild_nor_its_stamp_alone_settles_publication() {
        assert!(confirms_publication(7, 7, true));
        assert!(!confirms_publication(7, 8, true));
        assert!(!confirms_publication(7, 7, false));
    }
}
