

//! Check the private append and route the restore plan to the writer port that holds its evidence.
#![allow(unexpected_cfgs)]

use rtdb_restore_plan::show_run::Ask;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ArchiveWork {
    Archived,
    Keep,
    Publish,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EvidenceWork {
    Receipt,
    Opening,
    Keys,
    Reread,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ShowWork {
    Archive(ArchiveWork),
    Evidence(EvidenceWork),
    Stages,
    Park,
    Show,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match ask {
        Ask::Archived => ShowWork::Archive(ArchiveWork::Archived),
        Ask::Keep => ShowWork::Archive(ArchiveWork::Keep),
        Ask::Publish => ShowWork::Archive(ArchiveWork::Publish),
        Ask::Receipt => ShowWork::Evidence(EvidenceWork::Receipt),
        Ask::Opening => ShowWork::Evidence(EvidenceWork::Opening),
        Ask::Keys => ShowWork::Evidence(EvidenceWork::Keys),
        Ask::Reread => ShowWork::Evidence(EvidenceWork::Reread),
        Ask::Stages => ShowWork::Stages,
        Ask::Park => ShowWork::Park,
        Ask::Show => ShowWork::Show,
    },
))]
pub(super) fn show_work(ask: Ask) -> ShowWork {
    use ArchiveWork as Archive;
    use EvidenceWork as Evidence;

    match ask {
        Ask::Archived => ShowWork::Archive(Archive::Archived),
        Ask::Keep => ShowWork::Archive(Archive::Keep),
        Ask::Receipt => ShowWork::Evidence(Evidence::Receipt),
        Ask::Opening => ShowWork::Evidence(Evidence::Opening),
        Ask::Keys => ShowWork::Evidence(Evidence::Keys),
        Ask::Publish => ShowWork::Archive(Archive::Publish),
        Ask::Reread => ShowWork::Evidence(Evidence::Reread),
        Ask::Stages => ShowWork::Stages,
        Ask::Park => ShowWork::Park,
        Ask::Show => ShowWork::Show,
    }
}

/// Once a claim has bound a private log, every read and seal must use that binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match bound { Some(private) => out == private, None => out == ordinary },
))]
pub(super) fn bound_log_step<T>(bound: Option<T>, ordinary: T) -> T {
    match bound {
        Some(private) => private,
        None => ordinary,
    }
}

/// A restore occupies the single position at the start of its private segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at == base)))]
pub(super) fn at_opening(at: u64, base: u64) -> bool {
    at == base
}

/// The log checks the packet against the fence. The writer also binds it to the planned position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (end == at && closes_packet)))]
pub(super) fn closed_at(at: u64, end: u64, closes_packet: bool) -> bool {
    closes_packet && end == at
}

#[cfg(test)]
#[test]
fn a_restore_needs_the_planned_position_and_its_own_packet() {
    assert!(at_opening(7, 7));
    assert!(!at_opening(6, 7));
    assert!(!at_opening(8, 7));
    assert!(closed_at(7, 7, true));
    assert!(!closed_at(7, 7, false));
    assert!(!closed_at(7, 6, true));
    assert!(!closed_at(7, 8, true));
}
