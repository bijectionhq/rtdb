//! What the records of a drop, its relatives and its ending say together, over the facts that `disposal_evidence` reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a fork of an ended database stands.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Fork {
    Living,
    /// Its disposal is admitted, so its own forks are asked for.
    Ended,
    /// It ended, and its forks were asked for already.
    Known,
}

/// What an import that names no parent is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Import {
    /// It was born, so it is a relative like any other.
    Relative,
    /// It began here, and nothing says whether it was born.
    UnderWay,
    /// It reads nothing here.
    Absent,
}

/// Where a fork stands. `known` says that it is among the ended relatives already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Living <==> !admitted, out is Ended <==> (admitted && !known),
))]
pub fn fork(admitted: bool, known: bool) -> Fork {
    if !admitted {
        Fork::Living
    } else if known {
        Fork::Known
    } else {
        Fork::Ended
    }
}

/// Whether a member may be an import that was never born: the founder came from a lost region, and the member names no parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (imported && !parented)))]
pub fn may_be_unborn(imported: bool, parented: bool) -> bool {
    imported && !parented
}

/// What such an import is, by what its records and its register show. A root without a birth record says that the record was
/// lost, and a spent id is never born.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Relative <==> (recorded || rooted),
        out is UnderWay <==> (!recorded && !rooted && begun && !spent),
))]
pub fn import(recorded: bool, rooted: bool, begun: bool, spent: bool) -> Import {
    if recorded || rooted {
        Import::Relative
    } else if begun && !spent {
        Import::UnderWay
    } else {
        Import::Absent
    }
}

/// Whether a member stopped before its link, on a parent that ended and now takes none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> parent_ended == Some(true)))]
pub fn stopped(parent_ended: Option<bool>) -> bool {
    match parent_ended {
        Some(ended) => ended,
        None => false,
    }
}

/// Whether a record is of the end that is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> recorded == Some(end)))]
pub fn of_end(recorded: Option<u64>, end: u64) -> bool {
    match recorded {
        Some(recorded) => recorded == end,
        None => false,
    }
}

/// Whether the stored incident is the one that this pass would write: it covers the same range for the same relatives, under
/// the same statement and the same closed mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!covers || !decision || !mark)))]
pub fn incident_stands(covers: bool, decision: bool, mark: bool) -> bool {
    covers && decision && mark
}

/// Whether the log holds an erase that a living relative never got and that no record names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (read && !flagged && holds)))]
pub fn owes_erase(read: bool, flagged: bool, holds: bool) -> bool {
    read && !flagged && holds
}

/// Whether the record at `position` can be an erase that was never published. `published` is the version of the last
/// erase that was. Without one every masking record can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> position <= last_masking && (published matches Some(mark) ==> mark < version),
))]
pub fn may_owe_erase(position: u64, last_masking: u64, version: u64, published: Option<u64>) -> bool {
    position <= last_masking && match published {
        Some(mark) => mark < version,
        None => true,
    }
}

/// Whether the database was declared lost, by its ending or by the record of its admitted disposal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!ending && !admitted)))]
pub fn declared_lost(ending: bool, admitted: bool) -> bool {
    ending || admitted
}

/// Whether a stored admission is of another ending than the one that was selected.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!foreign && retirement && tombstones)))]
pub fn ending_differs(foreign: bool, retirement: bool, tombstones: bool) -> bool {
    foreign || !retirement || !tombstones
}

/// Whether anybody else reads through the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> relatives == 0))]
pub fn is_read(relatives: usize) -> bool {
    relatives > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!(objects > 0 || progress > 0 || ledger > 0))))]
pub fn inventory_empty(objects: usize, progress: usize, ledger: usize) -> bool {
    objects == 0 && progress == 0 && ledger == 0
}
