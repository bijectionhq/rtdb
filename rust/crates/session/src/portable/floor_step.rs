//! Which floors a session takes from an await token, and when it lets one go.
//!
//! `verification/verus/session_floor` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The database that an await token names, as the caller stands to it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Named {
    /// The node holds none of that name.
    Absent,
    /// The caller may not read it, and is not to learn that it is here.
    Hidden,
    /// The session's own, or one that the caller may read.
    Readable,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FloorNamed {
    /// The session keeps no floor for it, and says nothing of it.
    Skipped,
    BeforeLog,
    At(u64),
}

/// The floor of one database, from the highest transaction that the token awaits there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !(named is Readable) || highest is None ==> out is Skipped,
    named is Readable && highest is Some && highest->0 < 0 ==> out is BeforeLog,
    named is Readable && highest is Some && highest->0 >= 0 ==> out == FloorNamed::At(highest->0 as u64),
))]
pub(crate) fn floor_named(named: Named, highest: Option<i64>) -> FloorNamed {
    match (named, highest) {
        (Named::Absent | Named::Hidden, _) | (_, None) => FloorNamed::Skipped,
        (Named::Readable, Some(id)) => if id < 0 { FloorNamed::BeforeLog } else { FloorNamed::At(id as u64) },
    }
}

/// Whether a refused read says that a restore undid the floor that the session holds. `refused` is the floor that the refusal
/// names: a snapshot that the statement names itself is refused without one, and says nothing of the session's floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> undone && refused == Some(held)))]
pub(crate) fn lets_go(undone: bool, refused: Option<u64>, held: u64) -> bool {
    match refused {
        Some(refused) => undone && refused == held,
        None => false,
    }
}

#[cfg(test)]
#[test]
fn a_database_that_the_caller_may_not_read_is_passed_over_as_one_that_is_not_here() {
    for id in [None, Some(-1), Some(7)] {
        assert_eq!(floor_named(Named::Hidden, id), floor_named(Named::Absent, id));
        assert_eq!(floor_named(Named::Hidden, id), FloorNamed::Skipped);
    }
    assert_eq!(floor_named(Named::Readable, Some(7)), FloorNamed::At(7));
    assert_eq!(floor_named(Named::Readable, Some(-1)), FloorNamed::BeforeLog);
    assert_eq!(floor_named(Named::Readable, None), FloorNamed::Skipped);
}

#[cfg(test)]
#[test]
fn only_the_undone_floor_itself_is_let_go() {
    assert!(lets_go(true, Some(7), 7));
    for (undone, refused) in [(false, Some(7)), (true, Some(8)), (true, None)] { assert!(!lets_go(undone, refused, 7)); }
}
