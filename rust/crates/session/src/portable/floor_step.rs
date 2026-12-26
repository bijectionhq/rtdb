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
// lean-link: token_of_statement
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

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: token_of_statement = RTDB.Query.ExplicitSession.awaitVisibility
pub(crate) open spec fn await_token_db_visibility_spec(present: bool, same: bool, authorized: bool) -> Named {
    if !present { Named::Absent }
    else if same || authorized { Named::Readable }
    else { Named::Hidden }
}

// lean-link: token_of_statement = RTDB.Query.ExplicitSession.awaitedPosition
pub(crate) open spec fn floor_named_spec(named: Named, highest: Option<i64>) -> Option<i64> {
    if named is Readable { highest } else { None }
}

// lean-link: token_of_statement = RTDB.Query.ExplicitSession.releasesFloor
pub(crate) open spec fn lets_go_spec(undone: bool, refused: Option<u64>, held: u64) -> bool {
    refused == Some(held) && undone
}
}

/// Classifies a database entry named in an await token as `Absent`, `Readable`, or `Hidden`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == await_token_db_visibility_spec(present, same_as_session, read_authorized),
        !present ==> (out is Absent),
        (present && (same_as_session || read_authorized)) ==> (out is Readable),
        (present && !same_as_session && !read_authorized) ==> (out is Hidden),
))]
pub(crate) fn await_token_db_visibility(
    present: bool,
    same_as_session: bool,
    read_authorized: bool,
) -> Named {
    if !present {
        Named::Absent
    } else if same_as_session || read_authorized {
        Named::Readable
    } else {
        Named::Hidden
    }
}

/// The floor of one database, from the highest transaction that the token awaits there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match floor_named_spec(named, highest) {
        None => out is Skipped,
        Some(id) => if id < 0 { out is BeforeLog } else { out == FloorNamed::At(id as u64) },
    },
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == lets_go_spec(undone, refused, held),
    out <==> undone && refused == Some(held),
))]
pub(crate) fn lets_go(undone: bool, refused: Option<u64>, held: u64) -> bool {
    match refused {
        Some(refused) => undone && refused == held,
        None => false,
    }
}

#[cfg(test)]
#[test]
fn a_database_that_the_caller_may_not_read_is_passed_over_as_one_that_is_not_here() {
    let absent = await_token_db_visibility(false, true, true);
    let hidden = await_token_db_visibility(true, false, false);
    assert_eq!(absent, Named::Absent);
    assert_eq!(hidden, Named::Hidden);
    for (same, authorized) in [(true, false), (false, true), (true, true)] {
        let named = await_token_db_visibility(true, same, authorized);
        assert_eq!(floor_named(named, Some(0)), FloorNamed::At(0));
        assert_eq!(floor_named(named, Some(i64::MAX)), FloorNamed::At(i64::MAX as u64));
    }
    for id in [None, Some(i64::MIN), Some(-1), Some(7)] {
        assert_eq!(floor_named(hidden, id), floor_named(absent, id));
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
