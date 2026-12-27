//! How far a predicate reaches, and when two sets of rows of one table meet.
//!
//! `verification/verus/w38_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a footprint takes for one predicate.
#[derive(Clone, Copy)]
pub(super) enum Reach {
    /// The one row that the predicate names.
    Row,
    /// Every row of its own table.
    Table,
    /// Every row of each table that it depends on.
    Selection,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reach(single: bool, identified: bool) -> Reach {
    if !single {
        Reach::Selection
    } else if identified {
        Reach::Row
    } else {
        Reach::Table
    }
}

pub(super) open spec fn meet(left_all: bool, right_all: bool, shared: bool) -> bool {
    left_all || right_all || shared
}

}

/// `single` says that the predicate reads one exact place and nothing else, `identified` that it names one row ID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == reach(single, identified),
        out is Row <==> (single && identified),
        out is Selection <==> !single,
))]
pub(super) fn read_reach(single: bool, identified: bool) -> Reach {
    if !single {
        Reach::Selection
    } else if identified {
        Reach::Row
    } else {
        Reach::Table
    }
}

/// `shared` says that both sides name some row in common. A side that takes the whole table meets every other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == meet(left_all, right_all, shared),
        !out ==> !shared,
))]
pub(super) fn rows_meet(left_all: bool, right_all: bool, shared: bool) -> bool {
    left_all || right_all || shared
}
