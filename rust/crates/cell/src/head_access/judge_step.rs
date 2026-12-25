//! How the listed deadlines of one database are judged, and where a page of databases goes on.
//!
//! `verification/verus/deadline_judgement` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the rows of a database are read to judge its listed deadlines. An erase of its own ends the slots of a row in the
/// commit that erases, so its slots tell enough for the founder of a family. Every other member also inherits the erases of
/// its ancestors, which its slots may not show yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> slots_stand && !founder,
))]
pub(super) fn reads_rows(slots_stand: bool, founder: bool) -> bool { slots_stand && !founder }

/// How many forks a page may still open after this one, `None` where it may not open this one. A fork that the node
/// follows already costs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        followed ==> out == Some(left),
        !followed && left == 0 ==> out is None,
        !followed && left > 0 ==> out == Some((left - 1) as usize),
))]
pub(super) fn opens_left(followed: bool, left: usize) -> Option<usize> {
    if followed { return Some(left); }
    if left == 0 { None } else { Some(left - 1) }
}

/// What a page with one due of each database does at a database whose due it listed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AtDatabase {
    /// The page tells of it: its due stands, or it is named as not judged.
    Told,
    /// The page ends before it, and the next one reads it after the due that did not stand.
    NextDue,
    /// The page ends before it, and the next one reads it from its first due.
    FromFirst,
}

/// What the page does at a database. `stands` says that its listed due stands, `unjudged` that the page names it, and
/// `beyond` that it was a fork more than the page may open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Told <==> stands || unjudged,
        out is FromFirst <==> !stands && !unjudged && beyond,
))]
pub(super) fn at_database(stands: bool, unjudged: bool, beyond: bool) -> AtDatabase {
    if stands || unjudged { return AtDatabase::Told; }
    if beyond { AtDatabase::FromFirst } else { AtDatabase::NextDue }
}

#[test]
fn only_a_member_that_inherits_reads_its_rows() {
    assert!(reads_rows(true, false));
    assert!(!reads_rows(true, true));
    assert!(!reads_rows(false, false));
}

#[test]
fn a_followed_fork_costs_no_open() {
    assert_eq!(opens_left(true, 0), Some(0));
    assert_eq!(opens_left(false, 0), None);
    assert_eq!(opens_left(false, 8), Some(7));
}

#[test]
fn a_page_ends_before_the_first_database_it_does_not_tell_of() {
    assert_eq!(at_database(true, false, false), AtDatabase::Told);
    assert_eq!(at_database(false, true, false), AtDatabase::Told);
    assert_eq!(at_database(false, false, false), AtDatabase::NextDue);
    assert_eq!(at_database(false, false, true), AtDatabase::FromFirst);
}
