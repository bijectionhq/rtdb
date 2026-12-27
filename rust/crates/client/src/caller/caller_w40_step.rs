//! Which rights and orders the numbers of `rtdb.session.v1` name, and what a grant comes to.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/client` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A right, as the wire numbers it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ToldRight {
    Read,
    Write,
    HandoffWriter,
    ReadFootprint,
    ReadProtected,
    Span,
    RetirePool,
    Erase,
    Export,
}

/// An order about a database, as the wire numbers it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ToldOrder {
    Create,
    Fork,
    Suspend,
    ReadSuspension,
    Resume,
    Restore,
    Drop,
    Split,
    RaiseFloor,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn right_number(right: ToldRight) -> i32 {
    match right {
        ToldRight::Read => 1,
        ToldRight::Write => 2,
        ToldRight::HandoffWriter => 3,
        ToldRight::ReadFootprint => 4,
        ToldRight::ReadProtected => 5,
        ToldRight::Span => 6,
        ToldRight::RetirePool => 7,
        ToldRight::Erase => 8,
        ToldRight::Export => 9,
    }
}

pub(super) open spec fn order_number(order: ToldOrder) -> i32 {
    match order {
        ToldOrder::Create => 1,
        ToldOrder::Fork => 2,
        ToldOrder::Suspend => 3,
        ToldOrder::ReadSuspension => 4,
        ToldOrder::Resume => 5,
        ToldOrder::Restore => 6,
        ToldOrder::Drop => 7,
        ToldOrder::Split => 8,
        ToldOrder::RaiseFloor => 9,
    }
}

}

/// None for a number that names no right, zero included.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(told) ==> right_number(told) == number,
    out is None <==> number < 1 || 9 < number,
))]
pub(super) fn right_of(number: i32) -> Option<ToldRight> {
    match number {
        1 => Some(ToldRight::Read),
        2 => Some(ToldRight::Write),
        3 => Some(ToldRight::HandoffWriter),
        4 => Some(ToldRight::ReadFootprint),
        5 => Some(ToldRight::ReadProtected),
        6 => Some(ToldRight::Span),
        7 => Some(ToldRight::RetirePool),
        8 => Some(ToldRight::Erase),
        9 => Some(ToldRight::Export),
        _ => None,
    }
}

/// None for a number that names no order, zero included.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(told) ==> order_number(told) == number,
    out is None <==> number < 1 || 9 < number,
))]
pub(super) fn order_of(number: i32) -> Option<ToldOrder> {
    match number {
        1 => Some(ToldOrder::Create),
        2 => Some(ToldOrder::Fork),
        3 => Some(ToldOrder::Suspend),
        4 => Some(ToldOrder::ReadSuspension),
        5 => Some(ToldOrder::Resume),
        6 => Some(ToldOrder::Restore),
        7 => Some(ToldOrder::Drop),
        8 => Some(ToldOrder::Split),
        9 => Some(ToldOrder::RaiseFloor),
        _ => None,
    }
}

/// Whether a grant gives what is needed at every place. `covers` says that it has each right that is needed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!all_places || !covers)))]
pub(super) fn gives_everywhere(all_places: bool, covers: bool) -> bool {
    all_places && covers
}

/// Whether each database has at most one grant of its own: none was lost as the grants were put under their names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> named != told))]
pub(super) fn names_each_once(named: usize, told: usize) -> bool {
    named == told
}
