//! Where the standing of one member is kept, and what a write of it may expect. Verus area `w20_c08_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a member's advertisement is read.
pub enum StandingPlace {
    Record,
    Roster,
}

/// How an advertisement is written. A seat of the control roster needs the endpoint `A`.
pub enum WriteRoute<A> {
    OtherNode,
    Record,
    NoEndpoint,
    Seat(A),
}

/// What a withdrawal takes away.
pub enum Withdrawal<T> {
    Seat,
    Record(T),
    Nothing,
}

/// How a statement that a member ended is answered.
pub enum EndAnswer<T> {
    Settled(T),
    Unnamed,
    Contended,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn place(control_pool: bool) -> StandingPlace {
    if control_pool { StandingPlace::Roster } else { StandingPlace::Record }
}

pub open spec fn route<A>(names_node: bool, control_pool: bool, endpoint: Option<A>) -> WriteRoute<A> {
    if !names_node {
        WriteRoute::OtherNode
    } else if !control_pool {
        WriteRoute::Record
    } else {
        match endpoint { Some(addr) => WriteRoute::Seat(addr), None => WriteRoute::NoEndpoint }
    }
}

/// The outer `None` refuses the write: a record was never written at a seat.
pub open spec fn expected<T>(names_one: bool, record: Option<T>) -> Option<Option<T>> {
    if !names_one { Some(None) } else if record is Some { Some(record) } else { None }
}

pub open spec fn withdrawn<T>(control_pool: bool, record: Option<T>) -> Withdrawal<T> {
    if control_pool {
        Withdrawal::Seat
    } else {
        match record { Some(tag) => Withdrawal::Record(tag), None => Withdrawal::Nothing }
    }
}

pub open spec fn answer<T>(contended: bool, held: Option<T>) -> EndAnswer<T> {
    if contended {
        EndAnswer::Contended
    } else {
        match held { Some(record) => EndAnswer::Settled(record), None => EndAnswer::Unnamed }
    }
}

pub open spec fn changed(written: bool, contended: bool) -> Option<bool> {
    if contended { None } else { Some(written) }
}

}

/// The control pool keeps its members in one roster, a data pool each in its own record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == place(control_pool),
))]
pub(crate) fn standing_place(control_pool: bool) -> StandingPlace {
    if control_pool { StandingPlace::Roster } else { StandingPlace::Record }
}

/// An advertisement is written only for its own node, and into the roster only with an endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(names_node, control_pool, endpoint),
))]
pub(crate) fn write_route<A>(names_node: bool, control_pool: bool, endpoint: Option<A>) -> WriteRoute<A> {
    if !names_node {
        return WriteRoute::OtherNode;
    }
    if !control_pool {
        return WriteRoute::Record;
    }
    match endpoint {
        Some(addr) => WriteRoute::Seat(addr),
        None => WriteRoute::NoEndpoint,
    }
}

/// The tag that a write of a record expects, or `None` where the caller names a seat, which no record was written at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == expected(names_one, record),
))]
pub(crate) fn record_expectation<T>(names_one: bool, record: Option<T>) -> Option<Option<T>> {
    if !names_one {
        return Some(None);
    }
    match record {
        Some(tag) => Some(Some(tag)),
        None => None,
    }
}

/// What a withdrawal removes. A seat named to a data pool removes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == withdrawn(control_pool, record),
))]
pub(crate) fn withdrawal<T>(control_pool: bool, record: Option<T>) -> Withdrawal<T> {
    if control_pool {
        return Withdrawal::Seat;
    }
    match record {
        Some(tag) => Withdrawal::Record(tag),
        None => Withdrawal::Nothing,
    }
}

/// The registration that a caller holds after its write: its own if the roster changed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if written { Some(registration) } else { None },
))]
pub(crate) fn held_seat<T>(written: bool, registration: T) -> Option<T> {
    if written { Some(registration) } else { None }
}

/// Whether the record that stands is of the node and the very instance that a statement names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_node && held == stated),
))]
pub(crate) fn names_instance(same_node: bool, held: u128, stated: u128) -> bool {
    same_node && held == stated
}

/// Whether the roster was written, or `None` where other writers used up the attempts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == changed(written, contended),
))]
pub(crate) fn roster_changed(written: bool, contended: bool) -> Option<bool> {
    if contended { None } else { Some(written) }
}

/// The settled record answers a statement. Without a record nothing shows an end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answer(contended, held),
))]
pub(crate) fn end_answer<T>(contended: bool, held: Option<T>) -> EndAnswer<T> {
    if contended {
        return EndAnswer::Contended;
    }
    match held {
        Some(record) => EndAnswer::Settled(record),
        None => EndAnswer::Unnamed,
    }
}
