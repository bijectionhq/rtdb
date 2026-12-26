//! Wave 19 obligations over the shared decisions used by MemberStanding.

use crate::{
    member_end_step::{HeldMember, ending},
    roster_step::{HeldSeat, seating, stays},
    standing::{end_answer, held_seat, names_instance, record_expectation, roster_changed,
        standing_place, withdrawal, write_route},
};
use vstd::prelude::*;

verus! {

/// A new registration may claim exactly those seats omitted by the live read.
fn live_seat(expires_at_millis: i64, now: i64) {
    let live = stays(expires_at_millis, now);
    let claim = seating::<()>(Some(HeldSeat { named: false, expires_at_millis }), false, now);
    assert(live <==> now < expires_at_millis);
    assert(claim is Write <==> !live);
}

fn private_record<T>(control_pool: bool, tag: T) {
    let read = standing_place(control_pool);
    let remove = withdrawal(control_pool, Some(tag));
    assert(read is Record <==> !control_pool);
    assert(read is Record <==> remove is Record);
    assert(read is Roster <==> remove is Seat);
}

/// A foreign node takes precedence even over a missing endpoint.
fn advertisement_key<A>(names_node: bool, control_pool: bool, endpoint: Option<A>) {
    let route = write_route(names_node, control_pool, endpoint);
    assert(route is OtherNode <==> !names_node);
}

fn named_instance(same_node: bool, held: u128, stated: u128, other: u128) {
    let first = names_instance(same_node, held, stated);
    let second = names_instance(same_node, held, other);
    assert(first <==> (same_node && held == stated));
    assert(first && second ==> stated == other);
}

/// Absence allows creation, but a seat can never authorize a private write or deletion.
fn data_expectation<T>(tag: T) {
    let absent = record_expectation::<T>(false, None);
    let seat = record_expectation::<T>(true, None);
    let named = record_expectation(true, Some(tag));
    let remove = withdrawal::<T>(false, None);
    assert(absent == Some(None));
    assert(seat is None && remove is Nothing);
    assert(named == Some(Some(tag)));
}

fn seat_result<T>(written: bool, contended: bool, registration: T) {
    let result = roster_changed(written, contended);
    assert(result is None <==> contended);
    if let Some(changed) = result {
        let held = held_seat(changed, registration);
        assert(held is Some <==> written);
        assert(written ==> held == Some(registration));
    }
}

fn end_evidence(same_node: bool, held: u128, stated: u128, ended: bool, expires_at_millis: i64, now: i64) {
    let named_instance = names_instance(same_node, held, stated);
    let out = ending(Some(HeldMember { named_instance, ended, expires_at_millis }), now);
    assert(out is Write <==> (same_node && held == stated && !ended && expires_at_millis <= now));
    let absent = ending(None, now);
    assert(absent is Refuse);
}

fn write_target<A>(control_pool: bool, endpoint: Option<A>) {
    let read = standing_place(control_pool);
    let route = write_route(true, control_pool, endpoint);
    assert(route is Record <==> read is Record);
    assert(route is NoEndpoint <==> (control_pool && endpoint is None));
    assert(route is Seat <==> (control_pool && endpoint is Some));
    if let crate::standing::WriteRoute::Seat(address) = route {
        assert(endpoint == Some(address));
    }
}

fn settled_record<T>(contended: bool, held: Option<T>) {
    let answer = end_answer(contended, held);
    assert(answer is Contended <==> contended);
    assert(answer is Unnamed <==> (!contended && held is None));
    assert(answer is Settled <==> (!contended && held is Some));
    if let crate::standing::EndAnswer::Settled(record) = answer {
        assert(held == Some(record));
    }
}

fn withdraw_record<T>(control_pool: bool, tag: Option<T>) {
    let remove = withdrawal(control_pool, tag);
    assert(remove is Seat <==> control_pool);
    assert(remove is Nothing <==> (!control_pool && tag is None));
    assert(remove is Record <==> (!control_pool && tag is Some));
    if let crate::standing::Withdrawal::Record(removed) = remove {
        assert(tag == Some(removed));
    }
}

}
