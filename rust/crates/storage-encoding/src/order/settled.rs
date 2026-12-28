//! The order of two keys wherever it needs no arithmetic on decimals or floats, no URI and no walk of a collection.
//!
//! `node::decide` asks this first. `verification/verus/settled_keys` mounts this file.

#![allow(unexpected_cfgs)]

use super::key::{OrderKey, bytes_of, text_of};
use super::local_time::{day_instant, instants};
use {
    rtdb_scalar::{key_order, native_order},
    rtdb_value::{lex_native, scalar_order},
    rtdb_scalar::truth::Order,
};
#[cfg(verus_keep_ghost)]
use super::{key::rank_of, local_time::{day_order, instant_order}};
#[cfg(verus_keep_ghost)]
use {
    rtdb_scalar::key_order::rank_order,
    rtdb_scalar::lex::before,
    rtdb_value::scalar_order::{bool_order, int_order, reverse_order, then_order},
};
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

#[cfg(verus_keep_ghost)]
verus! {

/// Unsigned bytes from the first to the last, a prefix first.
pub open spec fn bytes_order(left: Seq<u8>, right: Seq<u8>) -> Order {
    if before(left, right) {
        Order::Less
    } else if before(right, left) {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// The order of two keys of one family, and `None` where a number that is no integer, a URI or a collection decides.
pub open spec fn within_order(left: OrderKey<'_>, right: OrderKey<'_>) -> Option<Order> {
    match (left, right) {
        (OrderKey::Null, OrderKey::Null) => Some(Order::Equal),
        (OrderKey::Bool(a), OrderKey::Bool(b)) => Some(bool_order(a, b)),
        (OrderKey::Int(a), OrderKey::Int(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::Day(a), OrderKey::Day(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::Local(a), OrderKey::Local(b)) => Some(instant_order(a.shown(), b.shown())),
        (OrderKey::Day(day), OrderKey::Local(local)) => Some(day_order(day, local.shown())),
        (OrderKey::Local(local), OrderKey::Day(day)) => Some(reverse_order(day_order(day, local.shown()))),
        (OrderKey::Instant(a), OrderKey::Instant(b)) => Some(instant_order(a, b)),
        (OrderKey::Day(day), OrderKey::Instant(instant)) => Some(day_order(day, instant)),
        (OrderKey::Instant(instant), OrderKey::Day(day)) => Some(reverse_order(day_order(day, instant))),
        (OrderKey::Local(local), OrderKey::Instant(instant)) => Some(local.beside(instant)),
        (OrderKey::Instant(instant), OrderKey::Local(local)) => Some(reverse_order(local.beside(instant))),
        (OrderKey::TimeNanos(a), OrderKey::TimeNanos(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::DurationNanos(a), OrderKey::DurationNanos(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::IntervalYearMonth(a), OrderKey::IntervalYearMonth(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::IntervalDayNanos(a), OrderKey::IntervalDayNanos(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::Oid(a), OrderKey::Oid(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::RegClass(a), OrderKey::RegClass(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::RegProc(a), OrderKey::RegProc(b)) => Some(int_order(a as int, b as int)),
        (OrderKey::IntervalDayTime { days: da, millis: ma }, OrderKey::IntervalDayTime { days: db, millis: mb }) =>
            Some(then_order(int_order(da as int, db as int), int_order(ma as int, mb as int))),
        (
            OrderKey::IntervalMonthDayNano { months: ma, days: da, nanos: na },
            OrderKey::IntervalMonthDayNano { months: mb, days: db, nanos: nb },
        ) => Some(then_order(
            int_order(ma as int, mb as int),
            then_order(int_order(da as int, db as int), int_order(na as int, nb as int)),
        )),
        (OrderKey::Text(a), OrderKey::Text(b)) => Some(bytes_order(encode_utf8(a@), encode_utf8(b@))),
        (OrderKey::Keyword(a), OrderKey::Keyword(b)) => Some(bytes_order(encode_utf8(a@), encode_utf8(b@))),
        (OrderKey::Binary(a), OrderKey::Binary(b)) => Some(bytes_order(a@, b@)),
        (OrderKey::Uuid(a), OrderKey::Uuid(b)) => Some(bytes_order(a@, b@)),
        (
            OrderKey::TimestampTzRange { lower: la, upper: ua },
            OrderKey::TimestampTzRange { lower: lb, upper: ub },
        ) => Some(then_order(int_order(la as int, lb as int), int_order(ua as int, ub as int))),
        _ => None,
    }
}

pub open spec fn settled_order(left: OrderKey<'_>, right: OrderKey<'_>) -> Option<Order> {
    match rank_order(rank_of(left), rank_of(right)) {
        Some(order) => Some(order),
        None => within_order(left, right),
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bytes_order(left@, right@)))]
pub(super) fn bytes(left: &[u8], right: &[u8]) -> Order { native_order::read(lex_native::compare(left, right)) }

/// The order of two keys by their families, then within a family. `None` leaves the pair to `node::decide`: numbers
/// that are not both integers, URIs and collections.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled_order(*left, *right)))]
pub(super) fn settled(left: &OrderKey<'_>, right: &OrderKey<'_>) -> Option<Order> {
    let ranked = key_order::by_rank(left.family_rank(), right.family_rank());
    if ranked.is_some() {
        return ranked;
    }
    let order = match (left, right) {
        (OrderKey::Null, OrderKey::Null) => Order::Equal,
        (OrderKey::Bool(a), OrderKey::Bool(b)) => scalar_order::bools(*a, *b),
        (OrderKey::Int(a), OrderKey::Int(b)) => scalar_order::integers(*a, *b),
        // Dates and local times compare by their readings, in whatever zone they were placed.
        (OrderKey::Day(a), OrderKey::Day(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::Local(a), OrderKey::Local(b)) => instants(a.reading(), b.reading()),
        (OrderKey::Day(day), OrderKey::Local(local)) => day_instant(*day, local.reading()),
        (OrderKey::Local(local), OrderKey::Day(day)) => scalar_order::reversed(day_instant(*day, local.reading())),
        // A key outside UTC holds its date as `Local`, so a bare day meets an instant only at UTC midnight.
        (OrderKey::Instant(a), OrderKey::Instant(b)) => instants(*a, *b),
        (OrderKey::Day(day), OrderKey::Instant(instant)) => day_instant(*day, *instant),
        (OrderKey::Instant(instant), OrderKey::Day(day)) => scalar_order::reversed(day_instant(*day, *instant)),
        (OrderKey::Local(local), OrderKey::Instant(instant)) => local.cmp_instant(*instant),
        (OrderKey::Instant(instant), OrderKey::Local(local)) => scalar_order::reversed(local.cmp_instant(*instant)),
        (OrderKey::TimeNanos(a), OrderKey::TimeNanos(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::DurationNanos(a), OrderKey::DurationNanos(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::IntervalYearMonth(a), OrderKey::IntervalYearMonth(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::IntervalDayNanos(a), OrderKey::IntervalDayNanos(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::Oid(a), OrderKey::Oid(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::RegClass(a), OrderKey::RegClass(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::RegProc(a), OrderKey::RegProc(b)) => scalar_order::integers(*a as i128, *b as i128),
        (OrderKey::IntervalDayTime { days: da, millis: ma }, OrderKey::IntervalDayTime { days: db, millis: mb }) =>
            scalar_order::then(
                scalar_order::integers(*da as i128, *db as i128),
                scalar_order::integers(*ma as i128, *mb as i128),
            ),
        (
            OrderKey::IntervalMonthDayNano { months: ma, days: da, nanos: na },
            OrderKey::IntervalMonthDayNano { months: mb, days: db, nanos: nb },
        ) => scalar_order::then(
            scalar_order::integers(*ma as i128, *mb as i128),
            scalar_order::then(
                scalar_order::integers(*da as i128, *db as i128),
                scalar_order::integers(*na as i128, *nb as i128),
            ),
        ),
        // Text, keywords, binary values and UUIDs order by their bytes.
        (OrderKey::Text(a), OrderKey::Text(b)) => bytes(text_of(a).as_bytes(), text_of(b).as_bytes()),
        (OrderKey::Keyword(a), OrderKey::Keyword(b)) => bytes(text_of(a).as_bytes(), text_of(b).as_bytes()),
        (OrderKey::Binary(a), OrderKey::Binary(b)) => bytes(bytes_of(a), bytes_of(b)),
        (OrderKey::Uuid(a), OrderKey::Uuid(b)) => bytes(a.as_slice(), b.as_slice()),
        (
            OrderKey::TimestampTzRange { lower: la, upper: ua },
            OrderKey::TimestampTzRange { lower: lb, upper: ub },
        ) => scalar_order::then(
            scalar_order::integers(*la as i128, *lb as i128),
            scalar_order::integers(*ua as i128, *ub as i128),
        ),
        _ => return None,
    };
    Some(order)
}
