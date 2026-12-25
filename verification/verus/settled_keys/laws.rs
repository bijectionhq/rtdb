// The order of two keys that no library decides.

use crate::{
    byte_order_keys::two_byte_strings,
    key::{OrderKey, buffer_of, is_number, one_family},
    scalar_order::reverse_order,
    settled::settled_order,
    truth::Order,
};
use vstd::prelude::*;

verus! {

// LAW: only numbers that are not both integers, two URIs and two collections of one kind are left without an answer.
pub proof fn what_is_left(left: OrderKey<'_>, right: OrderKey<'_>)
    ensures
        settled_order(left, right) is None <==> one_family(left, right) && {
            ||| is_number(left) && !(left is Int && right is Int)
            ||| left is Uri
            ||| left is List
            ||| left is Set
            ||| left is Map
            ||| left is Struct
        },
{
}

// LAW: exchanging the two keys reverses the answer.
#[verifier::rlimit(30)]
pub proof fn an_exchange_reverses(left: OrderKey<'_>, right: OrderKey<'_>)
    ensures
        settled_order(left, right) is Some <==> settled_order(right, left) is Some,
        settled_order(left, right) is Some
            ==> settled_order(right, left)->0 == reverse_order(settled_order(left, right)->0),
{
    if crate::key::rank_of(left) == crate::key::rank_of(right) {
        if let (Some(a), Some(b)) = (buffer_of(left), buffer_of(right)) { two_byte_strings(a, b); }
        match left {
            OrderKey::Null => {}
            OrderKey::Bool(_) => {}
            OrderKey::Int(_) => {}
            OrderKey::Day(_) => {}
            OrderKey::Local(_) => {}
            OrderKey::Instant(_) => {}
            OrderKey::TimeNanos(_) => {}
            OrderKey::DurationNanos(_) => {}
            OrderKey::IntervalYearMonth(_) => {}
            OrderKey::IntervalDayNanos(_) => {}
            OrderKey::IntervalDayTime { .. } => {}
            OrderKey::IntervalMonthDayNano { .. } => {}
            OrderKey::Oid(_) => {}
            OrderKey::RegClass(_) => {}
            OrderKey::RegProc(_) => {}
            OrderKey::Text(_) => {}
            OrderKey::Keyword(_) => {}
            OrderKey::Binary(_) => {}
            OrderKey::Uuid(_) => {}
            OrderKey::TimestampTzRange { .. } => {}
            _ => {}
        }
    }
}

// LAW: two byte buffers of one family tie exactly when their bytes are the same.
pub proof fn a_tie_has_the_same_bytes(left: OrderKey<'_>, right: OrderKey<'_>)
    requires one_family(left, right), buffer_of(left) is Some,
    ensures settled_order(left, right) == Some(Order::Equal) <==> buffer_of(left) == buffer_of(right),
{
    two_byte_strings(buffer_of(left)->0, buffer_of(right)->0);
}

}
