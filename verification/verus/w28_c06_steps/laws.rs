//! Composition laws for the decisions used by the production callers.

use crate::{calls_step, contract_step::{self, AbortSeen}, end_order_step::stated, lex, receipt_place};
use vstd::prelude::*;

verus! {

/// Every value of an order is a digest of 32 bytes.
spec fn is_digest(value: Option<Seq<u8>>) -> bool {
    value matches Some(bytes) ==> bytes.len() == 32
}

/// What is digested for one value says which value it was, whatever follows it.
proof fn a_stated_value_is_read_back(one: Option<Seq<u8>>, rest: Seq<u8>, other: Option<Seq<u8>>, tail: Seq<u8>)
    requires is_digest(one), is_digest(other), stated(one) + rest == stated(other) + tail,
    ensures one == other, rest == tail,
{
    let left = stated(one) + rest;
    let right = stated(other) + tail;
    assert(left[0] == stated(one)[0]);
    assert(right[0] == stated(other)[0]);
    match (one, other) {
        (Some(a), Some(b)) => {
            assert(a =~= left.subrange(1, 33));
            assert(b =~= right.subrange(1, 33));
        },
        (None, None) => {},
        _ => { assert(false); },
    }
    let end = stated(one).len() as int;
    assert(rest =~= left.subrange(end, left.len() as int));
    assert(tail =~= right.subrange(end, right.len() as int));
}

/// Two orders on one release that digest the same bytes name the same restore and the same quarantine.
proof fn an_order_names_its_restore_and_its_quarantine(
    restore: Option<Seq<u8>>, quarantine: Option<Seq<u8>>, other_restore: Option<Seq<u8>>, other_quarantine: Option<Seq<u8>>,
)
    requires
        is_digest(restore), is_digest(quarantine), is_digest(other_restore), is_digest(other_quarantine),
        stated(restore) + stated(quarantine) == stated(other_restore) + stated(other_quarantine),
    ensures restore == other_restore, quarantine == other_quarantine,
{
    a_stated_value_is_read_back(restore, stated(quarantine), other_restore, stated(other_quarantine));
    let none = Seq::<u8>::empty();
    assert(stated(quarantine) + none =~= stated(quarantine));
    assert(stated(other_quarantine) + none =~= stated(other_quarantine));
    a_stated_value_is_read_back(quarantine, none, other_quarantine, none);
}

/// The values of two arguments return to the order of the arguments, whichever was evaluated first.
proof fn evaluated_arguments_return_to_their_places<T>(left_first: bool, left: T, right: T)
    ensures
        ({
            let (first, second) = calls_step::in_order(left_first, left, right);
            calls_step::in_order(left_first, first, second) == (left, right)
        }),
{
}

/// Only a store that cannot fence an upload may answer both aborts alike.
proof fn a_repeated_abort_answer_is_unconfirmed<T>(seen: AbortSeen<T>)
    requires contract_step::may_come_first(seen), contract_step::may_come_again(seen),
    ensures seen is Unconfirmed,
{
}

/// No abort of an upload that never completed may say that it published.
proof fn an_abort_never_tells_of_a_publication<T>(seen: AbortSeen<T>)
    requires contract_step::may_come_first(seen) || contract_step::may_come_again(seen),
    ensures !(seen is EndedPublished),
{
}

/// Among ascending events a receipt stands once, so the place that is found is its only one.
proof fn a_receipt_stands_once<T>(items: Seq<T>, of: spec_fn(T) -> [u8; 32], one: int, other: int)
    requires
        receipt_place::ascending(items, of),
        0 <= one < items.len(),
        0 <= other < items.len(),
        of(items[one])@ == of(items[other])@,
    ensures one == other,
{
    lex::order(of(items[one])@, of(items[other])@);
    if one < other { assert(lex::before(of(items[one])@, of(items[other])@)); }
    if other < one { assert(lex::before(of(items[other])@, of(items[one])@)); }
}

}
