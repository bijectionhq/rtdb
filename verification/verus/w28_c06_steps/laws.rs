//! Composition laws for the decisions used by the production callers.

use crate::{calls_step, contract_step::{self, AbortSeen}, lex, receipt_place};
use vstd::prelude::*;

verus! {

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
