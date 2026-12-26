//! Composition of the decisions made at each production boundary.

use crate::{accounts_step, counts, exact_mirror_step};
use crate::key_answer::{BindingRead, Inquiry, KeyAnswer, KeyAsker, inquiry, key_answer, may_bind};
use std::cmp::Ordering;
use crate::unary_step::{UnaryBudget, charges};
use crate::statement_step::{Charge, query_width, retain, snapshot_width};
use vstd::prelude::*;

verus! {

fn a_normalizing_value_is_never_a_zero_weight(average: Option<u64>) {
    if let Some(bits) = counts::normalizer(average) {
        let weight = counts::nonzero_weight(bits);
        assert(weight == average && weight == Some(bits));
    }
}

fn neither_signed_zero_contributes() {
    let positive = counts::nonzero_weight(0);
    let negative = counts::nonzero_weight(0x8000_0000_0000_0000);
    assert(positive is None && negative is None);
}

/// A chain opens the existing binding without a pool lookup.
/// Installing a binding still requires coverage of the database and feed.
fn a_proved_member_never_consults_the_pool<T>(birth: Option<T>, covered: bool) -> (out: (Inquiry<T>, bool))
    ensures
        !(out.0 is LastPool),
        out.0 == Inquiry::Answer(KeyAnswer::Unbound) <==> birth is None,
        out.0 == Inquiry::Answer(KeyAnswer::Told) <==> birth is Some,
        out.1 == covered,
{
    (inquiry(true, birth), may_bind(Some(covered)))
}

/// The lookup names the bound birth itself.
/// Even without a chain restriction, a foreign pool may learn only that the key could be used.
fn a_stated_binding_requires_a_pool_lookup<T>(birth: T, here: bool) -> (out: (Inquiry<T>, KeyAnswer, bool))
    ensures
        out.0 == Inquiry::LastPool(birth),
        out.1 is Told <==> here,
        out.1 is Unknown <==> !here,
        !(out.1 is Unbound),
        out.2,
{
    let request = inquiry(false, Some(birth));
    let reply = key_answer(KeyAsker::Stated, BindingRead::Bound { here });
    (request, reply, may_bind(None))
}

proof fn every_accepted_page_has_a_positive_bounded_size(limit: u32)
    requires accounts_step::page(limit) is Some,
    ensures 1 <= accounts_step::size(limit) <= 256,
        accounts_step::page(accounts_step::size(limit)) == accounts_step::page(limit),
{
}

proof fn only_one_prefix_of_a_given_length_can_match(key: Seq<u8>, left: Seq<u8>, right: Seq<u8>)
    requires
        left.len() == right.len(),
        accounts_step::prefixed(key, left),
        accounts_step::prefixed(key, right),
    ensures left == right,
{
    assert forall|i: int| 0 <= i < left.len() implies #[trigger] left[i] == right[i] by {
        assert(key[i] == left[i]);
        assert(key[i] == right[i]);
    }
    assert(left =~= right);
}



fn an_absent_setting_cannot_increase_arity(token: Option<usize>, time: Option<usize>) {
    let snapshot = snapshot_width(token, time);
    let combined = query_width(None, token, time);
    assert(combined == snapshot);
}

fn retained_size_is_independent_of_payload_order(base: usize, stamp: usize, value: usize) {
    let first = match retain::<u8>(base, Charge::Timestamp(stamp)) {
        Ok(Some(n)) => retain(n, Charge::Literal(Ok(value))),
        other => other,
    };
    let second = match retain::<u8>(base, Charge::Literal(Ok(value))) {
        Ok(Some(n)) => retain(n, Charge::Timestamp(stamp)),
        other => other,
    };
    assert(first == second);
    assert(first is Ok);
    assert((first == Ok(None)) <==> (base + stamp + value > usize::MAX));
}

proof fn a_covered_cut_has_an_order(order: Option<Ordering>)
    requires exact_mirror_step::covers(order),
    ensures exact_mirror_step::available(order, exact_mirror_step::Miss::Incomparable) is Ok,
        order != Some(Ordering::Greater),
{
}

proof fn a_foreign_snapshot_cannot_serve_an_equal_cut(asked: u128, installed: u128)
    requires asked != installed,
    ensures exact_mirror_step::scope(asked, installed) is Err,
{
}

proof fn a_read_checks_the_same_bytes_it_charges(factor: usize, bytes: usize)
    ensures
        charges(UnaryBudget::Read(factor), bytes).0 == Some(bytes),
        charges(UnaryBudget::Read(factor), bytes).1 == Some((bytes, factor)),
{
}

proof fn uncharged_requests_have_neither_limit_nor_reservation(bytes: usize)
    ensures charges(UnaryBudget::Uncharged, bytes) == (None, None),
{
}

}
