//! Composition of the decisions made at each production boundary.

use crate::{accounts_step, counts, exact_mirror_step};
use std::cmp::Ordering;
use crate::unary_step::{UnaryBudget, charges};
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
