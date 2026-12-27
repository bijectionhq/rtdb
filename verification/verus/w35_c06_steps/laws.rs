//! Composition laws for failed reads of evidence, placed tables, valid times, charged groups and disposals.

use crate::{due_w35_step as due, lowering_w35_step as lowering, query_w35_step as query, refusal_w35_step::{self as refusal, Ground}};
use vstd::prelude::*;

verus! {

/// Whatever else the error says, a denial is told as the denial that it is.
proof fn a_denial_is_always_told<D>(denial: D, elsewhere: bool)
    ensures refusal::grounded(Some(denial), elsewhere) == Ground::Denied(denial),
{
}

/// Evidence that another node can judge never reaches the row that may tell it as damaged.
proof fn sound_evidence_is_never_judged_by_category<D>(denial: Option<D>)
    ensures !(refusal::grounded(denial, true) is Category),
{
}

/// No define of a batch takes the place of a table back.
proof fn a_placed_table_stays_placed(head: bool, defined: bool, later: bool)
    requires lowering::placed_by(head, defined),
    ensures lowering::placed_by(head, defined || later), lowering::placed_by(true, later),
{
}

/// A row without an end outlives every row with one.
proof fn an_open_row_ends_last(to: Option<i64>)
    ensures lowering::end_of(to) <= lowering::end_of(None),
{
}

/// The charge of a key covers the form that is shown, so what is released of it is never more than what is held.
proof fn a_charged_key_covers_its_shown_form(shown: u64)
    ensures shown <= query::within_charge(shown + shown),
{
}

/// The order in which values join a set does not change what the set holds.
proof fn the_order_of_values_charges_the_same(held: u64, one: u64, other: u64)
    ensures
        query::within_charge(query::within_charge(held + one) + other)
            == query::within_charge(query::within_charge(held + other) + one),
{
}

/// A disposal without a time of its own waits for no other.
proof fn an_undated_disposal_waits_for_none(at: i64)
    requires at >= 0,
    ensures due::disposed_at(None) <= due::disposed_at(Some(at)),
{
}

}
