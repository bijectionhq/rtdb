//! Composition laws for the rows of the served ledger, the refusals that a client reads and the envelope of an append.

use crate::received_step::{self, Request, may_have_applied, request};
use crate::rows_step::{self, Cell, Phase, is_final, is_open, keeps, owes};
use vstd::prelude::*;

verus! {

/// A claim that was written is not owed again, so sending it twice appends nothing.
proof fn a_standing_claim_is_not_owed_again(position: u64, revoked: bool)
    ensures !rows_step::raises(Some(position), revoked, position),
{
}

/// A claim implies every lower one.
proof fn a_claim_implies_every_lower_one(standing: u64, lower: u64, revoked: bool)
    requires lower <= standing,
    ensures !rows_step::raises(Some(standing), revoked, lower),
{
}

/// The row of a claimed segment keeps its base, whatever a later record says.
proof fn a_claimed_row_keeps_its_base<T>(base: T, claimed: Option<T>, frontier: Option<T>)
    ensures rows_step::formed(rows_step::based(Some(base), claimed), frontier) == Cell::Claimed(base),
{
}

/// The first claim after a loss turns the row into a claimed one.
proof fn the_first_claim_after_a_loss_gives_the_base<T>(base: T, frontier: T)
    ensures
        rows_step::formed(rows_step::based(None, None), Some(frontier)) == Cell::BeforeClaim(frontier),
        rows_step::formed(rows_step::based(None, Some(base)), Some(frontier)) == Cell::Claimed(base),
{
}

/// No tail is both owed a settlement and final.
fn an_open_tail_is_not_final(phase: Phase) {
    let open = is_open(phase);
    let last = is_final(phase);
    assert(!(open && last));
}

/// An end that keeps a claim keeps every position that the claim implies.
fn a_kept_claim_keeps_what_it_implies(standing: u64, lower: u64, end: u64) {
    let raised = owes(Some(standing), false, lower);
    let kept = keeps(standing, end);
    let implied = keeps(lower, end);
    assert(kept && !raised ==> implied);
}

/// The rows of two databases never meet.
proof fn the_rows_of_two_databases_are_apart(one: u128, other: u128, key: (u128, u128))
    requires one != other, rows_step::in_span(key, (one, 0), (one, u128::MAX)),
    ensures !rows_step::in_span(key, (other, 0), (other, u128::MAX)),
{
}

/// A ledger without open rows names no database.
proof fn no_rows_name_no_database(out: Seq<u128>, rows: Seq<u128>)
    requires rows_step::names_each(out, rows), rows.len() == 0,
    ensures out.len() == 0,
{
    if out.len() > 0 {
        assert(rows.contains(out[0]));
    }
}

/// A field that the server does not read outweighs a remedy.
fn an_unread_field_offers_no_remedy(remedy: bool) {
    let told = request(true, remedy);
    assert(!(told is Remedy));
}

/// A refusal that states no effect leaves a prior use open.
fn only_a_stated_effect_rules_a_prior_use_out() {
    let unstated = may_have_applied(false);
    let stated = may_have_applied(true);
    assert(unstated && !stated);
}


/// A publication part is one piece, with or without an epoch premise.
fn a_part_is_never_divided(epoch_premise: bool) {
    let part = envelope(true, epoch_premise);
    assert(part is Piece);
}

}
