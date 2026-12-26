//! Composition laws for the decisions used by the six production callers.

use crate::{balancer_step, births_step, common_step, footprint_step, histogram_step, ordered_reads_step};
use vstd::prelude::*;

verus! {

/// A bin states the exponent and the sixteenth that were counted in it.
proof fn a_bin_gives_its_value_back(exponent: int, minimum: int, sixteenth: int)
    requires minimum <= exponent, 0 <= sixteenth < 16,
    ensures
        histogram_step::exponent_of(minimum, histogram_step::bin_of(exponent, minimum, sixteenth)) == exponent,
        (histogram_step::bin_of(exponent, minimum, sixteenth) - 1) % 16 == sixteenth,
{
}

/// A range that holds an exponent has a counter for each of its sixteenths, and none of them counts the zeros.
proof fn a_held_exponent_has_its_bins(low: int, width: int, exponent: int, sixteenth: int)
    requires histogram_step::holds(low, width, exponent), 0 <= sixteenth < 16,
    ensures 1 <= histogram_step::bin_of(exponent, low, sixteenth) <= 16 * width,
{
}

/// One name spells one run of bytes.
proof fn a_name_spells_one_key(hex: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires births_step::spells(hex, one), births_step::spells(hex, other),
    ensures one == other,
{
    assert forall|i: int| 0 <= i < one.len() implies one[i] == other[i] by {
        assert(births_step::byte_at(hex, i) == Some(one[i]));
        assert(births_step::byte_at(hex, i) == Some(other[i]));
    }
    assert(one =~= other);
}

/// The tag of a claim gives back the form that wrote it, and no other tag is one.
proof fn a_claim_gives_its_form_back(form: common_step::FixedForm, tag: u8)
    ensures
        common_step::form_of(common_step::tag_of(form)) == Some(form),
        common_step::form_of(tag) == Some(form) ==> tag == common_step::tag_of(form),
{
}

/// What a replaced key charges and gives back is the difference of the two.
proof fn a_replaced_key_settles_its_charge(key: int, prior: int)
    ensures common_step::grown(key, prior) - common_step::grown(prior, key) == key - prior,
{
}

/// A cap in the middle of a sum does not change its capped end.
proof fn a_charge_is_capped_once(row: int, key: int)
    requires 0 <= row, 0 <= key,
    ensures common_step::capped(common_step::capped(row) + key) == common_step::capped(row + key),
{
}

/// A line that holds a boundary holds each earlier one of the same issuer.
proof fn a_line_reaches_back(own: bool, through: Option<u64>, earlier: u64, later: u64)
    requires ordered_reads_step::on_line(own, through, later), earlier <= later,
    ensures ordered_reads_step::on_line(own, through, earlier),
{
}

/// A batch that stands at the fork or before it lies on the line of the fork.
proof fn a_batch_before_the_fork_is_on_its_line(tx: i64, fork: u64)
    requires footprint_step::stands_through(tx, fork),
    ensures ordered_reads_step::on_line(false, Some(fork), tx as u64),
{
}

/// A batch that stands at one position stands at each later one.
proof fn a_batch_stands_from_its_position_on(tx: i64, position: u64, later: u64)
    requires footprint_step::stands_through(tx, position), position <= later,
    ensures footprint_step::stands_through(tx, later),
{
}

/// A failure that is overdue stays so until it ends.
proof fn an_overdue_failure_stays_overdue(since: i64, now: i64, later: i64, after: i64)
    requires balancer_step::passed(since, now, after), now <= later,
    ensures balancer_step::passed(since, later, after),
{
}

}
