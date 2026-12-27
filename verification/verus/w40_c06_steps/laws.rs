//! Composition laws for the evidence of a cell, stored series values, family journals, table statistics and the interests on rows.

use crate::{
    evidence_w40_step, interests_w40_step, journal_w40_step, memory_w40_step, numeric_w40_step,
    stats_w40_step, takeover_w40_step, verifier_w40_step,
};
use vstd::prelude::*;

verus! {

/// What an unsigned certificate says of its cell changes nothing.
proof fn an_unsigned_takeover_says_nothing(one: bool, other: bool)
    ensures verifier_w40_step::takeover_of(false, one) == verifier_w40_step::takeover_of(false, other),
{
}

/// A key that joined does not join again.
proof fn a_key_joins_once(here: bool)
    ensures !(evidence_w40_step::key_step(here, true) is New),
{
}

/// No two values, and no two spacings, are stored under one tag.
proof fn a_series_tag_names_one_form(
    one: numeric_w40_step::Stored, other: numeric_w40_step::Stored, first: numeric_w40_step::Spaced, second: numeric_w40_step::Spaced,
)
    ensures
        numeric_w40_step::tag_of(one) == numeric_w40_step::tag_of(other) ==> one == other,
        numeric_w40_step::spacing_of(first) == numeric_w40_step::spacing_of(second) ==> first == second,
{
}

/// What several parts cost does not depend on which are added first, also beyond the largest cost.
proof fn costs_add_up_in_any_order(one: int, two: int, three: int)
    requires one >= 0, two >= 0, three >= 0,
    ensures
        numeric_w40_step::capped(numeric_w40_step::capped(one + two) + three)
            == numeric_w40_step::capped(one + numeric_w40_step::capped(two + three)),
{
}

/// A column costs at least what its field alone does.
proof fn a_column_costs_no_less_than_its_field(field: int, samples: int)
    requires field >= 0, samples >= 0,
    ensures numeric_w40_step::capped(field) <= numeric_w40_step::capped(field + 8 * samples),
{
}

/// No two entries of a journal are stored under one tag.
proof fn a_journal_tag_names_one_entry(one: journal_w40_step::Record, other: journal_w40_step::Record)
    ensures journal_w40_step::tag_of(one) == journal_w40_step::tag_of(other) ==> one == other,
{
}

/// Where no turn follows and the root is not beside, nothing stands. A second root never does.
proof fn an_entry_needs_its_place(record: journal_w40_step::Record, follows: bool, beside_root: bool)
    ensures
        !journal_w40_step::stands(record, false, false),
        record is Root ==> !journal_w40_step::stands(record, follows, beside_root),
{
}

/// A suffix that a writer leaves is one that it left before its last entry.
proof fn a_shorter_suffix_stays_within(earlier: u64, later: u64, limit: u64)
    requires journal_w40_step::within(false, true, later, limit), earlier <= later,
    ensures journal_w40_step::within(false, true, earlier, limit),
{
}

/// A list of one part of a certificate is never read as another part.
proof fn a_width_names_one_part(one: takeover_w40_step::Layout, other: takeover_w40_step::Layout)
    ensures takeover_w40_step::width(one) == takeover_w40_step::width(other) ==> one == other,
{
}

/// Statistics that stay as they are are told as ones that follow, never as ones to count again.
proof fn unchanged_statistics_follow(follows: bool, uncounted: int, sketches: int)
    requires stats_w40_step::unchanged(follows, uncounted, sketches),
    ensures stats_w40_step::tag_of(stats_w40_step::starts(false, follows)) == stats_w40_step::tag_of(stats_w40_step::Start::Turned),
{
}

/// Rows that lead from one tracker to a second, and from that to a third, lead from the first to the third.
proof fn trackers_lead_on_and_on(one: bool, two: bool, three: Option<bool>)
    requires stats_w40_step::leads(one, Some(two)), stats_w40_step::leads(two, three),
    ensures stats_w40_step::leads(one, three),
{
}

/// A commit that decided interests keeps none that it did not name, and one that decided none can write no entry.
proof fn only_a_decision_changes_an_interest(declared: bool, kept: bool)
    ensures
        !(interests_w40_step::entry_of(declared, true, kept) is Keep),
        interests_w40_step::unasked(true, false),
        !interests_w40_step::unasked(false, false),
{
}

/// Which of two lists is asked about the other makes no difference.
proof fn likeness_goes_both_ways(same_mask: bool, len: int, other: int, shared: bool)
    ensures memory_w40_step::likeness_of(same_mask, len, other, shared) == memory_w40_step::likeness_of(same_mask, other, len, shared),
{
}

}
