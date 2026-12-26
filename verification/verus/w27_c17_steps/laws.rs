//! Composition of the production lookup, refresh and publication decisions.

use crate::life_step::CredentialLifetime;
use crate::maintenance_step::Work;
use crate::untaken_step::Bucket;
use crate::{maintenance_step, placed_step, refresh_step, side_index_step, text_scores_step, untaken_step};
use vstd::prelude::*;

verus! {

proof fn only_carry_formats_select_through_the_carry_path(name: Seq<char>)
    ensures placed_step::carries(name) <==> (placed_step::format_of(name) != placed_step::Carry::Other),
{
}

proof fn a_probe_cannot_restore_an_unbound_column(column: u32, asked: u32, analyzer: bool, probe: bool, id: u64)
    requires column != asked || !analyzer,
    ensures text_scores_step::selected(text_scores_step::bound(column, asked, analyzer),
        text_scores_step::selected(probe, id)) == None,
{
}

proof fn sections_use_the_changed_root(root: u64, applied: bool)
    ensures maintenance_step::remaining(Some(root), false, applied) == Work::Sections(root),
{
}

proof fn an_absent_root_stops_even_without_deferral(unchanged: bool, applied: bool)
    requires !maintenance_step::deferred(unchanged, applied),
    ensures maintenance_step::remaining(None::<u64>, unchanged, applied) == Work::Done,
{
}

proof fn expiry_stops_both_cache_paths(end: i64, now: i64, margin: u64, unavailable: bool)
    requires now >= end,
    ensures
        !refresh_step::hit(CredentialLifetime::ExpiresAt(end), now, margin),
        !refresh_step::backup(CredentialLifetime::ExpiresAt(end), unavailable, now),
{
}

proof fn a_margin_does_not_shorten_the_fallback_window(end: i64, now: i64, margin: u64)
    requires now < end, now + margin >= end,
    ensures
        !refresh_step::hit(CredentialLifetime::ExpiresAt(end), now, margin),
        refresh_step::backup(CredentialLifetime::ExpiresAt(end), true, now),
{
}

proof fn the_two_section_counts_are_independent(hot: (u64, u64, u64), cold: (u64, u64, u64))
    ensures
        untaken_step::selected(Bucket::Sections, hot, cold) == hot.2,
        untaken_step::selected(Bucket::ColdSections, hot, cold) == cold.1,
        untaken_step::label(Bucket::Sections) == "sections"@,
        untaken_step::label(Bucket::ColdSections) == "cold_sections"@,
{
}

proof fn population_is_exactly_the_closed_interval(first: u128, last: u128, iid: u128)
    ensures side_index_step::covers(side_index_step::population(Some((first, last))), iid)
        <==> (first <= iid <= last),
{
}

proof fn widening_preserves_candidates(lo: u128, first: u128, last: u128, hi: u128, iid: u128)
    requires lo <= first, last <= hi, side_index_step::covers(side_index_step::bounded(first, last), iid),
    ensures side_index_step::covers(side_index_step::bounded(lo, hi), iid),
{
    population_is_exactly_the_closed_interval(first, last, iid);
    population_is_exactly_the_closed_interval(lo, hi, iid);
}

}
