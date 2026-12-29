//! Composition laws for the decisions used by the five production callers.

use crate::{cold_manifests_step, cursor_metrics_step, exchange_step, gossip_step, unit_name_step};
use vstd::prelude::*;

verus! {

/// A part never ends before it begins or past the end of its key, so its text can always be read.
proof fn a_part_lies_in_its_key(raw: Seq<u8>, from: int)
    requires from <= raw.len(),
    ensures from <= unit_name_step::first_slash(raw, from) <= raw.len(),
    decreases raw.len() - from,
{
    reveal(unit_name_step::first_slash);
    if from < raw.len() && raw[from] != 47 {
        a_part_lies_in_its_key(raw, from + 1);
    }
}

/// No key is owned by both rules: one that starts with `db/` has no part in a storage domain below `data/`.
proof fn one_rule_owns_a_key(raw: Seq<u8>, db: Seq<u8>, roots: Seq<u8>, data: Seq<u8>, family: Seq<u8>)
    requires
        db.len() > 0,
        data.len() > 0,
        db[0] != data[0],
        unit_name_step::between(raw, db, roots) is Some,
    ensures unit_name_step::family_from(raw, data, family) is None,
{
    assert(raw[0 + 0int] == db[0]);
    if unit_name_step::holds_at(raw, 0, data) {
        assert(raw[0 + 0int] == data[0]);
    }
}

/// The length that a peer states for a body is one that its follower takes under the same limit.
proof fn every_stated_body_is_taken(bytes: int, limit: int, stated: u32)
    requires exchange_step::statable(bytes, limit), stated == bytes,
    ensures stated as int <= limit,
{
}

/// Entries that go on from a version start above it, so a follower never applies an entry that it holds.
proof fn no_entry_is_applied_twice(first: u64, through: u64)
    requires exchange_step::goes_on(Some(first), through),
    ensures first > through, !exchange_step::goes_on(Some(first), first),
{
}

/// A read never tells more pruned summaries than it considered.
proof fn no_more_summaries_are_pruned_than_considered(
    held: cold_manifests_step::ColdReadStats, step: cold_manifests_step::ColdStep,
)
    requires held.summaries_pruned <= held.summaries_considered,
    ensures ({
        let after = cold_manifests_step::told(held, step);
        after.summaries_pruned <= after.summaries_considered
    }),
{
}

/// The counters do not depend on the order in which two steps are told.
proof fn counters_ignore_the_order_of_steps(
    held: cold_manifests_step::ColdReadStats, one: cold_manifests_step::ColdStep, other: cold_manifests_step::ColdStep,
)
    ensures
        cold_manifests_step::told(cold_manifests_step::told(held, one), other)
            == cold_manifests_step::told(cold_manifests_step::told(held, other), one),
{
}

/// Offering one more protocol takes none away that was offered.
proof fn an_offered_protocol_stays_offered(held: Seq<Vec<u8>>, protocol: Seq<u8>, out: Seq<Vec<u8>>, at: int)
    requires gossip_step::offers_also(held, protocol, out), 0 <= at < held.len(),
    ensures out[at] == held[at], out.last()@ =~= protocol,
{
}

/// The time of the first answer never changes once it is kept.
proof fn a_later_pull_keeps_the_first_time(held: Option<u64>, one: u64, other: u64, answered: bool)
    ensures
        cursor_metrics_step::first_of(cursor_metrics_step::first_of(held, one, true), other, answered)
            == cursor_metrics_step::first_of(held, one, true),
{
}

/// The counts of a cursor do not depend on the order of its pulls.
proof fn counts_ignore_the_order_of_pulls(held: cursor_metrics_step::Pulls, one: Option<usize>, other: Option<usize>)
    ensures
        cursor_metrics_step::after_pull(cursor_metrics_step::after_pull(held, one), other)
            == cursor_metrics_step::after_pull(cursor_metrics_step::after_pull(held, other), one),
{
}

}
