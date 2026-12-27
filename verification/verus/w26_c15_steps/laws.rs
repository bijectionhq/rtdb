//! Composition of the production steps at their admission and truncation boundaries.

use crate::{copy_export_step, credential_step, joined_buckets_step, life_step, origin_step, peer_step, rotation_step};
use vstd::prelude::*;

verus! {

proof fn publication_needs_both_clocks(now: i64, expiry: i64, tick: u128, until: u128, lost: bool, revoked: bool)
    requires copy_export_step::allowed(copy_export_step::live_observation(
        copy_export_step::unexpired(now, expiry) && copy_export_step::fresh(tick, until), lost), revoked),
    ensures now < expiry, tick < until, !lost, !revoked,
{
}

proof fn retargeting_cannot_preserve_consent(
    child: bool, name: bool, receipt: bool, audience: bool, ceilings: bool, principal: bool, key: Option<bool>,
)
    requires copy_export_step::consented(child, name, receipt, audience, ceilings), copy_export_step::assigned(principal, key),
    ensures
        child, name, receipt, audience, ceilings,
        !copy_export_step::consented(child, name, !receipt, audience, ceilings),
        !copy_export_step::consented(child, name, receipt, !audience, ceilings),
        !copy_export_step::consented(child, name, receipt, audience, !ceilings),
        !copy_export_step::assigned(!principal, key),
{
}

proof fn provider_and_cache_share_the_expiry(end: Option<i64>)
    ensures life_step::end_of(credential_step::supplied(end)) == end,
{
}

proof fn longer_reuse_cannot_shorten_a_file_window(short: u64, long: u64)
    requires short <= long,
    ensures 0 <= credential_step::ttl(short) <= credential_step::ttl(long) <= u64::MAX,
{
}

proof fn a_routed_value_needs_the_ingress(connection: Option<u32>, first: bool, duplicate: bool)
    requires origin_step::single(first, duplicate), origin_step::route(connection, first) is Some,
    ensures connection is Some, !duplicate,
{
}

proof fn rejection_leaves_exactly_the_earlier_successors(total: usize, bad: usize)
    requires bad < total,
    ensures
        rotation_step::installed(rotation_step::accepted(total, Some(bad)))
            == if bad == 0 { None } else { Some(bad) },
        rotation_step::accepted(total, Some(bad)) < total,
{
}

proof fn an_empty_replacement_removes_the_leaf(bad: Option<usize>)
    ensures rotation_step::installed(rotation_step::accepted(0, bad)) is None,
{
}

proof fn a_digest_marker_round_trips(present: bool)
    ensures
        peer_step::presence(peer_step::flag(present)) == Some(present),
        peer_step::width(present) == if present { 33int } else { 1int },
{
}

proof fn a_supplied_tag_needs_evidence(admission: bool)
    requires peer_step::backed(true, admission),
    ensures admission,
{
}

fn accepted_payload_is_recorded(admitted: bool, recorded: bool, equal: bool) {
    let backed = peer_step::evidence_present(true, admitted);
    let matches_record = peer_step::recorded_matches(recorded, true, equal);
    assert(backed && (!admitted || matches_record) ==> admitted && recorded && equal);
}

proof fn a_positive_limit_observes_every_nonempty_bucket(available: usize, most: usize)
    requires most > 0,
    ensures
        joined_buckets_step::has_rows(joined_buckets_step::take_count(available, most))
            == joined_buckets_step::has_rows(available),
{
}

proof fn a_full_prefix_leaves_only_the_excess(available: usize, most: usize)
    ensures
        joined_buckets_step::left_to_take(joined_buckets_step::take_count(available, most), available)
            == if available > most { available - most } else { 0 },
{
}

}
