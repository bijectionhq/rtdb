//! Composition of the production steps at their admission and truncation boundaries.

use crate::{life_step, origin_step, peer_step, rotation_step};
use vstd::prelude::*;

verus! {

fn a_file_token_is_reused_only_until_reread(now: i64, ttl: u64, lookup: i64) {
    let token = life_step::of_file(None, now, ttl);
    assert(token is Some <==> ttl > 0 && now + ttl <= i64::MAX);
    if let Some(life) = token {
        assert(life == life_step::CredentialLifetime::ReadAgainAt((now + ttl) as i64));
        let cached = life_step::reuses(life, lookup, 0);
        let fallback = life_step::stands_in(life, true, lookup);
        assert(cached <==> lookup < now + ttl);
        assert(!fallback);
    }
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

fn exact_digest_frame(present: bool) -> (out: Option<bool>)
    ensures out == Some(present),
{
    peer_step::digest_frame(peer_step::marker(present), peer_step::frame_width(present))
}

fn short_digest_frame(available: usize) -> (out: Option<bool>)
    requires available < 33,
    ensures out is None,
{
    peer_step::digest_frame(peer_step::marker(true), available)
}

}
