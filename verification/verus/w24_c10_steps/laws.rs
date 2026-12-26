//! Laws over the steps of gossip answers, derived tags and family reads.

use crate::{call_step, codec_step, gossip_step};
use vstd::prelude::*;

verus! {

/// Hold the continuation fixed. An overflow at the smaller size must persist at the larger size.
fn a_longer_query_never_charges_less(short: usize, long: usize, resumed: usize)
    requires resumed <= short <= long,
{
    let before = call_step::read_charge(short, resumed);
    let after = call_step::read_charge(long, resumed);
    if let Some(large) = after {
        assert(before is Some);
        if let Some(small) = before {
            assert(large as int - small == 32 * (long - short));
        }
    }
}

/// Reclassifying one byte of a fixed frame as continuation removes exactly 28 bytes of reservation.
fn continuations_only_lower_the_charge(whole: usize, first: usize, second: usize)
    requires first <= second <= whole,
{
    let before = call_step::read_charge(whole, first);
    let after = call_step::read_charge(whole, second);
    if let Some(large) = before {
        assert(after is Some);
        if let Some(small) = after {
            assert(large as int - small == 28 * (second - first));
        }
    }
}

fn only_the_configured_family_router_enters(service: u64) {
    let absent = call_step::family_service(None::<(u64, bool)>);
    let unconfigured = call_step::family_service(Some((service, false)));
    let configured = call_step::family_service(Some((service, true)));
    assert(absent is None && unconfigured is None && configured == Some(service));
}

/// A greater limit refuses no answer that a smaller one lets through.
proof fn a_greater_limit_refuses_no_more(summary: usize, log: Option<usize>, limit: usize, greater: usize)
    requires limit <= greater, gossip_step::all_statable(summary, log, limit),
    ensures gossip_step::all_statable(summary, log, greater),
{
}

/// A peer that no longer retains the log can still send the summary that it would have sent with the log.
proof fn a_summary_stands_without_its_log(summary: usize, log: usize, limit: usize)
    requires gossip_step::all_statable(summary, Some(log), limit),
    ensures gossip_step::all_statable(summary, None, limit),
{
}

/// Two places that a byte holds give two tags, so an enum that declares none never shares one.
proof fn two_places_never_share_a_tag(one: int, other: int)
    requires 0 <= one < other <= 255,
    ensures codec_step::tag_at(None, one) as u8 != codec_step::tag_at(None, other) as u8,
{
}



}
