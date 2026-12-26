//! Laws over the steps of gossip answers, derived tags and family reads.

use crate::{call_step, codec_step, gossip_step, history_step};
use crate::contribution_step;
use vstd::prelude::*;

verus! {

/// Splitting a run preserves every slot in order and leaves no gap at the cut.
fn split_guard_ordinals(first: usize, guards: &[u32])
    requires 2 <= guards@.len(), first + guards@.len() <= usize::MAX,
{
    let (left, right) = contribution_step::halves(guards);
    assert(left@ + right@ =~= guards@);
    assert(0 < left@.len() && 0 < right@.len());
    let next = contribution_step::behind(first, left.len());
    let last_left = contribution_step::last_ordinal(first, left.len());
    let last_right = contribution_step::last_ordinal(next, right.len());
    let last = contribution_step::last_ordinal(first, guards.len());
    assert(last_left is Some && last_right is Some);
    assert(last_left matches Some(index) ==> index as int + 1 == next);
    assert(last_right == last);
}

/// A read over the suffix and an explicit read at its head select the same definition history.
fn an_explicit_head_cut_agrees_with_a_suffix_read(head: u64, own: Option<u64>, untimed: u64) {
    let suffix = history_step::read_cut(true, head, own, untimed);
    let explicit = history_step::read_cut(false, head, Some(head), untimed);
    let fallback = history_step::read_cut(false, head, None, untimed);
    assert(suffix == explicit && explicit == head);
    assert(fallback == untimed);
}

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
