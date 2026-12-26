//! Laws over the steps of gossip answers, derived tags and family reads.

use vstd::prelude::*;

verus! {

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
