//! Composition of proof framing, link limits and commit path evidence.
use crate::proof_w45_step::{LinkStep, evidenced, matching_payload, next_link};
use vstd::prelude::*;

verus! {

proof fn a_linkless_path_needs_direct_evidence(
    actual: u32, expected: u32, size: usize, successor: usize, votes: usize, limit: usize,
)
    requires matching_payload(actual, expected, size),
    ensures
        actual == expected,
        size > 0,
        next_link(0, 0, limit) == LinkStep::Done,
        evidenced(successor, votes, 0) <==> successor > 0 || votes > 0,
{
}

proof fn the_last_link_completes_the_evidence(remaining: usize, count: usize, limit: usize)
    requires next_link(remaining, count, limit) == LinkStep::Read,
    ensures
        count + 1 <= limit,
        next_link(0, (count + 1) as usize, limit) == LinkStep::Done,
        evidenced(0, 0, (count + 1) as usize),
{
}

proof fn a_full_path_rejects_any_suffix(limit: usize, remaining: usize)
    requires remaining > 0,
    ensures
        next_link(remaining, limit, limit) == LinkStep::Full,
        next_link(0, limit, limit) == LinkStep::Done,
{
}

}
