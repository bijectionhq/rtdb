//! The versions of one row that meet a window, newest first, without reading each.
//!
//! Beside every version stands the envelope of the block that ends at it. A block that ends before `end` begins at `end`
//! without its lowest set bit, so a walk back over `n` versions passes a run that misses the window in at most `log n` steps.
//! Here a version counts from the oldest one.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::window_step::meets;
use super::window_step::within;

#[cfg(verus_keep_ghost)]
verus! {

/// Where the block that ends before `end` begins.
pub open spec fn block_start(end: int) -> int { ((end as u64) & sub(end as u64, 1)) as int }

pub open spec fn covers(envelope: (i64, i64), span: (i64, i64)) -> bool {
    envelope.0 <= span.0 && span.1 <= envelope.1
}

/// Each envelope covers every version of its block.
pub open spec fn enveloped(spans: Seq<(i64, i64)>, envelopes: Seq<(i64, i64)>) -> bool {
    &&& spans.len() == envelopes.len()
    &&& forall|at: int, i: int| 0 <= at < spans.len() && block_start(at + 1) <= i <= at ==>
        covers(#[trigger] envelopes[at], #[trigger] spans[i])
}

/// No version from `from` on and before `below` meets the window.
pub open spec fn none_meets(spans: Seq<(i64, i64)>, from: int, below: int, lo: int, hi: int) -> bool {
    forall|i: int| from <= i < below ==> !meets(#[trigger] spans[i], lo, hi)
}

proof fn a_block_is_not_empty(end: u64)
    requires 0 < end,
    ensures (end & sub(end, 1)) < end,
{
    assert((end & sub(end, 1)) < end) by (bit_vector) requires 0 < end;
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < end,
    ensures out == block_start(end as int), out < end,
))]
fn before_block(end: usize) -> usize {
    let bits = end as u64;
    #[cfg(verus_keep_ghost)]
    proof! {
        a_block_is_not_empty(bits);
        assert(bits - 1 == sub(bits, 1));
    }
    (bits & (bits - 1)) as usize
}

/// The envelope of a version that is appended to the `count` older ones. `block` gives the valid time of a version and the
/// envelope that a store keeps beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(spans): Ghost<Seq<(i64, i64)>>, Ghost(envelopes): Ghost<Seq<(i64, i64)>>
    requires
        forall|at: usize| at < spans.len() ==> #[trigger] call_requires(block, (at,)),
        forall|at: usize, out: ((i64, i64), (i64, i64))| at < spans.len() && #[trigger] call_ensures(block, (at,), out)
            ==> out == (spans[at as int], envelopes[at as int]),
        count == spans.len(), count < usize::MAX,
        enveloped(spans, envelopes),
    ensures enveloped(spans.push(span), envelopes.push(out)),
))]
pub fn appended<Block: Fn(usize) -> ((i64, i64), (i64, i64))>(
    count: usize, block: Block, span: (i64, i64),
) -> (i64, i64) {
    let start = before_block(count + 1);
    let mut envelope = span;
    let mut end = count;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|at: usize| at < spans.len() ==> #[trigger] call_requires(block, (at,)),
            forall|at: usize, out: ((i64, i64), (i64, i64))| at < spans.len() && #[trigger] call_ensures(block, (at,), out)
                ==> out == (spans[at as int], envelopes[at as int]),
            count == spans.len(), end <= count, start == block_start(count + 1),
            enveloped(spans, envelopes),
            covers(envelope, span),
            forall|i: int| end <= i < count ==> covers(envelope, #[trigger] spans[i]),
        decreases end,
    ))]
    while end > start {
        let (_, joined) = block(end - 1);
        let below = before_block(end);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| below <= i < end implies covers(joined, #[trigger] spans[i]) by {
                assert(covers(envelopes[end as int - 1], spans[i]));
            }
        }
        if joined.0 < envelope.0 { envelope.0 = joined.0; }
        if envelope.1 < joined.1 { envelope.1 = joined.1; }
        end = below;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let all = spans.push(span);
        let kept = envelopes.push(envelope);
        assert forall|at: int, i: int| 0 <= at < all.len() && block_start(at + 1) <= i <= at implies
            covers(#[trigger] kept[at], #[trigger] all[i]) by {
            if at < count {
                assert(kept[at] == envelopes[at]);
                assert(all[i] == spans[i]);
            } else if i < count {
                assert(all[i] == spans[i]);
            }
        }
    }
    envelope
}

/// The newest version from `from` on and before `below` that meets `[lo, hi)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(spans): Ghost<Seq<(i64, i64)>>, Ghost(envelopes): Ghost<Seq<(i64, i64)>>
    requires
        forall|at: usize| at < spans.len() ==> #[trigger] call_requires(block, (at,)),
        forall|at: usize, out: ((i64, i64), (i64, i64))| at < spans.len() && #[trigger] call_ensures(block, (at,), out)
            ==> out == (spans[at as int], envelopes[at as int]),
        below <= spans.len(),
        enveloped(spans, envelopes),
    ensures match out {
        Some(at) => from <= at < below && meets(spans[at as int], lo as int, hi as int)
            && none_meets(spans, at + 1, below as int, lo as int, hi as int),
        None => none_meets(spans, from as int, below as int, lo as int, hi as int),
    },
))]
pub fn newest_meeting<Block: Fn(usize) -> ((i64, i64), (i64, i64))>(
    block: Block, from: usize, below: usize, lo: i64, hi: i64,
) -> Option<usize> {
    let mut end = below;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|at: usize| at < spans.len() ==> #[trigger] call_requires(block, (at,)),
            forall|at: usize, out: ((i64, i64), (i64, i64))| at < spans.len() && #[trigger] call_ensures(block, (at,), out)
                ==> out == (spans[at as int], envelopes[at as int]),
            end <= below, below <= spans.len(),
            enveloped(spans, envelopes),
            none_meets(spans, end as int, below as int, lo as int, hi as int),
        decreases end,
    ))]
    while end > from {
        let (span, envelope) = block(end - 1);
        if !within(envelope, lo, hi) {
            let start = before_block(end);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| start <= i < end implies
                    !meets(#[trigger] spans[i], lo as int, hi as int) by {
                    assert(covers(envelopes[end as int - 1], spans[i]));
                }
            }
            end = start;
        } else if within(span, lo, hi) {
            return Some(end - 1);
        } else {
            end = end - 1;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kept(spans: &[(i64, i64)]) -> Vec<((i64, i64), (i64, i64))> {
        spans.iter().fold(Vec::new(), |mut kept, span| {
            let envelope = appended(kept.len(), |at| kept[at], *span);
            kept.push((*span, envelope));
            kept
        })
    }

    #[test]
    fn a_walk_finds_what_a_look_at_each_version_finds() {
        let spans: Vec<(i64, i64)> = (0..70).map(|i| (i * 37 % 50, i * 37 % 50 + i % 6)).collect();
        for count in 0..=spans.len() {
            let history = kept(&spans[..count]);
            for (lo, hi) in [(0, 1), (7, 9), (25, 26), (40, 60), (54, i64::MAX), (9, 9)] {
                let mut below = count;
                let walked: Vec<usize> = std::iter::from_fn(|| {
                    below = newest_meeting(|at| history[at], 0, below, lo, hi)?;
                    Some(below)
                }).collect();
                let each: Vec<usize> = (0..count).rev().filter(|at| within(spans[*at], lo, hi)).collect();
                assert_eq!(walked, each, "{count} versions, [{lo}, {hi})");
            }
        }
    }

    #[test]
    fn a_walk_stops_at_its_oldest_version() {
        let history = kept(&[(0, 9), (0, 9), (20, 30), (20, 30)]);
        assert_eq!(newest_meeting(|at| history[at], 1, 4, 0, 1), Some(1));
        assert_eq!(newest_meeting(|at| history[at], 2, 4, 0, 1), None);
    }
}
