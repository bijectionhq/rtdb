//! The versions of one row that meet a window, newest first, without reading each.
//!
//! Beside every version stands the envelope of the block that ends at it. A block that ends before `end` begins at `end`
//! without its lowest set bit, so a walk back over `n` versions passes a run that misses the window in at most `log n` steps.
//! Here a version counts from the oldest one.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::window_step::meets;
use super::window_step::within;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub trait Versions {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T: ?Sized> Versions for T {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The versions of a row, oldest first, and the envelope that is kept beside each.
pub trait Versions {
    spec fn spans(&self) -> Seq<(i64, i64)>;
    spec fn envelopes(&self) -> Seq<(i64, i64)>;
}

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

/// A row's versions as a store keeps them.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub trait Enveloped: Versions {
    /// The valid time of the version, and the envelope beside it.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires at < self.spans().len(), at < self.envelopes().len(),
        ensures out.0 == self.spans()[at as int], out.1 == self.envelopes()[at as int],
    ))]
    fn block(&self, at: usize) -> ((i64, i64), (i64, i64));
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires 0 < end,
    ensures out == block_start(end as int), out < end,
))]
fn before_block(end: usize) -> usize {
    let bits = end as u64;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        a_block_is_not_empty(bits);
        assert(bits - 1 == sub(bits, 1));
    }
    (bits & (bits - 1)) as usize
}

/// The envelope of a version that is appended to the `count` older ones.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        count == older.spans().len(), count < usize::MAX,
        enveloped(older.spans(), older.envelopes()),
    ensures enveloped(older.spans().push(span), older.envelopes().push(out)),
))]
pub fn appended(older: &impl Enveloped, count: usize, span: (i64, i64)) -> (i64, i64) {
    let start = before_block(count + 1);
    let mut envelope = span;
    let mut end = count;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            count == older.spans().len(), end <= count, start == block_start(count + 1),
            enveloped(older.spans(), older.envelopes()),
            covers(envelope, span),
            forall|i: int| end <= i < count ==> covers(envelope, #[trigger] older.spans()[i]),
        decreases end,
    ))]
    while end > start {
        let (_, block) = older.block(end - 1);
        let below = before_block(end);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|i: int| below <= i < end implies covers(block, #[trigger] older.spans()[i]) by {
                assert(covers(older.envelopes()[end as int - 1], older.spans()[i]));
            }
        }
        if block.0 < envelope.0 { envelope.0 = block.0; }
        if envelope.1 < block.1 { envelope.1 = block.1; }
        end = below;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        let spans = older.spans().push(span);
        let envelopes = older.envelopes().push(envelope);
        assert forall|at: int, i: int| 0 <= at < spans.len() && block_start(at + 1) <= i <= at implies
            covers(#[trigger] envelopes[at], #[trigger] spans[i]) by {
            if at < count {
                assert(envelopes[at] == older.envelopes()[at]);
                assert(spans[i] == older.spans()[i]);
            } else if i < count {
                assert(spans[i] == older.spans()[i]);
            }
        }
    }
    envelope
}

/// The newest version from `from` on and before `below` that meets `[lo, hi)`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        below <= history.spans().len(),
        enveloped(history.spans(), history.envelopes()),
    ensures match out {
        Some(at) => from <= at < below && meets(history.spans()[at as int], lo as int, hi as int)
            && none_meets(history.spans(), at + 1, below as int, lo as int, hi as int),
        None => none_meets(history.spans(), from as int, below as int, lo as int, hi as int),
    },
))]
pub fn newest_meeting(history: &impl Enveloped, from: usize, below: usize, lo: i64, hi: i64) -> Option<usize> {
    let mut end = below;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            end <= below, below <= history.spans().len(),
            enveloped(history.spans(), history.envelopes()),
            none_meets(history.spans(), end as int, below as int, lo as int, hi as int),
        decreases end,
    ))]
    while end > from {
        let (span, envelope) = history.block(end - 1);
        if !within(envelope, lo, hi) {
            let start = before_block(end);
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! {
                assert forall|i: int| start <= i < end implies
                    !meets(#[trigger] history.spans()[i], lo as int, hi as int) by {
                    assert(covers(history.envelopes()[end as int - 1], history.spans()[i]));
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

    struct Kept(Vec<((i64, i64), (i64, i64))>);

    impl Enveloped for Kept {
        fn block(&self, at: usize) -> ((i64, i64), (i64, i64)) { self.0[at] }
    }

    fn kept(spans: &[(i64, i64)]) -> Kept {
        spans.iter().fold(Kept(Vec::new()), |mut kept, span| {
            let envelope = appended(&kept, kept.0.len(), *span);
            kept.0.push((*span, envelope));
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
                    below = newest_meeting(&history, 0, below, lo, hi)?;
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
        assert_eq!(newest_meeting(&history, 1, 4, 0, 1), Some(1));
        assert_eq!(newest_meeting(&history, 2, 4, 0, 1), None);
    }
}
