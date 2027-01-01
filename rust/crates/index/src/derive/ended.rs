//! What one edit ends of the valid time a version still holds, and what of it survives.
//!
//! An index section retracts each slice the edit meets, whole, and asserts what is left of it on either side. The two
//! must match what the version held before and holds after, or a sum of signs drifts from the rows without a sign of it.

#![allow(unexpected_cfgs)]

#[path = "ended_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_step;

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::valid_coverage::separate;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The slices `start..end` end. Of them, `left` and `right` survive outside the edit.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ended {
    pub start: usize,
    pub end: usize,
    pub left: Option<(i64, i64)>,
    pub right: Option<(i64, i64)>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The edit over `[lo, hi)` covers an instant of the slice.
pub open spec fn met(slice: (i64, i64), lo: i64, hi: i64) -> bool { slice.0 < hi && lo < slice.1 }

pub open spec fn one(slice: Option<(i64, i64)>) -> Seq<(i64, i64)> {
    match slice { Some(slice) => seq![slice], None => seq![] }
}

/// What the version holds after the edit.
pub open spec fn after(slices: Seq<(i64, i64)>, ended: Ended) -> Seq<(i64, i64)> {
    slices.subrange(0, ended.start as int) + one(ended.left) + one(ended.right)
        + slices.subrange(ended.end as int, slices.len() as int)
}

}

impl Ended {
    /// The range to splice out and the two possible fragments to put back, in order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.0.start == self.start,
            out.0.end == self.end,
            out.1@[0] == self.left,
            out.1@[1] == self.right,
            forall|slices: Seq<(i64, i64)>| self.start <= self.end <= slices.len() ==>
                #[trigger] after(slices, self) == slices.subrange(0, out.0.start as int)
                    + one(out.1@[0]) + one(out.1@[1]) + slices.subrange(out.0.end as int, slices.len() as int),
    ))]
    pub fn replacement(self) -> (core::ops::Range<usize>, [Option<(i64, i64)>; 2]) {
        (self.start..self.end, ended_step::survivors(self.left, self.right))
    }

    /// The edit ends all of a version that held `slices` slices.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.start < self.end <= slices,
        ensures out == (self.start == 0 && self.end == slices && self.left is None && self.right is None),
    ))]
    pub fn whole(self, slices: usize) -> bool {
        self.start == 0 && self.end == slices && self.left.is_none() && self.right.is_none()
    }
}

/// What an edit over `[lo, hi)` ends of `slices`. An edit that covers no instant of them ends nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires separate(slices@),
    ensures
        match out {
            None => forall|i: int| 0 <= i < slices@.len() ==> lo >= hi || !met(#[trigger] slices@[i], lo, hi),
            Some(ended) => {
                &&& lo < hi
                &&& ended.start < ended.end <= slices@.len()
                &&& forall|i: int| 0 <= i < slices@.len() ==>
                    met(#[trigger] slices@[i], lo, hi) == (ended.start <= i < ended.end)
                &&& ended.left == (if slices@[ended.start as int].0 < lo { Some((slices@[ended.start as int].0, lo)) } else { None })
                &&& ended.right == (if hi < slices@[ended.end - 1].1 { Some((hi, slices@[ended.end - 1].1)) } else { None })
            },
        },
))]
pub fn ended(slices: &[(i64, i64)], lo: i64, hi: i64) -> Option<Ended> {
    if lo >= hi { return None; }
    // Both endpoints increase along the disjoint slices. Touching the edit alone never ends a slice.
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = |slice: (i64, i64)| slice.1 <= lo; }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost reached = |slice: (i64, i64)| slice.0 < hi; }
    let ends_before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (slice.1 <= lo)))]
        |slice: &(i64, i64)| -> bool { slice.1 <= lo }
    };
    let starts_before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (slice.0 < hi)))]
        |slice: &(i64, i64)| -> bool { slice.0 < hi }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(before) }
    let start = cut::partition_point(slices, ends_before);
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(reached) }
    let end = cut::partition_within(slices, start, slices.len(), starts_before);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < slices@.len() && before(#[trigger] slices@[j])
            implies before(#[trigger] slices@[i]) by { assert(slices@[i].1 < slices@[j].0 && slices@[j].0 < slices@[j].1); }
        assert forall|i: int, j: int| start <= i < j < slices@.len() && reached(#[trigger] slices@[j])
            implies reached(#[trigger] slices@[i]) by { assert(slices@[i].0 < slices@[i].1 && slices@[i].1 < slices@[j].0); }
        assert(cut::descends(slices@, before, 0, slices@.len() as int));
        assert(cut::descends(slices@, reached, start as int, slices@.len() as int));
        assert(cut::cut(slices@, before, 0, start as int, slices@.len() as int));
        assert(cut::cut(slices@, reached, start as int, end as int, slices@.len() as int));
        assert forall|i: int| 0 <= i < slices@.len() implies met(#[trigger] slices@[i], lo, hi) == (start <= i < end) by {
            if i < start {
                assert(before(slices@[i]));
            } else {
                assert(!before(slices@[i]));
                if i < end { assert(reached(slices@[i])); } else { assert(!reached(slices@[i])); }
            }
        }
    }
    if start == end { return None; }
    let left = slices[start].0;
    let right = slices[end - 1].1;
    Some(Ended {
        start,
        end,
        left: if left < lo { Some((left, lo)) } else { None },
        right: if hi < right { Some((hi, right)) } else { None },
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn held(slices: &[(i64, i64)], at: i64) -> i64 { slices.iter().filter(|(lo, hi)| *lo <= at && at < *hi).count() as i64 }

    #[test]
    fn both_cuts_of_a_fragmented_version_match_intersection_including_touching_edges() {
        let mut spans = vec![(i64::MIN, i64::MIN + 5)];
        spans.extend((-512i64..=512).map(|i| (i * 5, i * 5 + 3)));
        spans.push((i64::MAX - 5, i64::MAX));
        let bounds = [
            i64::MIN, i64::MIN + 5, -2561, -2560, -2559, -2557, -4, -2, -1, 0, 1, 2, 3, 5,
            2558, 2559, 2560, 2562, 2563, 2564, i64::MAX - 5, i64::MAX - 1, i64::MAX,
        ];
        for n in [0, 1, 2, 16, 511, 512, 513, spans.len()] {
            let slices = &spans[..n];
            for lo in bounds {
                for hi in bounds {
                    let meets = |&(a, b): &(i64, i64)| a.max(lo) < b.min(hi);
                    let expected = slices.iter().position(meets).map(|first| {
                        let last = slices.iter().rposition(meets).unwrap();
                        Ended {
                            start: first,
                            end: last + 1,
                            left: (slices[first].0 < lo).then_some((slices[first].0, lo)),
                            right: (hi < slices[last].1).then_some((hi, slices[last].1)),
                        }
                    });
                    assert_eq!(ended(slices, lo, hi), expected, "{lo}..{hi} over {n} slices");
                }
            }
        }
    }

    #[test]
    fn what_ends_and_what_survives_add_up_to_what_is_left() {
        let slices = [(-8, -4), (1, 3), (6, 9)];
        for lo in -10..=10 {
            for hi in lo..=10 {
                let mut left = slices.to_vec();
                let (mut minus, mut plus) = (Vec::new(), Vec::new());
                if let Some(ended) = ended(&slices, lo, hi) {
                    minus = slices[ended.start..ended.end].to_vec();
                    let (range, fragments) = ended.replacement();
                    assert_eq!(range, ended.start..ended.end);
                    assert_eq!(fragments, [ended.left, ended.right]);
                    plus = fragments.into_iter().flatten().collect();
                    left.splice(range, fragments.into_iter().flatten());
                    assert_eq!(ended.whole(slices.len()), left.is_empty());
                }
                for at in -11..=11 {
                    assert_eq!(held(&left, at), i64::from(held(&slices, at) == 1 && !(lo <= at && at < hi)), "{lo}..{hi} at {at}");
                    assert_eq!(held(&slices, at) - held(&minus, at) + held(&plus, at), held(&left, at), "{lo}..{hi} at {at}");
                }
                assert!(left.windows(2).all(|pair| pair[0].1 < pair[1].0));
            }
        }
    }

    #[test]
    fn an_empty_edit_splits_no_slice() {
        assert_eq!(ended(&[(0, 10)], 5, 5), None);
        assert_eq!(ended(&[(0, 10)], 0, 0), None);
    }
}
