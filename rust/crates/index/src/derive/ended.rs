//! What one edit ends of the valid time a version still holds, and what of it survives.
//!
//! An index section retracts each slice the edit meets, whole, and asserts what is left of it on either side. The two
//! must match what the version held before and holds after, or a sum of signs drifts from the rows without a sign of it.

#![allow(unexpected_cfgs)]

#[path = "ended_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_step;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::valid_coverage::separate;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The slices `start..end` end. Of them, `left` and `right` survive outside the edit.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    let mut start = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= slices@.len(),
            forall|i: int| 0 <= i < start ==> (#[trigger] slices@[i]).1 <= lo,
        decreases slices@.len() - start,
    ))]
    while start < slices.len() && slices[start].1 <= lo { start += 1; }
    let mut end = start;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= end <= slices@.len(),
            forall|i: int| start <= i < end ==> (#[trigger] slices@[i]).0 < hi,
        decreases slices@.len() - end,
    ))]
    while end < slices.len() && slices[end].0 < hi { end += 1; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < slices@.len() implies met(#[trigger] slices@[i], lo, hi) == (start <= i < end) by {
            if start < i { assert(slices@[start as int].1 < slices@[i].0 && slices@[i].0 < slices@[i].1); }
            if end < i { assert(slices@[end as int].1 < slices@[i].0 && slices@[end as int].0 < slices@[end as int].1); }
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
