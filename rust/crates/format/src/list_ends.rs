//! Where the values of each list of a column end: the offsets that Arrow stores in 32 bits.
//!
//! The first offset is zero and none is less than the one before it, so each list has its own bytes and all of them lie below
//! the total. A length that would pass the last offset is refused and changes nothing. `verification/verus/list_ends` mounts
//! this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct ListEnds {
    ends: Vec<i32>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl ListEnds {
    pub closed spec fn offsets(self) -> Seq<i32> { self.ends@ }

    pub open spec fn well(self) -> bool {
        &&& self.offsets().len() > 0
        &&& self.offsets()[0] == 0
        &&& forall|a: int, b: int| 0 <= a <= b < self.offsets().len() ==> #[trigger] self.offsets()[a] <= #[trigger] self.offsets()[b]
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ListEnds {
    /// The offsets of no list.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.offsets() == seq![0i32]))]
    pub fn none() -> ListEnds {
        let mut ends = Vec::new();
        ends.push(0);
        #[cfg(verus_keep_ghost)]
        proof! { assert(ends@ =~= seq![0i32]); }
        ListEnds { ends }
    }

    /// Where the last list ends.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures 0 <= out, out == self.offsets().last(),
    ))]
    pub fn last(&self) -> i32 { self.ends[self.ends.len() - 1] }

    /// Adds a list of `length` values, or answers `false` where no offset states its end.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out == (old(self).offsets().last() + length <= i32::MAX),
            out ==> final(self).offsets() == old(self).offsets().push((old(self).offsets().last() + length) as i32),
            !out ==> final(self).offsets() == old(self).offsets(),
    ))]
    pub fn push(&mut self, length: usize) -> bool {
        let end = self.last();
        if length > (i32::MAX - end) as usize { return false; }
        self.ends.push(end + length as i32);
        true
    }

    /// The values of all lists.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == self.offsets().last(),
    ))]
    pub fn total(&self) -> usize { self.last() as usize }

    /// Where the values of list `at` lie.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures match out {
            Some(place) => at + 1 < self.offsets().len() && place.start == self.offsets()[at as int]
                && place.end == self.offsets()[at + 1] && place.start <= place.end <= self.offsets().last(),
            None => at + 1 >= self.offsets().len(),
        },
    ))]
    pub fn place(&self, at: usize) -> Option<std::ops::Range<usize>> {
        if at >= self.ends.len() - 1 { return None; }
        Some(self.ends[at] as usize..self.ends[at + 1] as usize)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.offsets()))]
    pub fn into_offsets(self) -> Vec<i32> { self.ends }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::ListEnds;

    #[test]
    fn offsets_grow_to_the_last_one_and_a_refused_length_changes_nothing() {
        let mut ends = ListEnds::none();
        assert!(ends.push(3) && ends.push(0) && ends.push(i32::MAX as usize - 3) && ends.push(0));
        assert!(!ends.push(1) && !ends.push(usize::MAX));
        assert_eq!((ends.place(0), ends.place(1), ends.place(4)), (Some(0..3), Some(3..3), None));
        assert_eq!(ends.total(), i32::MAX as usize);
        assert_eq!(ends.into_offsets(), [0, 3, 3, i32::MAX, i32::MAX]);
    }
}
