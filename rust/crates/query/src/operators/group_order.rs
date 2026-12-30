//! The numbers of the groups of a `GROUP BY`: each new key gets the next one, in the order of the rows.
//!
//! [`Numbers`] counts the keys that a table took and knows which group is that of NULL. Workers number the keys of their own
//! rows, and [`Merge`] then takes the group with the smallest first row. It gives no group that does not come after the one
//! before it, so its caller need not show that the first rows of a worker rise. By law GROUP-ORDER-1 in Verus area
//! `group_order` it refuses no workers whose first rows rise, and by GROUP-ORDER-2 a key is met first at its first row in the
//! batch. So the merged groups have the numbers that one pass over all rows gives them.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most groups, as the reference counts them in a vector of 32-bit numbers.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const MOST: usize = 0x7fff_ffff;

/// How many groups there are, and which one is that of NULL.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Numbers {
    len: usize,
    null: Option<usize>,
}

/// Why a key gets no number.
pub enum Refused {
    /// There are as many groups as there can be.
    Full,
    /// NULL has a group.
    SecondNull,
}

/// The first row of each group of a worker, by the number that the worker gave it, and how many of them are merged.
pub struct Head<'a> {
    pub rows: &'a [usize],
    pub taken: usize,
}

/// The groups of all workers on their way into one table.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Merge<'a> {
    heads: Vec<Head<'a>>,
    last: Option<usize>,
}

pub enum Step {
    /// The next group is the one with number `group` of worker `worker`.
    Group { worker: usize, group: usize },
    /// Every group is merged.
    Done,
    /// The first rows of a worker do not rise, or two workers have one row.
    Late,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Numbers {
    pub closed spec fn sound(&self) -> bool { self.null matches Some(group) ==> group < self.len }

    pub closed spec fn count(&self) -> nat { self.len as nat }

    pub closed spec fn null_group(&self) -> Option<usize> { self.null }
}

/// The worker has a group that is not merged yet.
pub open spec fn waits(head: Head<'_>) -> bool { head.taken < head.rows@.len() }

/// The first row of the next group of the worker.
pub open spec fn first(head: Head<'_>) -> usize { head.rows@[head.taken as int] }

/// Worker `next` has a group that waits, and none that waits has an earlier first row.
pub open spec fn is_next(heads: Seq<Head<'_>>, next: int) -> bool {
    &&& 0 <= next < heads.len() && waits(heads[next])
    &&& forall|at: int| 0 <= at < heads.len() && waits(#[trigger] heads[at]) ==> first(heads[next]) <= first(heads[at])
}

/// The group that is next does not come after the one that was merged last.
pub open spec fn is_late(heads: Seq<Head<'_>>, last: Option<usize>) -> bool {
    exists|next: int| #[trigger] is_next(heads, next) && last is Some && first(heads[next]) <= last->0
}

/// The heads after the next group of worker `next` is merged.
pub open spec fn merged<'a>(heads: Seq<Head<'a>>, next: int) -> Seq<Head<'a>> {
    heads.update(next, Head { rows: heads[next].rows, taken: (heads[next].taken + 1) as usize })
}

impl<'a> Merge<'a> {
    pub closed spec fn waiting(&self) -> Seq<Head<'a>> { self.heads@ }

    /// The first row of the group that was merged last.
    pub closed spec fn latest(&self) -> Option<usize> { self.last }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Numbers {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), out.count() == 0, out.null_group() is None))]
    fn default() -> Self { Numbers::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Default for Merge<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.waiting().len() == 0, out.latest() is None))]
    fn default() -> Self { Merge::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Numbers {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), out.count() == 0, out.null_group() is None))]
    pub fn new() -> Self { Self { len: 0, null: None } }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.count()))]
    pub fn len(&self) -> usize { self.len }

    /// The group of NULL.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.null_group()))]
    pub fn null(&self) -> Option<usize> { self.null }

    /// Whether the key of `group` is a value and not NULL.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.null_group() != Some(group))))]
    pub fn has_value(&self, group: usize) -> bool {
        match self.null {
            Some(null) => group != null,
            None => true,
        }
    }

    /// The number of a new key.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            old(self).sound() ==> final(self).sound(),
            match out {
                Ok(group) => {
                    &&& group == old(self).count() && final(self).count() == old(self).count() + 1
                    &&& is_null ==> old(self).null_group() is None
                    &&& final(self).null_group() == if is_null { Some(group) } else { old(self).null_group() }
                },
                Err(Refused::Full) => old(self).count() >= 0x7fff_ffff && *final(self) == *old(self),
                Err(Refused::SecondNull) => is_null && old(self).null_group() is Some && *final(self) == *old(self),
            },
    ))]
    pub fn next(&mut self, is_null: bool) -> Result<usize, Refused> {
        if is_null && self.null.is_some() { return Err(Refused::SecondNull); }
        let group = self.len;
        if group >= MOST { return Err(Refused::Full); }
        self.len = group + 1;
        if is_null { self.null = Some(group); }
        Ok(group)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Merge<'a> {
    /// A merge of no worker.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.waiting().len() == 0, out.latest() is None))]
    pub fn new() -> Self { Self { heads: Vec::new(), last: None } }

    /// Adds the next worker. `rows` has the first row of each of its groups.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).waiting() == old(self).waiting().push(Head { rows, taken: 0 }),
            final(self).latest() == old(self).latest(),
    ))]
    pub fn add(&mut self, rows: &'a [usize]) { self.heads.push(Head { rows, taken: 0 }); }

    /// Takes the group with the smallest first row. The first rows of the groups that it gives rise.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Step::Group { worker, group } => {
                &&& is_next(old(self).waiting(), worker as int)
                &&& group == old(self).waiting()[worker as int].taken
                &&& final(self).waiting() =~= merged(old(self).waiting(), worker as int)
                &&& final(self).latest() == Some(first(old(self).waiting()[worker as int]))
                &&& old(self).latest() matches Some(last) ==> last < first(old(self).waiting()[worker as int])
            },
            Step::Done => {
                &&& *final(self) == *old(self)
                &&& forall|at: int| 0 <= at < old(self).waiting().len() ==> !waits(#[trigger] old(self).waiting()[at])
            },
            Step::Late => *final(self) == *old(self) && is_late(old(self).waiting(), old(self).latest()),
        },
    ))]
    pub fn next(&mut self) -> Step {
        let Some((worker, row)) = next_head(self.heads.as_slice()) else { return Step::Done };
        let is_late = match self.last {
            Some(last) => row <= last,
            None => false,
        };
        if is_late { return Step::Late; }
        let (rows, group) = (self.heads[worker].rows, self.heads[worker].taken);
        let _ = rows.len();
        self.heads[worker] = Head { rows, taken: group + 1 };
        self.last = Some(row);
        Step::Group { worker, group }
    }
}

/// The worker whose next group is merged next with the first row of that group, or `None` when every group is merged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some((next, row)) => is_next(heads@, next as int) && row == first(heads@[next as int]),
        None => forall|at: int| 0 <= at < heads@.len() ==> !waits(#[trigger] heads@[at]),
    },
))]
fn next_head(heads: &[Head<'_>]) -> Option<(usize, usize)> {
    let mut best: Option<(usize, usize)> = None;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= heads@.len(),
            match best {
                Some((next, row)) => {
                    &&& next < at && waits(heads@[next as int]) && row == first(heads@[next as int])
                    &&& forall|before: int| 0 <= before < at && waits(#[trigger] heads@[before]) ==> row <= first(heads@[before])
                },
                None => forall|before: int| 0 <= before < at ==> !waits(#[trigger] heads@[before]),
            },
        decreases heads@.len() - at,
    ))]
    while at < heads.len() {
        let (rows, taken) = (heads[at].rows, heads[at].taken);
        if taken < rows.len() {
            let row = rows[taken];
            let is_earlier = match best {
                Some((_, held)) => row < held,
                None => true,
            };
            if is_earlier { best = Some((at, row)); }
        }
        at = at + 1;
    }
    best
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn null_can_take_the_first_number_by_default() {
        let mut numbers = Numbers::default();
        assert_eq!((numbers.len(), numbers.null()), (0, None));
        assert!(matches!(numbers.next(true), Ok(0)));
        assert_eq!((numbers.len(), numbers.null()), (1, Some(0)));
    }

    #[test]
    fn an_empty_merge_accepts_row_zero_as_its_first_row() {
        let mut merge = Merge::default();
        assert!(matches!(merge.next(), Step::Done));
        merge.add(&[0]);
        assert!(matches!(merge.next(), Step::Group { worker: 0, group: 0 }));
        assert!(matches!(merge.next(), Step::Done));
    }

    fn merged(workers: &[&[usize]]) -> (Vec<(usize, usize)>, bool) {
        let mut merge = Merge::new();
        for rows in workers { merge.add(rows); }
        let mut groups = Vec::new();
        loop {
            match merge.next() {
                Step::Group { worker, group } => groups.push((worker, group)),
                Step::Done => return (groups, true),
                Step::Late => return (groups, false),
            }
        }
    }

    #[test]
    fn a_merge_takes_the_groups_by_their_first_rows_and_refuses_rows_that_do_not_rise() {
        assert_eq!(merged(&[&[1, 4], &[], &[0, 2, 7]]), (vec![(2, 0), (0, 0), (2, 1), (0, 1), (2, 2)], true));
        assert_eq!(merged(&[&[3, 1]]), (vec![(0, 0)], false));
        assert_eq!(merged(&[&[5], &[5]]), (vec![(0, 0)], false));
    }

    #[test]
    fn null_gets_one_group() {
        let mut numbers = Numbers::new();
        assert!(matches!((numbers.next(false), numbers.next(true)), (Ok(0), Ok(1))));
        assert!(matches!(numbers.next(true), Err(Refused::SecondNull)));
        assert_eq!((numbers.len(), numbers.null()), (2, Some(1)));
    }
}
