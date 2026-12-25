//! The numbers of the groups of a `GROUP BY`: each new key gets the next one, in the order of the rows.
//!
//! [`Numbers`] counts the keys that a table took and knows which group is that of NULL. Workers number the keys of their own
//! rows, and [`next_head`] then takes the worker whose next group has the smallest first row. By law GROUP-ORDER-1 in Verus
//! area `group_order` these first rows rise, and by GROUP-ORDER-2 a key is then met first at its first row in the batch. So
//! the merged groups have the numbers that one pass over all rows gives them.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most groups, as the reference counts them in a vector of 32-bit numbers.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const MOST: usize = 0x7fff_ffff;

/// How many groups there are, and which one is that of NULL.
#[cfg_attr(not(verus_keep_ghost), derive(Default))]
pub struct Numbers {
    len: usize,
    null: Option<usize>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Numbers {
    pub closed spec fn sound(&self) -> bool { self.null matches Some(group) ==> group < self.len }

    pub closed spec fn count(&self) -> nat { self.len as nat }

    pub closed spec fn null_group(&self) -> Option<usize> { self.null }
}

/// Worker `at` has a group that is not merged yet.
pub open spec fn waits(rows: Seq<&[usize]>, cursors: Seq<usize>, at: int) -> bool { cursors[at] < rows[at]@.len() }

pub open spec fn head(rows: Seq<&[usize]>, cursors: Seq<usize>, at: int) -> usize { rows[at]@[cursors[at] as int] }

/// Worker `next` has a group that waits, and none that waits has an earlier first row.
pub open spec fn is_next(rows: Seq<&[usize]>, cursors: Seq<usize>, next: int) -> bool {
    &&& 0 <= next < rows.len() && waits(rows, cursors, next)
    &&& forall|at: int| 0 <= at < rows.len() && #[trigger] waits(rows, cursors, at)
        ==> head(rows, cursors, next) <= head(rows, cursors, at)
}

} // verus!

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

    /// The number of a new key, or `None` where there are as many groups as there can be.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).sound(), is_null ==> old(self).null_group() is None,
        ensures
            final(self).sound(),
            match out {
                None => old(self).count() >= 0x7fff_ffff && *final(self) == *old(self),
                Some(group) => {
                    &&& group == old(self).count() && final(self).count() == old(self).count() + 1
                    &&& final(self).null_group() == if is_null { Some(group) } else { old(self).null_group() }
                },
            },
    ))]
    pub fn next(&mut self, is_null: bool) -> Option<usize> {
        let group = self.len;
        if group >= MOST { return None; }
        self.len = group + 1;
        if is_null { self.null = Some(group); }
        Some(group)
    }
}

/// The worker whose next group is merged next, or `None` when every group is merged. `rows` has the first row of each group
/// of each worker, and `cursors` says how many groups of it are merged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rows@.len() == cursors@.len(),
    ensures match out {
        Some(next) => is_next(rows@, cursors@, next as int),
        None => forall|at: int| 0 <= at < rows@.len() ==> !#[trigger] waits(rows@, cursors@, at),
    },
))]
pub fn next_head(rows: &[&[usize]], cursors: &[usize]) -> Option<usize> {
    let mut best: Option<(usize, usize)> = None;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= rows@.len(), rows@.len() == cursors@.len(),
            match best {
                Some((next, row)) => {
                    &&& next < at && waits(rows@, cursors@, next as int) && row == head(rows@, cursors@, next as int)
                    &&& forall|before: int| 0 <= before < at && #[trigger] waits(rows@, cursors@, before)
                        ==> row <= head(rows@, cursors@, before)
                },
                None => forall|before: int| 0 <= before < at ==> !#[trigger] waits(rows@, cursors@, before),
            },
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        let (firsts, cursor) = (rows[at], cursors[at]);
        if cursor < firsts.len() {
            let row = firsts[cursor];
            let is_earlier = match best {
                Some((_, held)) => row < held,
                None => true,
            };
            if is_earlier { best = Some((at, row)); }
        }
        at = at + 1;
    }
    match best {
        Some((next, _)) => Some(next),
        None => None,
    }
}
