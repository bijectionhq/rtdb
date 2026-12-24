//! Whether a lane that owes nothing can go on from a later version than the one it consumed.
//!
//! A change or an erase of a row wakes its lane, so a lane without a wake missed none. A restore wakes for none
//! of the changes that it undoes, and nobody is woken by a definition that decides anew which rows the lanes are owed. The Verus area `named_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The state of a table that a definition sets.
#[derive(Clone, Copy)]
pub struct Defined {
    pub generation: u64,
    pub dropped: bool,
}

/// The events of a table that wake no lane and that a lane must not pass in silence.
#[derive(Clone, Copy)]
pub struct Unwoken<'a> {
    /// The versions of the events, in any order.
    pub events: &'a [u64],
}

#[cfg(verus_keep_ghost)]
verus! {

impl Defined {
    /// Both states show the same rows of one incarnation of the table.
    pub open spec fn like(self, other: Self) -> bool { self.generation == other.generation && self.dropped == other.dropped }
}

impl Unwoken<'_> {
    /// No event lies in `(after, through]`.
    pub open spec fn passes(self, after: u64, through: u64) -> bool {
        forall|i: int| 0 <= i < self.events@.len() ==> !(after < #[trigger] self.events@[i] && self.events@[i] <= through)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Defined {
    /// Whether the lanes of the table are owed the same rows after the definition `next`. A key column needs no word here, since
    /// it is fixed while a reaction is enrolled on it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.like(next) && same_labels)))]
    pub fn owes_alike(self, next: Self, same_labels: bool) -> bool {
        self.generation == next.generation && self.dropped == next.dropped && same_labels
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unwoken<'_> {
    /// Whether a lane that stands at `after` can go on from `through` and miss nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.passes(after, through)))]
    pub fn lets_on(self, after: u64, through: u64) -> bool {
        let mut next = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= self.events@.len(),
                forall|i: int| 0 <= i < next ==> !(after < #[trigger] self.events@[i] && self.events@[i] <= through),
            decreases self.events@.len() - next,
        ))]
        while next < self.events.len() {
            let at = self.events[next];
            if after < at && at <= through { return false; }
            next += 1;
        }
        true
    }
}
