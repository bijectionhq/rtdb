//! Whether a lane that owes nothing can go on from a later version than the one it consumed.
//!
//! A change of a row wakes its lane, so a lane without a wake missed none. The other events of its table wake nobody, and only
//! the page that passes them tells the lane. The Verus area `named_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The events of a table that wake no lane, as far as a head knows them.
#[derive(Clone, Copy)]
pub struct Unwoken<'a> {
    /// The versions of the events, in any order.
    pub events: &'a [u64],
    /// The head has let go of events before this version. Zero while it holds each one.
    pub known_from: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Unwoken<'_> {
    /// Nothing that the head knows of, or may have let go, lies in `(after, through]`.
    pub open spec fn passes(self, after: u64, through: u64) -> bool {
        &&& self.known_from <= after
        &&& forall|i: int| 0 <= i < self.events@.len() ==> !(after < #[trigger] self.events@[i] && self.events@[i] <= through)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unwoken<'_> {
    /// Whether a lane that stands at `after` can go on from `through` and miss nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.passes(after, through)))]
    pub fn lets_on(self, after: u64, through: u64) -> bool {
        if after < self.known_from { return false; }
        let mut next = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                next <= self.events@.len(),
                self.known_from <= after,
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
