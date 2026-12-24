//! The slices of valid time over which one put or delete replaced an older image (`RTDB.Read.FeedSum.Names`).
//!
//! `verification/verus/visible_slices` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_index::derive::{Edit, Timeline};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {super::window_step::holds, rtdb_index::coverage::{held, separate}, vstd::prelude::*};

/// The older versions of one row, taken newest first, over the valid time that a newer version replaced.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct PriorSlices {
    timeline: Timeline,
    replaced: (i64, i64),
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

impl PriorSlices {
    pub closed spec fn wf(self) -> bool { self.timeline.wf() }

    pub closed spec fn span(self) -> (i64, i64) { self.replaced }

    /// A version taken so far held the instant when the newer one replaced it.
    pub closed spec fn taken(self, at: int) -> bool { self.timeline.taken(at) }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl PriorSlices {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures out.wf(), out.span() == replaced, forall|at: int| !#[trigger] out.taken(at),
    ))]
    pub fn new(replaced: (i64, i64)) -> Self { Self { timeline: Timeline::new(), replaced } }

    /// Takes the next older version. Answers where the newer one replaced its image, if it has one.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            final(self).span() == old(self).span(),
            separate(out@),
            forall|at: int| #[trigger] held(out@, at)
                == (shows && holds(old(self).span(), at) && holds(valid, at) && !old(self).taken(at)),
            forall|at: int| #[trigger] final(self).taken(at)
                == (old(self).taken(at) || holds(old(self).span(), at) && holds(valid, at)),
    ))]
    pub fn take(&mut self, valid: (i64, i64), shows: bool) -> Vec<(i64, i64)> {
        let lo = if valid.0 < self.replaced.0 { self.replaced.0 } else { valid.0 };
        let hi = if self.replaced.1 < valid.1 { self.replaced.1 } else { valid.1 };
        self.timeline.take(Edit { lo, hi, shows, erases: false })
    }

    /// Whether the versions taken held every instant that was replaced, so that no older image was.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.wf(),
        ensures out == (forall|at: int| holds(self.span(), at) ==> #[trigger] self.taken(at)),
    ))]
    pub fn settled(&self) -> bool {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert forall|at: int| #[trigger] self.timeline.taken(at) == self.taken(at) by {} }
        self.timeline.settled(self.replaced.0, self.replaced.1)
    }
}
