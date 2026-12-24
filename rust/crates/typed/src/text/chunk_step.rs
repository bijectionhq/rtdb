//! How far a ranked text read orders its candidates for the next chunk.
//!
//! The candidates up to `ordered` are in rank order and rank before every later one. A chunk that reached past them would
//! list hits out of order. The Verus area is `text_chunk`. Lean `RTDB.Read.JoinPages.an_early_stop_has_the_page` says why a
//! read may stop at the first candidate past its page.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a read stands in its `len` candidates.
#[derive(Clone, Copy)]
pub struct Progress {
    pub len: usize,
    pub ordered: usize,
    /// The end of the last chunk.
    pub consumed: usize,
    /// The candidates before the cursor, which are ordered from the start.
    pub resumed: usize,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Step {
    /// The end of the next chunk.
    pub end: usize,
    /// How many further candidates to select and order for it.
    pub take: usize,
    /// Whether the next candidate is already known to lead the rest. Before the first selection none is.
    pub led: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sound(at: Progress) -> bool {
    at.resumed <= at.consumed && at.consumed <= at.ordered && at.ordered <= at.len
}

/// Where the read stands after a chunk.
pub open spec fn after(at: Progress, step: Step) -> Progress {
    Progress { len: at.len, ordered: (at.ordered + step.take) as usize, consumed: step.end, resumed: at.resumed }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires sound(at),
    ensures
        at.consumed <= out.end <= at.len,
        out.end - at.consumed <= count,
        count > 0 && at.consumed < at.len ==> at.consumed < out.end,
        out.end <= at.ordered + out.take <= at.len,
        out.led == (at.resumed < at.consumed),
))]
pub fn step(at: Progress, count: usize) -> Step {
    let left = at.len - at.consumed;
    let end = at.consumed + if count < left { count } else { left };
    let take = if end > at.ordered {
        // Each selection is at least as large as all before it, so the selections of a whole read stay linear.
        let (needed, before) = (end - at.ordered, at.ordered - at.resumed);
        let wanted = if needed < before { before } else { needed };
        let tail = at.len - at.ordered;
        if wanted < tail { wanted } else { tail }
    } else {
        0
    };
    Step { end, take, led: at.resumed < at.consumed }
}
