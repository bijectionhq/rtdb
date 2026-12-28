//! Registration and coverage of a change window.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a registration does to a window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Registration {
    Take,
    /// It began after the cursor and left a gap.
    Reopen,
    /// No interest of the window waits for it.
    Foreign,
}

/// What a page does to a window.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageStep {
    /// An interest that has not registered would miss its share.
    Reopen,
    Answer,
    Uncovered,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn registration_spec(at_cursor: bool, awaited: bool) -> Registration {
    if !at_cursor {
        Registration::Reopen
    } else if awaited {
        Registration::Take
    } else {
        Registration::Foreign
    }
}

pub(super) open spec fn page_step_spec(awaited: usize, own: bool, covers: bool) -> PageStep {
    if awaited > 0 {
        PageStep::Reopen
    } else if own && covers {
        PageStep::Answer
    } else {
        PageStep::Uncovered
    }
}

} // verus!

/// What a registration does to a window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == registration_spec(at_cursor, awaited),
    out is Take ==> at_cursor && awaited,
))]
pub(super) fn registration(at_cursor: bool, awaited: bool) -> Registration {
    if !at_cursor {
        Registration::Reopen
    } else if awaited {
        Registration::Take
    } else {
        Registration::Foreign
    }
}

/// A feed is ready exactly when its own covering page can answer the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> awaited == 0,
    out <==> (page_step_spec(awaited, true, true) is Answer),
))]
pub(super) fn all_registered(awaited: usize) -> bool {
    awaited == 0
}

/// What a page does to a window while `awaited` interests have not registered.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == page_step_spec(awaited, own, covers),
    out is Answer ==> awaited == 0 && own && covers,
))]
pub(super) fn page_step(awaited: usize, own: bool, covers: bool) -> PageStep {
    if !all_registered(awaited) {
        PageStep::Reopen
    } else if own && covers {
        PageStep::Answer
    } else {
        PageStep::Uncovered
    }
}
