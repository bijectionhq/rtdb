//! When a point read takes a page: now, in a later round, or never. The Verus area `row_stop` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Turn {
    /// No row that the read still needs can be on the page.
    Dropped,
    Now,
    /// An earlier page of this round may stop the read of one of its rows.
    Later,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `turn` is right for a page: `open`, one of its rows is still read, and `asked`, an earlier page is asked for one of these.
pub open spec fn placed(turn: Turn, open: bool, asked: bool) -> bool {
    (turn is Dropped <==> !open) && (turn is Now <==> open && !asked)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures placed(out, open, asked)))]
pub fn turn(open: bool, asked: bool) -> Turn {
    if !open { return Turn::Dropped; }
    if asked { Turn::Later } else { Turn::Now }
}
