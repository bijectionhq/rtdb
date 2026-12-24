//! What an equality join gives for one left row. Every join of this crate asks these two questions.
//!
//! The Lean theorem `RTDB.Query.OuterJoin.mode_rows` says that the answers give the inner, left, semi and anti join.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Hash, PartialEq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: join_mode
pub enum Mode {
    /// A pair for each match.
    Inner,
    /// A pair for each match, and the left row alone where it has none.
    Left,
    /// The left row alone where it has a match.
    Semi,
    /// The left row alone where it has no match.
    Anti,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: join_mode
pub open spec fn right_shown(mode: Mode) -> bool {
    match mode {
        Mode::Inner => true,
        Mode::Left => true,
        Mode::Semi => false,
        Mode::Anti => false,
    }
}

// lean-link: join_mode
pub open spec fn stands_alone(mode: Mode, matched: bool) -> bool {
    match mode {
        Mode::Inner => false,
        Mode::Left => !matched,
        Mode::Semi => matched,
        Mode::Anti => !matched,
    }
}

/// `before` matches of the run lie on earlier pages and `here` on this one.
pub open spec fn alone_here(mode: Mode, before: int, here: int, ended: bool) -> bool {
    before == 0 && if here > 0 { stands_alone(mode, true) } else { ended && stands_alone(mode, false) }
}

}

/// Whether a match gives a pair that names its right row. Semi and anti need no more than one match to decide.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == right_shown(mode)))]
// lean-link: join_mode = RTDB.Query.OuterJoin.JoinKind.showsRight
pub const fn shows_right(mode: Mode) -> bool {
    match mode {
        Mode::Inner | Mode::Left => true,
        Mode::Semi | Mode::Anti => false,
    }
}

/// Whether a left row is given alone, once it is known whether it has a match.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stands_alone(mode, matched)))]
// lean-link: join_mode = RTDB.Query.OuterJoin.JoinKind.standsAlone
pub const fn left_alone(mode: Mode, matched: bool) -> bool {
    match mode {
        Mode::Inner => false,
        Mode::Left | Mode::Anti => !matched,
        Mode::Semi => matched,
    }
}

/// Whether another candidate partner can still change what a left row gives. After its first match a semi or an anti row is
/// decided. Where the condition of the join can fail for a pair, every pair is asked: one that fails fails the query, in
/// whatever order the partners stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (right_shown(mode) || !matched || can_fail)))]
pub(crate) const fn reads_on(mode: Mode, matched: bool, can_fail: bool) -> bool { !matched || shows_right(mode) || can_fail }

/// Whether a page of one right run gives its left rows alone: the first match decides a semi join, and only the end of a run
/// without a match decides a left or an anti join.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alone_here(mode, before as int, here as int, ended)))]
pub(crate) fn alone_on_page(mode: Mode, before: usize, here: usize, ended: bool) -> bool {
    if before > 0 {
        false
    } else if here > 0 {
        left_alone(mode, true)
    } else {
        ended && left_alone(mode, false)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_run_gives_its_left_row_alone_on_one_page_or_on_none() {
        for mode in [Mode::Inner, Mode::Left, Mode::Semi, Mode::Anti] {
            for pages in [&[0][..], &[2], &[0, 1], &[1, 0], &[3, 2, 0], &[0, 0]] {
                let mut before = 0;
                let mut alone = 0;
                for (nth, &here) in pages.iter().enumerate() {
                    alone += usize::from(alone_on_page(mode, before, here, nth + 1 == pages.len()));
                    before += here;
                }
                assert_eq!(alone, usize::from(left_alone(mode, before > 0)), "{mode:?} {pages:?}");
            }
        }
    }
}
