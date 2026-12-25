//! Until when an erase attempt may send its swaps, and when it may move that end.
//!
//! The rewrite of a large erase can take longer than one lease. So it moves the end while it works, under two conditions.
//! It came to a file or an edit since the last time: [`Pieces`] alone counts that, and it hands out each piece once. So the
//! attempt moves the end no more often than it has pieces, and a rewrite that hangs ends by itself. And the former end was still ahead once
//! every upload had its claim to the new one: a collector that finds the former end passed lists the claims after that, so
//! it finds the new ones. An end that passed is never revived.
//!
//! Verus area `swap_hold`.
#![allow(unexpected_cfgs)]

use std::collections::VecDeque;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Hold<D> {
    until: D,
    /// How many pieces of work the attempt came to.
    reached: u64,
    /// What `reached` was when the end was last moved.
    moved_at: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub enum Act<D> {
    Reach,
    /// Ask for a later end. The flag says that the former one was still ahead when every claim to the new one stood.
    Move(D, bool),
}

/// The end, the pieces of work, and their number when the end was last moved.
pub type Held<D> = (D, u64, u64);

pub open spec fn moves<D>(held: Held<D>, former_ahead: bool) -> bool { former_ahead && held.2 < held.1 }

pub open spec fn after<D>(held: Held<D>, act: Act<D>) -> Held<D> {
    match act {
        Act::Reach => (held.0, if held.1 < u64::MAX { (held.1 + 1) as u64 } else { held.1 }, held.2),
        Act::Move(to, former_ahead) => if moves(held, former_ahead) { (to, held.1, held.1) } else { held },
    }
}

impl<D> Hold<D> {
    pub closed spec fn held(self) -> Held<D> { (self.until, self.reached, self.moved_at) }
}

impl<T> Pieces<T> {
    pub closed spec fn left(self) -> Seq<T> { self.left@ }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<D: Copy> Hold<D> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.held() == (until, 0u64, 0u64)))]
    pub(super) fn taken(until: D) -> Self { Self { until, reached: 0, moved_at: 0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.held().0))]
    pub(super) fn until(&self) -> D { self.until }

    /// The attempt came to a piece of work that it had not come to before. Only [`Pieces::next`] says so.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).held() == after(old(self).held(), Act::Reach)))]
    fn reach(&mut self) {
        if self.reached < u64::MAX { self.reached += 1; }
    }

    /// Moves the end to `to`. `false` leaves it where it is, and then nothing may be sent under `to`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == moves(old(self).held(), former_ahead),
        final(self).held() == after(old(self).held(), Act::Move(to, former_ahead)),
    ))]
    pub(super) fn move_to(&mut self, to: D, former_ahead: bool) -> bool {
        if !former_ahead || self.moved_at >= self.reached { return false; }
        self.until = to;
        self.moved_at = self.reached;
        true
    }
}

/// The files or edits of one step of a rewrite that the attempt has not come to yet.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verifier::reject_recursive_types(T))]
pub(super) struct Pieces<T> { left: VecDeque<T> }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Pieces<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.left() == left@))]
    pub(super) fn of(left: VecDeque<T>) -> Self { Self { left } }

    /// The next piece, which counts as work for `held`. No piece is handed out twice, and none is left out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(piece) => old(self).left() == seq![piece] + final(self).left()
                && final(held).held() == after(old(held).held(), Act::Reach),
            None => old(self).left().len() == 0 && final(self).left().len() == 0 && final(held).held() == old(held).held(),
        },
    ))]
    pub(super) fn next<D: Copy>(&mut self, held: &mut Hold<D>) -> Option<T> {
        let piece = self.left.pop_front()?;
        held.reach();
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(self).left@ =~= seq![piece] + self.left@); }
        Some(piece)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rewrite_moves_its_end_once_for_each_piece_and_comes_to_each_piece_once() {
        let mut held = Hold::taken(10);
        assert!(!held.move_to(20, true), "it came to no piece yet");
        let mut pieces = Pieces::of(["a", "b"].into());
        assert_eq!(pieces.next(&mut held), Some("a"));
        assert!(held.move_to(20, true));
        assert!(!held.move_to(30, true), "the piece is used up");
        assert_eq!(pieces.next(&mut held), Some("b"));
        assert!(!held.move_to(30, false), "the former end passed");
        assert_eq!(held.until(), 20);
        assert_eq!(pieces.next(&mut held), None);
    }
}
