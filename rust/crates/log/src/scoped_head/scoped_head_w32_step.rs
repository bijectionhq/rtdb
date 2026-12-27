//! Which turn, birth and control edit a head register takes, and which evidence closes the cut of a segment.
//!
//! `verification/verus/w32_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a control edit is refused over the control that the head carries.
#[derive(Clone, Copy)]
pub(super) enum ControlRefusal {
    /// The move of this identity holds the head.
    Moving(u128),
    /// The move that the edit continues is gone from the head.
    HeadMoved,
    /// A resume holds the head against a move.
    Resuming,
    /// The edit names a basis that the head does not have.
    Basis,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The two lengths of a restore turn: one that serves again, and one that ends the database.
pub(super) open spec fn is_turn(length: usize, serving: usize, ending: usize) -> bool { length == serving || length == ending }

}

/// Whether an input has the length of a restore turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_turn(length, serving, ending)))]
pub(super) fn turn_length(length: usize, serving: usize, ending: usize) -> bool {
    length == serving || length == ending
}

/// Whether a birth has evidence that a head can carry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !created && !forked))]
pub(super) fn is_publishable(created: bool, forked: bool) -> bool {
    created || forked
}

/// Whether the log of this node serves the cell and the domain of a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_cell && same_domain))]
pub(super) fn serves_scope(same_cell: bool, same_domain: bool) -> bool {
    same_cell && same_domain
}

/// Whether a record is the parked head of the database that a move takes from another pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && !same_pool && parked))]
pub(super) fn moves_from(same_database: bool, same_pool: bool, parked: bool) -> bool {
    same_database && !same_pool && parked
}

/// Whether an annex carried over keeps the floor: its version, and the position at which the log holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_floor && same_position))]
pub(super) fn keeps_floor(same_floor: bool, same_position: bool) -> bool {
    same_floor && same_position
}

/// Whether a head is the parked one of this very placement, over which a restore could still be marked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_placement && parked))]
pub(super) fn may_be_marked(same_placement: bool, parked: bool) -> bool {
    same_placement && parked
}

/// Whether another policy than the reader's wrote a head. `same` compares the two, and is `None` where no policy wrote it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reads_under && same == Some(false)))]
pub(super) fn written_elsewhere(reads_under: bool, same: Option<bool>) -> bool {
    match same {
        Some(same) => reads_under && !same,
        None => false,
    }
}

/// What a control edit is told where the head does not have the basis that it names. A move in progress is told first, by name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match moving {
        Some(id) => ControlRefusal::Moving(id),
        None => if resuming && to_move {
            ControlRefusal::Resuming
        } else if !resuming && from_move {
            ControlRefusal::HeadMoved
        } else {
            ControlRefusal::Basis
        },
    },
))]
pub(super) fn control_refusal(moving: Option<u128>, resuming: bool, from_move: bool, to_move: bool) -> ControlRefusal {
    match moving {
        Some(id) => ControlRefusal::Moving(id),
        None => {
            if resuming {
                if to_move { ControlRefusal::Resuming } else { ControlRefusal::Basis }
            } else if from_move {
                ControlRefusal::HeadMoved
            } else {
                ControlRefusal::Basis
            }
        }
    }
}

/// Whether a successor names the end of the segment that the cut is read from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_segment && end == at))]
pub(super) fn closes_segment(same_segment: bool, end: u64, at: u64) -> bool {
    same_segment && end == at
}

/// Whether a sealed checkpoint is that of the segment at the cut, down to the chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_genesis && through == at && same_chain))]
pub(super) fn certifies_cut(same_genesis: bool, through: u64, at: u64, same_chain: bool) -> bool {
    same_genesis && through == at && same_chain
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((!observed && !scoped) || (observed && scoped && owner && key)),
))]
pub(super) fn source_matches(observed: bool, scoped: bool, owner: bool, key: bool) -> bool {
    if observed { scoped && owner && key } else { !scoped }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (moving && held == expected),
))]
pub(super) fn judges_move(moving: bool, held: u64, expected: u64) -> bool {
    moving && held == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_log && same_cut),
))]
pub(super) fn rewind_cut(same_log: bool, same_cut: bool) -> bool {
    same_log && same_cut
}

#[derive(Clone, Copy)]
pub(super) enum Parent {
    Branch(u128),
    Loss(u128),
}

/// A birth without a parent must be an original birth or have no stored proof.
/// A branch and a loss of the same parent are distinct origins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (if expected is None { original } else { expected == proven }),
))]
pub(super) fn origin_matches(expected: Option<Parent>, proven: Option<Parent>, original: bool) -> bool {
    match (expected, proven) {
        (None, _) => original,
        (Some(Parent::Branch(a)), Some(Parent::Branch(b))) => a == b,
        (Some(Parent::Loss(a)), Some(Parent::Loss(b))) => a == b,
        _ => false,
    }
}

/// An unregistered observation carries no database constraint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held != Some(false))))]
pub(super) fn same_database(held: Option<bool>) -> bool {
    !matches!(held, Some(false))
}

#[derive(Clone, Copy)]
pub(super) enum Posture {
    Open,
    Sealed,
    Ended,
}

pub(super) enum MoveCheck {
    Defer,
    LiveWriter,
    Selected,
}

/// Logkeeper judges a different predecessor or an ended head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Selected <==> moving && held == expected && head is Sealed,
    out is LiveWriter <==> moving && held == expected && head is Open,
    out is Defer <==> !moving || held != expected || head is Ended,
))]
pub(super) fn move_check(moving: bool, held: u64, expected: u64, head: Posture) -> MoveCheck {
    if !judges_move(moving, held, expected) {
        return MoveCheck::Defer;
    }
    match head {
        Posture::Ended => MoveCheck::Defer,
        Posture::Open => MoveCheck::LiveWriter,
        Posture::Sealed => MoveCheck::Selected,
    }
}
