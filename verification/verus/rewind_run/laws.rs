//! What stands before a restore makes its record, over a parked head and over the head of an awake writer alike.

use crate::{contract::Law, rewind_run::*};
use vstd::prelude::*;

verus! {

/// Whichever head it goes over, the record takes a place that was never given out, over a cut that the head still keeps.
proof fn no_position_is_used_twice<E>(hidden: bool, position: u64, at: u64)
    requires
        <RewindRun as Law<Ask, Told<E>, Result<Point, Refusal<E>>>>::meets(hidden, Ok(Point::Back { position, at })),
    ensures
        above(at), kept(position),
{
}

/// No restore goes back over an erase that nothing names any more. The ledgers were read when nobody wrote to the head.
proof fn no_unnamed_erase_is_undone<E>(hidden: bool, position: u64, at: u64)
    requires
        <RewindRun as Law<Ask, Told<E>, Result<Point, Refusal<E>>>>::meets(hidden, Ok(Point::Back { position, at })),
    ensures
        named(position), erases_read(), stands(hidden),
{
}

}
