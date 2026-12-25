//! An attempt moves its end no more often than it comes to a piece of work, and never after the end passed.

use vstd::prelude::*;

use super::hold::{Act, Held, after, moves};

verus! {

pub open spec fn ran<D>(first: D, acts: Seq<Act<D>>) -> Held<D>
    decreases acts.len()
{
    if acts.len() == 0 { (first, 0u64, 0u64) } else { after(ran(first, acts.drop_last()), acts.last()) }
}

/// How often the end was moved.
pub open spec fn moved<D>(first: D, acts: Seq<Act<D>>) -> int
    decreases acts.len()
{
    if acts.len() == 0 { 0 } else {
        moved(first, acts.drop_last()) + match acts.last() {
            Act::Move(_, former_ahead) if moves(ran(first, acts.drop_last()), former_ahead) => 1int,
            _ => 0int,
        }
    }
}

/// How many pieces of work the attempt came to.
pub open spec fn work<D>(acts: Seq<Act<D>>) -> int
    decreases acts.len()
{
    if acts.len() == 0 { 0 } else { work(acts.drop_last()) + if acts.last() is Reach { 1int } else { 0int } }
}

proof fn counted<D>(first: D, acts: Seq<Act<D>>)
    ensures moved(first, acts) <= ran(first, acts).2 <= ran(first, acts).1 <= work(acts)
    decreases acts.len()
{
    if acts.len() > 0 { counted(first, acts.drop_last()); }
}

/// Whatever the order of the acts, each move of the end has a piece of work of its own. So a finite rewrite holds its uploads
/// for a finite time.
pub proof fn the_end_moves_no_more_often_than_work_is_reached<D>(first: D, acts: Seq<Act<D>>)
    ensures moved(first, acts) <= work(acts)
{
    counted(first, acts);
}

/// A new end counts only where the former one was ahead after every claim to the new one was written.
pub proof fn a_passed_end_is_never_revived<D>(first: D, acts: Seq<Act<D>>)
    requires acts.len() > 0, ran(first, acts).0 != ran(first, acts.drop_last()).0
    ensures acts.last() matches Act::Move(to, former_ahead) && former_ahead && ran(first, acts).0 == to
{
}

}
