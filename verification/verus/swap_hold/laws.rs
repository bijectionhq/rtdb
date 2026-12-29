//! An attempt moves its end no more often than it comes to a piece of work, and never after the end passed.

use vstd::prelude::*;

use super::hold::{Act, Held, Hold, Pieces, after, moves};

verus! {

#[verifier::opaque]
pub open spec fn ran<D>(first: D, acts: Seq<Act<D>>) -> Held<D>
    decreases acts.len()
{
    if acts.len() == 0 { (first, 0u64, 0u64) } else { after(ran(first, acts.drop_last()), acts.last()) }
}

/// How often the end was moved.
#[verifier::opaque]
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
#[verifier::opaque]
pub open spec fn work<D>(acts: Seq<Act<D>>) -> int
    decreases acts.len()
{
    if acts.len() == 0 { 0 } else { work(acts.drop_last()) + if acts.last() is Reach { 1int } else { 0int } }
}

proof fn counted<D>(first: D, acts: Seq<Act<D>>)
    ensures moved(first, acts) <= ran(first, acts).2 <= ran(first, acts).1 <= work(acts)
    decreases acts.len()
{
    reveal_with_fuel(ran, 1);
    reveal_with_fuel(moved, 1);
    reveal_with_fuel(work, 1);
    if acts.len() > 0 { counted(first, acts.drop_last()); }
}

/// Whatever the order of the acts, each move of the end has a piece of work of its own. So a finite rewrite holds its uploads
/// for a finite time.
pub proof fn the_end_moves_no_more_often_than_work_is_reached<D>(first: D, acts: Seq<Act<D>>)
    ensures moved(first, acts) <= work(acts)
{
    counted(first, acts);
}

/// `count` pieces of work, one after the other.
#[verifier::opaque]
pub open spec fn worked<D>(first: Held<D>, count: nat) -> Held<D>
    decreases count
{
    if count == 0 { first } else { after(worked(first, (count - 1) as nat), Act::Reach) }
}

/// A step of the rewrite that runs to its end comes to each of its files or edits once, in their order, and counts exactly
/// as many pieces of work.
fn a_step_comes_to_each_piece_once<T, D: Copy>(pieces: Pieces<T>, held: &mut Hold<D>) -> (out: Vec<T>)
    ensures out@ == pieces.left(), final(held).held() == worked(old(held).held(), pieces.left().len())
{
    proof { reveal_with_fuel(worked, 1); }
    let ghost all = pieces.left();
    let ghost first = held.held();
    let mut pieces = pieces;
    let mut out: Vec<T> = Vec::new();
    loop
        invariant_except_break
            out@ + pieces.left() == all,
            held.held() == worked(first, out@.len()),
        ensures
            out@ == all,
            held.held() == worked(first, all.len()),
        decreases pieces.left().len(),
    {
        proof { reveal_with_fuel(worked, 1); }
        let ghost before = out@;
        let ghost left = pieces.left();
        match pieces.next(held) {
            None => {
                proof { assert(before + left =~= before); }
                break;
            }
            Some(piece) => {
                out.push(piece);
                proof { assert(out@ + pieces.left() =~= before + left); }
            }
        }
    }
    out
}

/// A new end counts only where the former one was ahead after every claim to the new one was written.
pub proof fn a_passed_end_is_never_revived<D>(first: D, acts: Seq<Act<D>>)
    requires acts.len() > 0, ran(first, acts).0 != ran(first, acts.drop_last()).0
    ensures acts.last() matches Act::Move(to, former_ahead) && former_ahead && ran(first, acts).0 == to
{
    reveal_with_fuel(ran, 1);
}

}
