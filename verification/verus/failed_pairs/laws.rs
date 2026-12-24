//! A commit refuses a live join exactly where a pair that fails stands after it.

use vstd::prelude::*;

use crate::{counts::Refusal, failed_pairs::FailedPairs};

verus! {

/// The weight of one failed pair after the moves of a commit. A move names its pair, and has the copies of one row and the
/// change of the other.
pub open spec fn after(moves: Seq<(usize, i64, i64)>, pair: int) -> int
    decreases moves.len(),
{
    if moves.len() == 0 {
        0
    } else {
        after(moves.drop_last(), pair) + if moves.last().0 == pair { moves.last().1 * moves.last().2 } else { 0 }
    }
}

/// The weights of the first `pairs` pairs together.
pub open spec fn together(moves: Seq<(usize, i64, i64)>, pairs: int) -> int
    decreases pairs,
{
    if pairs <= 0 { 0 } else { together(moves, pairs - 1) + after(moves, pairs - 1) }
}

proof fn no_move_weighs_nothing(pairs: int)
    ensures together(Seq::empty(), pairs) == 0,
    decreases pairs,
{
    if pairs > 0 { no_move_weighs_nothing(pairs - 1); }
}

proof fn one_more_move(moves: Seq<(usize, i64, i64)>, pairs: int)
    requires moves.len() > 0,
    ensures
        together(moves, pairs) == together(moves.drop_last(), pairs)
            + if moves.last().0 < pairs { moves.last().1 * moves.last().2 } else { 0 },
    decreases pairs,
{
    if pairs > 0 { one_more_move(moves, pairs - 1); }
}

proof fn nothing_together_is_nothing_apart(moves: Seq<(usize, i64, i64)>, pairs: int)
    requires forall|pair: int| 0 <= pair < pairs ==> #[trigger] after(moves, pair) >= 0,
    ensures
        together(moves, pairs) >= 0,
        together(moves, pairs) == 0 <==> forall|pair: int| 0 <= pair < pairs ==> #[trigger] after(moves, pair) == 0,
    decreases pairs,
{
    if pairs > 0 {
        nothing_together_is_nothing_apart(moves, pairs - 1);
        assert(after(moves, pairs - 1) >= 0);
        if together(moves, pairs) == 0 {
            assert forall|pair: int| 0 <= pair < pairs implies #[trigger] after(moves, pair) == 0 by {
                if pair < pairs - 1 { assert(together(moves, pairs - 1) == 0); }
            }
        }
    }
}

/// FAILED-PAIRS-1. No pair failed before the commit, and its moves are those of the pairs that fail, in the order in which the
/// live join meets them. It goes on exactly where none of them stands after the last move: one that came and went on the way
/// refuses nothing, and two that stand never cancel each other. `None` is a weight that no `i128` holds.
fn a_commit_fails_where_a_failed_pair_stands(moves: &Vec<(usize, i64, i64)>, pairs: usize) -> (out: Option<bool>)
    requires
        forall|i: int| 0 <= i < moves@.len() ==> (#[trigger] moves@[i]).0 < pairs,
        forall|pair: int| 0 <= pair < pairs ==> #[trigger] after(moves@, pair) >= 0,
    ensures
        out matches Some(goes_on) ==> goes_on == (forall|pair: int| 0 <= pair < pairs ==> #[trigger] after(moves@, pair) == 0),
{
    let mut failed = FailedPairs::none();
    let mut i: usize = 0;
    proof {
        assert(moves@.take(0) =~= Seq::empty());
        no_move_weighs_nothing(pairs as int);
    }
    while i < moves.len()
        invariant
            i <= moves@.len(),
            forall|i: int| 0 <= i < moves@.len() ==> (#[trigger] moves@[i]).0 < pairs,
            failed.weight() == together(moves@.take(i as int), pairs as int),
        decreases moves@.len() - i,
    {
        let (_, peers, delta) = moves[i];
        if failed.judge(Err(Refusal::ByZero), peers, delta).is_err() { return None; }
        proof {
            let next = moves@.take(i + 1);
            assert(next.drop_last() =~= moves@.take(i as int));
            assert(next.last() == moves@[i as int]);
            one_more_move(next, pairs as int);
        }
        i += 1;
    }
    proof {
        assert(moves@.take(moves@.len() as int) =~= moves@);
        nothing_together_is_nothing_apart(moves@, pairs as int);
    }
    Some(failed.settled().is_ok())
}

}
