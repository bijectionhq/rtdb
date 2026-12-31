//! What an evaluation holds that asks a volatile expression again.

use vstd::{pervasive::unreached, prelude::*};

use crate::draws::Draws;

verus! {

// LAW: a repeat after a failure never draws again. The second question for the same rows gets a closure that proves
// that no call reaches it: every row that it could be asked for has a draw. The question answers with the places, so with the
// values, that the first one gave.
pub fn a_repeat_never_draws_again<P, E, F: FnOnce(&[usize]) -> Result<P, E>>(draws: &mut Draws<P>, rows: &[usize], draw: F)
    -> (out: Result<(Vec<(usize, usize)>, Vec<(usize, usize)>), E>)
    requires
        old(draws).well(),
        forall|fresh: &[usize]| fresh@.len() > 0 && old(draws).undrawn_of(rows@, fresh@) ==> #[trigger] call_requires(draw, (fresh,)),
    ensures
        final(draws).well(),
        out matches Ok((first, second)) ==> first@ == second@,
{
    let first = match draws.ask(rows, draw) { Ok(first) => first, Err(error) => return Err(error) };
    let ghost once = *draws;
    let again = |fresh: &[usize]| -> (piece: Result<P, E>)
        requires
            fresh@.len() > 0,
            once.undrawn_of(rows@, fresh@),
    {
        proof {
            assert(rows@.contains(fresh@[0]));
            let i = choose|i: int| 0 <= i < rows@.len() && rows@[i] == fresh@[0];
            assert(once.place(rows@[i] as int) is Some);
        }
        unreached()
    };
    let second = match draws.ask(rows, again) { Ok(second) => second, Err(error) => return Err(error) };
    proof {
        assert forall|i: int| 0 <= i < rows@.len() implies #[trigger] first@[i] == second@[i] by {
            assert(once.place(rows@[i] as int) == Some(first@[i]));
            assert(draws.place(rows@[i] as int) == once.place(rows@[i] as int));
        }
        assert(first@ =~= second@);
    }
    Ok((first, second))
}

}
