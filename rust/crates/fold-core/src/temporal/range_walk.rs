//! The parts of a version's valid time that the cells of its row's ceiling cut it into, each handed to one step.
//!
//! A merge judges a version by them, and leaves it out only where they say that no read finds it current. So the walk hands on
//! the part of every cell that the version meets, one after the other, with the time that ends the cell.
//!
//! Verus area `compaction_step`.
#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ceiling_step::cell_in;
#[cfg(verus_keep_ghost)]
use crate::each_step::{led, nothing_led, one_more_step};

#[cfg(verus_keep_ghost)]
verus! {

/// `part` is what lies within `span` of the cell at `cell`, with the time that ends the cell.
pub(crate) open spec fn is_part(
    part: (Timestamp, Timestamp, Timestamp), bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>, cell: int, span: (Timestamp, Timestamp),
) -> bool {
    &&& part.0.0 == if bounds[cell].0 > span.0.0 { bounds[cell].0 } else { span.0.0 }
    &&& part.1.0 == if bounds[cell + 1].0 < span.1.0 { bounds[cell + 1].0 } else { span.1.0 }
    &&& part.2 == ceilings[cell]
}

/// `parts` are those of the cells `cells.0..=cells.1`, in their order.
pub(crate) open spec fn each_part(
    parts: Seq<(Timestamp, Timestamp, Timestamp)>, bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>, cells: (usize, usize),
    span: (Timestamp, Timestamp),
) -> bool {
    &&& parts.len() == cells.1 - cells.0 + 1
    &&& forall|k: int| 0 <= k < parts.len() ==> is_part(#[trigger] parts[k], bounds, ceilings, cells.0 + k, span)
}

/// The span reaches each of the cells `cells.0..=cells.1`.
pub(crate) open spec fn reached(
    bounds: Seq<Timestamp>, ceilings: Seq<Timestamp>, cells: (usize, usize), span: (Timestamp, Timestamp),
) -> bool {
    &&& bounds.len() == ceilings.len() + 1
    &&& cells.0 <= cells.1 < ceilings.len()
    &&& span.0.0 <= span.1.0
    &&& forall|cell: int| cells.0 <= cell <= cells.1 ==> (#[trigger] bounds[cell]).0 <= bounds[cell + 1].0
        && bounds[cell].0 <= span.1.0 && span.0.0 <= bounds[cell + 1].0
}

}

/// Hands `step` the part of each of the cells `cells.0..=cells.1` within `span`, ascending. The first refusal ends the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        reached(bounds@, ceilings@, cells, span),
        forall|state: A, part: (Timestamp, Timestamp, Timestamp)| #[trigger] call_requires(step, (state, part)),
    ensures
        out matches Ok(end) ==> (exists|parts: Seq<(Timestamp, Timestamp, Timestamp)>| #[trigger] led(step, start, end, parts)
            && each_part(parts, bounds@, ceilings@, cells, span)),
        out matches Err(refused) ==> (exists|state: A, part: (Timestamp, Timestamp, Timestamp)|
            #[trigger] call_ensures(step, (state, part), Err::<A, E>(refused))),
))]
pub(crate) fn each_range<A, E, F: Fn(A, (Timestamp, Timestamp, Timestamp)) -> Result<A, E>>(
    bounds: &[Timestamp], ceilings: &[Timestamp], cells: (usize, usize), span: (Timestamp, Timestamp), start: A, step: F,
) -> Result<A, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost first = start;
        let ghost mut parts: Seq<(Timestamp, Timestamp, Timestamp)> = Seq::empty();
    }
    #[cfg(verus_keep_ghost)]
    proof! { nothing_led::<A, (Timestamp, Timestamp, Timestamp), E, F>(step, first); }
    let _bounds_len = bounds.len();
    let mut state = start;
    let mut cell = cells.0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            reached(bounds@, ceilings@, cells, span),
            bounds@.len() <= usize::MAX,
            cells.0 <= cell <= cells.1 + 1,
            forall|state: A, part: (Timestamp, Timestamp, Timestamp)| #[trigger] call_requires(step, (state, part)),
            led(step, first, state, parts),
            parts.len() == cell - cells.0,
            forall|k: int| 0 <= k < parts.len() ==> is_part(#[trigger] parts[k], bounds@, ceilings@, cells.0 + k, span),
        decreases cells.1 + 1 - cell,
    ))]
    while cell <= cells.1 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bounds@[cell as int].0 <= bounds@[cell + 1].0);
            assert(cells.1 < ceilings@.len() && ceilings@.len() < bounds@.len());
        }
        let part = cell_in(bounds, ceilings, cell, span);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = state; let ghost told = parts; }
        state = match step(state, part) {
            Ok(next) => next,
            Err(refused) => {
                let out: Result<A, E> = Err(refused);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(call_ensures(step, (was, part), Err::<A, E>(out->Err_0)));
                    assert(out matches Err(e) ==> exists|state: A, part: (Timestamp, Timestamp, Timestamp)|
                        #[trigger] call_ensures(step, (state, part), Err::<A, E>(e)));
                }
                return out;
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            one_more_step(step, first, was, state, told, part);
            parts = told.push(part);
        }
        cell += 1;
    }
    let out: Result<A, E> = Ok(state);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(each_part(parts, bounds@, ceilings@, cells, span));
        assert(out matches Ok(end) && led(step, start, end, parts) && each_part(parts, bounds@, ceilings@, cells, span));
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_walk_hands_on_the_part_of_each_cell_once() {
        let times = |all: &[i64]| all.iter().copied().map(Timestamp).collect::<Vec<_>>();
        let (bounds, ceilings) = (times(&[i64::MIN, 10, 20, i64::MAX]), times(&[50, 30, i64::MAX]));
        let told = |cells| each_range(&bounds, &ceilings, cells, (Timestamp(5), Timestamp(25)), Vec::new(), |mut seen, part| {
            if seen.len() == 3 { return Err(()); }
            seen.push((part.0.0, part.1.0, part.2.0));
            Ok(seen)
        });
        assert_eq!(told((0, 2)), Ok(vec![(5, 10, 50), (10, 20, 30), (20, 25, i64::MAX)]));
        assert_eq!(told((1, 1)), Ok(vec![(10, 20, 30)]));
    }
}
