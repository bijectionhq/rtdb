// What the builder of a literal column relies on: it is refused exactly where no one column holds its cells.

use crate::one_type::{all_of, bytes_of, has, one_column, OneType, Told};
use vstd::prelude::*;

verus! {

/// The type and the bytes of each cell.
pub open spec fn said(cells: Seq<(Option<u8>, usize)>) -> Seq<Told<u8>> {
    Seq::new(cells.len(), |at: int| (cells[at].0, cells[at].1 as int))
}

/// More cells never have fewer bytes, and what two cells disagree on they disagree on among more.
proof fn a_refusal_stays(cells: Seq<(Option<u8>, usize)>, count: int)
    requires 0 <= count <= cells.len(), !one_column(said(cells.take(count))),
    ensures !one_column(said(cells)),
    decreases cells.len() - count,
{
    let (few, more) = (said(cells.take(count)), said(cells.take(count + 1)));
    if count < cells.len() {
        assert(more.drop_last() =~= few);
        assert(bytes_of(more) == bytes_of(few) + cells[count].1);
        if exists|ty: u8| #[trigger] has(ty, few) && !all_of(ty, few) {
            let ty = choose|ty: u8| #[trigger] has(ty, few) && !all_of(ty, few);
            let own = choose|at: int| 0 <= at < few.len() && (#[trigger] few[at]).0 == Some(ty);
            let other = choose|at: int| 0 <= at < few.len() && !((#[trigger] few[at]).0 matches Some(own) ==> own == ty);
            assert(more[own] == few[own] && more[other] == few[other]);
            assert(has(ty, more) && !all_of(ty, more));
        }
        a_refusal_stays(cells, count + 1);
    } else {
        assert(cells.take(count) =~= cells);
    }
}

}

/// ONE-TYPE-1. A column is made exactly where its cells have one type and its texts have offsets, and it has the type of
/// each cell that is no null.
#[verus_spec(out =>
    ensures
        (out is Some) == one_column(said(cells@)),
        out matches Some((Some(ty), nullable)) ==> all_of(ty, said(cells@)),
)]
fn a_column_holds_its_cells_or_is_refused(cells: &[(Option<u8>, usize)]) -> Option<(Option<u8>, bool)> {
    let same = {
        #[verus_spec(out => ensures out == (*a == *b))]
        |a: &u8, b: &u8| -> bool { *a == *b }
    };
    let mut one: OneType<u8> = OneType::new();
    let mut at = 0;
    proof! { assert(said(cells@.take(0)) =~= Seq::empty()); }
    #[verus_spec(
        invariant
            at <= cells@.len(), one.tells(said(cells@.take(at as int))),
            at == 0 || one_column(said(cells@.take(at as int))),
            forall|a: &u8, b: &u8| #[trigger] call_requires(same, (a, b)),
            forall|a: &u8, b: &u8, said: bool| #[trigger] call_ensures(same, (a, b), said) ==> said == (*a == *b),
        decreases cells@.len() - at,
    )]
    while at < cells.len() {
        let (cell, bytes) = cells[at];
        proof! {
            assert(said(cells@.take(at + 1)) =~= said(cells@.take(at as int)).push((cell, bytes as int)));
        }
        proof_with! { Ghost(said(cells@.take(at as int))) }
        let held = one.take(cell, bytes, same);
        if !held {
            proof! { a_refusal_stays(cells@, at + 1); }
            return None;
        }
        at += 1;
    }
    proof! {
        assert(cells@.take(at as int) =~= cells@);
        if at == 0 { assert(bytes_of(said(cells@)) == 0); }
    }
    proof_with! { Ghost(said(cells@)) }
    let out = one.told();
    Some(out)
}
