use crate::stable::{Later, lawful, leads, placed};
use vstd::prelude::*;

verus! {

/// No row stands before one whose key is lower, and rows of equal keys keep their order.
pub proof fn rows_are_sorted_and_stable(later: Later, rows: Seq<usize>, len: int, i: int, j: int)
    requires lawful(later), placed(later, rows, 0, len), 0 <= i < j < len,
    ensures !later(rows[i], rows[j]), !later(rows[j], rows[i]) ==> rows[i] < rows[j],
{
    assert(leads(later, rows[i], rows[j]));
}

/// Every row comes out exactly once.
pub proof fn every_row_comes_out_once(later: Later, rows: Seq<usize>, row: usize)
    requires lawful(later), placed(later, rows, 0, rows.len() as int), row < rows.len(),
    ensures rows.no_duplicates(), rows.contains(row),
{
    let places = rows.map_values(|r: usize| r as int);
    assert forall|i: int, j: int| 0 <= i < rows.len() && 0 <= j < rows.len() && i != j implies rows[i] != rows[j] by {
        if i < j { assert(leads(later, rows[i], rows[j])); } else { assert(leads(later, rows[j], rows[i])); }
    }
    assert forall|i: int, j: int| 0 <= i < places.len() && 0 <= j < places.len() && i != j implies places[i] != places[j] by {
        assert(rows[i] != rows[j]);
    }
    let all = vstd::set_lib::set_int_range(0, rows.len() as int);
    places.unique_seq_to_set();
    places.to_set_ensures();
    vstd::set_lib::lemma_int_range(0, rows.len() as int);
    assert forall|p: int| #[trigger] places.to_set().contains(p) implies all.contains(p) by {
        let i = choose|i: int| 0 <= i < places.len() && places[i] == p;
        assert(0 <= rows[i] < rows.len());
    }
    vstd::set_lib::lemma_subset_equality(places.to_set(), all);
    assert(all.contains(row as int));
    assert(places.to_set().contains(row as int));
    assert(places.contains(row as int));
    let i = choose|i: int| 0 <= i < places.len() && places[i] == row as int;
    assert(rows[i] == row);
}

}
