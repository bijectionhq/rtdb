// What a range read of a page tree relies on: no row and no child that it needs is left out.

use crate::lex;
use crate::page_range::*;
use vstd::prelude::*;

verus! {

/// COW-RANGE-1: a leaf that a reader admits yields exactly its rows in the range.
fn a_range_read_of_a_leaf_is_exact(keys: &[&[u8]], start: &[u8], end: &[u8]) -> (out: Option<(usize, usize)>)
    ensures out matches Some(rows) ==> rows.0 <= keys@.len() && rows.1 <= keys@.len()
        && forall|row: int| 0 <= row < keys@.len() ==> (rows.0 <= row < rows.1) == within((#[trigger] keys@[row])@, start@, end@),
{
    let ghost stored: Seq<Seq<u8>> = Seq::new(keys@.len(), |row: int| keys@[row]@);
    let ghost fences: Fences = Seq::new(keys@.len(), |row: int| (keys@[row]@, keys@[row]@));
    let fences_at = |row: usize| -> (out: (&[u8], &[u8]))
        requires row < keys@.len(),
        ensures out.0@ == keys@[row as int]@, out.1@ == keys@[row as int]@,
    { (keys[row], keys[row]) };
    let admitted = in_order(keys.len(), fences_at);
    if !admitted { return None; }
    let key_at = |row: usize| -> (out: &[u8])
        requires row < keys@.len(),
        ensures out@ == keys@[row as int]@,
    { keys[row] };
    let mut r: usize = 0;
    while r < keys.len()
        invariant
            r <= keys@.len(),
            forall|j: usize| j < keys@.len() ==> #[trigger] call_requires(key_at, (j,)),
            forall|j: usize| j < r && #[trigger] call_requires(key_at, (j,)) ==> exists|s: &[u8]| #[trigger] call_ensures(key_at, (j,), s),
        decreases keys@.len() - r,
    {
        let _ = key_at(r);
        r += 1;
    }
    proof {
        let got_fences = fences_of(keys.len(), fences_at);
        let got_keys = keys_of(keys.len(), key_at);
        assert forall|row: int| 0 <= row < keys@.len() implies #[trigger] got_fences[row] == fences[row] by {
            assert(call_requires(fences_at, (row as usize,)));
            assert(exists|f: (&[u8], &[u8])| #[trigger] call_ensures(fences_at, (row as usize,), f));
            let f0 = choose|f: (&[u8], &[u8])| #[trigger] call_ensures(fences_at, (row as usize,), f);
            assert(call_ensures(fences_at, (row as usize,), f0));
        }
        assert forall|row: int| 0 <= row < keys@.len() implies #[trigger] got_keys[row] == stored[row] by {
            assert(call_requires(key_at, (row as usize,)));
            assert(exists|s: &[u8]| #[trigger] call_ensures(key_at, (row as usize,), s));
            let s0 = choose|s: &[u8]| #[trigger] call_ensures(key_at, (row as usize,), s);
            assert(call_ensures(key_at, (row as usize,), s0));
        }
        assert(got_fences =~= fences);
        assert(got_keys =~= stored);
        assert forall|i: int, j: int| 0 <= i < j < stored.len() implies lex::before(#[trigger] stored[i], #[trigger] stored[j]) by {
            assert(lex::before(fences[i].1, fences[j].0));
        }
        assert(ascending(got_keys));
    }
    let rows = rows_in(keys.len(), key_at, start, end);
    proof {
        assert forall|row: int| 0 <= row < keys@.len()
            implies (rows.0 <= row < rows.1) == within((#[trigger] keys@[row])@, start@, end@) by {
            assert(keys_of(keys.len(), key_at)[row] == keys@[row]@);
        }
    }
    Some(rows)
}

/// COW-RANGE-2: a child that a range read passes over holds no key of the range.
fn a_child_passed_over_holds_no_key(first: &[u8], last: &[u8], start: &[u8], end: &[u8], key: Ghost<Seq<u8>>) -> (read: bool)
    requires !lex::before(key@, first@), !lex::before(last@, key@), within(key@, start@, end@),
    ensures read,
{
    proof {
        if lex::before(last@, start@) { lex::trails(key@, last@, start@); }
        lex::trails(first@, key@, end@);
    }
    reaches(first, last, start, end)
}

/// COW-RANGE-3: in a branch that a reader admits no key lies in two children.
proof fn a_key_has_one_child(rows: Fences, i: int, j: int, key: Seq<u8>)
    requires
        ordered(rows), 0 <= i < j < rows.len(),
        !lex::before(rows[i].1, key), !lex::before(key, rows[j].0),
    ensures false,
{
    lex::leads(rows[i].1, rows[j].0, key);
}

}
