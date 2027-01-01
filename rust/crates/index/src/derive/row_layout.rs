//! Storage order after removing the indexed fields and decoding the row id.

use rtdb_storage_encoding::row_key::row_key_into;
#[cfg(verus_keep_ghost)]
use {rtdb_scalar::lex, rtdb_storage_encoding::{index_key::ordered_spec, row_key::{one_row, row_key_spec}}, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

/// An escaped zero sorts after the terminator, even when the shorter place has a nonempty id.
proof fn row_order(a: Seq<u8>, id: Seq<u8>, b: Seq<u8>, other: Seq<u8>)
    ensures lex::before(row_key_spec(a, id), row_key_spec(b, other))
        == (lex::before(a, b) || (a == b && lex::before(id, other))),
    decreases a.len(),
{
    let left = row_key_spec(a, id);
    let right = row_key_spec(b, other);
    reveal_with_fuel(ordered_spec, 2);
    if a == b {
        lex::order(a, b);
        lex::shifted(ordered_spec(a), id, other);
    } else if a.len() > 0 && b.len() > 0 && a[0] == b[0] {
        let x = a.drop_first();
        let y = b.drop_first();
        assert(a =~= seq![a[0]] + x);
        assert(b =~= seq![a[0]] + y);
        lex::shifted(seq![a[0]], x, y);
        row_order(x, id, y, other);
        let head = if a[0] == 0 { seq![0u8, 255u8] } else { seq![a[0]] };
        assert(left =~= head + row_key_spec(x, id));
        assert(right =~= head + row_key_spec(y, other));
        lex::shifted(head, row_key_spec(x, id), row_key_spec(y, other));
    } else {
        if a.len() == 0 && b.len() == 0 { assert(a =~= b); }
        lex::first_difference(a, b, 0);
        if left[0] == right[0] {
            assert(lex::shared(left, right, 1));
            lex::first_difference(left, right, 1);
        } else {
            lex::first_difference(left, right, 0);
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == row_key_spec(place@, id@),
    forall|p: Seq<u8>, i: Seq<u8>| out@ == #[trigger] row_key_spec(p, i) ==> p == place@ && i == id@,
    forall|p: Seq<u8>, i: Seq<u8>| lex::before(out@, #[trigger] row_key_spec(p, i))
        == (lex::before(place@, p) || (place@ == p && lex::before(id@, i))),
))]
pub(super) fn row_key_injective(place: &[u8], id: &[u8]) -> Vec<u8> {
    let mut key = Vec::new();
    row_key_into(place, id, &mut key);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|p: Seq<u8>, i: Seq<u8>| key@ == #[trigger] row_key_spec(p, i)
            implies p == place@ && i == id@ by { one_row(place@, id@, p, i); }
        assert forall|p: Seq<u8>, i: Seq<u8>| lex::before(key@, #[trigger] row_key_spec(p, i))
            == (lex::before(place@, p) || (place@ == p && lex::before(id@, i))) by {
            row_order(place@, id@, p, i);
        }
    }
    key
}
