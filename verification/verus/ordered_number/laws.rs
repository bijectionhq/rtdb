use vstd::{prelude::*, utf8::encode_utf8};

use crate::{
    lex::{before, before_is_precedes, order, precedes, shifted},
    shortest::{lex_hex, sorted_with_tails, text},
};

verus! {

/// One numeric component decides the key order unless the numbers tie.
/// The byte order on each side is the one linked to RTDB.Query.Relational.bytesBefore.
pub proof fn numeric_component(a: u64, b: u64, x: Seq<u8>, y: Seq<u8>)
    ensures
        precedes(text(a) + x, text(b) + y) == (a < b || (a == b && precedes(x, y))),
        (text(a) + x == text(b) + y) == (a == b && x == y),
{
    let (left, right) = (text(a) + x, text(b) + y);
    if a < b {
        sorted_with_tails(a, b, x, y);
    } else if b < a {
        sorted_with_tails(b, a, y, x);
    } else {
        shifted(text(a), x, y);
        shifted(text(a), y, x);
        order(x, y);
    }
    order(left, right);
    before_is_precedes(x, y);
    before_is_precedes(left, right);
}

/// Compare two writes within a single storage namespace.
pub fn ordered_keys(a: u64, b: u64, namespace: &[u8], x: &[u8], y: &[u8]) {
    let first = lex_hex(a);
    let second = lex_hex(b);
    proof {
        let left = encode_utf8(first@) + x@;
        let right = encode_utf8(second@) + y@;
        numeric_component(a, b, x@, y@);
        before_is_precedes(left, right);
        shifted(namespace@, left, right);
        assert(before(namespace@ + left, namespace@ + right) == (a < b || (a == b && precedes(x@, y@))));
        assert((left == right) == (a == b && x@ == y@));
    }
}

}
