use vstd::{prelude::*, utf8::encode_utf8};

use crate::{
    fixed::{equal_bytes, hex, width},
    lex::{before, before_is_precedes, order, precedes, selects_key, shared, shifted, smaller},
    object_step::root_bytes,
    physical::{read_key, written},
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

/// A difference between two fixed-width database prefixes precedes either sequence.
proof fn distinct_prefixes(left: Seq<u8>, right: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
    requires left.len() == right.len(), before(left, right),
    ensures before(left + a, right + b),
{
    let i = choose|i: int| #[trigger] shared(left, right, i) && smaller(left, right, i);
    assert(i < left.len());
    assert forall|j: int| 0 <= j < i implies (left + a)[j] == (right + b)[j] by {
        assert(left[j] == right[j]);
    }
    assert(shared(left + a, right + b, i));
    assert(smaller(left + a, right + b, i));
}

spec fn directory(id: Seq<u8>) -> Seq<u8> { root_bytes() + hex(id) + seq![47u8] }

proof fn object_order(id: Seq<u8>, n: u64, owner: Seq<u8>, bound: u64)
    requires id.len() == 16, owner.len() == 16,
    ensures precedes(written(id, n), written(owner, bound))
        == (before(directory(id), directory(owner)) || (id == owner && n < bound)),
{
    width(id);
    width(owner);
    let (left, right) = (directory(id), directory(owner));
    let (a, b) = (written(id, n), written(owner, bound));
    assert(left.len() == 42 && right.len() == 42);
    order(left, right);
    order(a, b);
    if left == right {
        assert(left.subrange(9, 41) =~= hex(id));
        assert(right.subrange(9, 41) =~= hex(owner));
        equal_bytes(id, owner);
        shifted(left, text(n), text(bound));
        order(text(n), text(bound));
        if n < bound {
            crate::shortest::sorted(n, bound);
        } else if bound < n {
            crate::shortest::sorted(bound, n);
        }
    } else if before(left, right) {
        distinct_prefixes(left, right, text(n), text(bound));
    } else {
        distinct_prefixes(right, left, text(bound), text(n));
    }
    before_is_precedes(a, b);
}

/// The linked Changes predicate on three decoded keys includes the start, excludes the stop
/// and cannot admit a sequence belonging to any other database.
pub fn bounded_object_read(low: &[u8], high: &[u8], key: &[u8]) {
    let first = read_key(low);
    let end = read_key(high);
    let candidate = read_key(key);
    proof {
        if let (Some((owner, start)), Some((other, stop)), Some((id, n))) = (first, end, candidate) {
            if owner@ == other@ {
                object_order(id@, n, owner@, start);
                object_order(id@, n, owner@, stop);
                order(directory(id@), directory(owner@));
                assert(selects_key(low@, Some(high@), key@) == (id@ == owner@ && start <= n < stop));
            }
        }
    }
}

}
