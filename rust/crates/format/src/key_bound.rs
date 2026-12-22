#![allow(unexpected_cfgs)]

//! What a page's truncated key bounds say of the keys on it, and when they let a walk settle a key.

use std::cmp::Ordering;

use rtdb_value::lex;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub const BYTE_BOUND_PREFIX: usize = 64;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn cut(value: Seq<u8>) -> Seq<u8> {
    if value.len() <= BYTE_BOUND_PREFIX { value } else { value.take(BYTE_BOUND_PREFIX as int) }
}

/// Whether a page with these bounds may hold `value`: the bounds enclose its prefix.
pub open spec fn encloses(bounds: (Seq<u8>, Seq<u8>), value: Seq<u8>) -> bool {
    !lex::before(cut(value), bounds.0) && !lex::before(bounds.1, cut(value))
}

/// Whether the walk meets every key a page with these bounds may hold after `key`.
pub open spec fn trails(reverse: bool, key: Seq<u8>, bounds: (Seq<u8>, Seq<u8>)) -> bool {
    if reverse { lex::before(bounds.1, cut(key)) } else { lex::before(cut(key), bounds.0) }
}

/// Truncation keeps byte order where it separates two values.
pub proof fn cuts_order(a: Seq<u8>, b: Seq<u8>)
    requires lex::before(cut(a), cut(b)),
    ensures lex::before(a, b),
{
    let (p, q) = (cut(a), cut(b));
    let i = choose|i: int| #[trigger] lex::shared(p, q, i) && lex::smaller(p, q, i);
    assert forall|n: int| 0 <= n < i implies a[n] == b[n] by {
        assert(p[n] == a[n] && q[n] == b[n] && p[n] == q[n]);
    }
    assert(lex::shared(a, b, i));
    if i < p.len() { assert(p[i] == a[i] && q[i] == b[i]); }
    assert(lex::smaller(a, b, i));
}

/// Law READ-SETTLE-1. No key of a trailing page equals the settled key or comes before it.
pub proof fn trailing_page_holds_later_keys(reverse: bool, key: Seq<u8>, bounds: (Seq<u8>, Seq<u8>), value: Seq<u8>)
    requires trails(reverse, key, bounds), encloses(bounds, value),
    ensures if reverse { lex::before(value, key) } else { lex::before(key, value) },
{
    let (k, v) = (cut(key), cut(value));
    if reverse {
        lex::order(bounds.1, v);
        if v != bounds.1 { lex::transitive(v, bounds.1, k); }
        cuts_order(value, key);
    } else {
        lex::order(v, bounds.0);
        if v != bounds.0 { lex::transitive(k, bounds.0, v); }
        cuts_order(key, value);
    }
}

}

/// The part of a value that a stored prefix bound can be compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == cut(value@),
))]
pub fn byte_bound_prefix(value: &[u8]) -> &[u8] {
    if value.len() <= BYTE_BOUND_PREFIX { return value; }
    let prefix = &value[0..BYTE_BOUND_PREFIX];
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@ =~= cut(value@)); }
    prefix
}

/// Pages in the order a walk reads them: those without bounds first, then by the bound the walk approaches from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out != Ordering::Greater && left.is_some() ==> right.is_some(),
        out != Ordering::Greater ==> (left matches Some(l) ==> (right matches Some(r) ==>
            if reverse { !lex::before(l.1@, r.1@) } else { !lex::before(r.0@, l.0@) })),
))]
pub fn page_order(reverse: bool, left: Option<(&[u8], &[u8])>, right: Option<(&[u8], &[u8])>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some((left_min, left_max)), Some((right_min, right_max))) => {
            if reverse { lex::compare(right_max, left_max) } else { lex::compare(left_min, right_min) }
        }
    }
}

/// Whether a walk may settle `key`: no page left unread and no live key left can be `key` or come before it.
/// `following` is the first unread page, `Some(None)` where it has no usable bounds. A live tie settles nothing: it may
/// still name another version of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        (following matches Some(page) ==> (page matches Some(bounds) && trails(reverse, key@, (bounds.0@, bounds.1@))))
        && (live matches Some(at) ==> if reverse { lex::before(at@, key@) } else { lex::before(key@, at@) })
    ),
))]
pub fn settles(reverse: bool, key: &[u8], following: Option<Option<(&[u8], &[u8])>>, live: Option<&[u8]>) -> bool {
    let pages = match following {
        None => true,
        Some(None) => false,
        Some(Some((min, max))) => {
            let prefix = byte_bound_prefix(key);
            matches!(if reverse { lex::compare(max, prefix) } else { lex::compare(prefix, min) }, Ordering::Less)
        }
    };
    if !pages { return false; }
    match live {
        None => true,
        Some(at) => matches!(if reverse { lex::compare(at, key) } else { lex::compare(key, at) }, Ordering::Less),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_settles_only_strictly_before_every_unread_and_live_key() {
        let long = |last: u8| { let mut key = vec![b'k'; BYTE_BOUND_PREFIX]; key.push(last); key };
        let bound = vec![b'k'; BYTE_BOUND_PREFIX];
        for reverse in [false, true] {
            // Two keys that agree on the whole stored prefix may lie in either order.
            assert!(!settles(reverse, &long(1), Some(Some((&bound, &bound))), None));
            assert!(!settles(reverse, b"k", Some(None), None));
            assert!(!settles(reverse, b"k", None, Some(b"k")));
            assert!(settles(reverse, b"k", None, None));
        }
        assert!(settles(false, b"a", Some(Some((b"b", b"c"))), Some(b"aa")));
        assert!(!settles(true, b"a", Some(Some((b"b", b"c"))), None));
        assert!(settles(true, b"d", Some(Some((b"b", b"c"))), Some(b"c")));
    }
}
