//! The least bound above a key prefix.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The prefix with its last byte below 255 raised by one and everything after it dropped, or empty where every byte is 255.
#[verifier::opaque]
pub open spec fn successor_spec(prefix: Seq<u8>) -> Seq<u8>
    decreases prefix.len(),
{
    if prefix.len() == 0 {
        Seq::empty()
    } else if prefix.last() < 255 {
        prefix.drop_last().push((prefix.last() + 1) as u8)
    } else {
        successor_spec(prefix.drop_last())
    }
}

pub open spec fn within(range: (Vec<u8>, Vec<u8>), key: Seq<u8>) -> bool {
    !lex::before(key, range.0@) && lex::before(key, range.1@)
}

pub open spec fn extends(key: Seq<u8>, prefix: Seq<u8>) -> bool { lex::shared(key, prefix, prefix.len() as int) }

pub proof fn extension_is_not_before(key: Seq<u8>, prefix: Seq<u8>)
    requires extends(key, prefix),
    ensures !lex::before(key, prefix),
{
    assert(lex::shared(prefix, key, prefix.len() as int));
    lex::first_difference(prefix, key, prefix.len() as int);
    lex::order(key, prefix);
    if key.len() == prefix.len() { assert(key =~= prefix); }
}

/// The keys below a prefix's successor are the keys below the prefix and the keys it begins.
pub proof fn below_successor(key: Seq<u8>, prefix: Seq<u8>)
    ensures
        (successor_spec(prefix).len() == 0 || lex::before(key, successor_spec(prefix)))
            == (extends(key, prefix) || lex::before(key, prefix)),
    decreases prefix.len(),
{
    reveal(successor_spec);
    let end = successor_spec(prefix);
    if prefix.len() == 0 {
        assert(extends(key, prefix));
    } else {
        let n = prefix.len() - 1;
        let front = prefix.drop_last();
        if prefix.last() < 255 {
            assert(end == front.push((prefix.last() + 1) as u8));
            if extends(key, prefix) {
                assert(lex::shared(key, end, n));
                assert(lex::smaller(key, end, n));
            }
            if lex::before(key, prefix) {
                let i = choose|i: int| #[trigger] lex::shared(key, prefix, i) && lex::smaller(key, prefix, i);
                assert(lex::shared(key, end, i));
                assert(lex::smaller(key, end, i));
            }
            if lex::before(key, end) {
                let i = choose|i: int| #[trigger] lex::shared(key, end, i) && lex::smaller(key, end, i);
                assert(lex::shared(key, prefix, i));
                if !lex::smaller(key, prefix, i) {
                    assert(i == n && key[n] == prefix[n]);
                    assert(extends(key, prefix));
                }
            }
        } else {
            below_successor(key, front);
            if extends(key, prefix) { assert(extends(key, front)); }
            if lex::before(key, prefix) {
                let i = choose|i: int| #[trigger] lex::shared(key, prefix, i) && lex::smaller(key, prefix, i);
                assert(lex::shared(key, front, i));
                if i < n { assert(lex::smaller(key, front, i)); }
            }
            if extends(key, front) {
                assert(lex::shared(key, prefix, n));
                if !lex::smaller(key, prefix, n) {
                    assert(key[n] == prefix[n]);
                    assert(extends(key, prefix));
                }
            }
            if lex::before(key, front) {
                let i = choose|i: int| #[trigger] lex::shared(key, front, i) && lex::smaller(key, front, i);
                assert(lex::shared(key, prefix, i));
                assert(lex::smaller(key, prefix, i));
            }
        }
    }
}

/// A prefix with a byte below 255 has keys above everything it begins.
pub proof fn has_successor(prefix: Seq<u8>, i: int)
    requires 0 <= i < prefix.len(), prefix[i] < 255,
    ensures successor_spec(prefix).len() > 0,
    decreases prefix.len(),
{
    reveal(successor_spec);
    if prefix.last() == 255 { has_successor(prefix.drop_last(), i); }
}
}

/// The least key above every key `prefix` begins: empty where none is, which a range reads as unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == successor_spec(prefix@),
))]
pub fn successor(prefix: &[u8]) -> Vec<u8> {
    let mut len = prefix.len();
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@.take(len as int) =~= prefix@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            len <= prefix@.len(),
            successor_spec(prefix@) == successor_spec(prefix@.take(len as int)),
        decreases len,
    ))]
    while len > 0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            let held = prefix@.take(len as int);
            assert(held.last() == prefix@[len - 1]);
            assert(held.drop_last() =~= prefix@.take(len - 1));
            if held.last() == 255 {
                assert(successor_spec(held) == successor_spec(held.drop_last())) by { reveal(successor_spec); }
            }
        }
        let last = prefix[len - 1];
        if last < 255 {
            let mut end = Vec::with_capacity(len);
            end.extend_from_slice(&prefix[0..len - 1]);
            end.push(last + 1);
            #[cfg(verus_keep_ghost)]
            proof! { assert(end@ =~= successor_spec(prefix@.take(len as int))) by { reveal(successor_spec); } }
            return end;
        }
        len -= 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(successor_spec(prefix@.take(0)).len() == 0) by { reveal(successor_spec); } }
    Vec::new()
}

/// The keys every key `prefix` begins lie in.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == prefix@, out.1@ == successor_spec(prefix@),
))]
pub fn prefix_range(prefix: Vec<u8>) -> (Vec<u8>, Vec<u8>) {
    let end = successor(prefix.as_slice());
    (prefix, end)
}
