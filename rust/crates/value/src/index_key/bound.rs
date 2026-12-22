//! The least bound above a key prefix.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The prefix with its last byte below 255 raised by one and everything after it dropped, or empty where every byte is 255.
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
        }
        let last = prefix[len - 1];
        if last < 255 {
            let mut end = Vec::with_capacity(len);
            end.extend_from_slice(&prefix[0..len - 1]);
            end.push(last + 1);
            #[cfg(verus_keep_ghost)]
            proof! { assert(end@ =~= successor_spec(prefix@)); }
            return end;
        }
        len -= 1;
    }
    Vec::new()
}
