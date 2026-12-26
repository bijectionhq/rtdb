//! Birth pool path components and ownership of an offered KEK.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn allowed(b: u8) -> bool {
    97 <= b <= 122 || 48 <= b <= 57 || b == 45
}

pub open spec fn fits(n: int) -> bool { 1 <= n <= 63 }

pub open spec fn component(bytes: Seq<u8>) -> bool {
    fits(bytes.len() as int) && forall|i: int| 0 <= i < bytes.len() ==> allowed(#[trigger] bytes[i])
}

pub open spec fn path_size(n: int) -> bool { 3 <= n <= 127 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (97 <= b <= 122),
))]
pub(crate) fn lowercase(b: u8) -> bool {
    b >= b'a' && b <= b'z'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (48 <= b <= 57),
))]
pub(crate) fn digit(b: u8) -> bool {
    b >= b'0' && b <= b'9'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> allowed(b),
))]
pub(crate) fn name_byte(b: u8) -> bool {
    lowercase(b) || digit(b) || b == b'-'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(n as int),
))]
pub(crate) fn name_length(n: usize) -> bool {
    n > 0 && n <= 63
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> component(bytes@),
))]
pub(crate) fn valid_name(bytes: &[u8]) -> bool {
    if !name_length(bytes.len()) { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            fits(bytes@.len() as int),
            i <= bytes@.len(),
            forall|j: int| 0 <= j < i ==> allowed(#[trigger] bytes@[j]),
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if !name_byte(bytes[i]) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!allowed(bytes@[i as int])); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (component(cell@) && component(pool@)),
))]
pub(crate) fn valid_pair(cell: &[u8], pool: &[u8]) -> bool {
    valid_name(cell) && valid_name(pool)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> path_size(n as int),
))]
pub(crate) fn pool_length(n: usize) -> bool {
    n >= 3 && n <= 127
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if won { Some(key) } else { None },
))]
pub(crate) fn offered_key<R>(won: bool, key: R) -> Option<R> {
    if won { Some(key) } else { None }
}
