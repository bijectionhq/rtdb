//! A sampled admission tag must guard the exact replacement that the edit produced.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Write<T, B> {
    Create(B),
    Replace(T, B),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn guarded<T, B>(tag: Option<T>, bytes: B, write: Write<T, B>) -> bool {
    match write {
        Write::Create(body) => tag == None && body == bytes,
        Write::Replace(guard, body) => tag == Some(guard) && body == bytes,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures guarded(tag, bytes, out),
))]
pub(super) fn write<T, B>(tag: Option<T>, bytes: B) -> Write<T, B> {
    match tag {
        None => Write::Create(bytes),
        Some(tag) => Write::Replace(tag, bytes),
    }
}
