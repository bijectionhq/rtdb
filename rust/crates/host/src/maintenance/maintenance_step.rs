//! The memory that a merge lacks, and what a login of the maintenance service comes to.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes that `held` lacks to `needed`.
pub open spec fn shortage(needed: int, held: int) -> int {
    if held < needed { needed - held } else { 0 }
}

}

/// None if nothing is missing, so a caller never reports a shortage of zero bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> shortage(needed as int, held as int) > 0,
        out matches Some(missing) ==> missing as int == shortage(needed as int, held as int),
))]
pub(super) fn missing_bytes(needed: usize, held: usize) -> Option<usize> {
    if held < needed { Some(needed - held) } else { None }
}

/// A capability is no login here, and a header that does not parse is none either.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (chain matches Ok(None)),
))]
#[cfg_attr(not(feature = "servers"), allow(dead_code))]
pub(super) fn without_chain<C, E>(chain: Result<Option<C>, E>) -> bool {
    match chain {
        Ok(Some(_)) => false,
        Ok(None) => true,
        Err(_) => false,
    }
}

/// What a step of the login proved. The caller is refused alike whatever the reason was.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer { Ok(proved) => Some(proved), Err(_) => None::<T> },
))]
#[cfg_attr(not(feature = "servers"), allow(dead_code))]
pub(super) fn proved<T, E>(answer: Result<T, E>) -> Option<T> {
    match answer {
        Ok(proved) => Some(proved),
        Err(_) => None,
    }
}
