//! The identities of key services, and the bytes of an unwrapped key.
//!
//! `verification/verus/w22_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn following(identity: u64) -> Option<u64> {
    if identity < u64::MAX { Some((identity + 1) as u64) } else { None }
}

}

/// The identity after this one. There is none after the greatest, so that no identity is given twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == following(identity)))]
pub(crate) fn next_identity(identity: u64) -> Option<u64> {
    if identity < u64::MAX { Some(identity + 1) } else { None }
}

/// Whether two handles reach one key service.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one == other))]
pub(crate) fn same_service(one: u64, other: u64) -> bool { one == other }

/// Copies an unwrapped key into its place, and answers whether it did. Bytes of another length are no key and change nothing.
#[allow(clippy::indexing_slicing, reason = "The loop reads and writes below the common length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> bytes@.len() == 32,
    out ==> final(key)@ =~= bytes@,
    !out ==> final(key)@ == old(key)@,
))]
pub(crate) fn fill_key(bytes: &[u8], key: &mut [u8; 32]) -> bool {
    if bytes.len() != 32 { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32, bytes@.len() == 32, key@.len() == 32,
            forall|i: int| 0 <= i < at ==> #[trigger] key@[i] == bytes@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        key[at] = bytes[at];
        at += 1;
    }
    true
}
