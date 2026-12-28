//! What a refusal of the payload custody says of the bytes and of their key.
//!
//! `verification/verus/local_payload` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the custody gave no payload: the cases of `PayloadError` without what they carry.
pub(super) enum Refusal {
    Damaged,
    Erased,
    Full,
    Keyring,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The same call with the same bytes gets no other answer later. A full or unread keyring can change.
pub(super) open spec fn lasting(refusal: Refusal) -> bool {
    refusal is Damaged || refusal is Erased
}

/// What an attempt to open a payload tells of its key. The custody looks for the key before it opens the bytes, so bytes that
/// do not open under the given name still have one.
pub(super) open spec fn told<E>(opened: Result<(), (Refusal, E)>) -> Result<bool, E> {
    match opened {
        Ok(_) => Ok(true),
        Err((refusal, error)) => if lasting(refusal) { Ok(!(refusal is Erased)) } else { Err(error) },
    }
}

}

/// Whether a refusal is about the bytes for good, and not about the state of the directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lasting(refusal)))]
pub(super) fn is_lasting(refusal: Refusal) -> bool {
    match refusal {
        Refusal::Damaged | Refusal::Erased => true,
        Refusal::Full | Refusal::Keyring => false,
    }
}

/// Whether the directory has the key of a payload, as an attempt to open it tells. A keyring that was not read tells nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(opened)))]
pub(super) fn key_held<E>(opened: Result<(), (Refusal, E)>) -> Result<bool, E> {
    match opened {
        Ok(()) => Ok(true),
        Err((Refusal::Damaged, _)) => Ok(true),
        Err((Refusal::Erased, _)) => Ok(false),
        Err((Refusal::Full | Refusal::Keyring, error)) => Err(error),
    }
}
