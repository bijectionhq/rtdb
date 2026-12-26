//! What the digest of a write request signs, and what it leaves out.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The requests that a recorded decision can sign.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriteKind {
    Submit,
    Publish,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn domain_of(kind: WriteKind, submit: Seq<u8>, publish: Seq<u8>) -> Seq<u8> {
    match kind {
        WriteKind::Submit => submit,
        WriteKind::Publish => publish,
    }
}

}

/// The label that the digest of a request of this kind is hashed under.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == domain_of(kind, submit@, publish@),
))]
pub(super) fn domain<'a>(kind: WriteKind, submit: &'a [u8], publish: &'a [u8]) -> &'a [u8] {
    match kind {
        WriteKind::Submit => submit,
        WriteKind::Publish => publish,
    }
}

/// The key, if the wire gave a whole one. Why it did not is no part of the refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Ok(key) => Some(key), Err(_) => None::<K> },
))]
pub(super) fn whole_key<K, E>(decoded: Result<K, E>) -> Option<K> {
    match decoded {
        Ok(key) => Some(key),
        Err(_) => None,
    }
}

/// The identity of a publication. A request without a target has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match target { Some(identity) => identity, None => None::<K> },
))]
pub(super) fn target_identity<K>(target: Option<Option<K>>) -> Option<K> {
    match target {
        Some(identity) => identity,
        None => None,
    }
}

/// A flag of the attempt, as the digest has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out,
))]
pub(super) fn unsigned_flag() -> bool {
    false
}

/// The lease of the attempt, as the digest has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@.len() == 0,
))]
pub(super) fn unsigned_lease() -> Vec<u8> {
    Vec::new()
}
