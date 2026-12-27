//! Whose object a key names, and what a failed request leaves in doubt.
//!
//! `verification/verus/w39_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a request to the registers of the cell failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Failure {
    /// The store refused the right.
    Denied,
    /// The key is none.
    BadKey,
    /// No request left.
    Unsent,
    /// Any other, after which nobody knows whether the store served the request.
    Unknown,
}

/// What Logkeeper is told of a failure.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    Denied,
    Failed,
    /// Nothing changed. Try again.
    Busy,
    /// The object may have changed. Read it.
    Ambiguous,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `key` lies in the folder `folder`: a slash (47) follows the whole of `folder` in it.
pub(super) open spec fn below(key: Seq<u8>, folder: Seq<u8>) -> bool {
    &&& folder.len() < key.len()
    &&& key[folder.len() as int] == 47
    &&& forall|j: int| 0 <= j < folder.len() ==> #[trigger] key[j] == folder[j]
}

pub(super) open spec fn told_of_write(failure: Failure) -> Told {
    match failure {
        Failure::Denied => Told::Denied,
        Failure::BadKey => Told::Failed,
        Failure::Unsent => Told::Busy,
        Failure::Unknown => Told::Ambiguous,
    }
}

/// A read changes nothing, so its failure leaves nothing in doubt.
pub(super) open spec fn told_of_read(failure: Failure) -> Told {
    match failure {
        Failure::Denied => Told::Denied,
        Failure::BadKey => Told::Failed,
        Failure::Unsent | Failure::Unknown => Told::Busy,
    }
}

}

/// Whether `key` lies in the folder `folder`. A name that only begins like the folder lies beside it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> below(key@, folder@)))]
pub(super) fn lies_below(key: &[u8], folder: &[u8]) -> bool {
    if key.len() <= folder.len() {
        return false;
    }
    if key[folder.len()] != 47 {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= folder@.len(),
            folder@.len() < key@.len(),
            key@[folder@.len() as int] == 47,
            forall|j: int| 0 <= j < at ==> #[trigger] key@[j] == folder@[j],
        decreases folder@.len() - at,
    ))]
    while at < folder.len() {
        if key[at] != folder[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// What a failed read tells.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told_of_read(failure)))]
pub(super) fn read_told(failure: Failure) -> Told {
    match failure {
        Failure::Denied => Told::Denied,
        Failure::BadKey => Told::Failed,
        Failure::Unsent | Failure::Unknown => Told::Busy,
    }
}

/// What a failed write tells. Only a failure that proves that no request left is definite.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told_of_write(failure)))]
pub(super) fn write_told(failure: Failure) -> Told {
    match failure {
        Failure::Denied => Told::Denied,
        Failure::BadKey => Told::Failed,
        Failure::Unsent => Told::Busy,
        Failure::Unknown => Told::Ambiguous,
    }
}
