//! Evidence retained by or returned from a typed submission.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::hash::Digest;
use crate::submit::{AddResult, Head, Refusal};

/// What a transaction receipt says of an adapter submission beyond its cut.
/// An applied batch carries its original head, branch, the SHA-256 of its submit frame, its add results and its erasures.
/// A validation and an unrecorded refusal answer at the head and are never stored.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum Evidence<R = Refusal> {
    Applied {
        head: Head,

        batch_digest: Digest,
        adds: Vec<AddResult>,
        erasures: Vec<[u8; 16]>,
    },
    Refused(R),
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    Validated { head: Head },
    #[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(skip))]
    Unrecorded(R),
}
