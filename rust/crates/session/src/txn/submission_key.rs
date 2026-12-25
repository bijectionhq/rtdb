//! Whose key a write commits under. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ClientKey;

/// The key of one submission (Pass E's `RetryKey`): the transaction's client key, or a key the session mints at
/// commit for a keyless write, which lives only in that commit call.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SubmissionKey {
    Client(ClientKey),
    Session(ClientKey),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SubmissionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        SubmissionKey::Client(key) => *out == key,
        SubmissionKey::Session(key) => *out == key,
    }))]
    pub(super) fn identity(&self) -> &ClientKey {
        match self {
            Self::Client(key) => key,
            Self::Session(key) => key,
        }
    }

    /// Whether the writer may already hold a decision under this key from an earlier commit call: only a client key
    /// outlives one call.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Client)))]
    pub fn resumable(&self) -> bool { matches!(self, Self::Client(_)) }
}
