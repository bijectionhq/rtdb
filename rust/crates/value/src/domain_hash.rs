//! The hash of one message under a domain.

#![allow(unexpected_cfgs)]

use crate::{hash::Digest, hashing::Hashing};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::hashing::sha256;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// Lean `RTDB.Transaction.ReplyHashes.messageBytes`.
// lean-link: decision_encoding = RTDB.Transaction.ReplyHashes.messageBytes
pub open spec fn message_layout(domain: Seq<u8>, message: Seq<u8>) -> Seq<u8> { domain + message }

} // verus!

/// The message is the last part of the input, so its length needs no bytes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == sha256(message_layout(domain@, message@))))]
pub fn of(domain: &[u8], message: &[u8]) -> Digest {
    let mut input = Hashing::new(domain);
    input.part(message);
    input.finish()
}
