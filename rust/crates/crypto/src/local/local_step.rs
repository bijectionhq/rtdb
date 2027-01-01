//! The message that a local writer's seed is derived from.
//!
//! `verification/verus/w33_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The purpose of the key and then the database, so two databases of one secret never share a seed's message.
pub open spec fn domain(purpose: Seq<u8>, database: Seq<u8>) -> Seq<u8> {
    purpose + database
}

}

/// The bytes that the secret signs to give the seed of the writer of `database`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == domain(purpose@, database@)))]
pub(super) fn writer_domain(purpose: &[u8], database: &[u8; 16]) -> Vec<u8> {
    let mut message = Vec::with_capacity(purpose.len().saturating_add(database.len()));
    message.extend_from_slice(purpose);
    message.extend_from_slice(database);
    message
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_message_is_the_purpose_and_then_the_database() {
    let purpose = b"rtdb/local-writer/v1\0";
    let message = writer_domain(purpose, &[7; 16]);
    assert_eq!(message, [purpose.as_slice(), &[7; 16]].concat());
    assert_eq!(message.capacity(), message.len());
}
