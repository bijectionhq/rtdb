//! What a recovery certificate proves, judged from bytes and a view alone.
//!
//! The certificates of single databases, the manifest and the loss of a whole Cell, the signed birth of a replacement and
//! the statement that a lost region is destroyed. A client, a Control and a storage node verify them with the same code.
//! This crate opens no key, reads no store, asks no witness and reads no clock: a caller hands it the view it is to judge
//! against. `rtdb-dr-recovery` makes and ships the evidence.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod bucket;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod bucket_step;
pub mod cell;
mod certificate;
pub mod cose;
pub mod errors;
pub mod failover;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fence_step;
mod issuer_chain;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod recovery_step;
pub mod replaced;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod succession_step;
pub mod verified;

use rtdb_storage_encoding::object::path::is_name;
use rtdb_value::error::{Anomaly, Result};
use serde::Serialize;

pub use bucket::{Bucket, Generation, RegionalKey, Window, check_live_bucket};
pub use certificate::{
    CertificateBody, CertificateReadRefusal, CertificateReadReport, HeadIdentity, HeldRows, Object, REGISTRATION_PREFIX,
};
pub use issuer_chain::{ClosureLink, IssuerMark, verify_issuer_interval};

/// `value` as the canonical bytes that a digest or a registration under `domain` covers.
pub fn canonical<T: Serialize>(domain: &[u8], value: &T) -> Result<Vec<u8>> {
    let mut bytes = domain.to_vec();
    serde_json::to_writer(&mut bytes, value).map_err(|_| fault("Recovery evidence could not be encoded"))?;
    Ok(bytes)
}

/// `name` where it is the name of a stored object, or a fault that says `refusal`.
fn checked_name<'a>(name: &'a str, refusal: &'static str) -> Result<&'a str> {
    if is_name(name) { Ok(name) } else { Err(fault(refusal)) }
}

fn fault(message: &'static str) -> Anomaly { Anomaly::from_code(errors::RECOVERY_EVIDENCE, message) }
