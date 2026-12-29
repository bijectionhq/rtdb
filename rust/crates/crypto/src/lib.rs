#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cbor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod der_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod envelope_step;
pub mod errors;
pub mod evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod keyed_message;
pub mod local;
pub mod row_iid;
mod sign;
#[allow(clippy::indexing_slicing, reason = "The signature copy proves its bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sign_step;
pub mod signed;
mod signing_domain;
mod signing_key;
mod symmetric_primitives;
pub mod symmetric;

pub use der_step::SignatureAlgorithm;
pub use sign::{PublicKey, Signer};
pub use sign_step::{ConnectionProof, KeyDigest};
pub use signing_key::SigningKey;

#[cfg(any(test, feature = "test-support"))]
#[allow(clippy::indexing_slicing, clippy::expect_used, reason = "Only simulations and tests link it.")]
mod simulation;
#[cfg(any(test, feature = "test-support"))]
pub use simulation::{SimFastCryptoGuard, sim_fast_crypto_guard};
