#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod cbor;
mod der_step;
mod envelope_step;
pub mod errors;
pub mod keyed_message;
pub mod row_iid;
mod sign;
pub mod signed;
mod signing_domain;
pub mod symmetric;

pub use sign::{ConnectionProof, KeyDigest, PublicKey, SignatureAlgorithm, Signer};

#[cfg(any(test, feature = "test-support"))]
#[allow(clippy::indexing_slicing, clippy::expect_used, reason = "Only simulations and tests link it.")]
mod simulation;
#[cfg(any(test, feature = "test-support"))]
pub use simulation::{SimFastCryptoGuard, sim_fast_crypto_guard};
