#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]

pub mod errors;
pub mod row_iid;
mod sign;
pub mod signed;
mod signing_domain;
pub mod symmetric;

pub use sign::{ConnectionProof, KeyDigest, PublicKey, SignatureAlgorithm, Signer};

#[cfg(any(test, feature = "test-support"))]
mod simulation;
#[cfg(any(test, feature = "test-support"))]
pub use simulation::{SimFastCryptoGuard, sim_fast_crypto_guard};
