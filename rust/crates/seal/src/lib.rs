//! Pure cryptographic sealing constructions for RTDB.
//!
//! `rtdb-seal` owns exactly two constructions and no I/O, no key storage, and no consumer
//! vocabulary:
//! - [`Frames`]: chunked, range-openable AES-256-GCM whose salt depends on the plaintext.
//! - [`Record`]: single-value nonce-misuse-resistant AEAD (AES-256-SIV) with `Derived` or
//!   `Random` nonce mode; key wrapping and tokens are `Record`s.
//!
//! Every key and sealed ciphertext is typed by its [`KeySource`], and every operation binds a
//! consumer-built [`Binding`] into its AAD.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod chunk_nonce;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame_step;
mod frames;
mod key_source;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod place;
mod record;

pub use chunk_nonce::MAX_FRAME_CHUNKS;
pub use frames::{
    FIXED_HEADER_BYTES, FRAME_FORMAT, FRAME_TAG_BYTES, FrameError, FrameHeader, FrameKeyProvider, Frames,
    LeaseStopped, MAX_FRAME_PAGES, SINGLE_CHUNK_OVERHEAD, derive_unit_salt,
    frame_header_bytes, frame_page_count, frame_stored_length,
};
pub use key_source::{Binding, KeyMaterial, KeySource, Sealed};
pub use record::{NonceMode, RECORD_FORMAT, Record};
