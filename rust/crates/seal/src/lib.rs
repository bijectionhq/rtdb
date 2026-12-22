//! Pure cryptographic sealing constructions for RTDB.
//!
//! `rtdb-seal` owns exactly two constructions and no I/O, no key storage, and no consumer
//! vocabulary:
//! - [`Frames`]: chunked, range-openable AES-256-GCM with `Derived` or `Random` salt.
//! - [`Record`]: single-value nonce-misuse-resistant AEAD (AES-256-SIV) with `Derived` or
//!   `Random` nonce mode; key wrapping and tokens are `Record`s.
//!
//! Every key and sealed ciphertext is typed by its [`KeySource`], and every operation binds a
//! consumer-built [`Binding`] into its AAD.

#![forbid(unsafe_code)]

pub mod errors;
mod chunk_nonce;
mod frames;
mod key_source;
mod record;

pub use chunk_nonce::MAX_FRAME_CHUNKS;
pub use frames::{
    FIXED_HEADER_BYTES, FRAME_FORMAT, FRAME_TAG_BYTES, FrameError, FrameHeader, FrameKeyProvider, Frames,
    LeaseStopped, MAX_FRAME_PAGES, SINGLE_CHUNK_OVERHEAD, SaltMode, derive_unit_salt,
    frame_header_bytes, frame_page_count, frame_stored_length,
};
pub use key_source::{Binding, KeyMaterial, KeySource, Sealed};
pub use record::{NonceMode, RECORD_FORMAT, Record};
