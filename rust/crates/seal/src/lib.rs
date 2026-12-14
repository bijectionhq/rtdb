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
mod frames;
mod key_source;
pub mod layout;
mod record;

pub use frames::{
    FIXED_HEADER_BYTES, FRAME_FORMAT, FRAME_TAG_BYTES, FrameHeader, FrameKeyProvider, Frames,
    LeaseStopped, MAX_FRAME_CHUNKS, MAX_FRAME_PAGES, SaltMode, derive_unit_salt,
    SINGLE_CHUNK_OVERHEAD, frame_header_bytes, frame_stored_length,
};
pub use key_source::{Binding, KeyMaterial, KeySource, Sealed, derive_subsalt};
pub use record::{NonceMode, RECORD_FORMAT, Record};
