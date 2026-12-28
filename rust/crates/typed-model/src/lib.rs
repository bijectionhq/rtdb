//! The typed tables, queries, submissions, change pages and erasures of RTDB as data.
//!
//! A client, a catalog and an index fold name these values and the pure decisions over them.
//! The planner and shared folds work on disclosed inputs.
//! `rtdb-query` judges writes and evaluates sections.
//!
//! The proof harnesses that mount the modules listed under `areas_only` set `typed_area`.
//! Their contracts use the harness types. Cargo Verus checks the rest of the crate with the full types.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod digest_step;

pub mod errors;
pub mod index_projection;
mod expiry;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_domain::liveness;
pub mod filter;
pub mod maintained;
pub mod query;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod seek;
pub mod read;
pub mod query_witness;
pub mod summary_witness;
#[cfg(feature = "execution")]
pub mod workspace;

pub mod count_contributors;
pub mod view;

/// Stack-buffered `std::io::Write` adapter over `sha2::Sha256` so bincode can stream
/// directly into a digest in one serialization pass without heap allocation.
pub struct Sha256Writer {
    digest: sha2::Sha256,
    buf: [u8; 512],
    len: usize,
}

impl Sha256Writer {
    #[inline]
    pub fn new(digest: sha2::Sha256) -> Self {
        Self { digest, buf: [0; 512], len: 0 }
    }

    #[inline]
    pub fn with_prefix(prefix: &[u8]) -> Self {
        use sha2::Digest as _;
        Self::new(sha2::Sha256::new_with_prefix(prefix))
    }

    #[inline]
    pub fn update(&mut self, bytes: &[u8]) {
        use std::io::Write as _;
        let _ = self.write_all(bytes);
    }

    /// Digests the bincode form of `value`, whose sequences all know their length.
    #[allow(clippy::expect_used, reason = "The digest accepts every byte, and a digest without the value would name another subject.")]
    pub fn value(&mut self, value: &impl serde::Serialize) {
        bincode::serialize_into(self, value).expect("a digested value has a fixed serialization");
    }

    #[inline]
    #[allow(clippy::indexing_slicing, reason = "`len` counts bytes that `write` copied into `buf`.")]
    fn drain(&mut self) {
        use sha2::Digest as _;
        if let Some(count) = digest_step::drain_prefix(self.len) {
            self.digest.update(&self.buf[..count]);
            self.len = digest_step::remaining(self.len, count);
        }
    }

    #[inline]
    pub fn finish_digest(mut self) -> sha2::Sha256 {
        self.drain();
        self.digest
    }

    #[inline]
    pub fn finalize(self) -> [u8; 32] {
        use sha2::Digest as _;
        self.finish_digest().finalize().into()
    }
}

impl std::io::Write for Sha256Writer {
    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The write plan bounds the copy range by the buffer capacity.")]
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        use sha2::Digest as _;
        let (drain, range) = digest_step::write_plan(self.len, bytes.len(), self.buf.len());
        if drain { self.drain(); }
        if let Some((start, end)) = range {
            self.buf[start..end].copy_from_slice(bytes);
            self.len = end;
            Ok(digest_step::accepted(start, end))
        } else {
            self.digest.update(bytes);
            Ok(bytes.len())
        }
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        self.drain();
        Ok(())
    }
}
