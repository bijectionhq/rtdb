//! The typed tables, queries, submissions, change pages and erasures of RTDB as data.
//!
//! A client, a catalog and an index fold name these values and the pure decisions over them. The operators plan and fold disclosed
//! inputs on the caller’s task. Reading sections and judging writes belong to `rtdb-typed-engine`.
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

pub mod algebra;
pub mod bound;
pub mod client_write;
pub mod errors;
pub mod index_projection;
mod expiry;
use rtdb_domain::liveness;
pub mod filter;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod model;
pub mod maintained;
pub mod operators;
pub mod ordered_merge;
pub mod owner_counter;
pub mod planning;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod primary_order;
pub mod query;
pub mod replication;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod seek;
pub mod text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod seen;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shown_sum;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod total_rule;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_axis;
pub mod series_buckets;
pub mod series_frames;
pub mod series_resample;
pub mod series_query;
pub mod read;
pub mod recorded_answer;
pub mod erase;
pub mod judge;
pub mod submit;
pub mod summary_witness;
pub mod interest;
pub mod instant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod request_limit;
pub mod reservation;
pub mod workspace;

pub mod purge;
pub mod changes;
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

impl instant::Sample {
    /// Each attachment independently closes the whole sample, including at historical cuts.
    pub fn is_erased(&self, mut closed: impl FnMut(&rtdb_storage_encoding::key_id::KeyId) -> bool) -> bool {
        self.units.iter().any(|unit| closed(&rtdb_storage_encoding::key_id::KeyId::of(unit)))
    }
}

/// Records with optional fields that require a self-describing checkpoint representation.
pub mod checkpoint {
    use crate::{
        model::Defined,
        submit::Recorded,
    };

    #[derive(serde::Serialize, serde::Deserialize)]
    pub struct Catalog {
        pub definitions: Vec<Defined>,
    }

    /// Writes a value of a type with optional fields as its self-describing bytes, inside a form that is not.
    pub(crate) mod self_describing {
        use serde::{Deserialize, Deserializer, Serialize, Serializer, de::{DeserializeOwned, Error as _}, ser::Error as _};

        pub(crate) fn serialize<T: Serialize, S: Serializer>(value: &T, into: S) -> Result<S::Ok, S::Error> {
            serde_json::to_vec(value).map_err(S::Error::custom)?.serialize(into)
        }

        pub(crate) fn deserialize<'de, T: DeserializeOwned, D: Deserializer<'de>>(from: D) -> Result<T, D::Error> {
            serde_json::from_slice(&Vec::<u8>::deserialize(from)?).map_err(D::Error::custom)
        }
    }

    impl Catalog {
        pub fn encode(&self) -> serde_json::Result<Vec<u8>> { serde_json::to_vec(self) }
        pub fn decode(bytes: &[u8]) -> serde_json::Result<Self> { serde_json::from_slice(bytes) }
    }

    impl Recorded {
        pub fn checkpoint_bytes(&self) -> serde_json::Result<Vec<u8>> { serde_json::to_vec(self) }
        pub fn from_checkpoint_bytes(bytes: &[u8]) -> serde_json::Result<Self> { serde_json::from_slice(bytes) }
    }
}
