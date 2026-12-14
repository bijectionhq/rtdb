//! The one index model (round-27 converged 1 and E1; `dev/architecture/index.md`, `spec/index.allium`).
//!
//! Every index, ordered, text, spatial or vector, is a place-partitioned derived ordered structure whose entries are a
//! deterministic function of one row version ([`projection::Projection::derive`]). The kinds differ only in key,
//! payload, group bound and residual check.
//! A commit's entries are signed and version-exact ([`section::SignedEntry`]): a put asserts its version's entries and a
//! supersede or delete retracts its predecessor's, so counts, sums and text statistics are exact additive summaries at
//! any cut ([`section::IndexRead::summary`]). Derived entries are never logged: the writer derives them at apply into
//! the head section, and every replica derives the same ones from the same log.

#![forbid(unsafe_code)]

pub mod change_positions;
pub mod derive;
pub mod errors;
pub mod footprint;
pub mod generation;
pub mod kept_total;
pub mod lifecycle;
pub mod occupancy;
pub mod projection;
pub mod router;
pub mod section;
pub mod spatial;
pub mod ranked_sections;
pub mod read_token;
pub mod text;
pub mod total;
pub mod witness;
