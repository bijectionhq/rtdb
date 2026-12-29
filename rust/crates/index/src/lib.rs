//! The one index model (round-27 converged 1 and E1; `dev/architecture/index.md`, `spec/index.allium`).
//!
//! Every index, ordered, text, spatial or vector, is a place-partitioned derived ordered structure whose entries are a
//! deterministic function of one row version ([`projection::Projection::derive`]). The kinds differ only in key,
//! payload, group bound and residual check.
//! A commit's entries are signed and version-exact ([`section::SignedEntry`]): a put asserts its version's entries and a
//! supersede or delete retracts its predecessor's, so counts, sums and text statistics are exact additive summaries at
//! any cut ([`section::IndexRead::summary`]). Derived entries are never logged: the writer derives them at apply into
//! the head section, and every replica derives the same ones from the same log.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod activation_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_rules;
pub mod coverage;
pub mod derive;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod direction;
pub mod encoding;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod encoding_step;
mod field_hash;
pub mod errors;
pub mod generation;
pub mod guard_token;
pub mod kept_total;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod lifecycle;
pub use rtdb_index_section::{moved_entry, section, zone_map};
pub mod occupancy;
pub mod projection;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step;
pub mod router;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod router_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod router_rules;
pub mod spatial;
pub mod ranked_sections;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sum_coverage;
pub mod total;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod total_rule;
mod vector_check;
