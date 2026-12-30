//! Signed index runs and their on-disk layout, independent of projection and routing.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod derive_step;
pub mod errors;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod moved_entry;
pub mod section;
#[cfg(all(verus_keep_ghost, feature = "verus"))]
#[verifier::verify]
pub mod section_layout;
pub mod version;
pub mod zone_map;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_rules;
