//! Derived-read footprints, witnesses and live commit matchers over signed index sections.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod cover;
pub use cover::clipped;
mod count;
pub mod footprint;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod reach;
mod spans;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod touch;
pub mod witness;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod written;
