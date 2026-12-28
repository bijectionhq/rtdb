//! Restorable floors for awake and parked databases and the writer’s reclaim port.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
#[path = "retention/floor_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod floor_step;
#[cfg(feature = "storage")]
pub mod parked_floor;
#[cfg(feature = "storage")]
pub mod reclaim;
#[cfg(feature = "storage")]
pub mod retention;
#[cfg(feature = "standing")]
pub mod standing;
