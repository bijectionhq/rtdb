//! Process specifications, node settings and provider handles shared by launchers and the host.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod config;
pub mod errors;
pub mod providers;
pub mod resources;
pub mod spec;

pub use resources::{KeyHomeMedia, NodeKeyHome};
