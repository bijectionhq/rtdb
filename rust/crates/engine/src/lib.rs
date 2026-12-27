//! The SQL engine of one process: a session node with the built-in side indexes and their scalars.
//!
//! `rtdb-host` serves it from a cell behind listeners. This crate knows no cell, no account and no transport, so an
//! application that embeds RTDB can link it alone. The feature `memory` adds a whole database that lives in the process.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(feature = "memory")]
pub mod memory;
pub mod node_assembly;
pub mod process_runtime;
