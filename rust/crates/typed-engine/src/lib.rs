//! Judgment of table writes, interests and change feeds at the storage boundary.
//!
//! A store gives it sections, rows and predecessors through its ports.
//! It plans index seeks and maintains answers on the caller’s task.
//!
//! The proof harnesses that mount the modules listed under `areas_only` set `typed_area`.
//! Their contracts use the harness types. Cargo Verus checks the rest of the crate with the full types.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

pub mod bound;
pub mod client_write;
use rtdb_domain::liveness;
pub mod storage;
pub mod erase;
pub mod judge;
pub mod submit;
pub mod suspension;
pub mod witness_expiry;
pub mod interest;

pub mod changes;
pub mod view;
