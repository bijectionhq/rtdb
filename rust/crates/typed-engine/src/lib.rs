//! The execution of typed queries and the judgment of typed writes, over the values of `rtdb-typed-model`.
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
pub mod filter;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod key_walk;
pub mod operators;
pub mod ordered_merge;
mod page_note;
pub mod query;
pub mod seek;
pub mod storage;
pub mod text;
pub mod temporal_join;
pub mod total_basis;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod total_rule;
pub mod read;
pub mod query_witness;
pub mod erase;
pub mod judge;
pub mod submit;
pub mod suspension;
pub mod witness_expiry;
pub mod interest;

pub mod changes;
pub mod count_contributors;
pub mod view;
