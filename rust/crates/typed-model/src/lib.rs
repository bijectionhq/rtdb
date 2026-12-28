//! The typed tables, queries, submissions, change pages and erasures of RTDB as data.
//!
//! A client, a catalog and an index fold name these values and the pure decisions over them.
//! The planner and shared folds work on disclosed inputs.
//! `rtdb-query` judges writes and evaluates sections.
//!
//! The proof harnesses that mount the modules listed under `areas_only` set `typed_area`.
//! Their contracts use the harness types. Cargo Verus checks the rest of the crate with the full types.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

mod expiry;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_domain::liveness;
pub mod filter;
pub mod query;
pub mod read;
pub mod query_witness;
pub mod summary_witness;

pub mod count_contributors;
pub mod view;
