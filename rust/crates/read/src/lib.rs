//! The read contract of RTDB: predicates, queries, answers, witnesses and views as data, and the pure decisions over them.
//!
//! A client, a catalog and an index fold name these values. `rtdb-client-api` exports what a caller of a database needs.
//! `rtdb-query` judges writes and evaluates sections.
//!
//! The proof harnesses that mount the modules listed under `areas_only` set `typed_area`.
//! Their contracts use the harness types. Cargo Verus checks the rest of the crate with the full types.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

mod aggregate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod distance;
mod expiry;
mod replay;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod spatial;
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_domain::liveness;
pub mod filter;
pub mod query;
pub mod read;
pub mod query_witness;
pub mod summary_witness;

pub mod count_contributors;
pub mod view;
