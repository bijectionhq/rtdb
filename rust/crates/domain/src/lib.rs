//! Shared cluster, tenancy, authorization, and transaction identities.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod retry_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod stale_work;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod audience_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod birth;
pub mod birth_terms;
pub mod feed_key;
pub mod cell;
pub mod cell_account;
pub mod claim;
pub mod closure_scope;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cut_selection;
pub mod end_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod endpoint_step;
pub mod member_endpoint;
pub mod erase_retirement;
pub mod erasure_assurance;
pub mod erasure_time;
pub mod errors;
pub mod key_home;
pub mod keystore;
pub mod lapse;
pub mod relay;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod liveness;
pub mod lost_erases;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_ends;
pub mod names;
pub mod pause;
pub mod placement;
pub mod plaintext_hold;
pub mod pool;
pub mod principal_revocation;
pub mod publication;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod region_answer;
pub mod rendezvous;
pub mod retry_identity;
pub mod revision;
pub mod scope;
pub mod storage_domain;
pub mod table_versions;
pub mod tenant;
pub mod time;
pub mod write_fence;
pub mod traffic_lane;
pub mod typed_tables;
pub mod witness;
pub mod witness_key;

/// Names used to bootstrap an in-memory database.
pub const MEMORY_CELL: &str = "memory";
pub const MEMORY_DOMAIN: &str = "memory";
pub const MEMORY_POOL: &str = "local";
