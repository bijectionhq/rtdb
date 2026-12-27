//! Shared cluster, tenancy, authorization, and transaction identities.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(verus_keep_ghost), forbid(unsafe_code))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod audience_step;
pub mod cell;
pub mod cell_account;
pub mod claim;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod erase_observation;
pub mod erasure_assurance;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod liveness;
pub mod names;
pub mod placement;
pub mod pool;
pub mod principal_revocation;
pub mod publication;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod region_answer;
pub mod rendezvous;
pub mod revision;
pub mod tenant;
pub mod typed_tables;
