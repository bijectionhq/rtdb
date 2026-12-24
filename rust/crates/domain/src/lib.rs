//! Shared cluster, tenancy, authorization, and transaction identities.
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admission;
pub mod audience_step;
pub mod cell;
pub mod cell_account;
pub mod claim;
pub mod key_home;
pub mod names;
pub mod principal_revocation;
pub mod rendezvous;
pub mod revision;
pub mod tenant;
