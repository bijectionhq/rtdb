//! Shared cluster, tenancy, authorization, and transaction identities.
#![cfg_attr(not(test), deny(clippy::disallowed_types))]

pub mod admission;
pub mod cell;
pub mod cell_account;
pub mod claim;
pub mod names;
pub mod principal_revocation;
pub mod rendezvous;
pub mod revision;
pub mod tenant;
