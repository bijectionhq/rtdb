//! What the control plane and the serving layer agree on about an attached database: whom it admits, which tenure it is
//! of, which head or cut a read of it asks for, and what it owes.
//!
//! These are values. They open no database, and `rtdb-database` serves over them.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod access;
pub mod due;
pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod placement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod read_bound;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod read_selector;
mod tenancy;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod tenant_access;
pub mod timer;
