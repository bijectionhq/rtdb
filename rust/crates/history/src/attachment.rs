//! What the control plane and the serving layer agree on about an attached database: whom it admits, which tenure it is
//! of, which head or cut a read of it asks for, and what it owes.
//!
//! These are values. They open no database, and `rtdb-database` serves over them.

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
