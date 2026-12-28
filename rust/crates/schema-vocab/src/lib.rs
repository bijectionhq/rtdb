//! The words that a schema is written in: the system columns and the periods, the backfill of a later column, and the
//! declaration of a side index.
//!
//! The planner and the binder of SQL read them, and the storage formats write them. This crate knows no layout and no file.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod control_modes;
pub mod copy_format;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod built_in_schema;
pub mod errors;
pub mod index_declaration;
pub mod relation_types;
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the column index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod primary_key;
pub mod system_column;

pub use system_column::{Addressability, Bound, DmlAdmissibility, EventKind, IdentityKind, Period, ProtectedKind, SystemColumn, SystemColumnClass};
