//! Passive names, layouts, evidence and refusal decisions shared by storage providers and unit readers.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod collection_kind;
pub mod error;
pub mod errors;
pub mod key;
pub mod layout;
pub mod page_view;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod permanent;
pub mod recovery_point;
pub mod scoped_path;
pub mod unit_name;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod writer_kind;

pub use error::{Error, LeaseCutoff, Result, SUCCESSOR_MOVED};
pub use key::{FamilySpace, ObjectKey, StorageRoot};
