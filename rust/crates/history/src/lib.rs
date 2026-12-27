//! Records and passive register contracts for a database's history.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admission;
pub mod archive;
pub mod basis;
pub mod change_positions;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod continuation;
pub mod disposal;
mod entry;
pub mod erasure_time;
pub mod errors;
pub mod feed_coverage;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod fork_filter;
pub mod fork_scope;
pub mod history_pin;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_pin_step;
pub mod lineage;
pub mod merkle;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pin_charge;
mod register;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod restored_claims;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod merkle_bounds;
mod section_family;
pub mod settle;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod succession;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.history.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}

pub use entry::{Entry, Section};
pub use register::{Register, RegisterSet};
pub use section_family::{BoundSection, LogWork, SectionFamily};

pub mod proof;
pub mod attachment;
