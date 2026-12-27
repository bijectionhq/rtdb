//! Records and passive register contracts for a database's history.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(verus_keep_ghost), forbid(unsafe_code))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod admission;
pub mod archive;
pub mod audit;
pub mod basis;
pub mod certificate;
pub mod change_positions;
pub mod commit_proof;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod continuation;
pub mod decision_log;
pub mod disposal;
mod entry;
pub mod erasure_time;
pub mod errors;
pub mod feed_coverage;
pub mod fence_evidence;
pub mod historical_cut;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod fork_filter;
pub mod fork_scope;
pub mod frame_facts;
pub mod frame_header;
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
pub mod row_deadline;
mod section_family;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod succession;
pub mod unborn;
pub mod writer_evidence;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.history.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}

pub use entry::{Entry, Section};
pub use register::{Register, RegisterSet};
pub use section_family::{BoundSection, LogWork, SectionFamily};
