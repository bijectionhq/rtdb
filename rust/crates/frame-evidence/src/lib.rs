//! What a reader proves from a signed Logkeeper frame.
//!
//! The header that a frame signs, the commit proof over it, and what the two show of a database: its birth, its retained
//! lineage, its writer's fence, a selected historical cut, and the audit chain and the certificates made from them.
//! `rtdb-history` keeps the records themselves and names no Logkeeper type. This crate opens no key and reads no store.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod audit;
pub mod certificate;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod chain_page;
pub mod commit;
pub mod commit_proof;
pub mod ended;
pub mod errors;
pub mod fence_evidence;
pub mod frame_facts;
pub mod frame_header;
pub mod historical_cut;
pub mod retained;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retained_step;
pub mod stored_frame;
pub mod unborn;
pub mod writer_evidence;

/// The limits of one append and the name of a segment, for the crates that reach the log through `rtdb-log`.
pub use logkeeper_contract::{MAX_APPEND_BYTES, MAX_APPEND_RECORDS, SegmentId};
