//! Durable due invitations, shard scheduling and the fired-due index.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arm_step;
pub mod asked_dues;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod asked_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attempt_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod backoff;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod bucket_bits;
pub mod database_dues;
pub mod due;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod due_kind;
pub mod due_queue;
pub mod due_runner;
pub mod due_store;
pub mod fired_dues;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fired_dues_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod listing_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod marker_token;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod meet_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod pacing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pass_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod route_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scan_step;
pub mod selected_move;
mod stray_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wait_step;
