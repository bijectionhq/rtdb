//! Durable due invitations, shard scheduling and the fired-due index.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod arm_step;
pub mod asked_dues;
pub mod asked_step;
mod attempt_step;
pub mod backoff;
pub mod bucket_bits;
pub mod database_dues;
pub mod due;
pub mod due_kind;
pub mod due_queue;
pub mod due_runner;
pub mod due_store;
pub mod fired_dues;
pub mod listing_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod marker_token;
mod meet_step;
pub mod pacing;
mod page_step;
mod pass_step;
mod route_step;
pub mod scan_step;
pub mod selected_move;
mod stray_keys;
mod wait_step;
