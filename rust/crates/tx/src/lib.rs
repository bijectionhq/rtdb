#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod floor;
pub mod founder_authority;
pub(crate) mod model;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claim_step;
pub mod decide;
pub mod family;
pub mod ledger;
pub mod scheduled_operation;
pub mod resolution;
pub mod transact;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_label_step;
mod text_erase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_name_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_place_step;
pub mod text_room;
pub mod request;
pub mod log_entry;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod log_entry_step;
pub mod record_effect;
pub mod follower;
pub mod replay;
pub mod restore_proof;
pub mod adapter;
pub mod publication;
pub mod unexplained;

pub mod values;
pub mod system_time;
pub mod time_window;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod valid_time;

pub use values::*;

pub fn overflow() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::from_code(crate::errors::OVERFLOW, "Transaction position or allocation exceeded its range") }

pub(crate) mod index_derive;
pub(crate) mod index_settlement;

pub mod anchors;
pub mod hold_copies;
pub mod erased_units;
pub mod errors;
pub mod typed;


pub mod transaction_api;
pub mod transaction_result;
