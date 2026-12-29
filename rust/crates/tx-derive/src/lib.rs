#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod claim_step;
pub mod text_erase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_name_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod text_place_step;
pub mod record_codec;
pub mod record_effect;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod derive_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod due_room;
pub mod erased_units;
pub mod errors;
pub mod typed;

pub mod adapter;
pub mod family;
pub mod log_entry;
pub mod model;
pub mod publication;
pub use rtdb_tx_contract::system_time;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod transact_step;
