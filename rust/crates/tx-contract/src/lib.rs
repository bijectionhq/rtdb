//! What a caller states of a transaction and what it is told: requests, options, receipts, outcomes and refusals.
//!
//! These are values. They read no stored row, seal no byte and decide nothing, so a session or a protocol server takes
//! them without the write path. `rtdb-tx` decides over them.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod diagnostic;
pub mod ledger;
pub mod adapter;
pub mod errors;
pub mod system_time;
pub mod premises;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod identity;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod receipt;
pub mod receipt_status;
pub mod reservation;
pub mod returned_rows;
pub mod scheduled_operation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_order;
pub mod transaction_api;
pub mod transaction_result;
pub mod unexplained;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod valid_time;
pub mod values;
pub mod write_intent;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod write_intent_step;
pub mod writer_admission;
pub mod writer_ports;

/// Transaction outcomes, canonical requests and retry receipts.
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.tx.rs"));
}

/// Record fields shared with the persisted sections that fold them.
pub mod fold {
    include!(concat!(env!("OUT_DIR"), "/rtdb.fold.rs"));
}
