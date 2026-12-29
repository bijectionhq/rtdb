#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod floor;
pub(crate) mod model;
pub mod decide;
pub use rtdb_tx_contract::ledger;
pub use rtdb_tx_derive::{family, publication};
pub mod transact;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ended_label_step;
pub mod text_room;
pub mod request;
pub mod log_entry;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod log_entry_step;
pub mod follower;
pub mod replay;
pub mod reservation;
pub mod resolution;
pub mod restore_proof;
pub mod adapter;

pub use rtdb_tx_contract::{system_time, unexplained};
pub use rtdb_tx_derive::{erased_units, record_codec, record_effect};
pub(crate) use rtdb_tx_derive::{claim_step, derive_step, text_erase, text_place_step};
pub mod time_window;

pub(crate) mod index_derive;
pub(crate) mod index_settlement;

pub mod anchors;
pub mod errors;
pub mod typed;

