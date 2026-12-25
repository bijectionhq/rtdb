//! What the ledger tells the log about records it may destroy: a cut that the root register selects ([`TrimCut`]), a history
//! that the archive accounts for ([`AccountedHistory`]) and an ending that disposal recorded ([`HistoryGivenUp`]).
//!
//! The log takes these values and cannot check them, since it sees neither the register, the archive nor the disposal
//! records. So what makes one is a free function of this crate and never a method of the type. `rtdb-log` re-exports the
//! types alone, so a crate that does not depend on this one can hold a value and cannot name what makes it. Only `rtdb-log`
//! and `rtdb-reclaim-ledger` may depend on it (`EXCLUSIVE` in `tools/crate-graph/ideal.py`).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod account;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod account_step;
pub mod ending;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod trim_cut;

pub use account::AccountedHistory;
pub use ending::HistoryGivenUp;
pub use trim_cut::TrimCut;
