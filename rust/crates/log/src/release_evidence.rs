//! What the ledger tells the log about records it may destroy: a cut that the root register selects ([`TrimCut`]), a history
//! that the archive accounts for ([`AccountedHistory`]) and an ending that disposal recorded ([`HistoryGivenUp`]).
//!
//! The log takes these values and cannot check them, since it sees neither the register, the archive nor the disposal
//! records. So what makes one is a free function of this module and never a method of the type. The crate root re-exports
//! the types alone, and `rtdb-reclaim-ledger` is the one other crate that may name this module, in tests either
//! (`EXCLUSIVE_MODULES` in `tools/crate-graph/ideal.py`). So any other crate holds a value and cannot make one.

pub mod account;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod account_step;
pub mod ending;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod trim_cut;

pub use account::AccountedHistory;
pub use ending::HistoryGivenUp;
pub use trim_cut::TrimCut;
