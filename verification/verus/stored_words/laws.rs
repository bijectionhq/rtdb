// What a reader of a stored word learns of the word that was written.
//
// Left open: `typed.rs` and `family.rs` refuse a word that is left out or says nothing, and hand the rest to these readers.

use crate::filter::Compare;
use crate::submit::HistoryWindow;
use crate::words::*;
use rtdb_tx_contract::proto::{self, history_window::Between};
use vstd::prelude::*;

verus! {

/// Every comparison is read as it was written.
pub(crate) fn a_comparison_comes_back(op: Compare) -> (out: Option<Compare>)
    ensures out == Some(op),
{
    compare_said(compare(op))
}

/// A window is read as it was written, if the reader of its two sides takes the sides that it was given.
pub(crate) fn a_window_comes_back<F: FnOnce(Between) -> Result<HistoryWindow, ()>>(given: HistoryWindow, between: F)
    -> (out: Option<HistoryWindow>)
    requires
        forall|sides: Between| call_requires(between, (sides,)),
        forall|sides: Between, read: Result<HistoryWindow, ()>| #[trigger] call_ensures(between, (sides,), read)
            && sides.not_before is Some && sides.before is Some ==> read is Ok && window_says(proto::history_window::Kind::Between(sides), read->Ok_0),
    ensures out == Some(given),
{
    let wire = window(given);
    match wire.kind {
        Some(kind) => match window_said(kind, between) {
            Ok(read) => Some(read),
            Err(_) => None,
        },
        None => None,
    }
}

}
