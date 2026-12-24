// What `HistoryPolicy` gives `admit_key` (Lean `RTDB.Core.KeyHorizon`).
use crate::history_window::{bounds_admitted, window_admitted};
use vstd::prelude::*;

verus! {

/// Under a policy that a pool may have, both the default window and every window that is asked for leave a retry key its whole
/// hour, and storage keeps them.
pub fn a_window_that_was_set_cuts_no_horizon(hour: u128, most: u128, default: u128, longest: u128, asked: Option<u128>) {
    if !bounds_admitted(hour, most, default, longest) { return; }
    let window = match asked {
        Some(window) => {
            if !window_admitted(hour, longest, window) { return; }
            window
        }
        None => default,
    };
    let cap = if window < hour { window } else { hour };
    assert(cap == hour);
    assert(window <= most);
}

}
