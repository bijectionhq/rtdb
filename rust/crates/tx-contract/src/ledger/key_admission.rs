//! How far ahead the horizon of a key may lie that no receipt answers: one hour, or the history window of the database if
//! that is shorter. A database can keep a window below the hour from before `HistoryPolicy` refused one.

#![allow(unexpected_cfgs)]

use {rtdb_domain::retry_identity::{RetryIdentity, RetryWindow}, rtdb_value::timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use {rtdb_domain::retry_identity::{deadline, window}, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: key_admission = RTDB.Core.KeyHorizon.admission
pub open spec fn admission(
    horizon: Option<Timestamp>, sample: Timestamp, folded: Option<Timestamp>, longest: u128, history: u128,
) -> RetryWindow {
    window(horizon, sample, folded, if history < longest { history } else { longest })
}

}

/// Judges the horizon of `key` at the stronger of the fresh `sample` and the `folded` bound. Both limits are in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key.valid(),
    ensures out == admission(deadline(key.wire()), sample, folded, longest_micros, history_micros),
))]
pub(super) fn judge_key(
    key: &RetryIdentity, sample: Timestamp, folded: Option<Timestamp>, longest_micros: u128, history_micros: u128,
) -> RetryWindow {
    let cap = if history_micros < longest_micros { history_micros } else { longest_micros };
    key.check_window(sample, folded, cap)
}
