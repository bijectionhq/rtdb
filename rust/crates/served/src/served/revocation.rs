//! The typed refusal for a position above the surviving frontier.

use rtdb_value::error::Anomaly;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.raised_by(rtdb_log::errors::HISTORY_LOST), out.message is Some,
))]
pub(super) fn revoked() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HISTORY_LOST, "A declared loss revoked this position")
}
