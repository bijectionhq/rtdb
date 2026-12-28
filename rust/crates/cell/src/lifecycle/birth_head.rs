//! What a birth finds where an earlier attempt of the same birth may have been.

use rtdb_cell_registers::{records::StandingRecord, standing::Standing};
use rtdb_log::State;
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_head_step;

/// Whether `head` is the parked one that a birth on the root `digest` leaves.
pub(super) fn is_newborn(head: &State, digest: &[u8; 32]) -> bool {
    let parked = match head {
        State::Parked { through, digest: installed } => Some((through.0, installed == digest)),
        State::Writing(_) | State::Closed { .. } | State::Lost { .. } => None,
    };
    birth_head_step::stands_at_birth(parked)
}

/// Whether `row` is the standing that a birth writes, and nothing was decided over it since.
pub(super) fn is_untouched(row: &StandingRecord) -> Result<bool> {
    Ok(birth_head_step::is_unspent(row.standing()? == Standing::at_birth(), row.loss().is_some()))
}
