//! Pure decisions for the CAS writes of retirement records.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Open only the revision captured by the settlement, preserving its bytes and CAS tag together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match observed {
        Some((same, row)) => out == if same { Some(row) } else { None },
        None => out is None,
    },
))]
pub(super) fn reservation_revision_step<R>(observed: Option<(bool, R)>) -> Option<R> {
    match observed {
        Some((true, row)) => Some(row),
        Some((false, _)) | None => None,
    }
}

/// Only a durable record supplies a count of retired objects.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RecordAttempt {
    Created(usize),
    Unchanged(usize),
    Replaced(usize),
    Vanished,
    LostRace,
    Incompatible,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct RecordConflict;

/// Retry only when the occupied row disappeared or its tag changed.
/// A successful join reports whether the stored record retires anything, even when the proposed record retired nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match attempt {
    RecordAttempt::Created(count) => out == Ok(Some(count > 0)),
    RecordAttempt::Unchanged(count) => out == Ok(Some(count > 0)),
    RecordAttempt::Replaced(count) => out == Ok(Some(count > 0)),
    RecordAttempt::Vanished => out == Ok(None),
    RecordAttempt::LostRace => out == Ok(None),
    RecordAttempt::Incompatible => out == Err(RecordConflict),
}))]
pub(super) fn retirement_cas_step(attempt: RecordAttempt) -> Result<Option<bool>, RecordConflict> {
    match attempt {
        RecordAttempt::Created(count) | RecordAttempt::Unchanged(count) | RecordAttempt::Replaced(count) => Ok(Some(count != 0)),
        RecordAttempt::Vanished | RecordAttempt::LostRace => Ok(None),
        RecordAttempt::Incompatible => Err(RecordConflict),
    }
}

/// A second seal for one name invalidates the settlement even on a retry.
/// Only a consistent extension needs a new revision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(RecordConflict) <==> !unique,
    out == Ok(false) <==> (unique && unchanged),
    out == Ok(true) <==> (unique && !unchanged),
))]
pub(super) fn seal_write_step(unique: bool, unchanged: bool) -> Result<bool, RecordConflict> {
    if !unique { return Err(RecordConflict); }
    Ok(!unchanged)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::reservation_revision_step;

    #[test]
    fn a_reservation_requires_the_captured_revision() {
        let row = (b"record", 7);
        assert_eq!(reservation_revision_step(None::<(bool, u64)>), None);
        assert_eq!(reservation_revision_step(Some((false, row))), None);
        assert_eq!(reservation_revision_step(Some((true, row))), Some(row));
    }
}
