//! Pure decisions for the CAS writes of retirement records.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A retirement cannot add a name reserved for erasure or carry a seal for a plaintext key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (!additions_clear || !unit_seals),
    out is Some ==> out == Some(record),
))]
pub(super) fn admit_retirement_step<R>(additions_clear: bool, unit_seals: bool, record: R) -> Option<R> {
    if additions_clear && unit_seals { Some(record) } else { None }
}

/// Open only the captured revision, keeping its record or bytes with the CAS tag from the same read.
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ReservationWrite<R, T> {
    Complete(bool),
    Replace(R, T),
}

/// A refused batch fails and an already reserved batch succeeds without a write.
/// Only a new reservation releases the edited record with the tag that supplied it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match changed {
    None => out == ReservationWrite::<R, T>::Complete(false),
    Some(false) => out == ReservationWrite::<R, T>::Complete(true),
    Some(true) => out == ReservationWrite::Replace(record, tag),
}))]
pub(super) fn reservation_write_step<R, T>(changed: Option<bool>, record: R, tag: T) -> ReservationWrite<R, T> {
    match changed {
        None => ReservationWrite::Complete(false),
        Some(false) => ReservationWrite::Complete(true),
        Some(true) => ReservationWrite::Replace(record, tag),
    }
}

/// Only a durable record supplies a count of retired objects.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RecordAttempt {
    Created(usize),
    Unchanged(usize),
    Replaced(usize),
    Vanished,
    LostRace,
    Incompatible,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    use super::{ReservationWrite, reservation_revision_step, reservation_write_step};

    #[test]
    fn only_a_new_reservation_needs_the_tagged_edit() {
        assert_eq!(reservation_write_step(None, 4, 9), ReservationWrite::Complete(false));
        assert_eq!(reservation_write_step(Some(false), 4, 9), ReservationWrite::Complete(true));
        assert_eq!(reservation_write_step(Some(true), 4, 9), ReservationWrite::Replace(4, 9));
    }

    #[test]
    fn a_reservation_requires_the_captured_revision() {
        let row = (b"record", 7);
        assert_eq!(reservation_revision_step(None::<(bool, u64)>), None);
        assert_eq!(reservation_revision_step(Some((false, row))), None);
        assert_eq!(reservation_revision_step(Some((true, row))), Some(row));
    }
}
