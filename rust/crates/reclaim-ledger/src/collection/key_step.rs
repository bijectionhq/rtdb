//! Pure validation and classification steps for collection ledger keys, formats, claims, and roots.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The outcome of sending a scheduled root-register CAS write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RootSendReply {
    Applied,
    Refused,
    Unknown,
    Fatal,
}

/// The answer of one send of a scheduled root write.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RootSend {
    /// The provider installed the scheduled bytes.
    Applied,
    /// The provider refused the precondition: the scheduled bytes did not land and, sent once, never will.
    Refused,
    /// The reply was lost: the scheduled bytes may be persisted now or later, until read-back settles them.
    Unknown,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RootOutcome<W, A, E> {
    Applied(A),
    Retry(Option<(W, A)>),
    Uncertain(E),
    Failed(E),
}

/// Save the exact write and its answer only when a read may still confirm this send.
/// A definite error cannot settle an earlier unanswered create.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match reply {
    Ok(RootSend::Applied) => out == RootOutcome::<W, A, E>::Applied(answer),
    Ok(RootSend::Refused) => out == RootOutcome::<W, A, E>::Retry(None),
    Ok(RootSend::Unknown) => out == RootOutcome::<W, A, E>::Retry(Some((write, answer))),
    Err(error) => out == if open { RootOutcome::<W, A, E>::Uncertain(error) } else { RootOutcome::<W, A, E>::Failed(error) },
}))]
pub(super) fn root_reply_step<W, A, E>(reply: Result<RootSend, E>, write: W, answer: A, open: bool) -> RootOutcome<W, A, E> {
    match reply {
        Ok(RootSend::Applied) => RootOutcome::Applied(answer),
        Ok(RootSend::Refused) => RootOutcome::Retry(None),
        Ok(RootSend::Unknown) => RootOutcome::Retry(Some((write, answer))),
        Err(error) if open => RootOutcome::Uncertain(error),
        Err(error) => RootOutcome::Failed(error),
    }
}

/// Encoding and decoding use the same choice among the three families without a record name.
/// Only a key outside all three needs a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (register is None && cursor is None && disposal is None),
    register is Some ==> out == register,
    register is None && cursor is Some ==> out == cursor,
    register is None && cursor is None ==> out == disposal,
))]
pub(crate) fn unit_key_step<T>(register: Option<T>, cursor: Option<T>, disposal: Option<T>) -> Option<T> {
    if register.is_some() { return register; }
    if cursor.is_some() { return cursor; }
    disposal
}

/// Whether an observed wire format byte matches the expected collection format version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (found == expected),
))]
pub(crate) fn format_matches(found: u8, expected: u8) -> bool {
    found == expected
}

/// Whether a retirement record carries neither retired nor added objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (retired_empty && added_empty),
))]
pub(crate) fn is_record_empty(retired_empty: bool, added_empty: bool) -> bool {
    retired_empty && added_empty
}

/// Whether a `(key, seal)` pair belongs in a retirement record's recorded seals: the key must be retired by the record
/// and belong to a sealed unit family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (in_retired && is_unit),
))]
pub(crate) fn keep_recorded_seal(in_retired: bool, is_unit: bool) -> bool {
    in_retired && is_unit
}

/// Whether a decoded `LeaseRow::Open` pending-segment list respects both the page bound and uniqueness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (len <= max_page && unique_len == len),
))]
pub(crate) fn lease_pending_well_formed(len: usize, unique_len: usize, max_page: usize) -> bool {
    len <= max_page && unique_len == len
}

/// Whether a committed log-tail projection version replaces the version-0 provisional claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (projected != 0u64),
))]
pub(crate) fn should_commit_log_tail(projected: u64) -> bool {
    projected != 0
}

/// Whether deleting a database's root register must also retire its staged payloads immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (is_disposed && !awaits_cut),
))]
pub(crate) fn should_retire_disposed_payloads(is_disposed: bool, awaits_cut: bool) -> bool {
    is_disposed && !awaits_cut
}

/// Whether an already-present `LogKeysRetired` record agrees with the end position being recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (held_end == Some(record_end)),
))]
pub(crate) fn log_keys_conflict_ok(held_end: Option<u64>, record_end: u64) -> bool {
    match held_end {
        Some(end) => end == record_end,
        None => false,
    }
}

/// Whether installing a test root register must first remove an existing register whose newest cut is higher.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (permits_epoch && !keeps_newest),
))]
pub(crate) fn should_delete_before_install(permits_epoch: bool, keeps_newest: bool) -> bool {
    permits_epoch && !keeps_newest
}

/// Whether a writer-epoch claim predates `epoch`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (claimed_epoch < epoch),
))]
pub(crate) fn writer_claim_older(claimed_epoch: u64, epoch: u64) -> bool {
    claimed_epoch < epoch
}

/// Whether a batch of retired key leases requires a CAS update to the lease row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !leases_empty,
))]
pub(crate) fn has_retired_leases_to_write(leases_empty: bool) -> bool {
    !leases_empty
}

/// Whether a freshly drawn write identity collides with the currently observed root write identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_as_observed,
))]
pub(crate) fn write_id_collides(same_as_observed: bool) -> bool {
    same_as_observed
}

/// Classifies the provider reply to a single scheduled root-register create or replace.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    RootSendReply::Applied => ok_applied == Some(true),
    RootSendReply::Refused => ok_applied == Some(false),
    RootSendReply::Unknown => ok_applied is None && is_unknown_write,
    RootSendReply::Fatal => ok_applied is None && !is_unknown_write,
}))]
pub(crate) fn classify_root_send(ok_applied: Option<bool>, is_unknown_write: bool) -> RootSendReply {
    match ok_applied {
        Some(true) => RootSendReply::Applied,
        Some(false) => RootSendReply::Refused,
        None => {
            if is_unknown_write {
                RootSendReply::Unknown
            } else {
                RootSendReply::Fatal
            }
        }
    }
}

/// Only an unsettled name consumes a first poll.
/// Rotate a proper prefix exactly when this poll exhausts the pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some((count, rotate)) => unsettled && count == used + 1 && count <= limit
            && (rotate <==> (count == limit && cursor < len)),
        None => !unsettled || used >= limit,
    },
))]
pub(crate) fn follow_step(unsettled: bool, used: usize, limit: usize, cursor: usize, len: usize) -> Option<(usize, bool)> {
    if !unsettled || used >= limit { return None; }
    let count = used + 1;
    Some((count, count == limit && cursor < len))
}

/// A cursor carries its exclusive position and the dirty prefix together.
/// A different log ending starts a clean scan from the beginning.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match saved {
        Some((true, after, dirty)) => (after, dirty),
        Some((false, _, _)) | None => (None, false),
    },
))]
pub(crate) fn terminal_cursor_step<T>(saved: Option<(bool, Option<T>, bool)>) -> (Option<T>, bool) {
    if let Some((same_end, after, dirty)) = saved {
        if same_end { return (after, dirty); }
    }
    (None, false)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{RootOutcome, RootSend, follow_step, root_reply_step, terminal_cursor_step};

    #[test]
    fn readback_keeps_only_the_uncertain_write_and_an_open_create_masks_a_later_failure() {
        let step = |reply, open| root_reply_step(reply, 3, 5, open);
        assert_eq!(step(Ok(RootSend::Applied), false), RootOutcome::Applied(5));
        assert_eq!(step(Ok(RootSend::Refused), true), RootOutcome::Retry(None));
        assert_eq!(step(Ok(RootSend::Unknown), false), RootOutcome::Retry(Some((3, 5))));
        assert_eq!(step(Err(7), true), RootOutcome::Uncertain(7));
        assert_eq!(step(Err(7), false), RootOutcome::Failed(7));
    }

    #[test]
    fn only_a_matching_end_resumes_the_position_and_dirty_prefix() {
        assert_eq!(terminal_cursor_step::<u64>(None), (None, false));
        assert_eq!(terminal_cursor_step(Some((false, Some(7), true))), (None, false));
        assert_eq!(terminal_cursor_step(Some((true, Some(7), true))), (Some(7), true));
        assert_eq!(terminal_cursor_step::<u64>(Some((true, None, true))), (None, true));
    }

    #[test]
    fn only_the_last_available_follow_rotates_a_proper_prefix() {
        assert_eq!(follow_step(false, 0, 2, 1, 4), None);
        assert_eq!(follow_step(true, 0, 2, 2, 4), Some((1, false)));
        assert_eq!(follow_step(true, 1, 2, 3, 4), Some((2, true)));
        assert_eq!(follow_step(true, 1, 2, 4, 4), Some((2, false)));
        assert_eq!(follow_step(true, 2, 2, 4, 4), None);
        assert_eq!(follow_step(true, usize::MAX, usize::MAX, 1, 2), None);
    }
}
