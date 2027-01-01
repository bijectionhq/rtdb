//! Pure validation and classification steps for collection ledger keys, formats, claims, and roots.
//!
//! Verus area `collection_steps`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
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

/// Encoding and decoding use the same choice between the two families without a record name.
/// Only a key outside both needs a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (register is None && disposal is None),
    register is Some ==> out == register,
    register is None ==> out == disposal,
))]
pub(crate) fn unit_key_step<T>(register: Option<T>, disposal: Option<T>) -> Option<T> {
    if register.is_some() { return register; }
    disposal
}

/// A collection key and a final retirement each name the database that may use them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (recorded == expected)))]
pub(super) fn belongs_to_database(recorded: u128, expected: u128) -> bool {
    recorded == expected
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

/// Only custody sealed for the founder named by the birth record may proceed to puncture.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (sealed == founder),
    out is Some ==> out == Some(payload),
))]
pub(super) fn staged_payload_step<T>(sealed: [u8; 16], founder: [u8; 16], payload: T) -> Option<T> {
    if sealed == founder {
        #[cfg(verus_keep_ghost)]
        proof! { assert(sealed =~= founder); }
        Some(payload)
    } else {
        None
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

/// Keep the provider error with its uncertainty bit until the send is classified.
/// A definite failure returns the same error to the edit that issued the write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match reply {
    Ok(true) => out == Ok(RootSend::Applied),
    Ok(false) => out == Ok(RootSend::Refused),
    Err((true, _)) => out == Ok(RootSend::Unknown),
    Err((false, error)) => out == Err(error),
}))]
pub(super) fn root_send_step<E>(reply: Result<bool, (bool, E)>) -> Result<RootSend, E> {
    match reply {
        Ok(true) => Ok(RootSend::Applied),
        Ok(false) => Ok(RootSend::Refused),
        Err((true, _)) => Ok(RootSend::Unknown),
        Err((false, error)) => Err(error),
    }
}

/// An unchanged register needs no new identity or conditional send.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same { None } else { Some(proposal) },
))]
pub(super) fn changed_row<R>(same: bool, proposal: R) -> Option<R> {
    if same { None } else { Some(proposal) }
}

/// A family must have exactly one interpretation before it selects a constructor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> ((left is Some) != (right is Some)),
    right is None ==> out == left,
    left is None ==> out == right,
))]
pub(super) fn unique_family<T>(left: Option<T>, right: Option<T>) -> Option<T> {
    match (left, right) {
        (Some(value), None) | (None, Some(value)) => Some(value),
        (Some(_), Some(_)) | (None, None) => None,
    }
}

/// One paged walk sees a whole directory only when a single provider space holds its children.
/// An archive directory also owns a manifest register outside that space, which the walk would miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (one_space && !archive),
))]
pub(super) fn walks_whole_directory(one_space: bool, archive: bool) -> bool {
    one_space && !archive
}

/// A walk that broke off says nothing of the names, so its failure wins over a malformed name.
/// The value is released only when the walk is whole and every name parsed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (whole, parsed) {
    (Err(broken), _) => out == Err::<T, E>(broken),
    (Ok(_), Err(malformed)) => out == Err::<T, E>(malformed),
    (Ok(value), Ok(_)) => out == Ok::<T, E>(value),
}))]
pub(super) fn whole_walk_step<T, E>(whole: Result<T, E>, parsed: Result<(), E>) -> Result<T, E> {
    match (whole, parsed) {
        (Err(broken), _) => Err(broken),
        (Ok(_), Err(malformed)) => Err(malformed),
        (Ok(value), Ok(())) => Ok(value),
    }
}
