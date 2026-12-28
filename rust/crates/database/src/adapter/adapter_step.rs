//! Which record answers for an erase.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who can still tell the state of an erase that its ledger did not tell.
#[derive(Clone, Copy)]
pub(super) enum Teller {
    /// The archive holds the receipt of an erase whose entry is gone.
    Archive,
    /// The position may belong to an ancestor of this database.
    Ancestor,
    /// Nobody, so the refusal stands.
    Nobody,
}

/// Whether a record that is there answers what was asked. `named` says whether it holds the ordinal that was asked for, and is
/// `None` where the question named no ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> named == Some(false)))]
pub(super) fn answers_ordinal(named: Option<bool>) -> bool {
    match named {
        Some(held) => held,
        None => true,
    }
}

/// Whether an operation is recorded. `held` says whether the entry holds its ordinal, and is `None` where there is no entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == Some(true)))]
pub(super) fn is_recorded(held: Option<bool>) -> bool {
    match held {
        Some(held) => held,
        None => false,
    }
}

/// Who tells the state after a refusal of the ledger. No database wrote the position zero, so no ancestor erased there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Archive <==> retired,
        out is Ancestor <==> !retired && unknown && position > 0,
        out is Nobody <==> !retired && (unknown ==> position == 0),
))]
pub(super) fn teller(retired: bool, unknown: bool, position: u64) -> Teller {
    if retired {
        Teller::Archive
    } else if unknown && position != 0 {
        Teller::Ancestor
    } else {
        Teller::Nobody
    }
}

/// Only a pending erase with a reporter needs a lookup of the outstanding audit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> pending && dues is Some,
    out matches Some(reporter) ==> dues == Some(reporter),
))]
pub(super) fn audit_reporter<D>(dues: Option<D>, pending: bool) -> Option<D> {
    if pending { dues } else { None }
}

/// Collection belongs to the live issuer only, even when the status came from a published receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if purged && issuer == local { dues } else { None },
))]
pub(super) fn collection_due<D>(dues: Option<D>, purged: bool, issuer: u128, local: u128) -> Option<D> {
    if !purged || issuer != local { None } else { dues }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_audit_lookup_requires_a_pending_erase_and_preserves_its_reporter() {
    assert_eq!(audit_reporter(Some(7), true), Some(7));
    assert_eq!(audit_reporter(Some(7), false), None);
    assert_eq!(audit_reporter(None::<u8>, true), None);
    assert_eq!(audit_reporter(None::<u8>, false), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn collection_requires_a_purged_local_erase_and_a_reporter() {
    assert_eq!(collection_due(Some(7), true, 4, 4), Some(7));
    assert_eq!(collection_due(Some(7), false, 4, 4), None);
    assert_eq!(collection_due(Some(7), true, 3, 4), None);
    assert_eq!(collection_due(None::<u8>, true, 4, 4), None);
}
