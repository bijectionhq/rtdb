//! What a caller must hold before a call opens the writer of a database.
//!
//! The Verus area `writer_access` proves over the verb table that every call that changes state asks for a grant that lets
//! it, and that nothing passes the first check without its grant.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::protocol::Verb;

/// A call that opens the writer of its database.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriterVerb {
    /// `at_epoch` says that the request names a writer epoch.
    EraseStatus { at_epoch: bool },
    AdvanceRetentionFloor,
    /// `writes` says that the first submit of the session does more than erase.
    Submit { writes: bool },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Grant {
    Read,
    Write,
    Erase,
}

/// What a writer is asked for. The node that holds the database decides what that wakes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterPurpose {
    Serving,
    /// Wakes a suspended database, for its erasure alone.
    Erasure,
    /// Asks the seated writer for what it has not yet made durable, and wakes nothing.
    Speculative,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Needs {
    pub(super) grant: Grant,
    /// The call tells or changes what every reader holds, so it needs a caller that sees every row.
    pub(super) whole: bool,
    pub(super) opens: WriterPurpose,
}

/// What the first check of a data call answers. It knows only the request and the caller.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Entry {
    Admitted,
    LacksRight,
    NeedsName,
    AnotherPool,
    /// The grant is there, and hides some rows of a database that the call needs whole.
    HidesRows,
}

/// The verb whose policy gives the effect of a refusal of `call`.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns verb_of(call)))]
pub(super) fn verb_of(call: WriterVerb) -> Verb {
    match call {
        WriterVerb::EraseStatus { .. } => Verb::Query,
        WriterVerb::AdvanceRetentionFloor => Verb::AdvanceRetentionFloor,
        WriterVerb::Submit { .. } => Verb::Transact,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns needs(call)))]
pub(super) fn needs(call: WriterVerb) -> Needs {
    match call {
        WriterVerb::AdvanceRetentionFloor =>
            Needs { grant: Grant::Write, whole: false, opens: WriterPurpose::Serving },
        // Under the authority of the database, the status wakes a suspended one for its erasure. A writer epoch asks the
        // writer that serves.
        WriterVerb::EraseStatus { at_epoch } => Needs { grant: Grant::Erase, whole: false, opens: if at_epoch { WriterPurpose::Serving } else { WriterPurpose::Erasure } },
        // A session opens under one right. Each submit is then checked for all the rights that it asks.
        WriterVerb::Submit { writes } =>
            Needs { grant: if writes { Grant::Write } else { Grant::Erase }, whole: false, opens: WriterPurpose::Serving },
    }
}

/// What a read asks for when only the writer of its database can answer it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.grant is Read,
        !out.whole,
        out.opens is Speculative == speculative,
        !(out.opens is Erasure),
))]
pub(super) fn read_needs(speculative: bool) -> Needs {
    Needs { grant: Grant::Read, whole: false, opens: if speculative { WriterPurpose::Speculative } else { WriterPurpose::Serving } }
}

/// What a call asks for again after its writer refused it. `suspended` says that the refusal is a suspension.
///
/// A suspension never blocks the right to erasure. A submit session whose first submit only erases therefore wakes the
/// database for erasure. Its writer admits each later submit by its own kind, so a later write is still refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (suspended && !at_epoch && needs.grant is Erase && needs.opens is Serving),
        out matches Some(purpose) ==> purpose is Erasure,
))]
pub(super) fn reopens(needs: Needs, suspended: bool, at_epoch: bool) -> Option<WriterPurpose> {
    match (needs.grant, needs.opens) {
        (Grant::Erase, WriterPurpose::Serving) if suspended && !at_epoch => Some(WriterPurpose::Erasure),
        _ => None,
    }
}

/// `named` is `None` outside pool ingress. There, it says whether the request names its database. `of_pool` says that no
/// capability of another pool came with the call. `whole` says that the call needs the whole database, and `every_row` that
/// the caller sees all of it, whether a capability or a configured grant says so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted == (holds && (named matches Some(n) ==> n && of_pool) && (whole ==> every_row)),
        out is LacksRight == !holds,
        out is NeedsName == (holds && named == Some(false)),
        out is HidesRows == (holds && (named matches Some(n) ==> n && of_pool) && whole && !every_row),
))]
pub(super) fn enter(holds: bool, whole: bool, every_row: bool, named: Option<bool>, of_pool: bool) -> Entry {
    if !holds {
        return Entry::LacksRight;
    }
    let granted = if whole && !every_row { Entry::HidesRows } else { Entry::Admitted };
    match named {
        Some(false) => Entry::NeedsName,
        Some(true) => if of_pool { granted } else { Entry::AnotherPool },
        None => granted,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_grant_that_hides_rows_opens_only_what_needs_no_whole_database() {
        for named in [None, Some(true)] {
            assert_eq!(enter(true, true, false, named, true), Entry::HidesRows);
            assert_eq!(enter(true, true, true, named, true), Entry::Admitted);
            assert_eq!(enter(true, false, false, named, true), Entry::Admitted);
            assert_eq!(enter(false, true, true, named, true), Entry::LacksRight);
        }
        assert_eq!(enter(true, true, false, Some(true), false), Entry::AnotherPool);
        assert_eq!(enter(true, true, false, Some(false), true), Entry::NeedsName);
    }

    #[test]
    fn submit_retries_require_suspension_erasure_and_no_epoch() {
        let erase = needs(WriterVerb::Submit { writes: false });
        let write = needs(WriterVerb::Submit { writes: true });
        assert_eq!(erase, Needs { grant: Grant::Erase, whole: false, opens: WriterPurpose::Serving });
        assert_eq!(write, Needs { grant: Grant::Write, whole: false, opens: WriterPurpose::Serving });
        assert_eq!(reopens(erase, true, false), Some(WriterPurpose::Erasure));
        assert_eq!(reopens(erase, true, true), None);
        assert_eq!(reopens(erase, false, false), None);
        assert_eq!(reopens(write, true, false), None);
    }

    #[test]
    fn writer_calls_use_the_transport_refusal_policy() {
        assert_eq!(verb_of(WriterVerb::EraseStatus { at_epoch: true }), Verb::Query);
        for call in [
            WriterVerb::AdvanceRetentionFloor,
            WriterVerb::Submit { writes: true },
        ] {
            let name = format!("{call:?}");
            assert_eq!(name.split(' ').next(), Some(format!("{:?}", verb_of(call)).as_str()));
        }
    }
}
