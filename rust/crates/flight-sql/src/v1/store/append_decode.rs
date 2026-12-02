//! Pure Verus-checked `rtdb.store.v1.Append` Flight transport decoding,
//! scope/retained-basis/writer-fence guard construction, and reply mapping
//! for `Service::store_append`, `StoreAppendInput::{parse, transaction}`, and
//! `append_reply`.
//!
//! EVERY VERUS ANNOTATION IS `cfg`-GATED ON `verus_keep_ghost`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a decoded `proto::AppendRequest` passes pre-ordering structural
/// checks (`StoreAppendInput::parse`):
/// - idempotency key length valid (`16..=64`),
/// - stated incarnation non-empty,
/// - half-open clock window `[not_before, before)` non-empty (`not_before < before`),
/// - optional `ClaimAlternative` names EITHER a bound with empty claims OR
///   non-empty claims with no bound.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted => ensures
    admitted <==> (
        key_valid
        && incarnation_nonempty
        && match (not_before, before) {
            (Some(start), Some(end)) => start < end,
            _ => true,
        }
        && (!has_alternative || (alt_has_bound == alt_claims_empty))
    ),
))]
pub fn admits_append_parse(
    key_valid: bool,
    incarnation_nonempty: bool,
    not_before: Option<i64>,
    before: Option<i64>,
    has_alternative: bool,
    alt_has_bound: bool,
    alt_claims_empty: bool,
) -> bool {
    if !key_valid || !incarnation_nonempty {
        return false;
    }
    if match (not_before, before) {
        (Some(start), Some(end)) => start >= end,
        _ => false,
    } {
        return false;
    }
    if has_alternative && (alt_has_bound != alt_claims_empty) {
        return false;
    }
    true
}

/// Whether an append carries zero writes, zero bounds, and zero derives
/// (write-free validation append).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (writes_empty && bounds_empty && derives_empty),
))]
pub fn is_validation_append(
    writes_empty: bool,
    bounds_empty: bool,
    derives_empty: bool,
) -> bool {
    writes_empty && bounds_empty && derives_empty
}

/// Whether `StoreAppendInput::transaction` admits the decoded request's
/// scope confinement, retained-basis bound, and writer-fence guard shape:
/// - if `is_scoped`: all reads in scope, all writes/bounds in scope, zero
///   derives, and no claim alternative;
/// - if `required_basis == Some(req)`: `admits_retained_basis` (unscoped
///   verified writer) and `req <= since`;
/// - if `has_writer_fence` and `writer_generation == 0`: `writer_claim_empty`.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted => ensures
    admitted <==> (
        (!is_scoped || (reads_in_scope && writes_in_scope && derives_empty && !has_alternative))
        && match required_basis {
            Some(req) => admits_retained_basis && req <= since,
            None => true,
        }
        && (!has_writer_fence || writer_generation > 0 || writer_claim_empty)
    ),
))]
pub fn admits_append_guards(
    is_scoped: bool,
    reads_in_scope: bool,
    writes_in_scope: bool,
    has_alternative: bool,
    derives_empty: bool,
    required_basis: Option<u64>,
    since: u64,
    admits_retained_basis: bool,
    has_writer_fence: bool,
    writer_generation: u64,
    writer_claim_empty: bool,
) -> bool {
    if is_scoped && (!reads_in_scope || !writes_in_scope || !derives_empty || has_alternative) {
        return false;
    }
    if match required_basis {
        Some(req) => !admits_retained_basis || req > since,
        None => false,
    } {
        return false;
    }
    if has_writer_fence && writer_generation == 0 && !writer_claim_empty {
        return false;
    }
    true
}

/// Abstract transaction outcome tag entering `append_reply`.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum TransactOutcomeTag {
    Then,
    Otherwise,
    StoreWriterClosed,
    StoreDenied,
    RefusedOwnErasure,
    RefusedBound,
    RefusedClaim,
    RefusedOther,
    ErrOutsideEarly,
    ErrOutsideLate,
    ErrOther,
}

/// Exhaustive wire `proto::AppendReply` classification emitted by `append_reply`.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum WireReplyClass {
    Committed,
    Validated,
    Conflict,
    ClaimDenied,
    ClosedByOwnErasure,
    Bound,
    Claimed,
    OutsideEarly,
    OutsideLate,
    InternalError,
    AnomalyError,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn classify_append_reply_spec(
    validation: bool,
    outcome: TransactOutcomeTag,
    has_store_reading: bool,
    has_failed_read: bool,
) -> WireReplyClass {
    match outcome {
        TransactOutcomeTag::Then => {
            if validation {
                WireReplyClass::Validated
            } else if has_store_reading {
                WireReplyClass::Committed
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::Otherwise => {
            if has_failed_read {
                WireReplyClass::Conflict
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::StoreWriterClosed => WireReplyClass::InternalError,
        TransactOutcomeTag::StoreDenied => {
            if has_store_reading {
                WireReplyClass::ClaimDenied
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::RefusedOwnErasure => {
            if has_store_reading && !validation {
                WireReplyClass::ClosedByOwnErasure
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::RefusedBound => WireReplyClass::Bound,
        TransactOutcomeTag::RefusedClaim => WireReplyClass::Claimed,
        TransactOutcomeTag::RefusedOther => WireReplyClass::AnomalyError,
        TransactOutcomeTag::ErrOutsideEarly => WireReplyClass::OutsideEarly,
        TransactOutcomeTag::ErrOutsideLate => WireReplyClass::OutsideLate,
        TransactOutcomeTag::ErrOther => WireReplyClass::AnomalyError,
    }
}

} // verus!

/// Map a settled `Transact` result onto its exact `proto::AppendReply` outcome
/// class in `append_reply`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == classify_append_reply_spec(validation, outcome, has_store_reading, has_failed_read),
))]
pub fn classify_append_reply(
    validation: bool,
    outcome: TransactOutcomeTag,
    has_store_reading: bool,
    has_failed_read: bool,
) -> WireReplyClass {
    match outcome {
        TransactOutcomeTag::Then => {
            if validation {
                WireReplyClass::Validated
            } else if has_store_reading {
                WireReplyClass::Committed
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::Otherwise => {
            if has_failed_read {
                WireReplyClass::Conflict
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::StoreWriterClosed => WireReplyClass::InternalError,
        TransactOutcomeTag::StoreDenied => {
            if has_store_reading {
                WireReplyClass::ClaimDenied
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::RefusedOwnErasure => {
            if has_store_reading && !validation {
                WireReplyClass::ClosedByOwnErasure
            } else {
                WireReplyClass::InternalError
            }
        },
        TransactOutcomeTag::RefusedBound => WireReplyClass::Bound,
        TransactOutcomeTag::RefusedClaim => WireReplyClass::Claimed,
        TransactOutcomeTag::RefusedOther => WireReplyClass::AnomalyError,
        TransactOutcomeTag::ErrOutsideEarly => WireReplyClass::OutsideEarly,
        TransactOutcomeTag::ErrOutsideLate => WireReplyClass::OutsideLate,
        TransactOutcomeTag::ErrOther => WireReplyClass::AnomalyError,
    }
}
