//! Pure Verus-verified owner-feed routing, interest-authority, and certification state machine
//! for `adapter-services/src/cell/heads/route/owner_feed.rs`.
//!
//! `verification/verus/w10_admr_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Authentication dispatch for an interest's authority on an owner feed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OwnerInterestAuthAction {
    RejectWriterEpoch,
    RejectCapabilityWithoutChain,
    ReuseOpener,
    VerifyChain,
}

/// Outcome of certifying an owner feed page at a target version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CertifyStep {
    Certified,
    Waiting,
    Refused,
}

/// Step after capturing a live owner snapshot for an open feed port.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OwnerCaptureStep {
    Moved,
    VerifyPin,
    Ready,
}

/// Whether an `Unauthorized` refusal without a grant-root id is masked as `Forbidden` (unknown database).
#[cfg_attr(verus_keep_ghost, verus_spec(mask =>
    ensures
        mask == (is_unauthorized && !has_root_id),
))]
pub fn unauthorized_masked_as_unknown(is_unauthorized: bool, has_root_id: bool) -> bool {
    is_unauthorized && !has_root_id
}

/// Resolves an optional `through` version to a certification target (`u64::MAX` when unbounded).
#[cfg_attr(verus_keep_ghost, verus_spec(target =>
    ensures
        has_through ==> target == through,
        !has_through ==> target == u64::MAX,
))]
pub fn owner_feed_target_version(has_through: bool, through: u64) -> u64 {
    if has_through { through } else { u64::MAX }
}

/// Classifies how an owner-feed interest credential is authenticated.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is RejectWriterEpoch <==> has_writer_epoch,
        action is RejectCapabilityWithoutChain <==> (!has_writer_epoch && chain_empty && opener_is_capability),
        action is ReuseOpener <==> (!has_writer_epoch && chain_empty && !opener_is_capability),
        action is VerifyChain <==> (!has_writer_epoch && !chain_empty),
))]
pub fn owner_interest_auth_action(
    has_writer_epoch: bool,
    chain_empty: bool,
    opener_is_capability: bool,
) -> OwnerInterestAuthAction {
    if has_writer_epoch {
        OwnerInterestAuthAction::RejectWriterEpoch
    } else if chain_empty {
        if opener_is_capability {
            OwnerInterestAuthAction::RejectCapabilityWithoutChain
        } else {
            OwnerInterestAuthAction::ReuseOpener
        }
    } else {
        OwnerInterestAuthAction::VerifyChain
    }
}

/// Whether two interest authorities share both user identity and receipt namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same == (same_user && same_receipt_ns),
))]
pub fn same_owner_authority(same_user: bool, same_receipt_ns: bool) -> bool {
    same_user && same_receipt_ns
}

/// Classifies the certification result for an owner feed page.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        step is Certified <==> is_ok,
        step is Waiting <==> (!is_ok && needs_certificate),
        step is Refused <==> (!is_ok && !needs_certificate),
))]
pub fn classify_owner_certify(is_ok: bool, needs_certificate: bool) -> CertifyStep {
    if is_ok {
        CertifyStep::Certified
    } else if needs_certificate {
        CertifyStep::Waiting
    } else {
        CertifyStep::Refused
    }
}

/// Whether the interest table set matches the single opened owner-feed table.
#[cfg_attr(verus_keep_ghost, verus_spec(matched =>
    ensures
        matched == (single_table && same_table),
))]
pub fn owner_feed_scope_matches_table(single_table: bool, same_table: bool) -> bool {
    single_table && same_table
}

/// Whether a re-observed `OwnerAuthority` matches the port's binding and route generation.
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same == (same_binding && same_generation),
))]
pub fn owner_authority_unchanged(same_binding: bool, same_generation: bool) -> bool {
    same_binding && same_generation
}

/// Whether any interest authority lapsed prior to reading the page.
#[cfg_attr(verus_keep_ghost, verus_spec(lapsed =>
    ensures
        lapsed == (lapsed_count > 0),
))]
pub fn owner_page_has_lapsed(lapsed_count: usize) -> bool {
    lapsed_count > 0
}

/// Whether an admitted interest selection targets the port's opened table.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (table_matches && has_authority),
))]
pub fn owner_feed_table_admitted(table_matches: bool, has_authority: bool) -> bool {
    table_matches && has_authority
}

/// Decides the next step after capturing an owner snapshot (moved owner, pin check, or ready).
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        step is Moved <==> !same_owner_ok,
        step is VerifyPin <==> (same_owner_ok && has_pin),
        step is Ready <==> (same_owner_ok && !has_pin),
))]
pub fn owner_feed_capture_step(same_owner_ok: bool, has_pin: bool) -> OwnerCaptureStep {
    if !same_owner_ok {
        OwnerCaptureStep::Moved
    } else if has_pin {
        OwnerCaptureStep::VerifyPin
    } else {
        OwnerCaptureStep::Ready
    }
}
