//! Pure verified decision steps carved from `keys/src/keyrings.rs`.
//!
//! Covers key-home error and refusal classification, batch edit/fold prechecks and
//! compare-and-swap completion routing, registration conflict completion, initial-lease
//! refresh checks, swap-floor normalization, leaf-puncture merge dominance, and read mode dispatch.
//!
//! `verification/verus/auth_db_engine_steps` mounts this file and `rust/crates/keys` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The distinctions needed for both storage errors and swap refusals.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HomeErrorTag {
    Punctured,
    Denied,
    Unavailable,
    Unsettled,
    Busy,
    Conflict,
    Integrity,
    NotFound,
}

/// Coarse storage error class produced by `home_error`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HomeErrorClass {
    Availability,
    Integrity,
    Protocol,
}

/// Pure refusal classification mirroring `swap_answer::HomeRefusal`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HomeRefusalClass {
    Missing,
    Retired,
    Busy,
    Unanswered,
    Other,
}

/// Precheck gate before mutating a keyring with a batch of edits or folds.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchEditGate<T> {
    NoEdits,
    ForeignKeyring(T),
    Proceed(T),
}

/// A conflict carries the home error until the update supplies its specific cause.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Write<T, C, E> {
    Success(T),
    Conflict(C),
    Failed(E),
}

/// Keyring read mode dispatch.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyringReadStep {
    Leased,
    Fresh,
}

/// Action on unnamed ordinals during `UnitKeyrings::withdraw`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnnamedWithdrawAction {
    PunctureUnnamed,
    KeepUnnamed,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Unpublished;

/// A live directory cannot authorize a publication, even in a build that supports key homes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> home is Some,
        home matches Some(rings) ==> out == Ok(rings),
        home is None ==> out == Err(Unpublished),
))]
pub(crate) fn publication_home<T>(home: Option<T>) -> Result<T, Unpublished> {
    match home {
        Some(rings) => Ok(rings),
        None => Err(Unpublished),
    }
}

/// Only two actual homes can have a common owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same == Some(true),
))]
pub(crate) fn same_publication_home(same: Option<bool>) -> bool {
    matches!(same, Some(true))
}

/// Classifies a key-home error into availability, integrity, or protocol groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Availability <==> (
            tag is Unavailable || tag is Unsettled || tag is Busy || tag is Conflict
        ),
        out is Integrity <==> tag is Integrity,
        out is Protocol <==> (
            tag is Punctured || tag is Denied || tag is NotFound
        ),
))]
pub fn home_error_class(tag: HomeErrorTag) -> HomeErrorClass {
    match tag {
        HomeErrorTag::Unavailable | HomeErrorTag::Unsettled | HomeErrorTag::Busy | HomeErrorTag::Conflict => {
            HomeErrorClass::Availability
        }
        HomeErrorTag::Integrity => HomeErrorClass::Integrity,
        HomeErrorTag::Punctured | HomeErrorTag::Denied | HomeErrorTag::NotFound => {
            HomeErrorClass::Protocol
        }
    }
}

/// Maps a key-home error tag to its swap-closure refusal class.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Missing <==> tag is NotFound,
        out is Retired <==> tag is Punctured,
        out is Busy <==> tag is Busy,
        out is Unanswered <==> (tag is Unavailable || tag is Unsettled),
        out is Other <==> !(tag is NotFound || tag is Punctured || tag is Busy || tag is Unavailable || tag is Unsettled),
))]
pub fn home_refusal_class(tag: HomeErrorTag) -> HomeRefusalClass {
    match tag {
        HomeErrorTag::NotFound => HomeRefusalClass::Missing,
        HomeErrorTag::Punctured => HomeRefusalClass::Retired,
        HomeErrorTag::Busy => HomeRefusalClass::Busy,
        HomeErrorTag::Unavailable | HomeErrorTag::Unsettled => HomeRefusalClass::Unanswered,
        _ => HomeRefusalClass::Other,
    }
}

/// Preserve the offending edit on refusal and the first edit on admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NoEdits <==> first is None,
        out is ForeignKeyring <==> first is Some && foreign is Some,
        out matches BatchEditGate::ForeignKeyring(item) ==> foreign == Some(item),
        out is Proceed <==> first is Some && foreign is None,
        out matches BatchEditGate::Proceed(item) ==> first == Some(item),
))]
pub fn batch_edit_precheck<T>(first: Option<T>, foreign: Option<T>) -> BatchEditGate<T> {
    match (first, foreign) {
        (None, _) => BatchEditGate::NoEdits,
        (Some(_), Some(stray)) => BatchEditGate::ForeignKeyring(stray),
        (Some(item), None) => BatchEditGate::Proceed(item),
    }
}

/// A moved leaf or taken name explains only a conflict, never another refusal or a successful retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reply matches Write::Success(value) ==> out == Write::Success(value),
        reply matches Write::Failed(error) ==> out == Write::Failed(error),
        out is Conflict <==> reply is Conflict && detail is Some,
        out matches Write::Conflict(cause) ==> detail == Some(cause),
        reply matches Write::Conflict(error) ==> (detail is None ==> out == Write::Failed(error)),
))]
pub fn resolve_write<T, D, E>(reply: Write<T, E, E>, detail: Option<D>) -> Write<T, D, E> {
    match reply {
        Write::Success(value) => Write::Success(value),
        Write::Failed(error) => Write::Failed(error),
        Write::Conflict(error) => match detail {
            Some(cause) => Write::Conflict(cause),
            None => Write::Failed(error),
        },
    }
}

/// Exact nanosecond comparison deciding whether an initial keyring lease expired before return.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (now_secs > until_secs || (now_secs == until_secs && now_nanos >= until_nanos)),
))]
pub fn initial_lease_needs_refresh(
    now_secs: u64,
    now_nanos: u32,
    until_secs: u64,
    until_nanos: u32,
) -> bool {
    now_secs > until_secs || (now_secs == until_secs && now_nanos >= until_nanos)
}

/// Routes a keyring lookup to leased cache or uncached fresh read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Leased <==> is_leased,
        out is Fresh <==> !is_leased,
))]
pub fn keyring_read_mode(is_leased: bool) -> KeyringReadStep {
    if is_leased {
        KeyringReadStep::Leased
    } else {
        KeyringReadStep::Fresh
    }
}

/// Decides whether `UnitKeyrings::withdraw` punctures unnamed ordinals.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is PunctureUnnamed <==> is_withdrawn,
        out is KeepUnnamed <==> !is_withdrawn,
))]
pub fn withdraw_unnamed_action(is_withdrawn: bool) -> UnnamedWithdrawAction {
    if is_withdrawn {
        UnnamedWithdrawAction::PunctureUnnamed
    } else {
        UnnamedWithdrawAction::KeepUnnamed
    }
}

/// Normalizes an optional swap-closed generation floor (0 when no floor is set).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match floor { Some(v) => v, None => 0u64 },
))]
pub fn closed_floor_or_zero(floor: Option<u64>) -> u64 {
    match floor {
        Some(v) => v,
        None => 0,
    }
}

/// A page puncture must name at least one page and retain the whole supplied set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> exists|page: u32| #[trigger] pages@.contains(page),
        out matches Some(kept) ==> kept == pages,
))]
pub(super) fn nonempty_pages(pages: std::collections::BTreeSet<u32>) -> Option<std::collections::BTreeSet<u32>> {
    if pages.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if !(exists|page: u32| pages@.contains(page)) {
            assert(pages@ =~= Set::<u32>::empty());
        }
    }
    Some(pages)
}

/// Keep the first successor and the remaining successors in their original order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> successors@.len() > 0,
        out matches Some((first, rest)) ==> successors@.len() > 0
            && first == successors@[0] && rest@ == successors@.remove(0),
))]
pub(super) fn split_successors<T>(successors: Vec<T>) -> Option<(T, Vec<T>)> {
    if successors.is_empty() { return None; }
    let mut rest = successors;
    let first = rest.remove(0);
    Some((first, rest))
}

/// Merging two leaf punctures yields `Whole` iff either side is `Whole`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (left_whole || right_whole),
))]
pub fn leaf_puncture_merge_is_whole(left_whole: bool, right_whole: bool) -> bool {
    left_whole || right_whole
}

/// Whether `PublicationKeys::publish` has a created keyring to register on the key home.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_created && has_entries_or_created),
))]
pub fn publication_publish_active(is_created: bool, has_entries_or_created: bool) -> bool {
    is_created && has_entries_or_created
}

#[cfg(test)]
#[test]
fn erasure_keeps_every_page_and_the_exact_successor_order() {
    use std::collections::BTreeSet;

    assert_eq!(nonempty_pages(BTreeSet::new()), None);
    let pages = BTreeSet::from([0, u32::MAX]);
    assert_eq!(nonempty_pages(pages.clone()), Some(pages));
    assert_eq!(split_successors::<u8>(vec![]), None);
    assert_eq!(split_successors(vec![4]), Some((4, vec![])));
    assert_eq!(split_successors(vec![7, 3, 7]), Some((7, vec![3, 7])));
}

#[cfg(test)]
#[test]
fn edit_admission_keeps_the_foreign_object_or_the_first_local_one() {
    assert_eq!(batch_edit_precheck(None, Some(2)), BatchEditGate::NoEdits);
    assert_eq!(batch_edit_precheck(Some(1), Some(2)), BatchEditGate::ForeignKeyring(2));
    assert_eq!(batch_edit_precheck(Some(1), None), BatchEditGate::Proceed(1));
}

#[cfg(test)]
#[test]
fn only_a_conflict_with_evidence_reports_a_moved_leaf_or_taken_name() {
    let finish = |reply: Write<u8, u8, u8>, detail: Option<u16>| resolve_write(reply, detail);
    assert_eq!(finish(Write::Success(1), Some(9)), Write::Success(1));
    assert_eq!(finish(Write::Failed(2), Some(9)), Write::Failed(2));
    assert_eq!(finish(Write::Conflict(3), None), Write::Failed(3));
    assert_eq!(finish(Write::Conflict(3), Some(9)), Write::Conflict(9));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held != Some(false),
))]
pub(super) fn same_coverage(held: Option<bool>) -> bool {
    match held {
        None => true,
        Some(same) => same,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> left is Some && right is Some,
        out matches Some((a, b)) ==> left == Some(a) && right == Some(b),
))]
pub(super) fn page_union<T>(left: Option<T>, right: Option<T>) -> Option<(T, T)> {
    if leaf_puncture_merge_is_whole(left.is_none(), right.is_none()) { return None; }
    match (left, right) {
        (Some(a), Some(b)) => Some((a, b)),
        (None, _) | (_, None) => None,
    }
}
