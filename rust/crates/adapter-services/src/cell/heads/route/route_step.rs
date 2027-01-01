//! Pure Verus-verified route-head authorization, routing, and class decisions
//! for `adapter-services/src/cell/heads/route.rs`.
//!
//! `verification/verus/w10_admr_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of a capability confirmation result.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeenOutcome {
    Admitted,
    Refused,
    Unread,
}

/// Classification of a `Served<T>` read result.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServedKind {
    Current,
    Moved,
    Gone,
}

/// Dispatch step for `NodeHeads::capable_binding` after reading the database binding.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapableBindingStep {
    Admitted,
    WrongPool,
    Unbound,
}

/// Precondition gate for `BoundHeads::subscribe`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscribeGate {
    BadEpoch,
    NoFeed,
    Ready,
}

/// Whether the rechecked birth generation still equals the initial birth generation.
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same == (initial == rechecked),
))]
pub fn birth_generation_unchanged(initial: u64, rechecked: u64) -> bool {
    initial == rechecked
}

/// Whether a capability head query's incarnation name matches either the published name or the database id string.
#[cfg_attr(verus_keep_ghost, verus_spec(matched =>
    ensures
        matched == (matches_published || matches_db_id),
))]
pub fn capability_name_matches(matches_published: bool, matches_db_id: bool) -> bool {
    matches_published || matches_db_id
}

/// Whether `confirmed_or_end` should check the caller's capability for end-or-unknown translation.
#[cfg_attr(verus_keep_ghost, verus_spec(check =>
    ensures
        check == (has_capability && elsewhere && same_cell),
))]
pub fn confirmed_or_end_checks_capability(
    has_capability: bool,
    elsewhere: bool,
    same_cell: bool,
) -> bool {
    has_capability && elsewhere && same_cell
}

/// Whether a trust-root lookup targets this node's cell and has an attached pool watch.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (same_cell && has_pool_watch),
))]
pub fn trust_root_lookup_admitted(same_cell: bool, has_pool_watch: bool) -> bool {
    same_cell && has_pool_watch
}

/// Classifies a confirmation result into `Admitted`, `Refused` (forbidden), or `Unread`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted <==> is_ok,
        out is Refused <==> (!is_ok && is_forbidden),
        out is Unread <==> (!is_ok && !is_forbidden),
))]
pub fn classify_confirmed(is_ok: bool, is_forbidden: bool) -> SeenOutcome {
    if is_ok {
        SeenOutcome::Admitted
    } else if is_forbidden {
        SeenOutcome::Refused
    } else {
        SeenOutcome::Unread
    }
}

/// Selects the wall-clock timestamp for `NodeHeads::renewed`: `i64::MAX` when no pool watch is attached.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_watch ==> out == watch_micros,
        !has_watch ==> out == i64::MAX,
))]
pub fn renewed_wall_micros(has_watch: bool, watch_micros: i64) -> i64 {
    if has_watch { watch_micros } else { i64::MAX }
}

/// Classifies a `Served<T>` outcome into `Current`, `Moved`, or `Gone`.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    requires
        !(is_current && is_moved),
    ensures
        kind is Current <==> is_current,
        kind is Moved <==> is_moved,
        kind is Gone <==> (!is_current && !is_moved),
))]
pub fn served_outcome_kind(is_current: bool, is_moved: bool) -> ServedKind {
    if is_current {
        ServedKind::Current
    } else if is_moved {
        ServedKind::Moved
    } else {
        ServedKind::Gone
    }
}

/// Classifies the binding lookup outcome in `NodeHeads::capable_binding`.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        step is Admitted <==> (is_ok && in_serving_pool),
        step is WrongPool <==> (is_ok && !in_serving_pool),
        step is Unbound <==> !is_ok,
))]
pub fn capable_binding_step(is_ok: bool, in_serving_pool: bool) -> CapableBindingStep {
    if !is_ok {
        CapableBindingStep::Unbound
    } else if in_serving_pool {
        CapableBindingStep::Admitted
    } else {
        CapableBindingStep::WrongPool
    }
}

/// Precondition gate for `BoundHeads::subscribe` (must have no writer epoch and an active pool watch).
#[cfg_attr(verus_keep_ghost, verus_spec(gate =>
    ensures
        gate is BadEpoch <==> !without_epoch,
        gate is NoFeed <==> (without_epoch && !has_pool_watch),
        gate is Ready <==> (without_epoch && has_pool_watch),
))]
pub fn subscribe_feed_gate(without_epoch: bool, has_pool_watch: bool) -> SubscribeGate {
    if !without_epoch {
        SubscribeGate::BadEpoch
    } else if !has_pool_watch {
        SubscribeGate::NoFeed
    } else {
        SubscribeGate::Ready
    }
}

/// Whether a head's birth evidence is a forked birth imported from another region.
#[cfg_attr(verus_keep_ghost, verus_spec(imported =>
    ensures
        imported == (is_forked && has_imported_root),
))]
pub fn fork_birth_is_imported(is_forked: bool, has_imported_root: bool) -> bool {
    is_forked && has_imported_root
}

/// Whether `opened_scope` exposes an audience salt (both published birth and audience seed present).
#[cfg_attr(verus_keep_ghost, verus_spec(present =>
    ensures
        present == (has_birth && has_seed),
))]
pub fn opened_scope_audience_salt_present(has_birth: bool, has_seed: bool) -> bool {
    has_birth && has_seed
}

/// Only the published name or the id can be used to request the published incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if matches_name || matches_id { Ok::<Option<T>, T>(published) } else { Err::<Option<T>, T>(asked) },
))]
pub(super) fn incarnation_name<T>(asked: T, published: Option<T>, matches_name: bool, matches_id: bool) -> Result<Option<T>, T> {
    if capability_name_matches(matches_name, matches_id) { Ok(published) } else { Err(asked) }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum BoundHere<T> { Here(T), Elsewhere, Unknown }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match found {
        Ok(binding) => if local { out == BoundHere::Here(binding) } else { out is Elsewhere },
        Err(_) => out is Unknown,
    },
))]
pub(super) fn local_binding<T, E>(found: Result<T, E>, local: bool) -> BoundHere<T> {
    match found {
        Err(_) => BoundHere::Unknown,
        Ok(binding) => match capable_binding_step(true, local) {
            CapableBindingStep::Admitted => BoundHere::Here(binding),
            CapableBindingStep::WrongPool | CapableBindingStep::Unbound => BoundHere::Elsewhere,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if elsewhere && same_cell { capability } else { None },
))]
pub(super) fn end_capability<T>(capability: Option<T>, elsewhere: bool, same_cell: bool) -> Option<T> {
    if confirmed_or_end_checks_capability(capability.is_some(), elsewhere, same_cell) { capability } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if admitted { Some(key) } else { None },
))]
pub(super) fn end_key<T>(admitted: bool, key: T) -> Option<T> {
    if admitted { Some(key) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match found { Ok(route) => out == Some(route), Err(_) => out is None },
))]
pub(super) fn known_route<T, E>(found: Result<T, E>) -> Option<T> {
    match found { Ok(route) => Some(route), Err(_) => None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn capability_cannot_cross_pool_or_cell() {
    assert!(matches!(local_binding::<_, ()>(Ok(7), false), BoundHere::Elsewhere));
    assert!(matches!(local_binding::<u8, _>(Err(()), true), BoundHere::Unknown));
    assert_eq!(end_capability(Some(7), true, false), None);
    assert_eq!(end_key(false, 7), None);
    assert_eq!(incarnation_name("id", Some("db"), false, true), Ok(Some("db")));
    assert_eq!(incarnation_name("other", Some("db"), false, false), Err("other"));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if unknown { unauthorized } else { unexplained },
))]
pub(crate) fn unsigned_end<T>(unknown: bool, unauthorized: T, unexplained: T) -> T {
    if unknown { unauthorized } else { unexplained }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unknown_end_keeps_the_database_private() {
    assert_eq!(unsigned_end(true, 1, 2), 1);
    assert_eq!(unsigned_end(false, 1, 2), 2);
}
