//! Effect admission for the two authenticated sources of a status.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Priority {
    Metadata,
    Detail,
    Unanswered,
    Inspect,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum KeyFailure {
    Unverifiable,
    Elsewhere,
    Expired,
    Inspect,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Effect {
    Admit,
    Ended,
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: write_told = RTDB.Core.WriteTold.completeStatus
pub(super) open spec fn whole_status_spec(count: usize, metadata: bool, detail: bool, reply: bool) -> bool {
    (if metadata { count == 1 } else { count == 0 }) && detail == reply
}

// lean-link: write_told = RTDB.Core.WriteTold.receiptPosition
pub(super) open spec fn receipt_position_spec(metadata: Option<Option<u64>>, body: Option<u64>) -> Option<u64> {
    match metadata { Some(position) => position, None => body }
}

pub(super) open spec fn may_settle_spec(closed: bool, unresolved: bool) -> bool {
    !closed && !unresolved
}

pub(super) open spec fn priority_spec(metadata_closed: bool, detail_closed: bool, read: bool, deadline: bool) -> Priority {
    if metadata_closed {
        Priority::Metadata
    } else if detail_closed {
        Priority::Detail
    } else if !read && deadline {
        Priority::Unanswered
    } else {
        Priority::Inspect
    }
}

pub(super) open spec fn fork_body_spec(decides: bool, metadata: Option<bool>) -> bool {
    decides && match metadata { None => true, Some(agrees) => agrees }
}

pub(super) open spec fn metadata_only_spec(feature: bool, intrinsic: bool) -> bool {
    feature || intrinsic
}

pub(super) open spec fn key_failure_spec(unverifiable: bool, elsewhere: bool, closed: bool) -> KeyFailure {
    if unverifiable {
        KeyFailure::Unverifiable
    } else if elsewhere {
        KeyFailure::Elsewhere
    } else if closed {
        KeyFailure::Expired
    } else {
        KeyFailure::Inspect
    }
}

pub(super) open spec fn effect_spec(not_applied: bool, discarded: bool, decides_fork: bool) -> Effect {
    if not_applied {
        Effect::Admit
    } else if discarded {
        Effect::Ended
    } else if decides_fork {
        Effect::Admit
    } else {
        Effect::Unknown
    }
}

/// The route of an RTDB status reply.
pub(super) open spec fn status_route_spec(error: Option<ErrorView>, reply: Option<ReplyView>, no_effect: bool) -> Route {
    let error_retry = match error { Some(e) => e.retry_unverifiable, None => false };
    let reply_retry = match reply { Some(r) => r.retry_unverifiable, None => false };
    if error_retry || reply_retry {
        Route::RetryUnverifiable
    } else if error.is_some() && !error.unwrap().not_applied {
        let e = error.unwrap();
        if no_effect && e.key_missing && e.may_have_applied && reply.is_none() {
            Route::KeyMissing
        } else if no_effect && e.key_missing && e.may_have_applied && reply.is_some()
            && reply.unwrap().not_applied && reply.unwrap().key_missing {
            Route::Body
        } else if no_effect && e.unavailable && e.may_have_applied && reply.is_none() {
            Route::Unavailable
        } else if no_effect && e.unavailable && e.may_have_applied && reply.is_some() && reply.unwrap().not_applied
            && reply.unwrap().unavailable {
            Route::Body
        } else {
            Route::PreExchange
        }
    } else if reply.is_some() && !reply.unwrap().not_applied {
        Route::ReplyEffect
    } else {
        match (error, reply) {
            (Some(e), Some(r)) => if e.cut_undone {
                if r.undone { Route::Body } else { Route::UndoneDetailMissing }
            } else if e.metadata_only || (e.cut_retired && !r.cut_retired) {
                Route::PreExchange
            } else if e.names_root_version {
                Route::BodyOrRoot
            } else {
                Route::Body
            },
            (Some(e), None) => if e.cut_undone { Route::UndoneDetailMissing } else { Route::PreExchange },
            (None, Some(_)) => Route::Body,
            (None, None) => Route::Unanswered,
        }
    }
}

} // verus!

/// What the typed metadata error says, as [`status_route`] sees it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct ErrorView {
    pub decides_fork: bool,
    pub retry_unverifiable: bool,
    /// The intrinsic effect is NotApplied.
    pub not_applied: bool,
    /// The intrinsic effect is MayHaveApplied.
    pub may_have_applied: bool,
    pub unavailable: bool,
    pub key_missing: bool,
    pub cut_undone: bool,
    pub cut_retired: bool,
    /// A feature or a kind whose metadata alone is the refusal.
    pub metadata_only: bool,
    pub names_root_version: bool,
}

/// What the adapter's typed detail says, as [`status_route`] sees it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct ReplyView {
    pub decides_fork: bool,
    pub retry_unverifiable: bool,
    pub not_applied: bool,
    pub unavailable: bool,
    pub key_missing: bool,
    pub undone: bool,
    pub cut_retired: bool,
}

/// Which evidence decides a status.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Route {
    /// The key was recorded without evidence to settle it: Unknown.
    RetryUnverifiable,
    /// An authenticated read identified an absent unit key.
    KeyMissing,
    /// A read's generic unavailability with no contrary detail backs off.
    Unavailable,
    /// The metadata error decides; an unsettled effect leaves it Unknown.
    PreExchange,
    /// The detail's effect is not NotApplied: Unknown.
    ReplyEffect,
    /// A cut-undone status without its Undone detail is malformed.
    UndoneDetailMissing,
    /// The detail decides, bound to the database.
    Body,
    /// The detail decides unless it drops the root version the metadata names.
    BodyOrRoot,
    /// Neither evidence decodes: Unknown under the retry key.
    Unanswered,
}

/// A malformed refusal cannot settle the request. Key closure still prohibits resend.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if metadata_closed { Route::PreExchange } else { Route::Unanswered },
))]
pub(super) fn unread_detail(metadata_closed: bool) -> Route {
    if metadata_closed { return Route::PreExchange; }
    Route::Unanswered
}

/// A missing source is allowed. A lost, repeated or unread source is not an absent one.
/// This guard precedes both fork decisions and ordinary routing after removing resend authority on closed keys.
#[cfg_attr(verus_keep_ghost, verus_spec(whole => ensures
    whole == whole_status_spec(count, error, detail, reply),
    whole == (count == (if error { 1usize } else { 0usize }) && detail == reply),
))]
pub(super) fn whole_status(count: usize, error: bool, detail: bool, reply: bool) -> bool {
    count == (if error { 1 } else { 0 }) && detail == reply
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Header<T> {
    Keep(T),
    Closed(T),
}

/// Keep the first decoded header unless a later one removes resend authority.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if closed { Header::Closed(next) } else {
        Header::Keep(match first { Some(value) => value, None => next })
    },
))]
pub(super) fn select_header<T>(first: Option<T>, next: T, closed: bool) -> Header<T> {
    if closed {
        return Header::Closed(next);
    }
    match first {
        Some(value) => Header::Keep(value),
        None => Header::Keep(next),
    }
}

/// A lost header or detail blocks both fork settlement and ordinary effect admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !whole_status_spec(count, error is Some, detail, reply is Some) {
        Route::Unanswered
    } else if (reply matches Some(r) && r.decides_fork)
        && (error is None || (error matches Some(e) && e.decides_fork)) {
        Route::Body
    } else {
        status_route_spec(error, reply, read)
    },
))]
pub(super) fn inspected_route(
    count: usize, detail: bool, error: Option<ErrorView>, reply: Option<ReplyView>, read: bool,
) -> Route {
    if !whole_status(count, error.is_some(), detail, reply.is_some()) {
        return Route::Unanswered;
    }
    let body = match reply { Some(view) => view.decides_fork, None => false };
    let metadata = match error { Some(view) => Some(view.decides_fork), None => None };
    if fork_body(body, metadata) {
        return Route::Body;
    }
    status_route(error, reply, read)
}

/// Retry-unverifiable evidence wins. An unsettled metadata effect leaves the
/// outcome to the metadata, except that a read's generic unavailability backs
/// off unless a definite detail says otherwise. Either authenticated spelling
/// can carry key-relative uncertainty, so a definite reason is chosen only
/// after the effect is admitted. A generic retired-cut status uses the detail
/// only when it preserves the requested cut's evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(route => ensures
    route == status_route_spec(error, reply, no_effect),
))]
pub(super) fn status_route(error: Option<ErrorView>, reply: Option<ReplyView>, no_effect: bool) -> Route {
    let error_retry = match error { Some(error) => error.retry_unverifiable, None => false };
    let reply_retry = match reply { Some(reply) => reply.retry_unverifiable, None => false };
    if error_retry || reply_retry {
        return Route::RetryUnverifiable;
    }
    match error {
        Some(error) if !error.not_applied => {
            let read_unavailable = no_effect && error.unavailable && error.may_have_applied;
            let missing = no_effect && error.key_missing && error.may_have_applied;
            return match reply {
                None if missing => Route::KeyMissing,
                Some(reply) if missing && reply.not_applied && reply.key_missing => Route::Body,
                None if read_unavailable => Route::Unavailable,
                Some(reply) if read_unavailable && reply.not_applied && reply.unavailable => Route::Body,
                _ => Route::PreExchange,
            };
        },
        _ => {},
    }
    match reply {
        Some(reply) if !reply.not_applied => return Route::ReplyEffect,
        _ => {},
    }
    match (error, reply) {
        (Some(error), Some(reply)) => if error.cut_undone {
            if reply.undone { Route::Body } else { Route::UndoneDetailMissing }
        } else if metadata_only(error.metadata_only, error.cut_retired && !reply.cut_retired) {
            Route::PreExchange
        } else if error.names_root_version {
            Route::BodyOrRoot
        } else {
            Route::Body
        },
        (Some(error), None) => if error.cut_undone { Route::UndoneDetailMissing } else { Route::PreExchange },
        (None, Some(_)) => Route::Body,
        (None, None) => Route::Unanswered,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == receipt_position_spec(metadata, body),
))]
pub(super) fn receipt_position(metadata: Option<Option<u64>>, body: Option<u64>) -> Option<u64> {
    match metadata { Some(position) => position, None => body }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == may_settle_spec(closed, unresolved),
))]
pub(super) fn may_settle(closed: bool, unresolved: bool) -> bool {
    !closed && !unresolved
}

/// A feed grant speaks only for a read with an open detail.
/// A sole send or a create speaks only for a write whose key and evidence permit settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !closed && (if read { granted && route is ReplyEffect }
        else { !granted && !(route is RetryUnverifiable) && !(route is Unanswered) }),
))]
pub(super) fn projects_exchange(read: bool, granted: bool, route: Route, closed: bool) -> bool {
    if read != granted || (granted && !matches!(route, Route::ReplyEffect)) {
        return false;
    }
    may_settle(closed, matches!(route, Route::RetryUnverifiable | Route::Unanswered))
}

/// Only an admitted root fallback can accompany a decisive detail.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if route is BodyOrRoot { metadata } else { None },
))]
pub(super) fn body_root<T>(route: Route, metadata: Option<T>) -> Option<T> {
    if matches!(route, Route::BodyOrRoot) { metadata } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == priority_spec(metadata_closed, detail_closed, read, deadline),
))]
pub(super) fn priority(metadata_closed: bool, detail_closed: bool, read: bool, deadline: bool) -> Priority {
    if metadata_closed {
        Priority::Metadata
    } else if detail_closed {
        Priority::Detail
    } else if !read && deadline {
        Priority::Unanswered
    } else {
        Priority::Inspect
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == fork_body_spec(decides, metadata),
))]
pub(super) fn fork_body(decides: bool, metadata: Option<bool>) -> bool {
    decides && match metadata { None => true, Some(agrees) => agrees }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == metadata_only_spec(feature, intrinsic),
))]
pub(super) fn metadata_only(feature: bool, intrinsic: bool) -> bool {
    feature || intrinsic
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == key_failure_spec(unverifiable, elsewhere, closed),
))]
pub(super) fn key_failure(unverifiable: bool, elsewhere: bool, closed: bool) -> KeyFailure {
    if unverifiable {
        KeyFailure::Unverifiable
    } else if elsewhere {
        KeyFailure::Elsewhere
    } else if closed {
        KeyFailure::Expired
    } else {
        KeyFailure::Inspect
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == effect_spec(not_applied, discarded, decides_fork),
))]
pub(super) fn effect(not_applied: bool, discarded: bool, decides_fork: bool) -> Effect {
    if not_applied {
        Effect::Admit
    } else if discarded {
        Effect::Ended
    } else if decides_fork {
        Effect::Admit
    } else {
        Effect::Unknown
    }
}

/// An intrinsically unresolved reason cannot be lowered to a definite refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ended <==> !not_applied && discarded,
    out is Admit <==> !unresolved && (not_applied || (!discarded && decides_fork)),
    out is Unknown <==> (not_applied || !discarded) && (unresolved || (!not_applied && !decides_fork)),
))]
pub(super) fn metadata_effect(not_applied: bool, discarded: bool, decides_fork: bool, unresolved: bool) -> Effect {
    match effect(not_applied, discarded, decides_fork) {
        Effect::Admit if unresolved => Effect::Unknown,
        verdict => verdict,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// The laws of `whole_status_spec` and `status_route_spec`, which the contracts equate with the shipped steps.

proof fn an_unread_source_never_silently_disappears(count: usize, metadata: bool, detail: bool, reply: bool)
    ensures ({
        let whole = whole_status_spec(count, metadata, detail, reply);
        &&& whole ==> count <= 1
        &&& whole ==> (count == 1) == metadata
        &&& whole ==> detail == reply
        &&& (count > 0 && !metadata) || (detail && !reply) ==> !whole
    }),
{
}

proof fn unsettled_write_never_takes_the_detail(error: ErrorView, reply: Option<ReplyView>)
    requires !error.not_applied,
    ensures ({
        let route = status_route_spec(Some(error), reply, false);
        route is PreExchange || route is RetryUnverifiable
    }),
{
}

proof fn missing_key_is_decisive_only_for_the_read()
    ensures ({
        let absent = ErrorView {
            decides_fork: false,
            retry_unverifiable: false, not_applied: false, may_have_applied: true,
            unavailable: false, key_missing: true, cut_undone: false, cut_retired: false,
            metadata_only: false, names_root_version: false,
        };
        let detail = ReplyView {
            decides_fork: false,
            retry_unverifiable: false, not_applied: true, unavailable: false,
            key_missing: true, undone: false, cut_retired: false,
        };
        let read = status_route_spec(Some(absent), None, true);
        let detailed = status_route_spec(Some(absent), Some(detail), true);
        let write = status_route_spec(Some(absent), Some(detail), false);
        let lost = status_route_spec(None, None, false);
        read is KeyMissing && detailed is Body && write is PreExchange && lost is Unanswered
    }),
{
}

proof fn a_detail_without_nonapplication_cannot_decide(error: Option<ErrorView>, reply: ReplyView, read: bool)
    requires !reply.not_applied,
    ensures ({
        let route = status_route_spec(error, Some(reply), read);
        !(route is Body) && !(route is BodyOrRoot) && !(route is KeyMissing)
    }),
{
}

}
