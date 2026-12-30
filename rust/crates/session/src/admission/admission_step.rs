//! Pure decisions of database admission: what a refusal tells, and what an admitted reader may see.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A check that failed keeps its own refusal. One that passed may still be stopped, and then nothing is told.
pub(crate) open spec fn gated<E>(checked: Result<(), E>, passes: bool) -> Result<(), Option<E>> {
    match checked {
        Err(refused) => Err(Some(refused)),
        Ok(()) => if passes { Ok(()) } else { Err(None) },
    }
}

} // verus!

/// The read labels of a projected reader. A reader of public rows alone holds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if public_only { none } else { held },
))]
pub(crate) fn visible_reads<T>(public_only: bool, held: T, none: T) -> T {
    if public_only { none } else { held }
}

/// A closed node refuses before a cancelled request does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == gated(open, !cancelled),
))]
pub(crate) fn lookup_gate<E>(open: Result<(), E>, cancelled: bool) -> Result<(), Option<E>> {
    match open {
        Err(refused) => Err(Some(refused)),
        Ok(()) => if cancelled { Err(None) } else { Ok(()) },
    }
}

/// A capability answers a named request when it is current and holds every right that the request needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == gated(current, holds_rights),
))]
pub(crate) fn request_answer<E>(current: Result<(), E>, holds_rights: bool) -> Result<(), Option<E>> {
    match current {
        Err(refused) => Err(Some(refused)),
        Ok(()) => if holds_rights { Ok(()) } else { Err(None) },
    }
}

/// Only the refusal of a read-only grant is told as it is. Any other would show that the database exists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        read_only ==> out == refused,
        !read_only ==> out is None,
))]
pub(crate) fn told_refusal<E>(refused: Option<E>, read_only: bool) -> Option<E> {
    if read_only { refused } else { None }
}

/// A permit moves on only with both a current capability and the scope of the attachment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (capability is Some && scope is Some),
        out matches Some(pair) ==> capability == Some(pair.0) && scope == Some(pair.1),
))]
pub(crate) fn attached_scope<C, S>(capability: Option<C>, scope: Option<S>) -> Option<(C, S)> {
    match (capability, scope) {
        (Some(capability), Some(scope)) => Some((capability, scope)),
        _ => None,
    }
}

/// The answer of a wait that a cancellation can cut short, which leaves nothing to tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer {
        Some(Ok(value)) => Ok(value),
        Some(Err(refused)) => Err(Some(refused)),
        None => Err(None),
    },
))]
pub(crate) fn uncancelled<T, E>(answer: Option<Result<T, E>>) -> Result<T, Option<E>> {
    match answer {
        Some(Ok(value)) => Ok(value),
        Some(Err(refused)) => Err(Some(refused)),
        None => Err(None),
    }
}

/// Release a receipt only under a still-current attachment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    checked is Ok ==> out == Ok(receipt),
    checked matches Err(reason) ==> out == Err(reason),
))]
pub(super) fn release_receipt<T, E>(receipt: T, checked: Result<(), E>) -> Result<T, E> {
    match checked {
        Ok(()) => Ok(receipt),
        Err(reason) => Err(reason),
    }
}

/// Only a principal without a capability may use configured access.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match scoped {
        None => out == Ok(None),
        Some((capability, same_cell)) => if same_cell {
            out == Ok(Some(capability))
        } else {
            out == Err(())
        },
    },
))]
pub(super) fn replica_capability<T>(scoped: Option<(T, bool)>) -> Result<Option<T>, ()> {
    match scoped {
        None => Ok(None),
        Some((capability, true)) => Ok(Some(capability)),
        Some((_, false)) => Err(()),
    }
}

/// Cancellation precedes the tenant and capability checks on a replica.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> !cancelled,
    out is Err <==> cancelled,
))]
pub(super) fn replica_start(cancelled: bool) -> Result<(), ()> {
    if cancelled { Err(()) } else { Ok(()) }
}

/// Forward the original request only after authorization succeeds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    authorization is Ok ==> out == Ok(request),
    authorization matches Err(reason) ==> out == Err(reason),
))]
pub(super) fn authorized_request<T, A, E>(request: T, authorization: Result<A, E>) -> Result<T, E> {
    match authorization {
        Ok(_) => Ok(request),
        Err(refusal) => Err(refusal),
    }
}

/// Tenant exclusion stops both configured and capability-based replica reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> admitted,
    out is Err <==> !admitted,
))]
pub(super) fn replica_tenant(admitted: bool) -> Result<(), ()> {
    if admitted { Ok(()) } else { Err(()) }
}

/// Erasure requires a separate check on the same database as the write.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    erases ==> out == Some(database),
    !erases ==> out is None,
))]
pub(super) fn erasure_target<T>(erases: bool, database: T) -> Option<T> {
    if erases { Some(database) } else { None }
}

/// A configured grant supplies no capability, but its refusal must reach told_refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match grant {
        Ok(_) => out is Ok,
        Err(reason) => out == Err(Some(reason)),
    },
))]
pub(super) fn configured_answer<T, E>(grant: Result<T, E>) -> Result<(), Option<E>> {
    match grant {
        Ok(_) => Ok(()),
        Err(reason) => Err(Some(reason)),
    }
}

/// After the initial request check, no failure can reveal whether the name exists.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match answer {
        Ok(value) => out == Some(value),
        Err(_) => out is None,
    },
))]
pub(super) fn catalog_answer<T, E>(answer: Result<T, E>) -> Option<T> {
    match answer {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

/// A request that lacks authority stays refused even when its reason is concealed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> answer is Ok,
    read_only ==> out == answer,
    !read_only && answer is Err ==> out == Err(None),
))]
pub(super) fn request_verdict<E>(answer: Result<(), Option<E>>, read_only: bool) -> Result<(), Option<E>> {
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Ok(unit) = answer {
            assert(unit == ());
            assert(answer == Ok::<(), Option<E>>(()));
        }
    }
    match answer {
        Ok(()) => Ok(()),
        Err(reason) => Err(told_refusal(reason, read_only)),
    }
}

/// Configured accounts have no capability to revalidate. Preserve every capability refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match checked {
        Some(result) => out == result,
        None => out == Ok(()),
    },
))]
pub(super) fn attachment_check<E>(checked: Option<Result<(), E>>) -> Result<(), E> {
    match checked {
        Some(result) => result,
        None => Ok(()),
    }
}

/// Only cancellation needs a new refusal. A closed node keeps its own reason.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires open is Ok && cancelled ==> call_requires(interrupted, ()),
    ensures match open {
        Err(reason) => out == Err(reason),
        Ok(()) => if cancelled {
            out matches Err(reason) && call_ensures(interrupted, (), reason)
        } else { out is Ok },
    },
))]
pub(super) fn lookup_access<E, F: FnOnce() -> E>(open: Result<(), E>, cancelled: bool, interrupted: F) -> Result<(), E> {
    match lookup_gate(open, cancelled) {
        Ok(()) => Ok(()),
        Err(Some(reason)) => Err(reason),
        Err(None) => Err(interrupted()),
    }
}

/// Lookup, authorization and attachment failures all use the same public refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires answer is Err ==> call_requires(conceal, ()),
    ensures match answer {
        Ok(value) => out == Ok(value),
        Err(_) => out matches Err(reason) && call_ensures(conceal, (), reason),
    },
))]
pub(super) fn catalog_result<T, R, E, F: FnOnce() -> E>(answer: Result<T, R>, conceal: F) -> Result<T, E> {
    match catalog_answer(answer) {
        Some(value) => Ok(value),
        None => Err(conceal()),
    }
}

/// A permit cannot release a page after its principal has lost the capability.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires current is None ==> call_requires(denied, ()),
    ensures match current {
        Some(capability) => out == Ok(capability),
        None => out matches Err(reason) && call_ensures(denied, (), reason),
    },
))]
pub(super) fn page_capability<C, E, F: FnOnce() -> E>(current: Option<C>, denied: F) -> Result<C, E> {
    match current {
        Some(capability) => Ok(capability),
        None => Err(denied()),
    }
}

/// Check the admitted permit against the current capability, preserving either refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        current is None ==> call_requires(denied, ()),
        current matches Some(capability) ==> call_requires(check, (permit, capability)),
    ensures match current {
        None => out matches Err(missing) && call_ensures(denied, (), missing),
        Some(capability) => call_ensures(check, (permit, capability), out),
    },
))]
pub(super) fn check_page_permit<P, C, E, F, G>(permit: P, current: Option<C>, denied: F, check: G) -> Result<(), E>
where
    F: FnOnce() -> E,
    G: FnOnce(P, C) -> Result<(), E>,
{
    match page_capability(current, denied) {
        Ok(capability) => check(permit, capability),
        Err(missing) => Err(missing),
    }
}

/// Conceal all but a read-only grant refusal, including a missing reason.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires answer is Err && (!read_only || answer == Err(None)) ==> call_requires(denied, ()),
    ensures match answer {
        Ok(()) => out is Ok,
        Err(Some(reason)) => if read_only {
            out == Err(reason)
        } else {
            out matches Err(hidden) && call_ensures(denied, (), hidden)
        },
        Err(None) => out matches Err(hidden) && call_ensures(denied, (), hidden),
    },
))]
pub(super) fn request_result<E, F: FnOnce() -> E>(answer: Result<(), Option<E>>, read_only: bool, denied: F) -> Result<(), E> {
    match request_verdict(answer, read_only) {
        Ok(()) => Ok(()),
        Err(Some(reason)) => Err(reason),
        Err(None) => Err(denied()),
    }
}

/// Only a cancelled wait synthesizes an interruption.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires answer is None ==> call_requires(interrupted, ()),
    ensures match answer {
        Some(result) => out == result,
        None => out matches Err(reason) && call_ensures(interrupted, (), reason),
    },
))]
pub(super) fn context_result<T, E, F: FnOnce() -> E>(answer: Option<Result<T, E>>, interrupted: F) -> Result<T, E> {
    match uncancelled(answer) {
        Ok(context) => Ok(context),
        Err(Some(reason)) => Err(reason),
        Err(None) => Err(interrupted()),
    }
}

/// Missing either half of the permit binding produces the same public refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires (capability is None || scope is None) ==> call_requires(denied, ()),
    ensures
        out is Ok <==> capability is Some && scope is Some,
        out matches Ok((permit, target)) ==> capability == Some(permit) && scope == Some(target),
        out matches Err(reason) ==> call_ensures(denied, (), reason),
))]
pub(super) fn advance_scope<C, S, E, F: FnOnce() -> E>(
    capability: Option<C>, scope: Option<S>, denied: F,
) -> Result<(C, S), E> {
    match attached_scope(capability, scope) {
        Some(binding) => Ok(binding),
        None => Err(denied()),
    }
}

/// A receipt-only lookup needs no replay comparison. A repeated write must first be authorized.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match replay {
        None => out == Ok(None),
        Some((write, Ok(()))) => out == Ok(Some(write)),
        Some((_, Err(reason))) => out == Err(reason),
    },
))]
pub(super) fn replay_check<T, E>(replay: Option<(T, Result<(), E>)>) -> Result<Option<T>, E> {
    match replay {
        None => Ok(None),
        Some((write, Ok(()))) => Ok(Some(write)),
        Some((_, Err(reason))) => Err(reason),
    }
}

/// A recheck discards the grant but preserves the exact refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    grant is Ok <==> out is Ok,
    grant matches Err(reason) ==> out == Err(reason),
))]
pub(super) fn grant_check<T, E>(grant: Result<T, E>) -> Result<(), E> {
    match grant {
        Ok(_grant) => Ok(()),
        Err(reason) => Err(reason),
    }
}

/// A capability without an attachment scope cannot fall back to a configured grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires binding matches Some((_, None)) ==> call_requires(denied, ()),
    ensures match binding {
        None => out == Ok(None),
        Some((permit, Some(scope))) => out == Ok(Some((permit, scope))),
        Some((_, None)) => out matches Err(reason) && call_ensures(denied, (), reason),
    },
))]
pub(super) fn authority_binding<C, S, E, F: FnOnce() -> E>(
    binding: Option<(C, Option<S>)>, denied: F,
) -> Result<Option<(C, S)>, E> {
    match binding {
        None => Ok(None),
        Some((permit, Some(scope))) => Ok(Some((permit, scope))),
        Some((_, None)) => Err(denied()),
    }
}

/// A foreign cell is concealed, while a configured reader needs no capability.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires scoped matches Some((_, false)) ==> call_requires(denied, ()),
    ensures match scoped {
        None => out == Ok(None),
        Some((permit, true)) => out == Ok(Some(permit)),
        Some((_, false)) => out matches Err(reason) && call_ensures(denied, (), reason),
    },
))]
pub(super) fn replica_access<C, E, F: FnOnce() -> E>(scoped: Option<(C, bool)>, denied: F) -> Result<Option<C>, E> {
    match replica_capability(scoped) {
        Ok(selected) => Ok(selected),
        Err(()) => Err(denied()),
    }
}

/// Only a repeated write needs a grant, and the comparison must use that very write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires again matches Some(write) ==> call_requires(authorize, (write,)),
    ensures match again {
        None => out == Ok(None),
        Some(write) => match out {
            Ok(Some(checked)) => checked == write && call_ensures(authorize, (write,), Ok::<(), E>(())),
            Ok(None) => false,
            Err(reason) => call_ensures(authorize, (write,), Err::<(), E>(reason)),
        },
    },
))]
pub(super) fn authorized_replay<T: Copy, E, F: FnOnce(T) -> Result<(), E>>(
    again: Option<T>, authorize: F,
) -> Result<Option<T>, E> {
    let replay = match again {
        Some(write) => Some((write, authorize(write))),
        None => None,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        if let Some((write, Ok(unit))) = replay {
            assert(unit == ());
            assert(replay == Some((write, Ok::<(), E>(()))));
        }
    }
    replay_check(replay)
}

/// A detached lookup cannot compare a replay or read a receipt, even without a repeated write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match (attached, again) {
        (Ok(()), Some(write)) => call_requires(authorize, (write,)),
        _ => true,
    },
    ensures match attached {
        Err(lost) => out == Err(lost),
        Ok(()) => match again {
            None => out == Ok(None),
            Some(write) => match out {
                Ok(Some(checked)) => checked == write && call_ensures(authorize, (write,), Ok::<(), E>(())),
                Ok(None) => false,
                Err(reason) => call_ensures(authorize, (write,), Err::<(), E>(reason)),
            },
        },
    },
))]
pub(super) fn attached_replay<T: Copy, E, F: FnOnce(T) -> Result<(), E>>(
    attached: Result<(), E>, again: Option<T>, authorize: F,
) -> Result<Option<T>, E> {
    match attached {
        Err(lost) => Err(lost),
        Ok(()) => authorized_replay(again, authorize),
    }
}

/// A capability refusal cannot fall through to configured grants.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        capability matches Some(permit) ==> call_requires(check, (permit,)),
        capability is None ==> call_requires(configured, ()),
    ensures match capability {
        Some(permit) => call_ensures(check, (permit,), out),
        None => call_ensures(configured, (), out),
    },
))]
pub(super) fn request_source<C, E, F, G>(capability: Option<C>, check: F, configured: G) -> Result<(), Option<E>>
where
    F: FnOnce(C) -> Result<(), Option<E>>,
    G: FnOnce() -> Result<(), Option<E>>,
{
    match capability {
        Some(permit) => check(permit),
        None => configured(),
    }
}

/// A successful read alone cannot release a page after authority was lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match delivery {
        Ok(()) => out == Ok(answer),
        Err(refusal) => out == Err(refusal),
    },
))]
pub(super) fn release_delivery<T, E>(answer: T, delivery: Result<(), E>) -> Result<T, E> {
    match delivery {
        Ok(()) => Ok(answer),
        Err(denied) => Err(denied),
    }
}

/// Only a named refusal can qualify for the read-only disclosure exception.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires *answer matches Err(Some(reason)) ==> call_requires(is_read_only, (&reason,)),
    ensures match *answer {
        Err(Some(reason)) => call_ensures(is_read_only, (&reason,), out),
        Ok(()) | Err(None) => !out,
    },
))]
pub(super) fn read_only_refusal<'a, E, F: FnOnce(&'a E) -> bool>(
    answer: &'a Result<(), Option<E>>, is_read_only: F,
) -> bool {
    match answer {
        Err(Some(reason)) => is_read_only(reason),
        Ok(()) | Err(None) => false,
    }
}
