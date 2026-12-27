#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> frame && same_database && (published.is_none() || published == position),
))]
pub(super) fn receipt(frame: bool, same_database: bool, published: Option<u64>, position: Option<u64>) -> bool {
    if !frame || !same_database { return false; }
    match published {
        None => true,
        Some(at) => position == Some(at),
    }
}

/// A capacity refusal with no full bit may carry no other disclosure field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> present || empty,
))]
pub(super) fn capacity_payload(present: bool, empty: bool) -> bool {
    if present { true } else { empty }
}

pub(super) enum Notice<P, I> {
    Authority(u64),
    Registered(u64, u64),
    Ended(u64),
    Floors,
    Invalidated(u64, I),
    Unregistered(u64),
    Page(P),
    Unexpected,
}

pub(super) enum Action<P, I> { Ignore, Record(I), Deliver(P), Finish, Reject }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match notice {
        Notice::Authority(id) | Notice::Ended(id) =>
            if id == 1 { Action::Ignore } else { Action::Reject },
        Notice::Registered(id, start) =>
            if id == 1 && start == after { Action::Ignore } else { Action::Reject },
        Notice::Floors => Action::Ignore,
        Notice::Page(page) => if retiring { Action::Ignore } else { Action::Deliver(page) },
        Notice::Invalidated(id, cut) =>
            if id == 1 && !invalidated { Action::Record(cut) } else { Action::Reject },
        Notice::Unregistered(id) => if id == 1 && retiring { Action::Finish } else { Action::Reject },
        Notice::Unexpected => Action::Reject,
    },
))]
pub(super) fn follow<P, I>(notice: Notice<P, I>, after: u64, retiring: bool, invalidated: bool) -> Action<P, I> {
    match notice {
        Notice::Authority(1) | Notice::Ended(1) | Notice::Floors => Action::Ignore,
        Notice::Registered(1, start) if start == after => Action::Ignore,
        Notice::Invalidated(1, cut) if !invalidated => Action::Record(cut),
        Notice::Unregistered(1) if retiring => Action::Finish,
        Notice::Page(page) => if retiring { Action::Ignore } else { Action::Deliver(page) },
        _ => Action::Reject,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= old, out == old || out <= through,
        out == if complete < through { if old > complete { old } else { complete } }
            else { if old > through { old } else { through } },
))]
pub(super) fn range_progress(old: u64, complete: u64, through: u64) -> u64 {
    old.max(complete.min(through))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> end >= through && !partial,
))]
pub(super) fn reached(end: u64, through: u64, partial: bool) -> bool {
    !partial && through <= end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at <= through,
))]
pub(super) fn in_window(at: u64, through: u64) -> bool {
    through >= at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reply && reference && pool != Some(false),
))]
pub(super) fn commissioned(reply: bool, reference: bool, pool: Option<bool>) -> bool {
    reply && reference && pool.unwrap_or(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> complete && !extra,
))]
pub(super) fn single_page(complete: bool, extra: bool) -> bool {
    !extra && complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> schema && name,
))]
pub(super) fn same_table(schema: bool, name: bool) -> bool {
    schema && name
}

pub(super) enum Coverage { Ready, Expired, Wait }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Ready) <==> pending == 0,
        (out is Expired) <==> pending > 0 && now >= until,
        (out is Wait) <==> pending > 0 && now < until,
))]
pub(super) fn coverage(pending: usize, now: i64, until: i64) -> Coverage {
    if pending == 0 { Coverage::Ready }
    else if now >= until { Coverage::Expired }
    else { Coverage::Wait }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> now <= target,
        out matches Some(micros) ==> micros == if target - now > i64::MAX { i64::MAX as int } else { target - now },
))]
pub(super) fn delay(target: i64, now: i64) -> Option<u64> {
    let remaining = target.saturating_sub(now);
    if remaining < 0 { None } else { Some(remaining as u64) }
}
