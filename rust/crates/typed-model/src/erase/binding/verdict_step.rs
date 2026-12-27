//! Binding issuance, attachment idempotence and the creation clock.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Action { Keep, Attach, Bind }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Effect { Keep, Attach, Bind(bool) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn issuing(attach: bool, creates: bool) -> bool { !attach && creates }

pub open spec fn planned(attach: bool, creates: bool) -> Action {
    if issuing(attach, creates) { Action::Bind } else if attach { Action::Attach } else { Action::Keep }
}

pub open spec fn timely(plan: Action, in_time: bool) -> bool {
    plan is Bind ==> in_time
}

pub open spec fn change(plan: Action, attached: bool) -> Effect {
    match plan {
        Action::Keep => Effect::Keep,
        Action::Attach => if attached { Effect::Keep } else { Effect::Attach },
        Action::Bind => Effect::Bind(attached),
    }
}

pub open spec fn effect(attach: bool, creates: bool, attached: bool, in_time: bool) -> Option<Effect> {
    let plan = planned(attach, creates);
    if timely(plan, in_time) { Some(change(plan, attached)) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if exact { Some(true) } else { None },
))]
pub(crate) fn present_table(exact: bool) -> Option<bool> {
    if exact { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == issuing(attach, creates),
))]
pub(crate) fn issues(attach: bool, creates: bool) -> bool {
    creates && !attach
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if issuing(attach, creates) { Some(unit) } else { None },
))]
pub(crate) fn issued_unit<T>(attach: bool, creates: bool, unit: T) -> Option<T> {
    if issues(attach, creates) { Some(unit) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == planned(attach, creates),
))]
pub(crate) fn action(attach: bool, creates: bool) -> Action {
    if attach { Action::Attach } else if creates { Action::Bind } else { Action::Keep }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == timely(plan, in_time),
))]
pub(crate) fn allowed(plan: Action, in_time: bool) -> bool {
    in_time || !matches!(plan, Action::Bind)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if attached { Effect::Keep } else { Effect::Attach },
))]
pub(crate) fn attachment(attached: bool) -> Effect {
    if attached { Effect::Keep } else { Effect::Attach }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == change(plan, attached),
))]
pub(crate) fn apply_action(plan: Action, attached: bool) -> Effect {
    match plan {
        Action::Keep => Effect::Keep,
        Action::Attach => attachment(attached),
        Action::Bind => Effect::Bind(attached),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == effect(attach, creates, attached, in_time),
))]
pub(crate) fn point_effect(attach: bool, creates: bool, attached: bool, in_time: bool) -> Option<Effect> {
    let plan = action(attach, creates);
    if allowed(plan, in_time) { Some(apply_action(plan, attached)) } else { None }
}
