//! Separate observations from actions without losing the head, caller or birth record.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::unbound_run::{Act, Caller, Owner};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Observation<R> {
    Record,
    Loss(Option<R>),
    Caller(R),
    Head,
    Time,
    Began,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Action<R, N, V> {
    Observe(Observation<R>),
    Publish(R),
    Arm,
    Fence,
    Finish(V),
    Name(N, V),
    End(V),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadState { Ended, Unpublished, Published }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn selected<R, N, V>(act: Act<R, N, V>) -> Action<R, N, V> {
    match act {
        Act::Record => Action::Observe(Observation::Record),
        Act::Loss(named) => Action::Observe(Observation::Loss(named)),
        Act::Caller(named) => Action::Observe(Observation::Caller(named)),
        Act::Head => Action::Observe(Observation::Head),
        Act::Time => Action::Observe(Observation::Time),
        Act::Began => Action::Observe(Observation::Began),
        Act::Publish(named) => Action::Publish(named),
        Act::Arm => Action::Arm,
        Act::Fence => Action::Fence,
        Act::Finish(view) => Action::Finish(view),
        Act::Name(caller, view) => Action::Name(caller, view),
        Act::End(view) => Action::End(view),
    }
}

pub(super) open spec fn classify(ended: bool, unbound: bool) -> HeadState {
    if ended { HeadState::Ended } else if unbound { HeadState::Unpublished } else { HeadState::Published }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == selected(act)))]
pub(super) fn action<R, N, V>(act: Act<R, N, V>) -> Action<R, N, V> {
    let read = match act {
        Act::Record => Observation::Record,
        Act::Loss(named) => Observation::Loss(named),
        Act::Caller(named) => Observation::Caller(named),
        Act::Head => Observation::Head,
        Act::Time => Observation::Time,
        Act::Began => Observation::Began,
        Act::Publish(named) => return Action::Publish(named),
        Act::Arm => return Action::Arm,
        Act::Fence => return Action::Fence,
        Act::Finish(view) => return Action::Finish(view),
        Act::Name(caller, view) => return Action::Name(caller, view),
        Act::End(view) => return Action::End(view),
    };
    Action::Observe(read)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == classify(ended, unbound)))]
pub(super) fn head_state(ended: bool, unbound: bool) -> HeadState {
    if ended { return HeadState::Ended; }
    if unbound { HeadState::Unpublished } else { HeadState::Published }
}

/// A provision takes precedence over genesis. Foreign claims belong to the timer of their own pool.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BirthClaim {
    Provisioned { local: bool, until: Option<i64> },
    Genesis { local: bool },
    Absent,
}

/// A reserved import takes precedence even if this pool already has a record for the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if reserved {
        Owner::Elsewhere
    } else {
        match named {
            Some(record) if serves => Owner::Named(record),
            _ => Owner::Nobody(named),
        }
    },
))]
pub(super) fn owner<R>(reserved: bool, named: Option<R>, serves: bool) -> Owner<R> {
    if reserved { return Owner::Elsewhere; }
    match (named, serves) {
        (Some(record), true) => Owner::Named(record),
        (other, _) => Owner::Nobody(other),
    }
}

/// A local genesis id is kept without a deadline. An ordinary caller needs both a name and a deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match claim {
        BirthClaim::Provisioned { local: false, .. } | BirthClaim::Genesis { local: false } => Caller::Elsewhere,
        BirthClaim::Provisioned { local: true, until } => match (name, until) {
            (Some(n), Some(t)) => Caller::Waits { name: n, until: t },
            _ => Caller::Nobody,
        },
        BirthClaim::Genesis { local: true } => match name {
            Some(n) => Caller::Waits { name: n, until: i64::MAX },
            None => Caller::Nobody,
        },
        BirthClaim::Absent => Caller::Nobody,
    },
))]
pub(super) fn caller<N>(claim: BirthClaim, name: Option<N>) -> Caller<N> {
    let until = match claim {
        BirthClaim::Provisioned { local: true, until } => until,
        BirthClaim::Genesis { local: true } => Some(i64::MAX),
        BirthClaim::Provisioned { local: false, .. } | BirthClaim::Genesis { local: false } => return Caller::Elsewhere,
        BirthClaim::Absent => None,
    };
    match (name, until) {
        (Some(name), Some(until)) => Caller::Waits { name, until },
        _ => Caller::Nobody,
    }
}
