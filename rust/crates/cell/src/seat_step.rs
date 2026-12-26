//! Job lifetime at writer withdrawal, move completion and maintenance admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Fence { Confirmed, NotSent, Unknown }

#[derive(Clone, Copy)]
pub(crate) enum Jobs { Keep, Stop }

pub(crate) enum Close { Shutdown, End }

pub(crate) enum Admission { Bind, NoWriter }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn retains(reply: Option<Fence>) -> bool {
    reply == Some(Fence::NotSent)
}

pub(crate) open spec fn move_jobs(reply: Option<Fence>) -> Jobs {
    if retains(reply) { Jobs::Keep } else { Jobs::Stop }
}

pub(crate) open spec fn stopping(action: Jobs) -> bool {
    action is Stop
}

pub(crate) open spec fn admitted(writer: bool) -> Admission {
    if writer { Admission::Bind } else { Admission::NoWriter }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures stopping(out) <==> !retains(Some(fence)),
))]
pub(crate) fn after_fence(fence: Fence) -> Jobs {
    match fence {
        Fence::NotSent => Jobs::Keep,
        Fence::Confirmed | Fence::Unknown => Jobs::Stop,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == move_jobs(reply),
))]
pub(crate) fn after_move(reply: Option<Fence>) -> Jobs {
    match reply {
        Some(fence) => after_fence(fence),
        None => Jobs::Stop,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Jobs::Stop, Close::Shutdown),
))]
pub(crate) fn shutdown() -> (Jobs, Close) {
    (Jobs::Stop, Close::Shutdown)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Jobs::Stop, Close::End),
))]
pub(crate) fn end() -> (Jobs, Close) {
    (Jobs::Stop, Close::End)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Stop,
))]
pub(crate) fn before_park() -> Jobs {
    Jobs::Stop
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stopping(action),
))]
pub(crate) fn must_stop(action: Jobs) -> bool {
    match action { Jobs::Stop => true, Jobs::Keep => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(writer),
))]
pub(crate) fn maintenance(writer: bool) -> Admission {
    match writer { true => Admission::Bind, false => Admission::NoWriter }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> admission is Bind,
))]
pub(crate) fn binding(admission: Admission) -> Option<()> {
    match admission { Admission::Bind => Some(()), Admission::NoWriter => None }
}
