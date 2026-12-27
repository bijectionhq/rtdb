//! Public probe responses after bind. Only readiness changes during shutdown.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Probe { Started, Alive, Ready }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn available(probe: Probe, cancelled: bool) -> bool {
    probe != Probe::Ready || !cancelled
}

pub(crate) open spec fn text(probe: Probe, cancelled: bool) -> Seq<char> {
    match probe {
        Probe::Started => "Started."@,
        Probe::Alive => "Alive."@,
        Probe::Ready => if cancelled { "Draining."@ } else { "Ready."@ },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "Started."@,
))]
pub(crate) const fn started_body() -> &'static str {
    "Started."
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "Alive."@,
))]
pub(crate) const fn alive_body() -> &'static str {
    "Alive."
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "Ready."@,
))]
pub(crate) const fn ready_body() -> &'static str {
    "Ready."
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "Draining."@,
))]
pub(crate) const fn draining_body() -> &'static str {
    "Draining."
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == available(probe, cancelled),
))]
pub(crate) fn is_available(probe: Probe, cancelled: bool) -> bool {
    match probe {
        Probe::Started | Probe::Alive => true,
        Probe::Ready => !cancelled,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if available { 200u16 } else { 503u16 },
))]
pub(crate) fn status(available: bool) -> u16 {
    if available { 200 } else { 503 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == text(probe, cancelled),
))]
pub(crate) fn body(probe: Probe, cancelled: bool) -> &'static str {
    match probe {
        Probe::Started => started_body(),
        Probe::Alive => alive_body(),
        Probe::Ready => if cancelled { draining_body() } else { ready_body() },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == if available(probe, cancelled) { 200u16 } else { 503u16 },
        out.1@ == text(probe, cancelled),
))]
pub(crate) fn response(probe: Probe, cancelled: bool) -> (u16, &'static str) {
    (status(is_available(probe, cancelled)), body(probe, cancelled))
}
