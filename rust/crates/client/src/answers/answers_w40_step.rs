//! Which replies signal a transient writer change and when the observed table versions meet expectations.
//!
//! `verification/verus/w40_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the versions that a read expected meet those of its page.
pub(super) enum Versions<E, T> {
    /// There is nothing to compare.
    Unasked,
    Compare(E, T),
    Broken,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn met<E, T>(expected: Option<E>, checks: bool, told: Option<T>) -> Versions<E, T> {
    match (expected, told) {
        (None, None) => Versions::Unasked,
        (Some(_), None) => if checks { Versions::Broken } else { Versions::Unasked },
        (Some(expected), Some(told)) => Versions::Compare(expected, told),
        (None, Some(_)) => Versions::Broken,
    }
}

}

/// What to do with the versions of a page. `checks` says that the read expected one at least.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == met(expected, checks, told)))]
pub(super) fn versions<E, T>(expected: Option<E>, checks: bool, told: Option<T>) -> Versions<E, T> {
    match expected {
        Some(expected) => match told {
            Some(told) => Versions::Compare(expected, told),
            None => if checks { Versions::Broken } else { Versions::Unasked },
        },
        None => match told {
            Some(_) => Versions::Broken,
            None => Versions::Unasked,
        },
    }
}

/// Whether every checked version is the expected one. `tables` counts the tables with another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!catalog && !erasure && tables == 0)))]
pub(super) fn is_unchanged(catalog: bool, erasure: bool, tables: usize) -> bool {
    !catalog && !erasure && tables == 0
}

/// Whether a `whole` page is a reply to the request as it was sent: it reports no work, and the request had one query for each ask.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (whole && work == 0 && queries == asks)))]
pub(super) fn answers_request(whole: bool, work: usize, queries: usize, asks: usize) -> bool {
    whole && work == 0 && queries == asks
}

/// The part of an anomaly kind that identifies a change of writer.
pub(super) enum Writer {
    Fenced,
    Redirected,
    WakePressure,
    Gone { held: bool },
    Other,
}

/// A writer notice can arrive directly or as a forwarded Busy code.
/// A retirement without a notice needs a physical scope on the wire or in the decoded anomaly.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (scoped_retirement || stale || parking || forwarded || writer is Fenced || writer is Redirected
        || writer is WakePressure || writer == (Writer::Gone { held: true })),
))]
pub(super) fn retry_writer(writer: Writer, scoped_retirement: bool, stale: bool, parking: bool, forwarded: bool) -> bool {
    if scoped_retirement || stale || parking || forwarded {
        return true;
    }
    match writer {
        Writer::Fenced | Writer::Redirected | Writer::WakePressure => true,
        Writer::Gone { held } => held,
        Writer::Other => false,
    }
}
