//! Where each point of one publication went: a destination took it, it failed, or it is still to send.
//!
//! `verification/verus/w26_c06_steps` mounts this file with `otlp_step`, whose rules it follows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::otlp_step;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) struct Ledger {
    pub(super) exported: u64,
    pub(super) failed: u64,
    pub(super) remaining: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The points of the publication. No step changes it, so none is lost or counted twice.
pub(super) open spec fn points(ledger: Ledger) -> int { ledger.exported + ledger.failed + ledger.remaining }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    points(out) == rows,
    out.remaining == rows,
))]
pub(super) fn opened(rows: usize) -> Ledger {
    Ledger { exported: 0, failed: 0, remaining: rows as u64 }
}

/// After a destination answered a batch of `count` points and rejected `rejected` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count <= held.remaining,
        points(*held) <= u64::MAX,
    ensures
        points(out) == points(*held),
        out.failed == held.failed + otlp_step::refused(count, rejected),
        out.remaining == held.remaining - count,
))]
pub(super) fn settled(held: &Ledger, count: u64, rejected: u64) -> Ledger {
    let (exported, failed) = otlp_step::delivered(count, rejected);
    Ledger {
        exported: held.exported + exported,
        failed: held.failed + failed,
        remaining: otlp_step::left_after(held.remaining, count),
    }
}

/// After a failure that ends the publication. What was not sent fails with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires points(*held) <= u64::MAX,
    ensures
        points(out) == points(*held),
        out.exported == held.exported,
        out.remaining == 0,
))]
pub(super) fn abandoned(held: &Ledger) -> Ledger {
    Ledger { exported: held.exported, failed: held.failed + held.remaining, remaining: 0 }
}

/// The exported and the failed points that one step added.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        before.exported <= after.exported,
        before.failed <= after.failed,
    ensures
        before.exported + out.0 == after.exported,
        before.failed + out.1 == after.failed,
))]
pub(super) fn gained(before: &Ledger, after: &Ledger) -> (u64, u64) {
    (after.exported - before.exported, after.failed - before.failed)
}
