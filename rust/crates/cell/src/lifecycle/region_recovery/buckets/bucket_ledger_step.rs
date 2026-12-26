//! Which bucket follows another, which one still takes certificates, and what an operator is told of overdue ones.
//!
//! `verification/verus/w20_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The overdue buckets of a pass.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Overdue {
    pub(super) oldest: i64,
    pub(super) buckets: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn older_of(one: i64, other: i64) -> i64 { if other < one { other } else { one } }

/// A full count stays full.
pub(super) open spec fn one_more(held: u64) -> u64 { if held < u64::MAX { (held + 1) as u64 } else { held } }

}

/// The epoch of the bucket that follows, `None` where the epochs are exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> epoch == u64::MAX,
        out matches Some(next) ==> next == epoch + 1,
))]
pub(super) fn next_epoch(epoch: u64) -> Option<u64> {
    if epoch < u64::MAX { Some(epoch + 1) } else { None }
}

/// Whether a bucket is settled with its database. An expired one ends meanwhile, and nothing is certified in it any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && !expired))]
pub(super) fn is_settled_with(same_database: bool, expired: bool) -> bool {
    same_database && !expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == older_of(held, found)))]
fn older(held: i64, found: i64) -> i64 {
    if found < held { found } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == one_more(held)))]
fn counted(held: u64) -> u64 {
    if held < u64::MAX { held + 1 } else { held }
}

/// What is told once a bucket that expired at `expires_at` is overdue as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held is None ==> out == (Overdue { oldest: expires_at, buckets: 1 }),
        held matches Some(told) ==> out == (Overdue { oldest: older_of(told.oldest, expires_at), buckets: one_more(told.buckets) }),
))]
pub(super) fn with_overdue(held: Option<Overdue>, expires_at: i64) -> Overdue {
    match held {
        None => Overdue { oldest: expires_at, buckets: 1 },
        Some(told) => Overdue { oldest: older(told.oldest, expires_at), buckets: counted(told.buckets) },
    }
}
