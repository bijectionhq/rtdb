//! The Replica settlement decision over the frozen shipments' buckets.
//!
//! [`answer`] is what `ReplicaSettlement::from_frozen_shipments` decides: a bucket whose escrow has not irreversibly
//! expired, or whose other issued material has not settled, keeps the answer pending, and so does a region still pending
//! or one unavailable since a time no outage starts at (`Timestamp::MIN` or `MAX`). Pending wins over any outage. Only
//! when both regions of every bucket report their tombstone and issued material settled is the answer settled;
//! otherwise some region is unavailable. The spec [`answer_of`] is Bijection's `replicaAnswer`
//! (`Bijection.Laws.Holds.Port.JointErasureRetirement`, B1 link gap 8), with an outage at an extreme read as `pending`
//! there; Verus area `key_state` checks [`answer`] against it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One region's outcome for a bucket, with an outage's start in microseconds (`RegionalSettlement`).
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
pub(crate) enum Regional {
    Pending,
    UnavailableSince(i64),
    Settled,
}

/// What the journal read of one registered bucket (`BucketSettlement`): its primary and secondary region, the escrow's
/// irreversible expiry and the other issued material.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
pub(crate) struct Facts {
    pub primary: Regional,
    pub secondary: Regional,
    pub escrow_expired: bool,
    pub issued_settled: bool,
}

/// The decision without the outages' starts, which the caller gathers for an unavailable answer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
pub(crate) enum Answer {
    Pending,
    Unavailable,
    Settled,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// A region that keeps the answer pending: one still pending, or one unavailable since an extreme time.
    pub(crate) open spec fn pending(region: Regional) -> bool {
        match region {
            Regional::Pending => true,
            Regional::UnavailableSince(since) => since == i64::MIN || since == i64::MAX,
            Regional::Settled => false,
        }
    }

    pub(crate) open spec fn settled(region: Regional) -> bool {
        region == Regional::Settled
    }

    /// A bucket that keeps the whole answer pending (Bijection `BucketSettlement.holds`).
    pub(crate) open spec fn holds(bucket: Facts) -> bool {
        !(bucket.escrow_expired && bucket.issued_settled) || pending(bucket.primary) || pending(bucket.secondary)
    }

    /// Bijection's `replicaAnswer`: pending when some bucket holds, settled when every region of every bucket is,
    /// unavailable otherwise.
    pub(crate) open spec fn answer_of(buckets: Seq<Facts>) -> Answer {
        if exists|i: int| 0 <= i < buckets.len() && holds(#[trigger] buckets[i]) {
            Answer::Pending
        } else if forall|i: int| 0 <= i < buckets.len() ==>
            settled((#[trigger] buckets[i]).primary) && settled(buckets[i].secondary) {
            Answer::Settled
        } else {
            Answer::Unavailable
        }
    }
}

impl Regional {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pending(*self)))]
    fn keeps_pending(&self) -> bool {
        match self {
            Regional::Pending => true,
            Regional::UnavailableSince(since) => *since == i64::MIN || *since == i64::MAX,
            Regional::Settled => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled(*self)))]
    fn is_settled(&self) -> bool {
        match self {
            Regional::Settled => true,
            Regional::Pending | Regional::UnavailableSince(_) => false,
        }
    }
}

/// The Replica answer over the frozen shipments' buckets, as [`answer_of`] states it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == answer_of(buckets@),
        out == Answer::Settled ==> forall|i: int| 0 <= i < buckets@.len() ==>
            (#[trigger] buckets@[i]).escrow_expired && buckets@[i].issued_settled
                && buckets@[i].primary == Regional::Settled && buckets@[i].secondary == Regional::Settled,
))]
pub(crate) fn answer(buckets: &[Facts]) -> Answer {
    let mut settled_so_far = true;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 <= i <= buckets@.len(),
            forall|j: int| 0 <= j < i ==> !holds(#[trigger] buckets@[j]),
            settled_so_far == (forall|j: int| 0 <= j < i ==>
                settled((#[trigger] buckets@[j]).primary) && settled(buckets@[j].secondary)),
        decreases buckets@.len() - i,
    ))]
    while i < buckets.len() {
        let bucket = buckets[i];
        if !(bucket.escrow_expired && bucket.issued_settled) || bucket.primary.keeps_pending()
            || bucket.secondary.keeps_pending()
        {
            #[cfg(verus_keep_ghost)]
            proof! { assert(holds(buckets@[i as int])); }
            return Answer::Pending;
        }
        settled_so_far = settled_so_far && bucket.primary.is_settled() && bucket.secondary.is_settled();
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(!exists|j: int| 0 <= j < buckets@.len() && holds(#[trigger] buckets@[j]));
    }
    if settled_so_far { Answer::Settled } else { Answer::Unavailable }
}
