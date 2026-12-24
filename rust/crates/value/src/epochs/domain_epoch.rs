//! The epochs of one domain, and the change that advances them.
//!
//! `verification/verus/domain_epoch` mounts this file.

#![allow(unexpected_cfgs)]

use super::advance_step::{DomainAdvance, advance_buckets, beyond, every, joined, next_epoch, single};
#[cfg(verus_keep_ghost)]
use super::advance_step::{named, raise, reaches};
use crate::domain::{DomainBucket, DomainShape};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The epochs of one domain.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DomainEpoch {
    Whole(u64),
    /// One epoch for each of [`crate::domain::DOMAIN_BUCKETS`] buckets.
    Partitioned(Box<[u64; 64]>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The epoch of bucket `at`. A whole domain has one for them all.
pub open spec fn epoch_at(epoch: DomainEpoch, at: u8) -> u64 {
    match epoch {
        DomainEpoch::Whole(epoch) => epoch,
        DomainEpoch::Partitioned(buckets) => (*buckets)@[at as int],
    }
}

proof fn all_and_none(at: u8)
    requires at < 64,
    ensures named(u64::MAX, at), !named(0u64, at),
{
    let shift = at as u64;
    assert(u64::MAX == 0xffff_ffff_ffff_ffffu64);
    assert((0xffff_ffff_ffff_ffffu64 >> shift) & 1u64 == 1u64 && (0u64 >> shift) & 1u64 == 0u64) by (bit_vector) requires shift < 64u64;
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DomainEpoch {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Partitioned) == (shape is Partitioned),
        forall|at: u8| at < 64 ==> #[trigger] epoch_at(out, at) == 0,
    ))]
    pub(super) fn zero(shape: DomainShape) -> Self {
        match shape {
            DomainShape::Whole => Self::Whole(0),
            DomainShape::Partitioned => Self::Partitioned(Box::new([0u64; 64])),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Partitioned) == (self is Partitioned)))]
    pub fn shape(&self) -> DomainShape {
        match self {
            Self::Whole(_) => DomainShape::Whole,
            Self::Partitioned(_) => DomainShape::Partitioned,
        }
    }

    /// A whole domain's epoch; `None` for a partitioned one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (self is Whole),
        out matches Some(epoch) ==> *self == DomainEpoch::Whole(epoch),
    ))]
    pub fn whole(&self) -> Option<u64> { if let Self::Whole(epoch) = self { Some(*epoch) } else { None } }

    /// A partitioned domain's epoch of `bucket`; `None` for a whole one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (self is Partitioned),
        out matches Some(epoch) ==> epoch == epoch_at(*self, bucket.at()),
    ))]
    pub fn bucket(&self, bucket: DomainBucket) -> Option<u64> {
        if let Self::Partitioned(buckets) = self { Some(epoch_of(buckets, bucket)) } else { None }
    }

    /// Advances what `advance` names. An advance of the other shape, which the decision's declaration check rules out,
    /// advances the whole domain, so a mismatch can only invalidate more.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        (*final(self) is Partitioned) == (*old(self) is Partitioned),
        forall|at: u8| at < 64 ==> (#[trigger] epoch_at(*final(self), at)) as nat
            == raise(epoch_at(*old(self), at) as nat, *old(self) is Whole || reaches(Some(advance), at)),
    ))]
    pub(super) fn advance(&mut self, advance: DomainAdvance) {
        match self {
            Self::Whole(epoch) => *epoch = next_epoch(*epoch, true),
            Self::Partitioned(buckets) => advance_buckets(buckets, advance.buckets()),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == buckets@[bucket.at() as int]))]
pub(super) fn epoch_of(buckets: &[u64; 64], bucket: DomainBucket) -> u64 { buckets[bucket.index()] }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DomainAdvance {
    /// The advance of every epoch of a domain of `shape`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Partitioned) == (shape is Partitioned),
        forall|at: u8| at < 64 ==> #[trigger] reaches(Some(out), at),
    ))]
    pub fn all(shape: DomainShape) -> Self { every(matches!(shape, DomainShape::Partitioned)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Partitioned,
        forall|at: u8| at < 64 ==> (#[trigger] reaches(Some(out), at) <==> at == bucket.at()),
    ))]
    pub fn bucket(bucket: DomainBucket) -> Self { Self::Partitioned { buckets: single(bucket.number()) } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Partitioned) == (self is Partitioned)))]
    pub fn shape(self) -> DomainShape {
        match self {
            Self::Whole => DomainShape::Whole,
            Self::Partitioned { .. } => DomainShape::Partitioned,
        }
    }

    /// The buckets of a partitioned domain that it advances.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|at: u8| at < 64 ==> (#[trigger] named(out, at) <==> reaches(Some(self), at)),
    ))]
    fn buckets(self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { assert forall|at: u8| at < 64 implies #[trigger] named(u64::MAX, at) by { all_and_none(at); } }
        match self {
            Self::Partitioned { buckets } => buckets,
            Self::Whole => u64::MAX,
        }
    }

    /// What either advances, in the shape of `self`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Partitioned) == (self is Partitioned),
        forall|at: u8| at < 64 ==>
            (#[trigger] reaches(Some(out), at) <==> reaches(Some(self), at) || reaches(Some(other), at)),
    ))]
    pub(super) fn union(self, other: Self) -> Self {
        match self {
            Self::Whole => Self::Whole,
            Self::Partitioned { buckets } => Self::Partitioned { buckets: joined(buckets, other.buckets()) },
        }
    }

    /// What `self` advances that `other` did not already, `None` when nothing. A whole advance beside buckets stays whole.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|at: u8| at < 64 && reaches(Some(self), at) && !reaches(Some(other), at) ==> #[trigger] reaches(out, at),
        (self is Partitioned) == (other is Partitioned) ==>
            forall|at: u8| at < 64 && #[trigger] reaches(out, at) ==> reaches(Some(self), at) && !reaches(Some(other), at),
        out matches Some(fresh) ==> (fresh is Partitioned) == (self is Partitioned),
    ))]
    pub(super) fn without(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Partitioned { buckets: left }, Self::Partitioned { buckets: right }) => {
                let fresh = beyond(left, right);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|at: u8| at < 64 && fresh == 0 implies !(#[trigger] named(left, at) && !named(right, at)) by {
                        all_and_none(at);
                        assert(named(fresh, at) <==> named(left, at) && !named(right, at));
                    }
                }
                if fresh != 0 { Some(Self::Partitioned { buckets: fresh }) } else { None }
            }
            (_, Self::Whole) => None,
            (Self::Whole, Self::Partitioned { .. }) => Some(Self::Whole),
        }
    }
}
