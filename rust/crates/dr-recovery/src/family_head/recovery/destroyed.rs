//! The two witnesses of a destroyed recovery bucket: its expiry passed for certain, and then its keys went.
//!
//! Nothing else is in this module, so nothing else makes one of them. Destruction spends the first by value, and neither is
//! `Clone`.

use logkeeper_contract::{DeadlineVerdict, IrreversibleDeadline, OnlineBounds};
use rtdb_value::error::Result;

use rtdb_recovery_proof::{Bucket, cell::LiveBucket};
use crate::family_head::recovery::buckets::bucket_space;
use rtdb_keys::KeyRetirement;

/// A bucket whose fixed expiry has passed for certain, the only one whose keys may be destroyed.
#[must_use]
pub struct ExpiredBucket(Bucket);

impl ExpiredBucket {
    /// `live` as an expired bucket, once `now`, an online keeper round, ended its uncertainty at or past the expiry
    /// ([`DeadlineVerdict::Past`]). A round that straddles the expiry gives `None`, and a later one decides. No host clock
    /// takes part, because one that runs fast would destroy keys that still protect a live certificate. `Past` stays true,
    /// so the destruction needs no newer round.
    pub fn of(live: &LiveBucket, now: OnlineBounds) -> Option<Self> {
        match IrreversibleDeadline::at(live.bucket.expires_at.0).judge(now.into_bounded_interval()) {
            DeadlineVerdict::Past => Some(Self(live.bucket.clone())),
            DeadlineVerdict::NotYet | DeadlineVerdict::Undetermined => None,
        }
    }

    pub(super) fn bucket(&self) -> &Bucket {
        &self.0
    }

    /// Destroys the three generations of the bucket in its domain's key home, regional first.
    pub(super) async fn destroy(self, retirement: &KeyRetirement) -> Result<DestroyedBucket> {
        for generation in self.0.checked_generations()? {
            retirement.destroy_recovery_generation(bucket_space(generation.database), generation.number).await?;
        }
        Ok(DestroyedBucket(self.0))
    }
}

/// An expired bucket whose three generations are tombstoned in both key buckets, the only one the witness closes.
#[must_use]
pub struct DestroyedBucket(Bucket);

impl DestroyedBucket {
    pub fn bucket(&self) -> &Bucket {
        &self.0
    }

    #[cfg(test)]
    pub(super) fn for_test(bucket: Bucket) -> Self {
        Self(bucket)
    }
}
