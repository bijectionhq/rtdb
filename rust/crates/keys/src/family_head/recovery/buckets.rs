//! The coordinates and key generations of certified recovery buckets.
//!
//! A database's recovery buckets of one class follow each other every class width: the bucket of epoch `e` covers
//! witnessed times `[(e - 1) · width, e · width)` and expires one class window after its start.
//! Each bucket owns three generations in the storage domain's key home, in a generation space of its own per database:
//! one per region of the Cell's pair (sorted by region name) and one escrow.
//! The space is disjoint from the database's dense token-key series, and its numbers are dense too: epoch `e` owns
//! `3e - 2`, `3e - 1` and `3e`.

use std::{num::NonZeroU64, sync::Arc};

use logkeeper_contract::{DeadlineVerdict, IrreversibleDeadline, OnlineBounds};
use rtdb_value::{
    coord::SpaceId,
    error::Result,
    timestamp::Timestamp,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Bucket, Generation, RegionalKey, Window, cell::LiveBucket, fault};
use crate::{KeyRetirement, KeyService, StorageDomain, names::KeyName};

const BUCKET_SPACE: &[u8] = b"rtdb.recovery-bucket-space/v1\0";

/// The key-home name of one recovery bucket generation.
pub fn generation_name(generation: Generation) -> KeyName {
    let mut digest = Sha256::new();
    digest.update(BUCKET_SPACE);
    digest.update(generation.database.as_bytes());
    KeyName { space: SpaceId(digest.finalize().into()), generation: generation.number }
}

fn epoch_generations(database: Uuid, epoch: NonZeroU64) -> Result<[Generation; 3]> {
    let last = epoch.get().checked_mul(3).ok_or_else(|| fault("Recovery bucket generations exhausted"))?;
    Ok([last - 2, last - 1, last].map(|number| Generation { database, number }))
}

impl Bucket {
    /// Creation, shipment, restore and destruction must all open the same three key-home names.
    pub(super) fn checked_generations(&self) -> Result<[Generation; 3]> {
        let [first, second] = &self.regional_keys;
        let expected = epoch_generations(self.database, self.epoch)?;
        if self.database.is_nil() || first.region.is_empty() || first.region >= second.region
            || [first.generation, second.generation, self.escrow] != expected
        {
            return Err(fault("Recovery bucket generations disagree with the database and epoch"));
        }
        Ok(expected)
    }
}

/// One retention class of recovery buckets for one storage domain and region pair.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BucketSchedule {
    domain: StorageDomain,
    class: String,
    window: Window,
    /// Strictly ordered by name.
    regions: [String; 2],
}

impl BucketSchedule {
    pub fn new(domain: StorageDomain, class: String, window: Window, regions: [String; 2]) -> Result<Self> {
        let [first, second] = &regions;
        if class.is_empty() || first.is_empty() || second.is_empty() || first == second
            || window.window_micros < window.width_micros
            || i64::try_from(window.window_micros.get()).is_err()
        {
            return Err(fault("A recovery bucket schedule needs a class, two distinct regions and a window at least its width"));
        }
        let mut regions = regions;
        regions.sort();
        Ok(Self { domain, class, window, regions })
    }

    pub fn window(&self) -> Window {
        self.window
    }

    /// The bucket of `database`'s family `founder` whose width covers the witnessed time `at`.
    pub fn covering(&self, database: Uuid, founder: Uuid, at: Timestamp) -> Result<Bucket> {
        let width = self.window.width_micros.get();
        let at = u64::try_from(at.0).map_err(|_| fault("A recovery bucket covers only times after the epoch"))?;
        self.at_epoch(database, founder, NonZeroU64::new(at / width + 1).ok_or_else(|| fault("Recovery bucket epoch exhausted"))?)
    }

    /// The bucket of epoch `epoch`.
    pub fn at_epoch(&self, database: Uuid, founder: Uuid, epoch: NonZeroU64) -> Result<Bucket> {
        let exhausted = || fault("Recovery bucket coordinates exhausted");
        let start = (epoch.get() - 1).checked_mul(self.window.width_micros.get()).ok_or_else(exhausted)?;
        let start = i64::try_from(start).map_err(|_| exhausted())?;
        let window = i64::try_from(self.window.window_micros.get()).map_err(|_| exhausted())?;
        let expires_at = start.checked_add(window).ok_or_else(exhausted)?;
        let [first_key, second_key, escrow] = epoch_generations(database, epoch)?;
        let [first, second] = &self.regions;
        Ok(Bucket {
            domain: self.domain.as_str().to_owned(),
            database,
            founder,
            class: self.class.clone(),
            epoch,
            start: Timestamp(start),
            expires_at: Timestamp(expires_at),
            regional_keys: [
                RegionalKey { region: first.clone(), generation: first_key },
                RegionalKey { region: second.clone(), generation: second_key },
            ],
            escrow,
        })
    }
}

/// A bucket whose fixed expiry has passed for certain, the only one whose keys may be destroyed.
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
}

/// An expired bucket whose three generations are tombstoned in both key buckets, the only one the witness closes.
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

/// Creates and destroys a recovery bucket's three generations in the storage domain's key home.
/// Creation returns once both key buckets hold every generation; destruction once both hold every tombstone.
pub struct BucketGenerations {
    domain: StorageDomain,
    retirement: Arc<KeyRetirement>,
}

impl BucketGenerations {
    pub fn new(domain: StorageDomain, retirement: Arc<KeyRetirement>) -> Self {
        Self { domain, retirement }
    }

    fn service(&self) -> &Arc<dyn KeyService> {
        self.retirement.service()
    }

    fn generations(&self, bucket: &Bucket) -> Result<[Generation; 3]> {
        if bucket.domain != self.domain.as_str() {
            return Err(fault("Recovery bucket generations belong to another storage domain"));
        }
        bucket.checked_generations()
    }

    /// Create the bucket's generations in series order. An existing live generation is adopted, so a retry completes
    /// an interrupted creation; a destroyed one refuses, so a closed bucket never comes back.
    pub async fn create(&self, bucket: &Bucket) -> Result<()> {
        for generation in self.generations(bucket)? {
            self.service().create(generation_name(generation)).await?;
        }
        Ok(())
    }

    /// Destroy the bucket's generations, regional first. A retry finishes a destruction an earlier pass left undone.
    pub async fn destroy(&self, ExpiredBucket(bucket): ExpiredBucket) -> Result<DestroyedBucket> {
        for generation in self.generations(&bucket)? {
            self.retirement.destroy_generation(generation_name(generation)).await?;
        }
        Ok(DestroyedBucket(bucket))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schedule() -> BucketSchedule {
        BucketSchedule::new(
            StorageDomain::new("domain").unwrap(),
            "standard".into(),
            Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(40).unwrap() },
            ["west".into(), "east".into()],
        ).unwrap()
    }

    #[test]
    fn consecutive_buckets_tile_witnessed_time_with_dense_disjoint_generations() {
        let (database, founder) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let schedule = schedule();
        let first = schedule.covering(database, founder, Timestamp(0)).unwrap();
        assert_eq!((first.epoch.get(), first.start, first.expires_at), (1, Timestamp(0), Timestamp(40)));
        assert_eq!(schedule.covering(database, founder, Timestamp(9)).unwrap(), first);
        let second = schedule.covering(database, founder, Timestamp(10)).unwrap();
        assert_eq!((second.epoch.get(), second.start), (2, Timestamp(10)));
        assert_eq!(first.regional_keys.each_ref().map(|key| key.region.as_str()), ["east", "west"]);
        let numbers = |bucket: &Bucket| [bucket.regional_keys[0].generation.number, bucket.regional_keys[1].generation.number, bucket.escrow.number];
        assert_eq!(numbers(&first), [1, 2, 3]);
        assert_eq!(numbers(&second), [4, 5, 6]);
        first.check(schedule.window(), first.start).unwrap();
        second.check(schedule.window(), Timestamp(19)).unwrap();
        assert!(schedule.covering(database, founder, Timestamp(-1)).is_err());
    }

    #[test]
    fn a_bucket_is_expired_only_on_a_round_that_ended_at_or_past_its_expiry() {
        use crate::family_head::recovery::cell::keeper_rounds::round_at;
        let schedule = schedule();
        let bucket = schedule.covering(Uuid::from_u128(1), Uuid::from_u128(2), Timestamp(0)).unwrap();
        let live = LiveBucket { bucket, window: schedule.window(), restorable_floor: 0 };
        assert!(ExpiredBucket::of(&live, round_at(39)).is_none());
        assert!(ExpiredBucket::of(&live, round_at(40)).is_some());
        let straddling = logkeeper_contract::quorum_online_bounds(
            &[40], 0, 0, logkeeper_contract::ClockBounds { max_behind_us: 10, max_ahead_us: 10, max_rate_ppm: 0 },
        ).unwrap();
        assert!(straddling.earliest_end_us() < 40 && straddling.latest_begin_us() >= 40);
        assert!(ExpiredBucket::of(&live, straddling).is_none(), "a round that may have ended before the expiry destroys nothing");
    }

    #[test]
    fn a_repeated_region_or_a_sibling_epochs_keys_cannot_discharge_a_bucket() {
        let first = schedule().at_epoch(Uuid::from_u128(1), Uuid::from_u128(2), NonZeroU64::MIN).unwrap();
        let mut repeated = first.clone();
        repeated.regional_keys[1].generation = first.regional_keys[0].generation;
        assert!(repeated.checked_generations().is_err());
        assert!(Bucket { epoch: NonZeroU64::new(2).unwrap(), ..first }.checked_generations().is_err());
    }

    #[test]
    fn bucket_generations_live_outside_the_token_key_series() {
        let generation = Generation { database: Uuid::from_u128(1), number: 1 };
        let catalog = SpaceId::catalog(rtdb_value::coord::DatabaseId(generation.database.into_bytes()));
        assert_ne!(generation_name(generation).space, catalog);
        assert_ne!(generation_name(generation).space, generation_name(Generation { database: Uuid::from_u128(2), number: 1 }).space);
    }

    #[test]
    fn a_schedule_refuses_one_region_or_a_window_shorter_than_its_width() {
        let window = Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(5).unwrap() };
        assert!(BucketSchedule::new(StorageDomain::new("d").unwrap(), "c".into(), window, ["a".into(), "b".into()]).is_err());
        let window = Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(10).unwrap() };
        assert!(BucketSchedule::new(StorageDomain::new("d").unwrap(), "c".into(), window, ["a".into(), "a".into()]).is_err());
    }
}
