//! The coordinates of one recovery bucket: whose data it seals, for which time, and the generations of its keys.

use std::num::NonZeroU64;

use rtdb_domain::storage_domain::StorageDomain;
use rtdb_value::{error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{bucket_step::{self, Admission}, errors::RECOVERY_UNSETTLED, fault, recovery_step};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Generation {
    pub database: Uuid,
    pub number: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Bucket {
    pub domain: String,
    pub database: Uuid,
    pub founder: Uuid,
    pub class: String,
    pub epoch: NonZeroU64,
    pub start: Timestamp,
    pub expires_at: Timestamp,
    pub regional_keys: [RegionalKey; 2],
    pub escrow: Generation,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RegionalKey {
    pub region: String,
    pub generation: Generation,
}

/// Immutable policy read for the bucket's named class and format epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Window {
    pub width_micros: NonZeroU64,
    pub window_micros: NonZeroU64,
}

impl Bucket {
    fn term(&self, policy: Window) -> Result<bucket_step::Term> {
        bucket_step::term(self.start.0, policy.width_micros.get(), policy.window_micros.get()).ok_or_else(invalid_bucket)
    }

    pub fn end(&self, policy: Window) -> Result<Timestamp> {
        Ok(Timestamp(self.term(policy)?.end))
    }

    pub fn check(&self, policy: Window, at: Timestamp) -> Result<()> {
        StorageDomain::new(self.domain.as_str())?;
        self.checked_generations()?;
        let term = self.term(policy)?;
        if !recovery_step::bucket_fields_valid(
            self.founder.is_nil(),
            self.class.is_empty(),
            self.expires_at.0 == term.expires_at,
            at.0,
            term.start,
            term.end,
        ) {
            return Err(invalid_bucket());
        }
        Ok(())
    }

    /// Creation, shipment, restore and destruction must all open the same three key-home names.
    pub fn checked_generations(&self) -> Result<[Generation; 3]> {
        let [first, second] = &self.regional_keys;
        let coordinates = |generation: Generation| (generation.database.as_u128(), generation.number);
        match bucket_step::generations_match(
            self.database.as_u128(), first.region.len(), first.region < second.region, self.epoch.get(),
            coordinates(first.generation), coordinates(second.generation), coordinates(self.escrow),
        ) {
            bucket_step::GenerationCheck::Exhausted => Err(fault("Recovery bucket generations exhausted")),
            bucket_step::GenerationCheck::Mismatch => Err(fault("Recovery bucket generations disagree with the database and epoch")),
            bucket_step::GenerationCheck::Matched => Ok([first.generation, second.generation, self.escrow]),
        }
    }
}

impl Window {
    /// The class bound while both regions are available. An outage gives no finite bound.
    pub fn available_region_settlement_bound(self, deletion_micros: NonZeroU64) -> Result<u64> {
        recovery_step::settlement_bound_micros(
            self.window_micros.get(),
            self.width_micros.get(),
            deletion_micros.get(),
        )
        .ok_or_else(invalid_bucket)
    }
}

pub fn check_live_bucket(expected: &Bucket, actual: &Bucket, window: Window, now: Timestamp) -> Result<()> {
    if actual != expected {
        return Err(fault("Recovery authority opened a different bucket"));
    }
    expected.check(window, expected.start)?;
    match bucket_step::admission(expected.start.0, expected.expires_at.0, now.0) {
        Admission::Open => Ok(()),
        Admission::TooEarly => {
            Err(Anomaly::from_code(RECOVERY_UNSETTLED, "Recovery requires an admission time in the bucket's lifetime"))
        }
        Admission::Expired => {
            Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::KeyExpired).code(), "The recovery bucket has expired"))
        }
    }
}

fn invalid_bucket() -> Anomaly { fault("Invalid recovery bucket coordinates or policy") }
