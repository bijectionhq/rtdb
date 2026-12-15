//! The recovery authority over the witness's live generation journal and exposure registers.
//!
//! The witness decides bucket admission, witnessed time and exposure. Key material and committed tenure, state and
//! closure evidence come from their own authorities through [`RecoveryKeys`] and [`CommittedEvidence`].

use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{ExposureRecord, RecoveryWitness};
use crate::{
    DataKey, StorageDomain,
    errors::KEY_HOME,
    family_head::{
        FamilyAddress, FamilyHeader, FamilyWitnessRead,
        recovery::{
            Bucket, ClosureReplay, CommittedRecoveryState, EligibleBucket, Exposure, Generation, IssuerMark,
            RecoveryAuthority, RecoveryExposure, RegionalKey, Tenure, check_live_bucket, fault, invalid_bucket,
        },
    },
};

/// Opens one regional generation of a bucket key from the key home, after the witness admitted the live bucket.
#[async_trait]
pub trait RecoveryKeys: Send + Sync {
    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<DataKey>;
}

/// Committed writer tenure, family state and closure intervals, read from their own authenticated authorities.
#[async_trait]
pub trait CommittedEvidence: Send + Sync {
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64) -> Result<Tenure>;
    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState>;
    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>>;
}

/// One Cell's recovery authority in one region: the witness admits each bucket opening before the key is issued.
pub struct WitnessRecoveryAuthority {
    witness: Arc<RecoveryWitness>,
    cell: String,
    region: String,
    keys: Arc<dyn RecoveryKeys>,
    evidence: Arc<dyn CommittedEvidence>,
}

impl WitnessRecoveryAuthority {
    pub fn new(
        witness: Arc<RecoveryWitness>, cell: String, region: String, keys: Arc<dyn RecoveryKeys>,
        evidence: Arc<dyn CommittedEvidence>,
    ) -> Self {
        Self { witness, cell, region, keys, evidence }
    }

    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<EligibleBucket> {
        let (live, witnessed_now) = self.witness.live_bucket(&self.cell, bucket).await?;
        let key = self.keys.open(bucket, generation).await?;
        Ok(EligibleBucket {
            bucket: live.bucket,
            window: live.window,
            witnessed_now,
            signed_restorable_floor: live.restorable_floor,
            key,
        })
    }

    async fn family_tip(&self, bucket: &Bucket) -> Result<Option<crate::family_head::HeadIdentity>> {
        let family = FamilyAddress { domain: StorageDomain::new(bucket.domain.as_str())?, founder: bucket.founder };
        FamilyWitnessRead::read_index(self.witness.as_ref(), &family).await
    }
}

#[async_trait]
impl RecoveryAuthority for WitnessRecoveryAuthority {
    async fn eligible_bucket(&self, bucket: &Bucket) -> Result<EligibleBucket> {
        let regional = bucket.regional_keys.iter().find(|key| key.region == self.region).ok_or_else(invalid_bucket)?;
        self.open(bucket, regional.generation).await
    }

    async fn open_regional_bucket(&self, bucket: &Bucket, region: &RegionalKey) -> Result<EligibleBucket> {
        if !bucket.regional_keys.contains(region) {
            return Err(invalid_bucket());
        }
        self.open(bucket, region.generation).await
    }

    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64) -> Result<Tenure> {
        self.evidence.tenure(bucket, epoch).await
    }

    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState> {
        self.evidence.committed_state(header).await
    }

    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>> {
        self.evidence.closure_interval(base, target).await
    }

    /// Compare the settled fence and live reader, the live bucket and floor and the observed family head, register
    /// the exposure, then confirm the family head did not move across the registration.
    async fn register_exposure(&self, exposure: RecoveryExposure<'_>) -> Result<Exposure> {
        let RecoveryExposure { cut, region, fence, observed_family, replacement } = exposure;
        if fence.loss.source_cell != self.cell || replacement == Uuid::nil() || !cut.bucket.regional_keys.contains(region) {
            return Err(fault("Recovery exposure names another Cell, region or replacement"));
        }
        let view = self.witness.view(&self.cell).await?;
        if view.fence.as_ref() != Some(fence) {
            return Err(Anomaly::from_code(KEY_HOME, "Recovery exposure needs the settled writer fence"));
        }
        fence.admit_reader(view.now)?;
        let live = view.live_buckets.iter().find(|live| live.bucket == cut.bucket).ok_or_else(|| Anomaly::from_code(
            rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired).code(),
            "The certified recovery generation is not live",
        ))?;
        check_live_bucket(&cut.bucket, &live.bucket, live.window, view.now)?;
        if cut.covered_position < live.restorable_floor {
            return Err(Anomaly::from_code(
                rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutRetired).code(),
                "Recovery exposure precedes the restorable floor",
            ));
        }
        if self.family_tip(&cut.bucket).await? != Some(observed_family) {
            return Ok(Exposure::HeadChanged);
        }
        self.witness.register_exposure_record(ExposureRecord {
            cut: cut.clone(),
            region: region.region.clone(),
            fence: fence.clone(),
            observed_family,
            replacement,
        }).await?;
        if self.family_tip(&cut.bucket).await? != Some(observed_family) {
            return Ok(Exposure::HeadChanged);
        }
        Ok(Exposure::Registered)
    }
}
