//! The recovery authority over the witness's live generation journal and exposure registers.
//!
//! The witness decides bucket admission, witnessed time and exposure. Key material and committed tenure, state and
//! closure evidence come from their own authorities through [`RecoveryKeys`] and [`CommittedEvidence`].

use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::{ExposureRecord, RecoveryWitness};
use keyhome::Key32;

use crate::{
    BucketKeyService, DataKey, StorageDomain,
    keyrings::LineageSecrets,
    names::LineageId,
    errors::KEY_HOME,
    family_head::{
        FamilyAddress, FamilyHeader, FamilyWitnessRead,
        recovery::{
            family_state::RegionalFamilyMaterial,
            Bucket, ClosureReplay, CommittedRecoveryState, EligibleBucket, Exposure, Generation, IssuerMark,
            LineageKey, RecoveryAuthority, RecoveryExposure, RegionalKey, Tenure, canonical, check_live_bucket, fault,
            invalid_bucket,
        },
    },
};

/// Opens recovery key material from the key home of the bucket's storage domain in this process's region, after the
/// witness admitted the live bucket.
#[async_trait]
pub trait RecoveryKeys: Send + Sync {
    /// The bucket key derived from one of the bucket's two regional generations, never its escrow.
    /// Every generation is mirrored to both key buckets, so the source seals each region's copy under that region's
    /// generation, and destroying one regional generation erases that region's copy alone.
    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<DataKey>;

    /// The source fork family's lineage key (the family `bucket.founder` founded), read from this region's key replica
    /// bucket and unwrapped through the domain key's regional replica, for the replacement to re-wrap under its own
    /// key home: a regional replacement inherits the source lineage.
    async fn source_lineage(&self, bucket: &Bucket) -> Result<Key32>;
}

const BUCKET_KEY: &[u8] = b"rtdb.recovery-bucket-key/v1";

/// The production [`RecoveryKeys`]: the domain's generation service and lineage keys as opened in one region, whose
/// primary medium is that region's key bucket under the domain key's regional replica.
/// It opens either regional generation of its own domain's buckets from that medium: the source Cell seals the partner
/// region's copy under the partner's generation, and the partner opens its own.
pub struct KeyHomeRecoveryKeys {
    region: String,
    generations: Arc<BucketKeyService>,
    lineages: Arc<LineageSecrets>,
}

impl KeyHomeRecoveryKeys {
    pub fn new(region: String, generations: Arc<BucketKeyService>, lineages: Arc<LineageSecrets>) -> Result<Self> {
        if region.is_empty() {
            return Err(fault("Recovery keys need their region"));
        }
        Ok(Self { region, generations, lineages })
    }

    fn require_domain(&self, bucket: &Bucket) -> Result<()> {
        if bucket.domain != self.generations.domain().as_str() {
            return Err(fault("Recovery keys open only their own storage domain's buckets"));
        }
        Ok(())
    }
}

#[async_trait]
impl RecoveryKeys for KeyHomeRecoveryKeys {
    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<DataKey> {
        self.require_domain(bucket)?;
        if !bucket.regional_keys.iter().any(|key| key.generation == generation) {
            return Err(invalid_bucket());
        }
        let name = super::super::buckets::generation_name(generation);
        let binding = canonical(BUCKET_KEY, bucket)?;
        Ok(self.generations.derived_key(name, BUCKET_KEY, &binding).await?)
    }

    async fn source_lineage(&self, bucket: &Bucket) -> Result<Key32> {
        self.require_domain(bucket)?;
        self.lineages.key(LineageId(bucket.founder.into_bytes())).await.map_err(|error| Anomaly::from_code(
            KEY_HOME, format!("The recovery region gives no source lineage key: {error}"),
        ))
    }
}

/// Committed writer tenure, family state and closure intervals, read from their own authenticated authorities.
#[async_trait]
pub trait CommittedEvidence: Send + Sync {
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64) -> Result<Tenure>;
    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState>;
    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>>;
}

/// The keeper-authenticated writer tenure contract, which the Logkeeper segment signer supplies.
/// One port carries both halves: the tenure every reader checks a certificate signature against, and the signer of
/// this process's own serving tenure that signs the certificates its Cell ships.
#[async_trait]
pub trait WriterTenures: Send + Sync {
    /// The keeper-authenticated half-open position interval and signing key of `bucket`'s database at `epoch`.
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64) -> Result<Tenure>;
    /// The signer of `database`'s writer tenure `epoch` held by this process. Refuses a tenure it does not hold.
    async fn signer(&self, database: Uuid, epoch: NonZeroU64) -> Result<Arc<dyn rtdb_crypto::Signer>>;
}

/// The production [`CommittedEvidence`]: writer tenure from [`WriterTenures`], and committed family state and closure
/// intervals from this region's family material, so a partner reads them with its own region alone.
pub struct MaterialEvidence {
    tenures: Arc<dyn WriterTenures>,
    material: Arc<RegionalFamilyMaterial>,
}

impl MaterialEvidence {
    pub fn new(tenures: Arc<dyn WriterTenures>, material: Arc<RegionalFamilyMaterial>) -> Self {
        Self { tenures, material }
    }
}

#[async_trait]
impl CommittedEvidence for MaterialEvidence {
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64) -> Result<Tenure> {
        self.tenures.tenure(bucket, epoch).await
    }

    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState> {
        Ok(self.material.state(header.family(), header.state_root()).await?.recovery_state())
    }

    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>> {
        self.material.closure_interval(base, target).await
    }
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

    /// The source lineage key, only while the witness holds the settled fence of an admitted loss and the bucket is
    /// still live: a serving source never hands its lineage to a partner.
    pub async fn source_lineage(&self, bucket: &Bucket) -> Result<Key32> {
        let view = self.witness.view(&self.cell).await?;
        let fence = view.fence.as_ref()
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The source lineage opens only behind a settled writer fence"))?;
        fence.admit_reader(view.now)?;
        self.witness.live_bucket(&self.cell, bucket).await?;
        self.keys.source_lineage(bucket).await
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

    async fn inherited_lineage(&self, bucket: &Bucket) -> Result<LineageKey> {
        Ok(LineageKey::new(bucket.founder, self.source_lineage(bucket).await?))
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
