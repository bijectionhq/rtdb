//! The recovery authority over the witness's live generation journal and exposure registers.
//!
//! The witness decides bucket admission, witnessed time and exposure. Key material and committed tenure, state and
//! closure evidence come from their own authorities through [`RecoveryKeys`] and [`CommittedEvidence`].

use rtdb_value::error::public;
use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use rtdb_domain::time::TimeWindow;
use rtdb_value::error::{Anomaly, Result};
use rtdb_keys::{errors::KEY_HOME, DataKey, keyrings::LineageKey};
#[cfg(feature = "key-home")]
use rtdb_keys::keyrings::{lineage_error, custody_error};
use rtdb_recovery_proof::cell::cell_step;

use super::{ExposureRecord, RecoveryWitness, authority_step};

#[cfg(feature = "key-home")]
use rtdb_keys::{
    BucketKeyService, Medium, RegionalGenerations, keyrings::{LineageSecrets, ReplicaLineageKeys},
};
use crate::{
    family_head::{FamilyAddress, FamilyHeader, FamilyWitnessRead, recovery::{cell::admit_reader, family_state::RegionalFamilyMaterial, ClosureReplay, CommittedRecoveryState, EligibleBucket, Exposure, RecoveryAuthority, RecoveryExposure, Tenure, fault, invalid_bucket}},
};
use rtdb_recovery_proof::{Bucket, Generation, IssuerMark, RegionalKey, check_live_bucket};
use rtdb_domain::storage_domain::StorageDomain;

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
    async fn source_lineage(&self, bucket: &Bucket) -> Result<LineageKey>;
}

#[cfg(feature = "key-home")]
const BUCKET_KEY: &[u8] = b"rtdb.recovery-bucket-key/v1";

/// The serving Cell's [`RecoveryKeys`]: the domain's generation service and lineage keys as opened in one region, whose
/// primary medium is that region's key bucket under the domain key's regional replica.
/// It opens either regional generation of its own domain's buckets from that medium: the source Cell seals the partner
/// region's copy under the partner's generation, and the partner opens its own.
#[cfg(feature = "key-home")]
pub struct KeyHomeRecoveryKeys {
    region: String,
    generations: Arc<BucketKeyService>,
    lineages: Arc<LineageSecrets>,
}

#[cfg(feature = "key-home")]
impl KeyHomeRecoveryKeys {
    pub fn new(region: String, generations: Arc<BucketKeyService>, lineages: Arc<LineageSecrets>) -> Result<Self> {
        if !authority_step::named_region(region.len()) {
            return Err(fault("Recovery keys need their region"));
        }
        Ok(Self { region, generations, lineages })
    }
}

#[cfg(feature = "key-home")]
#[async_trait]
impl RecoveryKeys for KeyHomeRecoveryKeys {
    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<DataKey> {
        let (name, binding) = bucket_key(self.generations.domain(), bucket, generation)?;
        Ok(self.generations.derived_key(name, BUCKET_KEY, &binding).await?)
    }

    async fn source_lineage(&self, bucket: &Bucket) -> Result<LineageKey> {
        require_domain(self.generations.domain(), bucket)?;
        self.lineages.opened_for_recovery(bucket.founder).await.map_err(|error| lineage_error(bucket.founder, error))
    }
}

/// The partner's [`RecoveryKeys`] for a lost source domain: its generations and lineage keys as the recovery region
/// alone holds them, read only, so they open after the source's serving region is lost.
///
/// - Generations come from [`RegionalGenerations`]: the source domain's key bucket in this region under the domain
///   key's regional replica. Every generation is mirrored to both key buckets, so this opens the bucket's regional
///   generation of this region, as the serving Cell sealed this region's copy under it.
/// - The source lineage comes from [`ReplicaLineageKeys`]: the domain's key-home replica bucket in this region read
///   through `ReplicaLineageKeys`, never the two-bucket key home, which cannot open once the primary's region is
///   lost.
/// - Neither reader can write, settle or serve: nothing here creates, adopts or destroys a key.
#[cfg(feature = "key-home")]
pub struct ReplicaRecoveryKeys {
    region: String,
    generations: RegionalGenerations,
    lineages: ReplicaLineageKeys,
}

#[cfg(feature = "key-home")]
impl ReplicaRecoveryKeys {
    /// Both readers of the one key replica bucket of `domain` in `region`: `medium` reads its generations, and `replica`
    /// with `kms` its lineage keys. No caller names a domain for one reader alone, so the two cannot be of different ones.
    pub fn open(
        region: String, domain: StorageDomain, medium: Medium, replica: Arc<dyn bijection_object_store::Bucket>, kms: Arc<rtdb_keys::custody::DomainKey>,
        effects: &rtdb_effects::Effects,
    ) -> Result<Self> {
        if !authority_step::named_region(region.len()) {
            return Err(fault("Recovery keys need their region"));
        }
        let lineages = ReplicaLineageKeys::open(domain.as_str(), replica, kms)
            .map_err(|error| custody_error(domain.as_str(), error))?;
        Ok(Self {
            region,
            generations: RegionalGenerations::open(domain, medium, effects),
            lineages,
        })
    }

    /// The region whose media these keys read.
    pub fn region(&self) -> &str {
        &self.region
    }
}

#[cfg(feature = "key-home")]
#[async_trait]
impl RecoveryKeys for ReplicaRecoveryKeys {
    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<DataKey> {
        let (name, binding) = bucket_key(self.generations.domain(), bucket, generation)?;
        Ok(self.generations.derived_key(name, BUCKET_KEY, &binding).await?)
    }

    async fn source_lineage(&self, bucket: &Bucket) -> Result<LineageKey> {
        require_domain(self.generations.domain(), bucket)?;
        self.lineages.opened_for_recovery(bucket.founder).await.map_err(|error| lineage_error(bucket.founder, error))
    }
}

#[cfg(feature = "key-home")]
fn require_domain(domain: &StorageDomain, bucket: &Bucket) -> Result<()> {
    if !authority_step::same_name(bucket.domain.as_bytes(), domain.as_str().as_bytes()) {
        return Err(fault("Recovery keys open only their own storage domain's buckets"));
    }
    Ok(())
}

/// The generation and exact binding of `bucket`'s key from one of its two regional generations, never its escrow.
#[cfg(feature = "key-home")]
fn bucket_key(domain: &StorageDomain, bucket: &Bucket, generation: Generation) -> Result<(rtdb_keys::names::KeyName, Vec<u8>)> {
    require_domain(domain, bucket)?;
    let [left, right] = &bucket.regional_keys;
    let coordinates = |key: Generation| (key.database.as_u128(), key.number);
    if !cell_step::regional_generation(coordinates(generation), coordinates(left.generation), coordinates(right.generation)) {
        return Err(invalid_bucket());
    }
    Ok((super::super::buckets::generation_name(generation), rtdb_recovery_proof::canonical(BUCKET_KEY, bucket)?))
}

fn listed_region(bucket: &Bucket, region: &RegionalKey) -> bool {
    let coordinates = |key: Generation| (key.database.as_u128(), key.number);
    let [left, right] = &bucket.regional_keys;
    authority_step::regional_member(
        (left.region.as_bytes(), coordinates(left.generation)),
        (right.region.as_bytes(), coordinates(right.generation)),
        (region.region.as_bytes(), coordinates(region.generation)),
    )
}

/// Committed writer tenure, family state and closure intervals, read from their own authenticated authorities.
#[async_trait]
pub trait CommittedEvidence: Send + Sync {
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Tenure>;
    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState>;
    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>>;
}

/// The keeper-authenticated writer tenure contract, which the Logkeeper segment signer supplies.
/// One port carries both halves: the tenure every reader checks a certificate signature against, and the signer of
/// this process's own serving tenure that signs the certificates its Cell ships.
///
/// One writer epoch spans every segment its writer rolled onto, each under a fresh segment key, so both halves name
/// the certified cut `through`: the tenure is the one segment of the epoch whose keeper-authenticated interval holds
/// it. [`super::tenure::PoolTenures`] reads tenures (and holds no signer); the Cell's resident tenures sign.
#[async_trait]
pub trait WriterTenures: Send + Sync {
    /// The keeper-authenticated half-open position interval and signing key of the segment of `bucket`'s database at
    /// writer epoch `epoch` that holds `through`.
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Tenure>;
    /// The signer of `bucket`'s database's writer tenure `epoch` at `through`, held by this process, once the tenure
    /// every reader will check is recorded. Refuses a tenure it does not hold or that does not hold `through`.
    async fn signer(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Arc<dyn rtdb_crypto::Signer>>;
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
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Tenure> {
        self.tenures.tenure(bucket, epoch, through).await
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
        Ok(EligibleBucket::opened(live, witnessed_now, key))
    }

    /// The source lineage key, only while the witness holds the settled fence of an admitted loss, its reader is
    /// admitted on `now` (a fresh online keeper round) and the bucket is still live: a serving source never hands its
    /// lineage to a partner.
    pub async fn source_lineage(&self, bucket: &Bucket, now: TimeWindow) -> Result<LineageKey> {
        let view = self.witness.view(&self.cell, &[]).await?;
        let grant = view.grant()
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The source lineage opens only behind a settled writer fence"))?;
        admit_reader(grant, now)?;
        self.witness.live_bucket(&self.cell, bucket).await?;
        self.keys.source_lineage(bucket).await
    }

    async fn admit_exposure(&self, exposure: &RecoveryExposure<'_>) -> Result<()> {
        let RecoveryExposure { cut, region, fence, replacement, now, .. } = *exposure;
        if !cell_step::exposure_bound(
            fence.loss.source_cell == self.cell, replacement.as_u128(), listed_region(&cut.bucket, region),
        ) {
            return Err(fault("Recovery exposure names another Cell, region or replacement"));
        }
        let view = self.witness.view(&self.cell, &[cut.bucket.database]).await?;
        let witnessed = view.grant().map(|grant| (grant, grant.fence.loss == fence.loss, grant.fence.generation.get()));
        let grant = authority_step::fenced(witnessed, fence.generation.get())
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "Recovery exposure needs the settled writer fence"))?;
        admit_reader(grant, now)?;
        Self::check_exposure_bucket(&view, cut)
    }

    fn check_exposure_bucket(
        view: &rtdb_recovery_proof::cell::CellRecoveryView, cut: &rtdb_recovery_proof::cell::DatabaseCut,
    ) -> Result<()> {
        let live = view.live_buckets.iter().find(|live| live.bucket == cut.bucket).ok_or_else(|| Anomaly::from_code(
            rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired).code(),
            "The certified recovery generation is not live",
        ))?;
        check_live_bucket(&cut.bucket, &live.bucket, live.window, view.now)?;
        if !cell_step::cut_retained(cut.covered_version, live.restorable_floor.0) {
            return Err(Anomaly::from_code(
                public::CUT_RETIRED.code(),
                "Recovery exposure precedes the restorable floor",
            ));
        }
        Ok(())
    }

    async fn family_tip(&self, bucket: &Bucket) -> Result<Option<rtdb_recovery_proof::HeadIdentity>> {
        let family = FamilyAddress { domain: StorageDomain::new(bucket.domain.as_str())?, founder: bucket.founder };
        FamilyWitnessRead::read_index(self.witness.as_ref(), &family).await
    }
}

#[async_trait]
impl RecoveryAuthority for WitnessRecoveryAuthority {
    async fn eligible_bucket(&self, bucket: &Bucket) -> Result<EligibleBucket> {
        let [left, right] = &bucket.regional_keys;
        let generation = authority_step::local_key(
            self.region.as_bytes(), (left.region.as_bytes(), left.generation), (right.region.as_bytes(), right.generation),
        ).ok_or_else(invalid_bucket)?;
        self.open(bucket, generation).await
    }

    async fn open_regional_bucket(&self, bucket: &Bucket, region: &RegionalKey) -> Result<EligibleBucket> {
        if !listed_region(bucket, region) {
            return Err(invalid_bucket());
        }
        self.open(bucket, region.generation).await
    }

    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Tenure> {
        self.evidence.tenure(bucket, epoch, through).await
    }

    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState> {
        self.evidence.committed_state(header).await
    }

    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>> {
        self.evidence.closure_interval(base, target).await
    }

    async fn inherited_lineage(&self, bucket: &Bucket, now: TimeWindow) -> Result<LineageKey> {
        self.source_lineage(bucket, now).await
    }

    /// Compare the settled fence and live reader, the live bucket and floor and the observed family head, register
    /// the exposure, then confirm the family head did not move across the registration.
    async fn register_exposure(&self, exposure: RecoveryExposure<'_>) -> Result<Exposure> {
        self.admit_exposure(&exposure).await?;
        let RecoveryExposure { cut, region, fence, observed_family, replacement, .. } = exposure;
        let observed = (observed_family.revision, observed_family.digest.as_slice());
        let before = self.family_tip(&cut.bucket).await?;
        if !authority_step::still_current(before.as_ref().map(|tip| (tip.revision, tip.digest.as_slice())), observed) {
            return Ok(Exposure::HeadChanged);
        }
        self.witness.register_exposure_record(ExposureRecord {
            cut: cut.clone(),
            region: region.region.clone(),
            fence: fence.clone(),
            observed_family,
            replacement,
        }).await?;
        let after = self.family_tip(&cut.bucket).await?;
        if !authority_step::still_current(after.as_ref().map(|tip| (tip.revision, tip.digest.as_slice())), observed) {
            return Ok(Exposure::HeadChanged);
        }
        Ok(Exposure::Registered)
    }
}
