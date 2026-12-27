//! The recovery authority over the witness's live generation journal and exposure registers.
//!
//! The witness decides bucket admission, witnessed time and exposure. Key material and committed tenure, state and
//! closure evidence come from their own authorities through [`RecoveryKeys`] and [`CommittedEvidence`].

use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::OnlineBounds;
use rtdb_value::error::{Anomaly, Result};
use super::super::cell::cell_step;

use super::{ExposureRecord, RecoveryWitness, authority_step};
use keyhome::Key32;

use crate::{
    BucketKeyService, DataKey, Medium, RegionalGenerations, StorageDomain,
    keyrings::{LineageKey, LineageSecrets, ReplicaLineageKeys},
    names::LineageId,
    errors::KEY_HOME,
    family_head::{
        FamilyAddress, FamilyHeader, FamilyWitnessRead,
        recovery::{
            family_state::RegionalFamilyMaterial,
            Bucket, ClosureReplay, CommittedRecoveryState, EligibleBucket, Exposure, Generation, IssuerMark,
            RecoveryAuthority, RecoveryExposure, RegionalKey, Tenure, canonical, check_live_bucket, fault,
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

/// The serving Cell's [`RecoveryKeys`]: the domain's generation service and lineage keys as opened in one region, whose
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
        if !authority_step::named_region(region.len()) {
            return Err(fault("Recovery keys need their region"));
        }
        Ok(Self { region, generations, lineages })
    }
}

#[async_trait]
impl RecoveryKeys for KeyHomeRecoveryKeys {
    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<DataKey> {
        let (name, binding) = bucket_key(self.generations.domain(), bucket, generation)?;
        Ok(self.generations.derived_key(name, BUCKET_KEY, &binding).await?)
    }

    async fn source_lineage(&self, bucket: &Bucket) -> Result<Key32> {
        require_domain(self.generations.domain(), bucket)?;
        self.lineages.key(LineageId(bucket.founder.into_bytes())).await.map_err(lineage_unavailable)
    }
}

/// The partner's [`RecoveryKeys`] for a lost source domain: its generations and lineage keys as the recovery region
/// alone holds them, read only, so they open after the source's serving region is lost.
///
/// - Generations come from [`RegionalGenerations`]: the source domain's key bucket in this region under the domain
///   key's regional replica. Every generation is mirrored to both key buckets, so this opens the bucket's regional
///   generation of this region, as the serving Cell sealed this region's copy under it.
/// - The source lineage comes from [`ReplicaLineageKeys`]: the domain's key-home replica bucket in this region read
///   through `keyhome::RecoveryReplica`, never the two-bucket key home, which cannot open once the primary's region is
///   lost.
/// - Neither reader can write, settle or serve: nothing here creates, adopts or destroys a key.
pub struct ReplicaRecoveryKeys {
    region: String,
    generations: RegionalGenerations,
    lineages: ReplicaLineageKeys,
}

impl ReplicaRecoveryKeys {
    /// Both readers of the one key replica bucket of `domain` in `region`: `medium` reads its generations, and `replica`
    /// with `kms` its lineage keys. No caller names a domain for one reader alone, so the two cannot be of different ones.
    pub fn open(
        region: String, domain: StorageDomain, medium: Medium, replica: Arc<dyn logkeeper_proto::Bucket>, kms: Arc<dyn keyhome::Kms>,
        effects: &rtdb_effects::Effects,
    ) -> Result<Self> {
        if !authority_step::named_region(region.len()) {
            return Err(fault("Recovery keys need their region"));
        }
        let replica = keyhome::RecoveryReplica::open(domain.as_str(), replica).map_err(|error| {
            Anomaly::from_code(KEY_HOME, format!("The key replica of {} does not open: {error}", domain.as_str()))
        })?;
        Ok(Self {
            region,
            generations: RegionalGenerations::open(domain, medium, effects),
            lineages: ReplicaLineageKeys::new(replica, kms),
        })
    }

    /// The region whose media these keys read.
    pub fn region(&self) -> &str {
        &self.region
    }
}

#[async_trait]
impl RecoveryKeys for ReplicaRecoveryKeys {
    async fn open(&self, bucket: &Bucket, generation: Generation) -> Result<DataKey> {
        let (name, binding) = bucket_key(self.generations.domain(), bucket, generation)?;
        Ok(self.generations.derived_key(name, BUCKET_KEY, &binding).await?)
    }

    async fn source_lineage(&self, bucket: &Bucket) -> Result<Key32> {
        require_domain(self.generations.domain(), bucket)?;
        self.lineages.key(LineageId(bucket.founder.into_bytes())).await.map_err(lineage_unavailable)
    }
}

fn require_domain(domain: &StorageDomain, bucket: &Bucket) -> Result<()> {
    if !authority_step::same_name(bucket.domain.as_bytes(), domain.as_str().as_bytes()) {
        return Err(fault("Recovery keys open only their own storage domain's buckets"));
    }
    Ok(())
}

/// The generation and exact binding of `bucket`'s key from one of its two regional generations, never its escrow.
fn bucket_key(domain: &StorageDomain, bucket: &Bucket, generation: Generation) -> Result<(crate::names::KeyName, Vec<u8>)> {
    require_domain(domain, bucket)?;
    let [left, right] = &bucket.regional_keys;
    let coordinates = |key: Generation| (key.database.as_u128(), key.number);
    if !cell_step::regional_generation(coordinates(generation), coordinates(left.generation), coordinates(right.generation)) {
        return Err(invalid_bucket());
    }
    Ok((super::super::buckets::generation_name(generation), canonical(BUCKET_KEY, bucket)?))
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

fn lineage_unavailable(error: keyhome::Error) -> Anomaly {
    Anomaly::from_code(KEY_HOME, format!("The recovery region gives no source lineage key: {error}"))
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
/// it. [`super::tenure::KeeperTenures`] reads tenures (and holds no signer); the Cell's resident tenures sign.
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
    pub async fn source_lineage(&self, bucket: &Bucket, now: OnlineBounds) -> Result<Key32> {
        let view = self.witness.view(&self.cell, &[]).await?;
        let grant = view.grant()
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The source lineage opens only behind a settled writer fence"))?;
        grant.admit_reader(now)?;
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

    async fn inherited_lineage(&self, bucket: &Bucket, now: OnlineBounds) -> Result<LineageKey> {
        Ok(LineageKey::new(bucket.founder, self.source_lineage(bucket, now).await?))
    }

    /// Compare the settled fence and live reader, the live bucket and floor and the observed family head, register
    /// the exposure, then confirm the family head did not move across the registration.
    async fn register_exposure(&self, exposure: RecoveryExposure<'_>) -> Result<Exposure> {
        let RecoveryExposure { cut, region, fence, observed_family, replacement, now } = exposure;
        if !cell_step::exposure_bound(
            fence.loss.source_cell == self.cell, replacement.as_u128(), listed_region(&cut.bucket, region),
        ) {
            return Err(fault("Recovery exposure names another Cell, region or replacement"));
        }
        let view = self.witness.view(&self.cell, &[cut.bucket.database]).await?;
        let witnessed = view.grant().map(|grant| (grant, grant.fence.loss == fence.loss, grant.fence.generation.get()));
        let grant = authority_step::fenced(witnessed, fence.generation.get())
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "Recovery exposure needs the settled writer fence"))?;
        grant.admit_reader(now)?;
        let live = view.live_buckets.iter().find(|live| live.bucket == cut.bucket).ok_or_else(|| Anomaly::from_code(
            rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired).code(),
            "The certified recovery generation is not live",
        ))?;
        check_live_bucket(&cut.bucket, &live.bucket, live.window, view.now)?;
        if !cell_step::cut_retained(cut.covered_version, live.restorable_floor.0) {
            return Err(Anomaly::from_code(
                rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::CutRetired).code(),
                "Recovery exposure precedes the restorable floor",
            ));
        }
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
