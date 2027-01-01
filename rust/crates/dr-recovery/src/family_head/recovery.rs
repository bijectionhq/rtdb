//! Evidence and passive admission for the bucketed family-recovery cut.

use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use rtdb_domain::time::TimeWindow;
use bijection_effects::Entropy;
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed};
use rtdb_crypto::{PublicKey, Signer, signed::Signed};
use rtdb_storage_encoding::{coord::{DatabaseId, Lsn, TimedCut, Version}, counter::follows};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use rtdb_keys::{DataKey, keyrings::LineageKey};
use rtdb_keys::errors::{KEY_HOME, KEY_HOME_FAULT};
use rtdb_domain::storage_domain::StorageDomain;
use crate::family_head::{FamilyAddress, FamilyHead, FamilyHeader, FamilyMaterialRead, FamilyWitnessRead, open_checked};
use rtdb_recovery_proof::{
    Bucket, CertificateBody, CertificateReadRefusal, CertificateReadReport, ClosureLink, HeadIdentity, IssuerMark, Object,
    RegionalKey, canonical, cell::{DatabaseCut, ReaderGrant, WriterFence}, recovery_step,
    verified::{FencedDatabaseCut, VerifiedCellCut}, verify_issuer_interval,
};

pub mod witness;
pub(super) use witness::authority_step::same_name;
pub mod buckets;
pub mod cell;
pub mod family_state;
pub mod custody;
pub mod image;
mod destroyed;
mod opened;
mod shipped;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod witness_step;
pub use opened::EligibleBucket;
pub use shipped::{confirm_shipped_cut, confirm_unchanged_cut};

const BUCKET: &str = "rtdb.recovery-bucket/v2";

struct RecoveryBucketKey;
impl KeySource for RecoveryBucketKey {
    const DOMAIN: &'static str = "rtdb/recovery/bucket-key/v2";
}

/// The owner releases this gate after the qualification recorded in VERIFY-DEBT.
///
/// `dev/architecture/storage.md` lists what is not built and has to be before it ("What has to be built before recovery opens").
pub struct RecoveryActivation(());

impl RecoveryActivation {
    pub fn require() -> Result<Self> {
        Err(Anomaly::from_code(KEY_HOME, "Bucketed family recovery has not passed the activation gate"))
    }
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn activation_for_test() -> RecoveryActivation {
    RecoveryActivation(())
}

/// The keys under which a pool signs the certificates of one writer's hold, at the positions that it stated
/// ([`witness::tenure::TenureStatement`]). One writer epoch spans every segment onto which its writer rolled, so a tenure is
/// one segment's interval within the epoch. Several keys stand while the pool signer is being replaced.
pub struct Tenure {
    pub domain: StorageDomain,
    pub database: Uuid,
    pub epoch: NonZeroU64,
    pub start: u64,
    pub end: u64,
    pub signers: Vec<PublicKey>,
}

impl Tenure {
    fn covers(&self, body: &CertificateBody) -> bool {
        recovery_step::tenure_covers_cut(
            self.domain.as_str() == body.bucket.domain.as_str(),
            self.database == body.bucket.database,
            self.epoch == body.writer_epoch,
            self.start,
            body.through,
            self.end,
        )
    }
}

/// The signed certificate of this creation attempt, not yet sealed into either region.
pub struct CertifiedShipment<'a> {
    custody: &'a dyn RecoveryCustody,
    entropy: &'a dyn Entropy,
    body: CertificateBody,
    locator: String,
    signed: Vec<u8>,
}

/// Check the plaintext capture against its certificate body and the committed family chain, then seal every inventoried
/// object into each region under that region's own bucket generation and read it back there, and sign the certificate.
/// A region's copy counts only once it opens under that region's generation to exactly the inventoried plaintext.
pub async fn prepare_shipment<'a, B: RecoveryImageBuilder>(
    active: &RecoveryActivation, family: &FamilyHead, body: CertificateBody,
    entropy: &'a dyn Entropy, writer: &dyn Signer, custody: &'a dyn RecoveryCustody, authority: &dyn RecoveryAuthority, locator: &str,
    objects: &BTreeMap<String, Zeroizing<Vec<u8>>>, builder: &B,
) -> Result<CertifiedShipment<'a>> {
    require_bucket_family(&family.family, &body.bucket)?;
    let live = authority.eligible_bucket(&body.bucket).await?;
    live.check_cut(&body.bucket, Version(body.through_version))?;
    body.check(live.window(), locator)?;
    if body.bucket_time > live.witnessed_now() {
        return Err(fault("Recovery bucket admission time is in the future"));
    }
    drop(live);
    let tenure = authority.tenure(&body.bucket, body.writer_epoch, body.through).await?;
    let chain = RegionalFamilyRead::new(family.family.clone(), family.witness.clone(), family.serving.clone())
        .recovery_chain(body.certified).await?;
    if !witness_step::shipment_signer(tenure.covers(&body), tenure.signers.iter().any(|key| key.digest() == writer.key_digest())) {
        return Err(fault("The recovery signing key is not one of the writer's stated tenure"));
    }
    let inventory = verify_shipment_inventory(&body, locator, objects)?;
    register_and_ship_shipment(active, family, body, entropy, writer, custody, authority, locator, chain, inventory, builder).await
}

fn verify_shipment_inventory<'o>(
    body: &CertificateBody,
    locator: &str,
    objects: &'o BTreeMap<String, Zeroizing<Vec<u8>>>,
) -> Result<Vec<(Object, &'o [u8])>> {
    if !recovery_step::shipment_inventory_count_ok(objects.contains_key(locator), objects.len(), body.suffix.len()) {
        return Err(fault("Recovery shipment has an invalid certificate locator or object count"));
    }
    std::iter::once(&body.base).chain(&body.suffix).map(|object| {
        let plain = objects.get(&object.locator).ok_or_else(|| fault("Recovery shipment lacks a covered object"))?;
        object.verify(plain)?;
        Ok((object.clone(), plain.as_slice()))
    }).collect()
}

fn bucket_has_region(bucket: &Bucket, region: &str) -> bool {
    bucket.regional_keys.iter().any(|key| key.region == region)
}

#[allow(clippy::too_many_arguments)]
async fn register_and_ship_shipment<'a, B: RecoveryImageBuilder>(
    active: &RecoveryActivation, family: &FamilyHead, body: CertificateBody,
    entropy: &'a dyn Entropy, writer: &dyn Signer, custody: &'a dyn RecoveryCustody, authority: &dyn RecoveryAuthority, locator: &str,
    chain: Vec<FamilyHeader>, inventory: Vec<(Object, &[u8])>, builder: &B,
) -> Result<CertifiedShipment<'a>> {
    let opened = inventory.iter().map(|(_, plain)| Zeroizing::new(plain.to_vec())).collect();
    drop(check_recovery_image(&body, &chain, opened, builder, authority).await?);
    authority.eligible_bucket(&body.bucket).await?.check_cut(&body.bucket, Version(body.through_version))?;
    custody.register_shipment(&body, locator).await?;
    ship_registered(active, family, &body, entropy, custody, authority, locator, &inventory).await?;
    let live = authority.eligible_bucket(&body.bucket).await?;
    live.check_cut(&body.bucket, Version(body.through_version))?;
    body.check(live.window(), locator)?;
    if body.bucket_time > live.witnessed_now() { return Err(fault("Recovery bucket admission time is in the future")); }
    drop(live);
    let certificate = Signed::sign(&body, writer)?;
    Ok(CertifiedShipment { custody, entropy, body, locator: locator.to_owned(), signed: certificate.as_bytes().to_vec() })
}

/// Read-only certificate access requires the live journal and the exact bucket key of the region that sealed it.
/// Returns the authenticated body and the exact signed certificate bytes the Cell manifest's digest names.
fn open_certificate(
    _active: &RecoveryActivation, expected: &Bucket, live: &EligibleBucket, tenure: &Tenure,
    locator: &str, sealed: &[u8],
) -> Result<(CertificateBody, Vec<u8>)> {
    let opened = open_bucket_record(expected, locator, live.key(), sealed)?;
    let signed = Signed::<CertificateBody>::from_bytes(&opened)
        .map_err(|_| fault("Recovery certificate signature does not check"))?;
    let body = tenure.signers.iter().find_map(|key| witness_step::signature_candidate(signed.verify(key)))
        .ok_or_else(|| fault("Recovery certificate signature does not check"))?;
    if !witness_step::certificate_scope_step(body.bucket == *expected, tenure.covers(&body)) {
        return Err(fault("Recovery certificate does not authenticate its exact bucket and writer cut"));
    }
    body.check(live.window(), locator)?;
    if body.bucket_time > live.witnessed_now() {
        return Err(fault("Recovery bucket admission time is in the future"));
    }
    Ok((body, opened.to_vec()))
}

/// A single borrowed write address issued by the shipping protocol after
/// both exact registration reads. Only publication can issue the certificate
/// address. The provider cannot substitute coordinates through this port.
pub struct RegisteredDestination<'a> {
    bucket: &'a Bucket,
    regional: &'a RegionalKey,
    locator: &'a str,
}

impl RegisteredDestination<'_> {
    pub fn bucket(&self) -> &Bucket { self.bucket }
    pub fn region(&self) -> &str { &self.regional.region }
    pub fn locator(&self) -> &str { self.locator }
}

#[async_trait]
pub trait RecoveryCustody: Send + Sync {
    /// Record every exact destination durably before any bytes are copied.
    /// An exact retry reopens the original registration for this certificate locator.
    async fn register_shipment(&self, body: &CertificateBody, certificate_locator: &str) -> Result<()>;
    /// Create absent bytes in the admitted bucket. An existing object is immutable.
    async fn create(&self, destination: RegisteredDestination<'_>, sealed: &[u8]) -> Result<()>;
    /// Read the exact sealed bytes from the named durable regional medium.
    async fn read_sealed(&self, bucket: &Bucket, region: &str, locator: &str) -> Result<Vec<u8>>;
}

/// Read-only access to sealed objects in one admitted recovery prefix.
#[async_trait]
pub trait RecoveryRead: Send + Sync {
    async fn get(&self, locator: &str) -> Result<Vec<u8>>;
}

/// Seal `plain` under `regional`'s own bucket generation, create it in that region and read it back.
/// The copy counts only once the stored bytes open under that same generation to exactly `plain`, so a create that
/// met an earlier attempt's seal of the same plaintext counts as that attempt's copy, and any other bytes refuse.
async fn ship_regional(
    active: &RecoveryActivation, entropy: &dyn Entropy, custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority,
    destination: RegisteredDestination<'_>, at: Version, plain: &[u8],
) -> Result<()> {
    let RegisteredDestination { bucket, regional, locator } = destination;
    let live = authority.open_regional_bucket(bucket, regional).await?;
    live.check_cut(bucket, at)?;
    let sealed = seal_object(active, entropy, bucket, locator, live.key(), plain)?;
    let put = custody.create(destination, &sealed).await;
    let read = custody.read_sealed(bucket, &regional.region, locator).await;
    let (stored, put) = recovery_step::after_create(put, read)?;
    if !open_bucket_record(bucket, locator, live.key(), &stored).is_ok_and(|opened| opened.as_slice() == plain) {
        put?;
        return Err(fault("Regional recovery readback does not open to the exact shipped plaintext"));
    }
    Ok(())
}

/// One region's durable outcome for an enumerated recovery bucket.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegionalSettlement {
    Pending,
    UnavailableSince(Timestamp),
    TombstoneAndIssuedMaterialSettled,
}

/// The aggregate receipt retains every unavailable region's outage start.
#[derive(Debug, Eq, PartialEq)]
pub enum ReplicaSettlement {
    Pending,
    UnavailableRegions(BTreeMap<String, Timestamp>),
    Settled,
}

/// Exact journal evidence for the generations of one registered bucket.
#[derive(Clone)]
pub struct BucketSettlement {
    pub bucket: Bucket,
    pub regional: [RegionalSettlement; 2],
    pub escrow_irreversibly_expired: bool,
    pub other_issued_material_settled: bool,
}

impl RegionalSettlement {
    fn region(self) -> settlement::Regional {
        match self {
            Self::Pending => settlement::Regional::Pending,
            Self::UnavailableSince(since) => settlement::Regional::UnavailableSince(since.0),
            Self::TombstoneAndIssuedMaterialSettled => settlement::Regional::Settled,
        }
    }
}

impl BucketSettlement {
    /// What the decision reads of this bucket: its primary and secondary region, in the order of `regional_keys`.
    fn facts(&self) -> settlement::Facts {
        settlement::Facts {
            primary: self.regional[0].region(),
            secondary: self.regional[1].region(),
            escrow_expired: self.escrow_irreversibly_expired,
            issued_settled: self.other_issued_material_settled,
        }
    }
}

/// The database, logical batch position and operation ordinal of one committed erasure.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ErasureAddress {
    pub database: DatabaseId,
    pub position: NonZeroU64,
    pub ordinal: u32,
}

#[async_trait]
pub trait ReplicaJournal: Send + Sync {
    /// Attest the forced append or tenure boundary for this exact erase and head.
    /// All pre-boundary shipment registrations must be visible on the family media.
    /// Fence new affected attempts and independent restores through settlement.
    /// Return false while the freeze or namespace continuity is unknown.
    async fn shipments_frozen(&self, head: &FamilyHeader, erase: ErasureAddress) -> Result<bool>;

    /// Read each exact regional generation, escrow and all recorded issued
    /// material for the named bucket from their durable authorities.
    ///
    /// The contract every implementation owes, flag by flag (Lean
    /// `RTDB.Erase.ReplicaSettlement.Reads`, which `settled_releases` takes): `escrow_irreversibly_expired`
    /// only once the bucket's tombstones are past their irreversible expiry at the time of the read;
    /// `other_issued_material_settled` only once every key lease issued for the bucket has run out by then; both
    /// regions `TombstoneAndIssuedMaterialSettled` only when the two regional key buckets, read by then, answer retired.
    /// Each flag is read from the authority that makes it durable, never from a cache or an earlier answer. No
    /// production implementation exists yet (only the tests' journal); the first one owes this contract.
    async fn bucket_settlement(&self, bucket: &Bucket) -> Result<BucketSettlement>;
}

impl ReplicaSettlement {
    pub async fn for_erase(
        _active: &RecoveryActivation, family: &FamilyHead, journal: &dyn ReplicaJournal, erase: ErasureAddress,
    ) -> Result<Self> {
        if erase.database == DatabaseId::default() {
            return Err(fault("Replica settlement needs the exact erasure address"));
        }
        let head = family.read().await?;
        if !journal.shipments_frozen(&head, erase).await? {
            return Ok(Self::Pending);
        }
        let attempts = Self::registrations(family, &head).await?;
        let mut buckets = BTreeMap::new();
        for body in attempts.values() {
            let bucket = &body.bucket;
            bucket.checked_generations()?;
            if !bucket.regional_keys.iter().all(|key| {
                key.region == family.serving.region() || key.region == family.recovery.region()
            }) {
                return Err(fault("A shipment registration is outside its regional pair"));
            }
            let id = (bucket.database, bucket.epoch);
            if buckets.insert(id, bucket.clone()).is_some_and(|prior| &prior != bucket) {
                return Err(fault("Shipment registrations disagree on a physical recovery bucket"));
            }
        }
        let mut settlements = Vec::with_capacity(buckets.len());
        for bucket in buckets.into_values() {
            let settlement = journal.bucket_settlement(&bucket).await?;
            if settlement.bucket != bucket {
                return Err(fault("Replica settlement names a different recovery bucket"));
            }
            settlements.push(settlement);
        }
        // An unchanged head does not establish an unchanged shipment namespace.
        // Compare before projecting away locator, cut and suffix, even for one bucket.
        if Self::registrations(family, &head).await? != attempts
            || !journal.shipments_frozen(&head, erase).await?
            || family.read().await?.identity() != head.identity()
        {
            return Ok(Self::Pending);
        }
        Ok(Self::from_frozen_shipments(&settlements))
    }

    async fn registrations(family: &FamilyHead, head: &FamilyHeader) -> Result<BTreeMap<String, CertificateBody>> {
        // The physical registration key is derived from the locator alone.
        // Compare both media before trusting either body's family fields.
        let serving = Self::merge_region(BTreeMap::new(), family.serving.registered_shipments().await?)?;
        let mut registrations = Self::merge_region(serving, family.recovery.registered_shipments().await?)?;
        registrations.retain(|_, body| {
            recovery_step::bucket_family_matches(
                body.bucket.domain == head.family().domain.as_str(), body.bucket.founder == head.family().founder,
            )
        });
        Ok(registrations)
    }

    fn merge_region(
        mut attempts: BTreeMap<String, CertificateBody>, shipments: Vec<(String, CertificateBody)>,
    ) -> Result<BTreeMap<String, CertificateBody>> {
        let mut seen = BTreeSet::new();
        for (locator, body) in shipments {
            let fresh = seen.insert(locator.clone());
            Self::merge_registration(&mut attempts, locator, body, fresh)?;
        }
        Ok(attempts)
    }

    fn merge_registration(
        registrations: &mut BTreeMap<String, CertificateBody>, locator: String, body: CertificateBody, fresh: bool,
    ) -> Result<()> {
        use recovery_step::Registration;
        let prior = registrations.get(&locator).map(|held| held == &body);
        match recovery_step::registration(fresh, prior) {
            Registration::Repeated => return Err(fault("A regional listing repeats a shipment registration")),
            Registration::Conflict => return Err(fault("Regional shipment registrations disagree on the certificate")),
            Registration::Keep => {}
            Registration::Insert => { registrations.insert(locator, body); }
        }
        Ok(())
    }

    /// The decision is the verified [`settlement::answer`] (Lean `RTDB.Erase.ReplicaSettlement.answer`); for an unavailable answer this
    /// gathers each unavailable region's earliest outage start.
    fn from_frozen_shipments(buckets: &[BucketSettlement]) -> Self {
        let facts: Vec<settlement::Facts> = buckets.iter().map(BucketSettlement::facts).collect();
        match settlement::answer(&facts) {
            settlement::Answer::Pending => Self::Pending,
            settlement::Answer::Settled => Self::Settled,
            settlement::Answer::Unavailable => Self::UnavailableRegions(Self::earliest_outages(buckets)),
        }
    }

    fn earliest_outages(buckets: &[BucketSettlement]) -> BTreeMap<String, Timestamp> {
        let mut unavailable = BTreeMap::<String, Timestamp>::new();
        for bucket in buckets {
            for (region, outcome) in bucket.bucket.regional_keys.iter().zip(bucket.regional) {
                if let RegionalSettlement::UnavailableSince(since) = outcome {
                    unavailable.entry(region.region.clone())
                        .and_modify(|earliest| *earliest = (*earliest).min(since)).or_insert(since);
                }
            }
        }
        unavailable
    }
}

fn require_bucket_family(family: &FamilyAddress, bucket: &Bucket) -> Result<()> {
    if !recovery_step::bucket_family_matches(
        family.domain.as_str() == bucket.domain.as_str(),
        family.founder == bucket.founder,
    ) {
        return Err(fault("Recovery bucket belongs to another family or storage domain"));
    }
    Ok(())
}

/// Opens a committed family chain using only a surviving region and the independent witness.
pub struct RegionalFamilyRead {
    family: FamilyAddress,
    witness: Arc<dyn FamilyWitnessRead>,
    material: Arc<dyn FamilyMaterialRead>,
}

impl RegionalFamilyRead {
    pub fn new(family: FamilyAddress, witness: Arc<dyn FamilyWitnessRead>, material: Arc<dyn FamilyMaterialRead>) -> Self {
        Self { family, witness, material }
    }

    /// Open the exact certified revision and the subsequent quorum-selected chain.
    pub async fn recovery_chain(&self, certified: HeadIdentity) -> Result<Vec<FamilyHeader>> {
        let mut current = self.recovery_tip(certified).await?;
        let mut chain = Vec::new();
        while current.identity().revision > certified.revision {
            let committed = self.committed_predecessor(&current).await?;
            chain.push(current);
            current = open_checked(self.material.as_ref(), &self.family, committed).await?;
        }
        if current.identity() != certified
            || self.witness.committed_at(&self.family, certified.revision).await? != certified
        {
            return Err(fault("Recovery certificate does not name the committed family revision"));
        }
        chain.push(current);
        chain.reverse();
        Ok(chain)
    }
}

pub struct CommittedRecoveryState {
    pub issuer_marks: BTreeMap<Uuid, IssuerMark>,
    /// Ordered retirement effects introduced by this revision.
    pub retired_effects: Vec<[u8; 32]>,
}

pub struct ClosureReplay {
    pub link: ClosureLink,
    pub effect: Vec<u8>,
}

pub trait RecoveryImage: Send {
    /// Exact keeper position and logical history cut opened from this image's authenticated frames.
    fn cut(&self) -> (Lsn, TimedCut);
    /// Takes over one closure of the family. Every closure through the committed head arrives here, from each issuer's
    /// first: an export reads its files under no mask, so nothing shows that they reflect any of them.
    fn apply_closure(&mut self, issuer: Uuid, position: u64, bytes: &[u8]) -> Result<()>;
    /// Coverage of the original authenticated basis, independent of any later applied changes.
    fn certified_basis_covers_retirement(&self, effect: [u8; 32]) -> Result<bool>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Exposure {
    Registered,
    HeadChanged,
}

#[async_trait]
pub trait RecoveryAuthority: Send + Sync {
    /// Check the current destruction journal and witnessed time before issuing this exact bucket key.
    /// Open its immutable class window from the same authoritative policy used at bucket creation.
    async fn eligible_bucket(&self, bucket: &Bucket) -> Result<EligibleBucket>;
    /// Reopen the exact surviving regional generation against the destruction journal.
    async fn open_regional_bucket(&self, bucket: &Bucket, region: &RegionalKey) -> Result<EligibleBucket>;
    /// Open the reported key from the keeper's authenticated half-open tenure: the segment of writer epoch `epoch`
    /// whose keeper-authenticated interval holds position `through`.
    async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, through: u64) -> Result<Tenure>;
    /// Open the complete committed state under the header's state root and derive its recovery marks.
    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState>;
    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>>;
    /// Register the verified restore at this exact family revision after checking the live bucket, floor and expiry.
    /// Also compare the settled Cell loss and admit the recovery reader on the exposure's fresh keeper round
    /// ([`cell::admit_reader`]), and register the replacement's exact custody
    /// for later erasures before returning. A changed family revision retries the closure check.
    /// Recover an ambiguous outcome by the exact registration before returning.
    async fn register_exposure(&self, exposure: RecoveryExposure<'_>) -> Result<Exposure>;
    /// Open the source fork family's lineage key for a replacement that inherits the source's lineage, after the same
    /// live-bucket admission as a bucket key. It is never a bucket key generation and never a source credential: the
    /// replacement Cell wraps it under its own key home ([`crate::keyrings::LineageSecrets::adopt`]).
    /// The settled fence's reader is admitted on `now`, a fresh online keeper round the caller took for this opening.
    async fn inherited_lineage(&self, bucket: &Bucket, now: TimeWindow) -> Result<LineageKey>;
}

pub struct RecoveryExposure<'a> {
    pub cut: &'a DatabaseCut,
    pub region: &'a RegionalKey,
    pub fence: &'a WriterFence,
    pub observed_family: HeadIdentity,
    pub replacement: Uuid,
    /// A fresh online keeper round, taken for this registration, on which the fence's reader is admitted.
    pub now: TimeWindow,
}

#[async_trait]
pub trait RecoveryImageBuilder: Send + Sync {
    type Image: RecoveryImage;

    /// Build the checked PC-D1 image, opening its exact keeper and history coordinates from authenticated bytes.
    /// Derive the applied marks from the base independently.
    /// The opened objects are in inventory order, with the base first and the contiguous suffix after it.
    async fn build(
        &self, bucket: &Bucket, base: &Object, suffix: &[Object], objects: Vec<Zeroizing<Vec<u8>>>,
    ) -> Result<Self::Image>;
}

pub struct RestoreRequest<'a> {
    pub verified: &'a VerifiedCellCut<'a>,
    pub source: Uuid,
    pub grant: &'a ReaderGrant,
    pub member: Uuid,
}

/// A checked database certificate and the current family head on which its image was validated.
/// This evidence contains no opened image, key or regional locator.
pub struct VerifiedCertificateRead {
    opening: CertificateReadOpening,
    cut: TimedCut,
    bucket_end: Timestamp,
    witnessed_now: Timestamp,
}

impl VerifiedCertificateRead {
    /// The signed database certificate whose digest the Cell manifest records, as the read region's seal opened it.
    pub fn certificate(&self) -> &[u8] { &self.opening.certificate }
    pub fn certified_head(&self) -> HeadIdentity { self.opening.certified }
    pub fn checked_head(&self) -> HeadIdentity { self.opening.observed }
    pub fn cut(&self) -> TimedCut { self.cut }
    pub fn bucket(&self) -> &Bucket { &self.opening.bucket }
    pub fn bucket_end(&self) -> Timestamp { self.bucket_end }
    pub fn writer_epoch(&self) -> NonZeroU64 { self.opening.writer_epoch }
    pub fn covered_log_position(&self) -> Lsn { self.opening.covered }
    pub fn witnessed_now(&self) -> Timestamp { self.witnessed_now }

    /// The keyless facts of this checked read, as a partner Cell's recovery node reports them to its Control.
    pub fn report(&self) -> CertificateReadReport {
        CertificateReadReport {
            certificate: self.opening.certificate.clone(),
            certified_head: self.opening.certified,
            checked_head: self.opening.observed,
            cut: self.cut,
            bucket: self.opening.bucket.clone(),
            bucket_time: self.opening.bucket_time,
            bucket_end: self.bucket_end,
            writer_epoch: self.opening.writer_epoch,
            covered_log_position: self.opening.covered.0,
            witnessed_now: self.witnessed_now,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedCertificatePublication {
    pub revision: NonZeroU64,
    pub cut: DatabaseCut,
}

/// A read of the existing publication journal at a quorum-confirmed ReadIndex.
#[async_trait]
pub trait CertificatePublications: Send + Sync {
    /// Select the newest eligible publication for this exact scope and writer, judging its expiry on `now`, a fresh keeper round.
    /// Return `None` only if authoritative evidence rules out every candidate, because the caller takes it for the proof that
    /// no certificate covers anything. A host clock is no such evidence.
    /// An unresolved newer publication or unavailable eligibility evidence yields Unavailable.
    async fn newest_eligible(
        &self, family: &FamilyAddress, database: Uuid, writer: NonZeroU64, now: TimeWindow,
    ) -> std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal>;
}

pub struct CertificateReadPorts<'a, B> {
    pub publications: &'a dyn CertificatePublications,
    pub clock: &'a dyn rtdb_domain::time::TimeOracle,
    /// Exact reads within this family's admitted regional custody and publication prefix.
    pub reader: &'a dyn RecoveryRead,
    pub authority: &'a dyn RecoveryAuthority,
    pub builder: &'a B,
}

impl<B> CertificateReadPorts<'_, B> {
    async fn newest(
        &self, family: &FamilyAddress, database: Uuid, writer: NonZeroU64,
    ) -> std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal> {
        let now = self.clock.time_window().await.map_err(CertificateReadRefusal::Unavailable)?;
        self.publications.newest_eligible(family, database, writer, now).await
    }
}

impl RegionalFamilyRead {
    pub fn region(&self) -> &str {
        self.material.region()
    }

    pub async fn confirm_checked_head(&self, checked: &VerifiedCertificateRead) -> Result<()> {
        require_bucket_family(&self.family, checked.bucket())?;
        if self.witness.read_index(&self.family).await? != Some(checked.checked_head()) {
            return Err(Anomaly::from_code(KEY_HOME, "The family advanced during imported root opening"));
        }
        Ok(())
    }

    pub async fn read_fenced_certificate<B: RecoveryImageBuilder>(
        &self, active: &RecoveryActivation, selected: &FencedDatabaseCut<'_>,
        reader: &dyn RecoveryRead, authority: &dyn RecoveryAuthority, builder: &B,
    ) -> Result<(VerifiedCertificateRead, B::Image)> {
        if self.region() != selected.fence().loss.partner_region {
            return Err(fault("Family material is outside the admitted recovery region"));
        }
        verify_certificate_read(active, self, selected.database(), reader, authority, builder).await
    }

    pub async fn read_certificate<B: RecoveryImageBuilder>(
        &self, active: &RecoveryActivation, database: Uuid, expected_writer: NonZeroU64, ports: CertificateReadPorts<'_, B>,
    ) -> std::result::Result<Option<VerifiedCertificateRead>, CertificateReadRefusal> {
        let Some(mut selected) = ports.newest(&self.family, database, expected_writer).await? else { return Ok(None); };
        for _ in 0..16 {
            check_publication_scope(&selected.cut, database, expected_writer)?;
            let checked = verify_certificate_read(active, self, &selected.cut, ports.reader, ports.authority, ports.builder).await;
            let Some(current) = ports.newest(&self.family, database, expected_writer).await? else { return Ok(None); };
            if publication_stable(&selected, &current)? { return checked.map(|(read, _)| Some(read)).map_err(CertificateReadRefusal::from); }
            selected = current;
        }
        Err(CertificateReadRefusal::Unavailable(Anomaly::from_code(KEY_HOME, "Recovery publication selection is unsettled")))
    }
}

/// Check the exact committed cut selected by an authoritative publication or settled regional loss.
async fn verify_certificate_read<B: RecoveryImageBuilder>(
    active: &RecoveryActivation, family: &RegionalFamilyRead, cut: &DatabaseCut,
    reader: &dyn RecoveryRead, authority: &dyn RecoveryAuthority, builder: &B,
) -> Result<(VerifiedCertificateRead, B::Image)> {
    let bucket = &cut.bucket;
    require_bucket_family(&family.family, bucket)?;
    let regional = bucket.regional_keys.iter().find(|key| key.region == family.material.region()).ok_or_else(invalid_bucket)?;
    for _ in 0..16 {
        let (image, opening) = open_regional_image(active, family, cut, regional, reader, authority, builder).await?;
        let (_, logical) = image.cut();
        let current = authority.open_regional_bucket(bucket, regional).await?;
        current.check_cut(bucket, Version(cut.covered_version))?;
        let bucket_end = bucket.end(current.window())?;
        let witnessed_now = current.witnessed_now();
        drop(current);
        if family.witness.read_index(&family.family).await? == Some(opening.observed) {
            return Ok((VerifiedCertificateRead { opening, cut: logical, bucket_end, witnessed_now }, image));
        }
    }
    Err(Anomaly::from_code(KEY_HOME, "Recovery certification could not settle at an exact family revision"))
}

/// Every exposure is registered on a keeper round `clock` takes just before it, so the reader is admitted on a fresh
/// witness each attempt, never on one an earlier attempt took.
pub async fn admit_restore<B: RecoveryImageBuilder>(
    active: &RecoveryActivation, family: &RegionalFamilyRead, request: RestoreRequest<'_>,
    reader: &dyn RecoveryRead, authority: &dyn RecoveryAuthority, builder: &B, clock: &dyn rtdb_domain::time::TimeOracle,
) -> Result<B::Image> {
    let (cut, regional) = restore_target(family, &request)?;
    let fence = &request.grant.fence;
    for _ in 0..16 {
        let (image, opening) = open_regional_image(active, family, cut, regional, reader, authority, builder).await?;
        let now = clock.time_window().await?;
        match authority.register_exposure(RecoveryExposure {
            cut, region: regional, fence, observed_family: opening.observed, replacement: request.member, now,
        }).await? {
            // A round begun after the registration admits the image, dropped on refusal; the registration stays, as a
            // record of custody.
            Exposure::Registered => return cell::keep_after(request.grant, clock, image).await,
            Exposure::HeadChanged => continue,
        }
    }
    Err(Anomaly::from_code(KEY_HOME, "Recovery exposure could not settle at an exact family revision"))
}

struct CertificateReadOpening {
    certificate: Vec<u8>,
    bucket: Bucket,
    writer_epoch: NonZeroU64,
    covered: Lsn,
    bucket_time: Timestamp,
    certified: HeadIdentity,
    observed: HeadIdentity,
}

async fn open_regional_image<B: RecoveryImageBuilder>(
    active: &RecoveryActivation, family: &RegionalFamilyRead, cut: &DatabaseCut, regional: &RegionalKey,
    reader: &dyn RecoveryRead, authority: &dyn RecoveryAuthority, builder: &B,
) -> Result<(B::Image, CertificateReadOpening)> {
    let bucket = &cut.bucket;
    let (through, at) = (cut.covered_position, Version(cut.covered_version));
    let live = authority.open_regional_bucket(bucket, regional).await?;
    live.check_cut(bucket, at)?;
    drop(live);
    let tenure = authority.tenure(bucket, cut.writer_epoch, through).await?;
    let sealed = reader.get(&cut.certificate_locator).await?;
    let current = authority.open_regional_bucket(bucket, regional).await?;
    current.check_cut(bucket, at)?;
    let (body, certificate) = open_certificate(active, bucket, &current, &tenure, &cut.certificate_locator, &sealed)?;
    drop(current);
    check_manifest_registration(family, cut, &body, &certificate).await?;
    let chain = family.recovery_chain(body.certified).await?;
    let mut objects = Vec::new();
    for object in std::iter::once(&body.base).chain(&body.suffix) {
        objects.push(open_regional_object(active, bucket, regional, object, at, reader, authority).await?);
    }
    let image = check_recovery_image(&body, &chain, objects, builder, authority).await?;
    let observed = chain.last().ok_or_else(|| fault("Recovery needs an observed committed family head"))?.identity();
    Ok((image, CertificateReadOpening {
        certificate, bucket: body.bucket, writer_epoch: body.writer_epoch,
        covered: Lsn(body.through), bucket_time: body.bucket_time, certified: body.certified, observed,
    }))
}

async fn open_regional_object(
    active: &RecoveryActivation,
    bucket: &Bucket,
    regional: &RegionalKey,
    object: &Object,
    at: Version,
    reader: &dyn RecoveryRead,
    authority: &dyn RecoveryAuthority,
) -> Result<Zeroizing<Vec<u8>>> {
    {
        let live = authority.open_regional_bucket(bucket, regional).await?;
        live.check_cut(bucket, at)?;
    }
    let sealed = reader.get(&object.locator).await?;
    let current = authority.open_regional_bucket(bucket, regional).await?;
    current.check_cut(bucket, at)?;
    open_object(active, bucket, object, current.key(), &sealed)
}

async fn check_recovery_image<B: RecoveryImageBuilder>(
    body: &CertificateBody, chain: &[FamilyHeader], objects: Vec<Zeroizing<Vec<u8>>>,
    builder: &B, authority: &dyn RecoveryAuthority,
) -> Result<B::Image> {
    let mut image = builder.build(&body.bucket, &body.base, &body.suffix, objects).await?;
    let (physical, logical) = image.cut();
    body.check_image_cut(physical, logical)?;
    let mut marks = BTreeMap::new();
    for header in chain {
        let state = authority.committed_state(header).await?;
        for effect in &state.retired_effects {
            if !image.certified_basis_covers_retirement(*effect)? {
                return Err(Anomaly::from_code(
                    public::CUT_RETIRED.code(),
                    "A retired family effect is absent from the certified recovery basis",
                ));
            }
        }
        apply_closures(authority, &mut image, &mut marks, state.issuer_marks).await?;
    }
    Ok(image)
}

#[cfg(feature = "test-support")]
#[doc(hidden)]
pub async fn check_recovery_image_for_test<B: RecoveryImageBuilder>(
    body: &CertificateBody, chain: &[FamilyHeader], objects: Vec<Zeroizing<Vec<u8>>>,
    builder: &B, authority: &dyn RecoveryAuthority,
) -> Result<B::Image> {
    check_recovery_image(body, chain, objects, builder, authority).await
}

async fn apply_closures(
    authority: &dyn RecoveryAuthority, image: &mut dyn RecoveryImage,
    marks: &mut BTreeMap<Uuid, IssuerMark>, target: BTreeMap<Uuid, IssuerMark>,
) -> Result<()> {
    marks.keys().try_for_each(|issuer| {
        target.get(issuer).map(|_| ()).ok_or_else(|| fault("The committed recovery state is missing a previously opened issuer"))
    })?;
    for (&issuer, &target_mark) in &target {
        if let Some(base) = issuer_base(marks, issuer, target_mark)? {
            apply_issuer_interval(authority, image, issuer, base, target_mark).await?;
        }
    }
    *marks = target;
    Ok(())
}

async fn apply_issuer_interval(
    authority: &dyn RecoveryAuthority,
    image: &mut dyn RecoveryImage,
    issuer: Uuid,
    base: IssuerMark,
    target_mark: IssuerMark,
) -> Result<()> {
    let interval = authority.closure_interval(base, target_mark).await?;
    let links = interval.iter().map(|record| record.link).collect::<Vec<_>>();
    verify_issuer_interval(base, target_mark, &links)?;
    for record in interval {
        let effect: [u8; 32] = Sha256::digest(&record.effect).into();
        if effect != record.link.effect {
            return Err(fault("Recovery closure bytes disagree with the committed chain"));
        }
        image.apply_closure(issuer, record.link.position, &record.effect)?;
    }
    Ok(())
}

/// All recovery objects, including base, manifests and closure copies, use the bucket's outer AEAD.
pub fn seal_object(
    _active: &RecoveryActivation, entropy: &dyn Entropy, bucket: &Bucket, locator: &str, key: &DataKey, bytes: &[u8],
) -> Result<Vec<u8>> {
    let key = KeyMaterial::<RecoveryBucketKey>::from_secret(key.clone());
    Ok(Record::seal(&key, &binding(bucket, locator)?, NonceMode::Random(entropy), bytes)?
        .into_bytes().to_vec())
}

/// Open one region's seal of an inventoried object under that region's generation key and check the plaintext against
/// the signed inventory.
pub fn open_object(
    _active: &RecoveryActivation, bucket: &Bucket, object: &Object, key: &DataKey, sealed: &[u8],
) -> Result<Zeroizing<Vec<u8>>> {
    let plain = open_bucket_record(bucket, &object.locator, key, sealed)?;
    object.verify(&plain)?;
    Ok(plain)
}

fn open_bucket_record(bucket: &Bucket, locator: &str, key: &DataKey, sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
    let key = KeyMaterial::<RecoveryBucketKey>::from_secret(key.clone());
    Record::open(&key, &binding(bucket, locator)?, &Sealed::from_bytes(sealed.to_vec()))
}

/// What the seal of the object at `locator` in `bucket` is bound to.
fn binding(bucket: &Bucket, locator: &str) -> Result<Binding> {
    Ok(Binding::new(BUCKET).with_part(&canonical(b"", &(bucket, locator))?))
}

fn invalid_bucket() -> Anomaly { fault("Invalid recovery bucket coordinates or policy") }
fn fault(message: &'static str) -> Anomaly { Anomaly::from_code(KEY_HOME_FAULT, message) }

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settlement;

#[allow(clippy::too_many_arguments)]
async fn ship_registered(
    active: &RecoveryActivation, family: &FamilyHead, body: &CertificateBody, entropy: &dyn Entropy,
    custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority, locator: &str, inventory: &[(Object, &[u8])],
) -> Result<()> {
    check_registrations(family, body, locator).await?;
    for region in &body.bucket.regional_keys {
        for (object, plain) in inventory {
            let destination = RegisteredDestination { bucket: &body.bucket, regional: region, locator: &object.locator };
            ship_regional(active, entropy, custody, authority, destination, Version(body.through_version), plain).await?;
        }
    }
    Ok(())
}

impl RegionalFamilyRead {
    async fn committed_predecessor(&self, current: &FamilyHeader) -> Result<HeadIdentity> {
        let previous = current.predecessor().ok_or_else(|| fault("Recovery family chain ends before the certified revision"))?;
        let committed = self.witness.committed_at(&self.family, previous.revision).await?;
        if !witness_step::committed_link(committed == previous, follows(current.identity().revision, committed.revision)) {
            return Err(fault("Recovery family chain disagrees with the committed journal"));
        }
        Ok(committed)
    }

    async fn recovery_tip(&self, certified: HeadIdentity) -> Result<FamilyHeader> {
        let head = self.witness.read_index(&self.family).await?
            .ok_or_else(|| fault("Recovery needs a fresh committed family head"))?;
        let tip = open_checked(self.material.as_ref(), &self.family, head).await?;
        if !recovery_step::certified_revision_valid(certified.revision, tip.identity().revision) {
            return Err(fault("Recovery certificate names an uncommitted family revision"));
        }
        Ok(tip)
    }
}

fn publication_stable(
    selected: &CommittedCertificatePublication, current: &CommittedCertificatePublication,
) -> std::result::Result<bool, CertificateReadRefusal> {
    witness_step::settled_publication(current == selected, current.revision == selected.revision)
        .ok_or_else(|| CertificateReadRefusal::Integrity(fault("Recovery publication changed at its committed revision")))
}

fn check_publication_scope(
    cut: &DatabaseCut, database: Uuid, writer: NonZeroU64,
) -> std::result::Result<(), CertificateReadRefusal> {
    if !witness_step::publication_record_matches(cut.bucket.database == database, cut.writer_epoch == writer) {
        return Err(CertificateReadRefusal::Integrity(fault("Recovery publication names a different database or writer")));
    }
    Ok(())
}

fn restore_target<'a>(family: &RegionalFamilyRead, request: &RestoreRequest<'a>) -> Result<(&'a DatabaseCut, &'a RegionalKey)> {
    let fence = &request.grant.fence;
    fence.loss.check(request.verified)?;
    let cut = request.verified.database(request.source)?;
    let bucket = &cut.bucket;
    require_bucket_family(&family.family, bucket)?;
    if family.material.region() != fence.loss.partner_region {
        return Err(fault("Family material is outside the admitted recovery region"));
    }
    let regional = bucket.regional_keys.iter().find(|key| key.region == fence.loss.partner_region).ok_or_else(invalid_bucket)?;
    if !recovery_step::restore_member_valid(request.member.is_nil(), request.verified.manifest().names(request.member)) {
        return Err(invalid_bucket());
    }
    Ok((cut, regional))
}

async fn check_manifest_registration(
    family: &RegionalFamilyRead, cut: &DatabaseCut, body: &CertificateBody, certificate: &[u8],
) -> Result<()> {
    if <[u8; 32]>::from(Sha256::digest(certificate)) != cut.certificate_digest {
        return Err(fault("Database certificate disagrees with the Cell recovery manifest"));
    }
    if !recovery_step::manifest_cut_matches(
        body.writer_epoch == cut.writer_epoch,
        cut.covered_position == body.through,
        cut.covered_version == body.through_version,
        cut.covered_time == body.through_time,
        cut.bucket_time == body.bucket_time,
    ) {
        return Err(fault("Database cut disagrees with the Cell recovery manifest"));
    }
    if family.material.read_registration(&cut.certificate_locator).await?
        != custody::registration(body, &cut.certificate_locator)?
    {
        return Err(fault("The surviving shipment registration disagrees with the signed recovery inventory"));
    }
    Ok(())
}

fn issuer_base(marks: &BTreeMap<Uuid, IssuerMark>, issuer: Uuid, target_mark: IssuerMark) -> Result<Option<IssuerMark>> {
    if target_mark.issuer != issuer {
        return Err(fault("The recovery issuer mark disagrees with its committed key"));
    }
    let base = witness_step::closure_base(marks.get(&issuer).copied(), IssuerMark { issuer, position: 0, chain: [0; 32] });
    Ok((base != target_mark).then_some(base))
}

async fn check_registrations(family: &FamilyHead, body: &CertificateBody, locator: &str) -> Result<()> {
    let expected = custody::registration(body, locator)?;
    for medium in [&family.serving, &family.recovery] {
        if !bucket_has_region(&body.bucket, medium.region()) || medium.read_registration(locator).await? != expected {
            return Err(fault("Both family regions must hold the exact shipment before the first copy"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
