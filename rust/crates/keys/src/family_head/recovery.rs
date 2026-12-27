//! Evidence and passive admission for the bucketed family-recovery cut.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::OnlineBounds;
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed};
use rtdb_blob::ObjectKey;
use rtdb_crypto::{PublicKey, Signer, signed::Signed};
use rtdb_value::{coord::{DatabaseId, Lsn, TimedCut, Version}, counter::follows, error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{DataKey, errors::{KEY_HOME, KEY_HOME_FAULT}, keyrings::LineageKey};
use rtdb_domain::storage_domain::StorageDomain;
use bucket_step::Admission;
use super::{FamilyAddress, FamilyHead, FamilyHeader, FamilyMaterialRead, FamilyWitnessRead, HeadIdentity, open_checked};

pub mod witness;
pub(super) use witness::authority_step::same_name;
pub mod buckets;
pub mod cell;
pub mod family_state;
pub mod custody;
pub mod failover;
pub mod image;
pub mod replaced;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bucket_step;
mod cose;
mod destroyed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_step;
mod opened;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recovery_step;
mod shipped;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod succession_step;
mod verified;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod witness_step;
pub use opened::EligibleBucket;
pub use shipped::{confirm_shipped_cut, confirm_unchanged_cut};

const BUCKET: &str = "rtdb.recovery-bucket/v2";

struct RecoveryBucketKey;
impl KeySource for RecoveryBucketKey {
    const DOMAIN: &'static str = "rtdb/recovery/bucket-key/v2";
}
const CHAIN: &[u8] = b"rtdb.recovery-issuer-chain/v1\0";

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

    fn end(&self, policy: Window) -> Result<Timestamp> {
        Ok(Timestamp(self.term(policy)?.end))
    }

    fn check(&self, policy: Window, at: Timestamp) -> Result<()> {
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

    fn binding(&self, locator: &str) -> Result<Binding> {
        Ok(Binding::new(BUCKET).with_part(&canonical(b"", &(self, locator))?))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IssuerMark {
    pub issuer: Uuid,
    pub position: u64,
    pub chain: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClosureLink {
    pub before: IssuerMark,
    pub position: u64,
    pub effect: [u8; 32],
}

impl ClosureLink {
    pub fn after(self) -> Result<IssuerMark> {
        if !recovery_step::closure_advances_position(self.before.position, self.position) {
            return Err(fault("A recovery closure link does not advance its issuer"));
        }
        let mut digest = Sha256::new();
        digest.update(CHAIN);
        digest.update(self.before.issuer.as_bytes());
        digest.update(self.before.position.to_be_bytes());
        digest.update(self.before.chain);
        digest.update(self.position.to_be_bytes());
        digest.update(self.effect);
        Ok(IssuerMark { issuer: self.before.issuer, position: self.position, chain: digest.finalize().into() })
    }
}

/// Proves the complete interval by starting at the signed base mark and ending at
/// the mark opened from committed family material.
pub fn verify_issuer_interval(base: IssuerMark, target: IssuerMark, interval: &[ClosureLink]) -> Result<()> {
    let mut previous = base;
    for link in interval {
        if link.before != previous {
            return Err(fault("Recovery issuer chain omits or replaces a closure"));
        }
        previous = link.after()?;
    }
    if previous != target {
        return Err(fault("Recovery issuer chain does not reach the committed mark"));
    }
    Ok(())
}

/// One inventoried recovery object.
/// Each region holds its own seal of the object under that region's bucket generation, so the inventory names the
/// plaintext every regional seal opens to, never one region's ciphertext.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Object {
    pub locator: String,
    /// SHA-256 of the plaintext object.
    pub sha256: [u8; 32],
    /// Length of the plaintext object.
    pub size: NonZeroU64,
    /// Inclusive position range. A base image covers its one applied position.
    pub first: u64,
    pub last: u64,
}

impl Object {
    /// Check opened plaintext against the signed inventory.
    pub fn verify(&self, plain: &[u8]) -> Result<()> {
        let digest: [u8; 32] = Sha256::digest(plain).into();
        let len_u64 = u64::try_from(plain.len()).ok();
        if !recovery_step::object_plaintext_matches(
            len_u64.is_some(),
            len_u64 == Some(self.size.get()),
            digest == self.sha256,
        ) {
            return Err(fault("Recovery object does not match the signed inventory"));
        }
        Ok(())
    }

    /// The inventory entry for `plain` at `locator` over the inclusive position range.
    pub fn describe(locator: String, first: u64, last: u64, plain: &[u8]) -> Result<Self> {
        let raw_len = u64::try_from(plain.len()).map_err(|_| fault("A recovery object is empty"))?;
        if !recovery_step::object_size_nonzero(raw_len) {
            return Err(fault("A recovery object is empty"));
        }
        let size = NonZeroU64::new(raw_len).ok_or_else(|| fault("A recovery object is empty"))?;
        Ok(Self { locator, sha256: Sha256::digest(plain).into(), size, first, last })
    }
}

/// Whether an image holds rows that a legal hold keeps. An image ends with its bucket, also while a hold stands, so after the
/// loss of a region such a database has to be imported before.
///
/// `NotKnown` counts like `Some`: whoever decides by this word treats only `None` as free of holds.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
pub enum HeldRows {
    /// Nobody read the holds at the cut.
    #[default]
    NotKnown,
    /// The holds at the cut were read, and none stands.
    None,
    Some,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CertificateBody {
    pub bucket: Bucket,
    pub writer_epoch: NonZeroU64,
    pub through: u64,
    /// The logical version of the source database at `through`, in its own version space: equal to the keeper position
    /// only on an aligned stream with no offset, so consumers compare versions with versions.
    pub through_version: u64,
    /// The version of the newest erase of whole rows that the image names as open. No family head holds such an erase, so no
    /// import accepts the image.
    pub open_erase: Option<u64>,
    pub held_rows: HeldRows,
    pub through_time: Timestamp,
    /// Witnessed capture time that selects the encryption bucket.
    pub bucket_time: Timestamp,
    pub base: Object,
    pub suffix: Vec<Object>,
    pub certified: HeadIdentity,
}

impl CertificateBody {
    fn check(&self, window: Window, certificate_locator: &str) -> Result<()> {
        self.bucket.check(window, self.bucket_time)?;
        self.check_body_header()?;
        let (prefix, _) = certificate_locator.rsplit_once('/')
            .ok_or_else(|| fault("Recovery certificate requires a scoped object prefix"))?;
        let prefix = ObjectKey::new(prefix).map_err(|_| fault("Recovery certificate has an invalid prefix"))?;
        let inventory = std::iter::once(certificate_locator).chain(
            std::iter::once(&self.base).chain(&self.suffix).map(|object| object.locator.as_str()),
        );
        let mut names = BTreeSet::new();
        for locator in inventory {
            let key = ObjectKey::new(locator).map_err(|_| fault("Recovery inventory has an invalid object key"))?;
            if locator.starts_with(custody::REGISTRATION_PREFIX) {
                return Err(fault("A recovery object cannot occupy the create-only registration namespace"));
            }
            if !key.is_under(&prefix) || key == prefix {
                return Err(fault("Recovery inventory leaves the certificate prefix"));
            }
            if !names.insert(locator) {
                return Err(fault("Recovery certificate repeats an inventory object"));
            }
        }
        self.check_suffix_continuity()
    }

    fn check_body_header(&self) -> Result<()> {
        if !recovery_step::cut_time_within_bucket(self.through_time.0, self.bucket_time.0) {
            return Err(fault("A recovery cut is later than its bucket admission time"));
        }
        if !recovery_step::open_erase_within_cut(
            self.open_erase.is_some(),
            self.open_erase.unwrap_or(0),
            self.through_version,
        ) {
            return Err(fault("A recovery certificate names an open erase outside its cut"));
        }
        if !recovery_step::certificate_base_valid(self.base.first, self.base.last, self.certified.revision) {
            return Err(fault("Recovery certificate has an invalid base or family identity"));
        }
        Ok(())
    }

    fn check_suffix_continuity(&self) -> Result<()> {
        let mut through = self.base.last;
        for extent in &self.suffix {
            if !recovery_step::suffix_extent_contiguous(follows(extent.first, through), extent.first, extent.last) {
                return Err(fault("Recovery certificate does not cover a contiguous suffix"));
            }
            through = extent.last;
        }
        if through != self.through {
            return Err(fault("Recovery inventory does not reach the certified cut"));
        }
        Ok(())
    }

    fn check_image_cut(&self, physical: Lsn, logical: TimedCut) -> Result<()> {
        if physical != Lsn(self.through) || logical.basis.database_id() != *self.bucket.database.as_bytes()
            || logical.basis.version().0 != self.through_version
            || logical.system_time != self.through_time
        {
            return Err(fault("The checked recovery image disagrees with the certified database, log cut or time"));
        }
        Ok(())
    }
}

/// A keeper-authenticated writer signing key at its position interval: the Logkeeper segment writer key of the
/// writer tenure that wrote the certified cut, lent for writer-tenure statements only
/// ([`logkeeper_contract::SignKind::Tenure`]), with the positions a quorum of its keepers signed it holds.
/// One writer epoch spans every segment its writer rolled onto, each under a fresh key, so a tenure is one segment's
/// interval within the epoch.
pub struct Tenure {
    pub domain: StorageDomain,
    pub database: Uuid,
    pub epoch: NonZeroU64,
    pub start: u64,
    pub end: u64,
    pub signer: PublicKey,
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
    body: CertificateBody,
    locator: String,
    signed: Vec<u8>,
}

/// Check the plaintext capture against its certificate body and the committed family chain, then seal every inventoried
/// object into each region under that region's own bucket generation and read it back there, and sign the certificate.
/// A region's copy counts only once it opens under that region's generation to exactly the inventoried plaintext.
pub async fn prepare_shipment<'a, B: RecoveryImageBuilder>(
    active: &RecoveryActivation, family: &FamilyHead, body: CertificateBody,
    writer: &dyn Signer, custody: &'a dyn RecoveryCustody, authority: &dyn RecoveryAuthority, locator: &str,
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
    if !tenure.covers(&body) || tenure.signer.digest() != writer.key_digest() {
        return Err(fault("The recovery signing key is outside its keeper tenure"));
    }
    let inventory = verify_shipment_inventory(&body, locator, objects)?;
    register_and_ship_shipment(active, family, body, writer, custody, authority, locator, chain, inventory, builder).await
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
    writer: &dyn Signer, custody: &'a dyn RecoveryCustody, authority: &dyn RecoveryAuthority, locator: &str,
    chain: Vec<FamilyHeader>, inventory: Vec<(Object, &[u8])>, builder: &B,
) -> Result<CertifiedShipment<'a>> {
    let opened = inventory.iter().map(|(_, plain)| Zeroizing::new(plain.to_vec())).collect();
    drop(check_recovery_image(&body, &chain, opened, builder, authority).await?);
    authority.eligible_bucket(&body.bucket).await?.check_cut(&body.bucket, Version(body.through_version))?;
    custody.register_shipment(&body, locator).await?;
    let expected = custody::registration(&body, locator)?;
    for medium in [&family.serving, &family.recovery] {
        if !bucket_has_region(&body.bucket, medium.region()) || medium.read_registration(locator).await? != expected {
            return Err(fault("Both family regions must hold the exact shipment before the first copy"));
        }
    }
    for region in &body.bucket.regional_keys {
        for (object, plain) in &inventory {
            let destination = RegisteredDestination { bucket: &body.bucket, regional: region, locator: &object.locator };
            ship_regional(active, custody, authority, destination, Version(body.through_version), plain).await?;
        }
    }
    let live = authority.eligible_bucket(&body.bucket).await?;
    live.check_cut(&body.bucket, Version(body.through_version))?;
    body.check(live.window(), locator)?;
    if body.bucket_time > live.witnessed_now() { return Err(fault("Recovery bucket admission time is in the future")); }
    drop(live);
    let certificate = Signed::sign(&body, writer)?;
    Ok(CertifiedShipment { custody, body, locator: locator.to_owned(), signed: certificate.as_bytes().to_vec() })
}

/// Read-only certificate access requires the live journal and the exact bucket key of the region that sealed it.
/// Returns the authenticated body and the exact signed certificate bytes the Cell manifest's digest names.
fn open_certificate(
    _active: &RecoveryActivation, expected: &Bucket, live: &EligibleBucket, tenure: &Tenure,
    locator: &str, sealed: &[u8],
) -> Result<(CertificateBody, Vec<u8>)> {
    let opened = open_bucket_record(expected, locator, live.key(), sealed)?;
    let body = Signed::<CertificateBody>::from_bytes(&opened)
        .and_then(|signed| signed.verify_in_context(&tenure.signer, logkeeper_contract::SignKind::Tenure.context()))
        .map_err(|_| fault("Recovery certificate signature does not check"))?;
    if body.bucket != *expected || !tenure.covers(&body) {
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
    active: &RecoveryActivation, custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority,
    destination: RegisteredDestination<'_>, at: Version, plain: &[u8],
) -> Result<()> {
    let RegisteredDestination { bucket, regional, locator } = destination;
    let live = authority.open_regional_bucket(bucket, regional).await?;
    live.check_cut(bucket, at)?;
    let sealed = seal_object(active, bucket, locator, live.key(), plain)?;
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
        let mut attempts = BTreeMap::new();
        for region in [&family.serving, &family.recovery] {
            attempts = Self::merge_region(attempts, region.registered_shipments().await?)?;
        }
        attempts.retain(|_, body| {
            recovery_step::bucket_family_matches(
                body.bucket.domain == head.family().domain.as_str(), body.bucket.founder == head.family().founder,
            )
        });
        Ok(attempts)
    }

    fn merge_region(
        mut attempts: BTreeMap<String, CertificateBody>, shipments: Vec<(String, CertificateBody)>,
    ) -> Result<BTreeMap<String, CertificateBody>> {
        use recovery_step::Registration;

        let mut seen = BTreeSet::new();
        for (locator, body) in shipments {
            let fresh = seen.insert(locator.clone());
            let prior = attempts.get(&locator).map(|held| held == &body);
            match recovery_step::registration(fresh, prior) {
                Registration::Repeated => return Err(fault("A regional listing repeats a shipment registration")),
                Registration::Conflict => return Err(fault("Regional shipment registrations disagree on the certificate")),
                Registration::Keep => {}
                Registration::Insert => { attempts.insert(locator, body); }
            }
        }
        Ok(attempts)
    }

    /// The decision is the verified [`settlement::answer`] (Lean `RTDB.Erase.ReplicaSettlement.answer`); for an unavailable answer this
    /// gathers each unavailable region's earliest outage start.
    fn from_frozen_shipments(buckets: &[BucketSettlement]) -> Self {
        let facts: Vec<settlement::Facts> = buckets.iter().map(BucketSettlement::facts).collect();
        match settlement::answer(&facts) {
            settlement::Answer::Pending => Self::Pending,
            settlement::Answer::Settled => Self::Settled,
            settlement::Answer::Unavailable => {
                let mut unavailable = BTreeMap::<String, Timestamp>::new();
                for bucket in buckets {
                    for (region, outcome) in bucket.bucket.regional_keys.iter().zip(bucket.regional) {
                        if let RegionalSettlement::UnavailableSince(since) = outcome {
                            unavailable.entry(region.region.clone())
                                .and_modify(|earliest| *earliest = (*earliest).min(since)).or_insert(since);
                        }
                    }
                }
                Self::UnavailableRegions(unavailable)
            }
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
        let head = self.witness.read_index(&self.family).await?
            .ok_or_else(|| fault("Recovery needs a fresh committed family head"))?;
        let tip = open_checked(self.material.as_ref(), &self.family, head).await?;
        if !recovery_step::certified_revision_valid(certified.revision, tip.identity().revision) {
            return Err(fault("Recovery certificate names an uncommitted family revision"));
        }
        let mut current = tip;
        let mut chain = Vec::new();
        while current.identity().revision > certified.revision {
            let previous = current.predecessor().ok_or_else(|| fault("Recovery family chain ends before the certified revision"))?;
            let committed = self.witness.committed_at(&self.family, previous.revision).await?;
            if committed != previous || !follows(current.identity().revision, committed.revision) {
                return Err(fault("Recovery family chain disagrees with the committed journal"));
            }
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

fn check_live_bucket(expected: &Bucket, actual: &Bucket, window: Window, now: Timestamp) -> Result<()> {
    if actual != expected {
        return Err(fault("Recovery authority opened a different bucket"));
    }
    expected.check(window, expected.start)?;
    match bucket_step::admission(expected.start.0, expected.expires_at.0, now.0) {
        Admission::Open => Ok(()),
        Admission::TooEarly => {
            Err(Anomaly::from_code(KEY_HOME, "Recovery requires an admission time in the bucket's lifetime"))
        }
        Admission::Expired => {
            Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::KeyExpired).code(), "The recovery bucket has expired"))
        }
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
    /// ([`cell::ReaderGrant::admit_reader`]), and register the replacement's exact custody
    /// for later erasures before returning. A changed family revision retries the closure check.
    /// Recover an ambiguous outcome by the exact registration before returning.
    async fn register_exposure(&self, exposure: RecoveryExposure<'_>) -> Result<Exposure>;
    /// Open the source fork family's lineage key for a replacement that inherits the source's lineage, after the same
    /// live-bucket admission as a bucket key. It is never a bucket key generation and never a source credential: the
    /// replacement Cell wraps it under its own key home ([`crate::keyrings::LineageSecrets::adopt`]).
    /// The settled fence's reader is admitted on `now`, a fresh online keeper round the caller took for this opening.
    async fn inherited_lineage(&self, bucket: &Bucket, now: OnlineBounds) -> Result<LineageKey>;
}

pub struct RecoveryExposure<'a> {
    pub cut: &'a cell::DatabaseCut,
    pub region: &'a RegionalKey,
    pub fence: &'a cell::WriterFence,
    pub observed_family: HeadIdentity,
    pub replacement: Uuid,
    /// A fresh online keeper round, taken for this registration, on which the fence's reader is admitted.
    pub now: OnlineBounds,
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
    pub verified: &'a cell::VerifiedCellCut<'a>,
    pub source: Uuid,
    pub grant: &'a cell::ReaderGrant,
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

/// What a checked database certificate read established, without its opening: the data a partner Cell's Control
/// relays to the operator. It proves nothing by itself; only the recovery node that checked it constructs one from a
/// [`VerifiedCertificateRead`], and Control receives it over the authenticated peer channel it dialed.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CertificateReadReport {
    /// The signed database certificate whose digest the Cell manifest records.
    pub certificate: Vec<u8>,
    pub certified_head: HeadIdentity,
    pub checked_head: HeadIdentity,
    pub cut: TimedCut,
    pub bucket: Bucket,
    pub bucket_end: Timestamp,
    pub bucket_time: Timestamp,
    pub writer_epoch: NonZeroU64,
    pub covered_log_position: u64,
    pub witnessed_now: Timestamp,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommittedCertificatePublication {
    pub revision: NonZeroU64,
    pub cut: cell::DatabaseCut,
}

#[derive(Debug)]
pub enum CertificateReadRefusal {
    Unavailable(Anomaly),
    Integrity(Anomaly),
}

/// A read of the existing publication journal at a quorum-confirmed ReadIndex.
#[async_trait]
pub trait CertificatePublications: Send + Sync {
    /// Select the newest eligible publication for this exact scope and writer, judging its expiry on `now`, a fresh keeper round.
    /// Return `None` only if authoritative evidence rules out every candidate, because the caller takes it for the proof that
    /// no certificate covers anything. A host clock is no such evidence.
    /// An unresolved newer publication or unavailable eligibility evidence yields Unavailable.
    async fn newest_eligible(
        &self, family: &FamilyAddress, database: Uuid, writer: NonZeroU64, now: OnlineBounds,
    ) -> std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal>;
}

pub struct CertificateReadPorts<'a, B> {
    pub publications: &'a dyn CertificatePublications,
    pub clock: &'a dyn cell::KeeperClock,
    /// Exact reads within this family's admitted regional custody and publication prefix.
    pub reader: &'a dyn RecoveryRead,
    pub authority: &'a dyn RecoveryAuthority,
    pub builder: &'a B,
}

impl<B> CertificateReadPorts<'_, B> {
    async fn newest(
        &self, family: &FamilyAddress, database: Uuid, writer: NonZeroU64,
    ) -> std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal> {
        let now = self.clock.round().await.map_err(CertificateReadRefusal::Unavailable)?;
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
        &self, active: &RecoveryActivation, selected: &cell::FencedDatabaseCut<'_>,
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
            let cut = &selected.cut;
            if cut.bucket.database != database || cut.writer_epoch != expected_writer {
                return Err(CertificateReadRefusal::Integrity(fault("Recovery publication names a different database or writer")));
            }
            let checked = verify_certificate_read(active, self, cut, ports.reader, ports.authority, ports.builder).await;
            let Some(current) = ports.newest(&self.family, database, expected_writer).await? else { return Ok(None); };
            if current == selected { return checked.map(|(read, _)| Some(read)).map_err(CertificateReadRefusal::from); }
            if current.revision == selected.revision {
                return Err(CertificateReadRefusal::Integrity(fault("Recovery publication changed at its committed revision")));
            }
            selected = current;
        }
        Err(CertificateReadRefusal::Unavailable(Anomaly::from_code(KEY_HOME, "Recovery publication selection is unsettled")))
    }
}

impl From<Anomaly> for CertificateReadRefusal {
    fn from(error: Anomaly) -> Self {
        if recovery_step::refusal_is_integrity(
            matches!(error.kind, Kind::Fault(_)),
            matches!(error.kind, Kind::Incorrect(_)),
            matches!(error.kind, Kind::NotFound(NotFoundKind::MissingObject)),
        ) {
            Self::Integrity(error)
        } else {
            Self::Unavailable(error)
        }
    }
}

/// Check the exact committed cut selected by an authoritative publication or settled regional loss.
async fn verify_certificate_read<B: RecoveryImageBuilder>(
    active: &RecoveryActivation, family: &RegionalFamilyRead, cut: &cell::DatabaseCut,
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
    reader: &dyn RecoveryRead, authority: &dyn RecoveryAuthority, builder: &B, clock: &dyn cell::KeeperClock,
) -> Result<B::Image> {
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
    for _ in 0..16 {
        let (image, opening) = open_regional_image(active, family, cut, regional, reader, authority, builder).await?;
        let now = clock.round().await?;
        match authority.register_exposure(RecoveryExposure {
            cut, region: regional, fence, observed_family: opening.observed, replacement: request.member, now,
        }).await? {
            // A round begun after the registration admits the image, dropped on refusal; the registration stays, as a
            // record of custody.
            Exposure::Registered => return request.grant.keep_after(clock, image).await,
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
    active: &RecoveryActivation, family: &RegionalFamilyRead, cut: &cell::DatabaseCut, regional: &RegionalKey,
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
    if <[u8; 32]>::from(Sha256::digest(&certificate)) != cut.certificate_digest {
        return Err(fault("Database certificate disagrees with the Cell recovery manifest"));
    }
    if !recovery_step::manifest_cut_matches(
        body.writer_epoch == cut.writer_epoch,
        through == body.through,
        cut.covered_version == body.through_version,
        cut.covered_time == body.through_time,
        cut.bucket_time == body.bucket_time,
    ) {
        return Err(fault("Database cut disagrees with the Cell recovery manifest"));
    }
    if family.material.read_registration(&cut.certificate_locator).await?
        != custody::registration(&body, &cut.certificate_locator)?
    {
        return Err(fault("The surviving shipment registration disagrees with the signed recovery inventory"));
    }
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
                    Kind::NotFound(NotFoundKind::CutRetired).code(),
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
    if marks.keys().any(|issuer| !target.contains_key(issuer)) {
        return Err(fault("The committed recovery state is missing a previously opened issuer"));
    }
    for (&issuer, &target_mark) in &target {
        if target_mark.issuer != issuer {
            return Err(fault("The recovery issuer mark disagrees with its committed key"));
        }
        let base = marks.get(&issuer).copied().unwrap_or(IssuerMark { issuer, position: 0, chain: [0; 32] });
        if base != target_mark {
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
    _active: &RecoveryActivation, bucket: &Bucket, locator: &str, key: &DataKey, bytes: &[u8],
) -> Result<Vec<u8>> {
    let key = KeyMaterial::<RecoveryBucketKey>::from_secret(key.clone());
    Ok(Record::seal(&key, &bucket.binding(locator)?, NonceMode::Random(rtdb_effects::system::entropy().as_ref()), bytes)?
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
    Record::open(&key, &bucket.binding(locator)?, &Sealed::from_bytes(sealed.to_vec()))
}

fn canonical<T: Serialize>(domain: &[u8], value: &T) -> Result<Vec<u8>> {
    let mut bytes = domain.to_vec();
    serde_json::to_writer(&mut bytes, value).map_err(|_| fault("Recovery evidence could not be encoded"))?;
    Ok(bytes)
}

fn invalid_bucket() -> Anomaly { fault("Invalid recovery bucket coordinates or policy") }
fn fault(message: &'static str) -> Anomaly { Anomaly::from_code(KEY_HOME_FAULT, message) }

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settlement;

#[cfg(test)]
mod tests;
