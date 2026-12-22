//! Evidence and passive admission for the bucketed family-recovery cut.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::OnlineBounds;
use rtdb_seal::{Binding, KeyMaterial, KeySource, NonceMode, Record, Sealed};
use rtdb_blob::ObjectKey;
use rtdb_crypto::{PublicKey, Signer, signed::Signed};
use rtdb_value::{coord::{DatabaseId, Lsn, TimedCut}, error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{DataKey, StorageDomain, errors::{KEY_HOME, KEY_HOME_FAULT}, keyrings::LineageKey};
use super::{FamilyAddress, FamilyHead, FamilyHeader, FamilyMaterialRead, FamilyWitnessRead, HeadIdentity, open_checked};

pub mod witness;
pub mod buckets;
pub mod cell;
pub mod family_state;
pub mod custody;
pub mod image;
pub mod replaced;
mod cose;

const BUCKET: &str = "rtdb.recovery-bucket/v2";

struct RecoveryBucketKey;
impl KeySource for RecoveryBucketKey {
    const DOMAIN: &'static str = "rtdb/recovery/bucket-key/v2";
}
const CHAIN: &[u8] = b"rtdb.recovery-issuer-chain/v1\0";

/// The owner releases this gate after the qualification recorded in VERIFY-DEBT.
///
/// Four defects must be fixed first.
///
/// - A replacement roots its fork family in its own storage domain (`inherit_birth`), so the
///   family register of the source's domain does not list it. A dropped sibling there is then judged to have no living relative,
///   and an erase that it can never publish leaves neither a flag on the replacement nor an incident (TRACE.md).
/// - Two databases of one family that are imported each become a root of the same founder in this domain. Collection takes any
///   such root for the last member of its family (`forget_ended`, `rtdb_lineage::lineage_secrets::destroy_last_member`), so the
///   disposal of the first destroys the founder's key, and the other cannot be read any more. Record every imported root
///   under the founder before its birth record (`inherit_birth`, `rejoin_birth`), and destroy the key only once that list is
///   closed and empty.
/// - The versions of an import run ahead of its log positions, and a birth takes the one for the other. Until births tell them
///   apart, no such database has a child: a fork, a filtered fork and the successor of a declared loss are refused
///   (`rtdb/fork-offset-source`). An imported database that is lost would then have no successor.
/// - Witness time is a host clock, and each change of the Cell record keeps the highest reading (`RecoveryWitness`). One clock
///   that runs fast destroys no bucket any more (`buckets::ExpiredBucket`), but until true time catches up every certificate
///   is refused as expired, also for the partner of a lost region. Judge the liveness of a certificate on keeper rounds, and
///   number the barriers without a clock.
pub struct RecoveryActivation(());

impl RecoveryActivation {
    pub fn require() -> Result<Self> {
        Err(Anomaly::from_code(KEY_HOME, "Bucketed family recovery has not passed the activation gate"))
    }
}

#[cfg(test)]
pub(super) fn activation_for_test() -> RecoveryActivation {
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
    fn end(&self, policy: Window) -> Result<Timestamp> {
        let width = i64::try_from(policy.width_micros.get()).map_err(|_| invalid_bucket())?;
        self.start.0.checked_add(width).map(Timestamp).ok_or_else(invalid_bucket)
    }

    fn check(&self, policy: Window, at: Timestamp) -> Result<()> {
        StorageDomain::new(self.domain.as_str())?;
        self.checked_generations()?;
        let width = i64::try_from(policy.width_micros.get()).map_err(|_| invalid_bucket())?;
        let window = i64::try_from(policy.window_micros.get()).map_err(|_| invalid_bucket())?;
        let next = self.end(policy)?;
        let expiry = self.start.0.checked_add(window).ok_or_else(invalid_bucket)?;
        if self.founder.is_nil() || self.class.is_empty()
            || window < width || self.start == Timestamp::MIN || self.expires_at != Timestamp(expiry)
            || at < self.start || at >= next
        {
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
        if self.position <= self.before.position {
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
        if u64::try_from(plain.len()).ok() != Some(self.size.get()) || digest != self.sha256 {
            return Err(fault("Recovery object does not match the signed inventory"));
        }
        Ok(())
    }

    /// The inventory entry for `plain` at `locator` over the inclusive position range.
    pub fn describe(locator: String, first: u64, last: u64, plain: &[u8]) -> Result<Self> {
        let size = u64::try_from(plain.len()).ok().and_then(NonZeroU64::new)
            .ok_or_else(|| fault("A recovery object is empty"))?;
        Ok(Self { locator, sha256: Sha256::digest(plain).into(), size, first, last })
    }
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
        if self.through_time > self.bucket_time {
            return Err(fault("A recovery cut is later than its bucket admission time"));
        }
        if self.base.first != self.base.last || self.certified.revision == 0 {
            return Err(fault("Recovery certificate has an invalid base or family identity"));
        }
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
        let mut through = self.base.last;
        for extent in &self.suffix {
            if through.checked_add(1) != Some(extent.first) || extent.last < extent.first {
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
        self.domain.as_str() == body.bucket.domain.as_str() && self.database == body.bucket.database
            && self.epoch == body.writer_epoch && self.start <= body.through && body.through < self.end
    }
}

/// The signed certificate of this creation attempt, not yet sealed into either region.
pub struct CertifiedShipment<'a> {
    custody: &'a dyn RecoveryCustody,
    body: CertificateBody,
    locator: String,
    signed: Vec<u8>,
}

impl CertifiedShipment<'_> {
    /// Publish the certificate after all covered objects read back from both regions.
    ///
    /// The first region of the signed pair fixes the signed certificate by create-only publication under its own
    /// bucket generation. A retry authenticates that durable winner, seals its exact signed bytes under the partner
    /// region's generation and reads them back there. The Cell manifest records the digest of the signed certificate,
    /// which both regional seals open to.
    pub async fn publish(
        &self, active: &RecoveryActivation, authority: &dyn RecoveryAuthority,
    ) -> Result<cell::ShippedDatabaseCut> {
        let custody = self.custody;
        let bucket = &self.body.bucket;
        let through = self.body.through;
        authority.eligible_bucket(bucket).await?.check_cut(bucket, through)?;
        let [first, partner] = &bucket.regional_keys;
        let live = authority.open_regional_bucket(bucket, first).await?;
        live.check_cut(bucket, through)?;
        let sealed = seal_object(active, bucket, &self.locator, &live.key, &self.signed)?;
        drop(live);
        let put = custody.create(RegisteredDestination { bucket, regional: first, locator: &self.locator }, &sealed).await;
        let stored = match custody.read_sealed(bucket, &first.region, &self.locator).await {
            Ok(stored) => stored,
            Err(error) => { put?; return Err(error); }
        };
        let tenure = authority.tenure(bucket, self.body.writer_epoch, through).await?;
        let live = authority.open_regional_bucket(bucket, first).await?;
        live.check_cut(bucket, through)?;
        let (winner, signed) = open_certificate(active, bucket, &live, &tenure, &self.locator, &stored)?;
        drop(live);
        if winner != self.body {
            return Err(fault("The registered certificate locator holds a different recovery cut"));
        }
        let destination = RegisteredDestination { bucket, regional: partner, locator: &self.locator };
        ship_regional(active, custody, authority, destination, through, &signed).await?;
        authority.eligible_bucket(bucket).await?.check_cut(bucket, through)?;
        Ok(cell::ShippedDatabaseCut(cell::DatabaseCut {
            bucket: self.body.bucket.clone(),
            writer_epoch: self.body.writer_epoch,
            covered_position: through,
            covered_version: self.body.through_version,
            covered_time: self.body.through_time,
            bucket_time: self.body.bucket_time,
            certificate_locator: self.locator.clone(),
            certificate_digest: Sha256::digest(&signed).into(),
        }))
    }
}

/// Confirm a database cut the node holding its writer seat shipped and returned: the certificate it names reads back
/// from both regions, opens under each region's own bucket generation, authenticates under the writer tenure the witness
/// recorded for its exact cut, and is the cut's exact signed certificate, in a live bucket.
/// A whole-Cell pass admits a cut into its manifest only this way, so no holder's answer alone certifies a cut.
pub async fn confirm_shipped_cut(
    active: &RecoveryActivation, cut: cell::DatabaseCut, custody: &dyn RecoveryCustody, authority: &dyn RecoveryAuthority,
) -> Result<cell::ShippedDatabaseCut> {
    let bucket = &cut.bucket;
    let through = cut.covered_position;
    authority.eligible_bucket(bucket).await?.check_cut(bucket, through)?;
    let tenure = authority.tenure(bucket, cut.writer_epoch, through).await?;
    for regional in &bucket.regional_keys {
        let stored = custody.read_sealed(bucket, &regional.region, &cut.certificate_locator).await?;
        let live = authority.open_regional_bucket(bucket, regional).await?;
        live.check_cut(bucket, through)?;
        let (body, signed) = open_certificate(active, bucket, &live, &tenure, &cut.certificate_locator, &stored)?;
        drop(live);
        let digest: [u8; 32] = Sha256::digest(&signed).into();
        if digest != cut.certificate_digest || body.writer_epoch != cut.writer_epoch || body.through != through
            || body.through_version != cut.covered_version || body.through_time != cut.covered_time
            || body.bucket_time != cut.bucket_time
        {
            return Err(fault("A shipped database cut disagrees with the certificate its regions hold"));
        }
    }
    authority.eligible_bucket(bucket).await?.check_cut(bucket, through)?;
    Ok(cell::ShippedDatabaseCut(cut))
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
    live.check_cut(&body.bucket, body.through)?;
    body.check(live.window, locator)?;
    if body.bucket_time > live.witnessed_now {
        return Err(fault("Recovery bucket admission time is in the future"));
    }
    drop(live);
    let tenure = authority.tenure(&body.bucket, body.writer_epoch, body.through).await?;
    let chain = RegionalFamilyRead::new(family.family.clone(), family.witness.clone(), family.serving.clone())
        .recovery_chain(body.certified).await?;
    if !tenure.covers(&body) || tenure.signer.digest() != writer.key_digest() {
        return Err(fault("The recovery signing key is outside its keeper tenure"));
    }
    if objects.contains_key(locator) || objects.len() != body.suffix.len() + 1 {
        return Err(fault("Recovery shipment has an invalid certificate locator or object count"));
    }
    let inventory = std::iter::once(&body.base).chain(&body.suffix).map(|object| {
        let plain = objects.get(&object.locator).ok_or_else(|| fault("Recovery shipment lacks a covered object"))?;
        object.verify(plain)?;
        Ok((object, plain.as_slice()))
    }).collect::<Result<Vec<_>>>()?;
    let opened = inventory.iter().map(|(_, plain)| Zeroizing::new(plain.to_vec())).collect();
    drop(check_recovery_image(&body, &chain, opened, builder, authority).await?);

    authority.eligible_bucket(&body.bucket).await?.check_cut(&body.bucket, body.through)?;
    custody.register_shipment(&body, locator).await?;
    let expected = custody::registration(&body, locator)?;
    for medium in [&family.serving, &family.recovery] {
        if !body.bucket.regional_keys.iter().any(|key| key.region == medium.region())
            || medium.read_registration(locator).await? != expected
        {
            return Err(fault("Both family regions must hold the exact shipment before the first copy"));
        }
    }
    for region in &body.bucket.regional_keys {
        for (object, plain) in &inventory {
            let destination = RegisteredDestination { bucket: &body.bucket, regional: region, locator: &object.locator };
            ship_regional(active, custody, authority, destination, body.through, plain).await?;
        }
    }
    let live = authority.eligible_bucket(&body.bucket).await?;
    live.check_cut(&body.bucket, body.through)?;
    body.check(live.window, locator)?;
    if body.bucket_time > live.witnessed_now {
        return Err(fault("Recovery bucket admission time is in the future"));
    }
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
    let opened = open_bucket_record(expected, locator, &live.key, sealed)?;
    let body = Signed::<CertificateBody>::from_bytes(&opened)
        .and_then(|signed| signed.verify_in_context(&tenure.signer, logkeeper_contract::SignKind::Tenure.context()))
        .map_err(|_| fault("Recovery certificate signature does not check"))?;
    if body.bucket != *expected || !tenure.covers(&body) {
        return Err(fault("Recovery certificate does not authenticate its exact bucket and writer cut"));
    }
    body.check(live.window, locator)?;
    if body.bucket_time > live.witnessed_now {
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
    destination: RegisteredDestination<'_>, through: u64, plain: &[u8],
) -> Result<()> {
    let RegisteredDestination { bucket, regional, locator } = destination;
    let live = authority.open_regional_bucket(bucket, regional).await?;
    live.check_cut(bucket, through)?;
    let sealed = seal_object(active, bucket, locator, &live.key, plain)?;
    let put = custody.create(destination, &sealed).await;
    let stored = match custody.read_sealed(bucket, &regional.region, locator).await {
        Ok(stored) => stored,
        Err(error) => { put?; return Err(error); }
    };
    if !open_bucket_record(bucket, locator, &live.key, &stored).is_ok_and(|opened| opened.as_slice() == plain) {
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
    /// The contract every implementation owes, flag by flag (Bijection
    /// `Holds.Port.JointErasureRetirement.Reads`, which `replica_settled_admits` takes): `escrow_irreversibly_expired`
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
        let mut attempts = BTreeMap::new();
        // The physical registration key is derived from the locator alone.
        // Compare both media before trusting either body's family fields.
        for region in [&family.serving, &family.recovery] {
            let mut seen = BTreeSet::new();
            for (locator, body) in region.registered_shipments().await? {
                if !seen.insert(locator.clone()) {
                    return Err(fault("A regional listing repeats a shipment registration"));
                }
                if let Some(prior) = attempts.get(&locator) {
                    if prior != &body {
                        return Err(fault("Regional shipment registrations disagree on the certificate"));
                    }
                } else {
                    attempts.insert(locator, body);
                }
            }
        }
        attempts.retain(|_, body| {
            body.bucket.domain == head.family().domain.as_str() && body.bucket.founder == head.family().founder
        });
        Ok(attempts)
    }

    /// The decision is the verified [`settlement::answer`] (Bijection's `replicaAnswer`); for an unavailable answer this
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
        self.window_micros.get().checked_add(self.width_micros.get())
            .and_then(|bound| bound.checked_add(deletion_micros.get()))
            .ok_or_else(invalid_bucket)
    }
}

fn require_bucket_family(family: &FamilyAddress, bucket: &Bucket) -> Result<()> {
    if family.domain.as_str() != bucket.domain.as_str() || family.founder != bucket.founder {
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
        if certified.revision == 0 || certified.revision > tip.identity().revision {
            return Err(fault("Recovery certificate names an uncommitted family revision"));
        }
        let mut current = tip;
        let mut chain = Vec::new();
        while current.identity().revision > certified.revision {
            let previous = current.predecessor().ok_or_else(|| fault("Recovery family chain ends before the certified revision"))?;
            let committed = self.witness.committed_at(&self.family, previous.revision).await?;
            if committed != previous || committed.revision.checked_add(1) != Some(current.identity().revision) {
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

pub struct EligibleBucket {
    pub bucket: Bucket,
    pub window: Window,
    pub witnessed_now: Timestamp,
    pub signed_restorable_floor: u64,
    pub key: DataKey,
}

impl EligibleBucket {
    fn check(&self, expected: &Bucket) -> Result<()> {
        check_live_bucket(expected, &self.bucket, self.window, self.witnessed_now)
    }

    fn check_cut(&self, expected: &Bucket, through: u64) -> Result<()> {
        self.check(expected)?;
        if through < self.signed_restorable_floor {
            return Err(Anomaly::from_code(
                Kind::NotFound(NotFoundKind::CutRetired).code(), "Recovery request precedes the signed restorable floor",
            ));
        }
        Ok(())
    }
}

fn check_live_bucket(expected: &Bucket, actual: &Bucket, window: Window, now: Timestamp) -> Result<()> {
    if actual != expected {
        return Err(fault("Recovery authority opened a different bucket"));
    }
    expected.check(window, expected.start)?;
    if now == Timestamp::MIN || now < expected.start {
        return Err(Anomaly::from_code(KEY_HOME, "Recovery requires an admission time in the bucket's lifetime"));
    }
    if now >= expected.expires_at {
        return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::KeyExpired).code(), "The recovery bucket has expired"));
    }
    Ok(())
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
    /// ([`cell::WriterFence::admit_reader`]), and register the replacement's exact custody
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
    pub fence: &'a cell::WriterFence,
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
    /// Select the newest eligible publication for this exact scope and writer.
    /// Return `None` only if authoritative evidence rules out every candidate.
    /// An unresolved newer publication or unavailable eligibility evidence yields Unavailable.
    async fn newest_eligible(
        &self, family: &FamilyAddress, database: Uuid, writer: NonZeroU64,
    ) -> std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal>;
}

pub struct CertificateReadPorts<'a, B> {
    pub publications: &'a dyn CertificatePublications,
    /// Exact reads within this family's admitted regional custody and publication prefix.
    pub reader: &'a dyn RecoveryRead,
    pub authority: &'a dyn RecoveryAuthority,
    pub builder: &'a B,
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
        let Some(mut selected) = ports.publications.newest_eligible(&self.family, database, expected_writer).await? else {
            return Ok(None);
        };
        for _ in 0..16 {
            let cut = &selected.cut;
            if cut.bucket.database != database || cut.writer_epoch != expected_writer {
                return Err(CertificateReadRefusal::Integrity(fault("Recovery publication names a different database or writer")));
            }
            let checked = verify_certificate_read(active, self, cut, ports.reader, ports.authority, ports.builder).await;
            let Some(current) = ports.publications.newest_eligible(&self.family, database, expected_writer).await? else {
                return Ok(None);
            };
            if current == selected {
                return checked.map(|(read, _)| Some(read)).map_err(CertificateReadRefusal::from);
            }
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
        match &error.kind {
            Kind::Fault(_) | Kind::Incorrect(_) | Kind::NotFound(NotFoundKind::MissingObject) => Self::Integrity(error),
            _ => Self::Unavailable(error),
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
        current.check_cut(bucket, cut.covered_position)?;
        let bucket_end = bucket.end(current.window)?;
        let witnessed_now = current.witnessed_now;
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
    request.fence.loss.check(request.verified)?;
    let cut = request.verified.database(request.source)?;
    let bucket = &cut.bucket;
    require_bucket_family(&family.family, bucket)?;
    if family.material.region() != request.fence.loss.partner_region {
        return Err(fault("Family material is outside the admitted recovery region"));
    }
    let regional = bucket.regional_keys.iter().find(|key| key.region == request.fence.loss.partner_region).ok_or_else(invalid_bucket)?;
    if request.member.is_nil() || request.verified.database(request.member).is_ok() { return Err(invalid_bucket()); }
    for _ in 0..16 {
        let (image, opening) = open_regional_image(active, family, cut, regional, reader, authority, builder).await?;
        let now = clock.round().await?;
        match authority.register_exposure(RecoveryExposure {
            cut, region: regional, fence: request.fence, observed_family: opening.observed, replacement: request.member, now,
        }).await? {
            // A round begun after the registration admits the image, dropped on refusal; the registration stays, as a
            // record of custody.
            Exposure::Registered => return request.fence.keep_after(clock, image).await,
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
    let through = cut.covered_position;
    let live = authority.open_regional_bucket(bucket, regional).await?;
    live.check_cut(bucket, through)?;
    drop(live);
    let tenure = authority.tenure(bucket, cut.writer_epoch, through).await?;
    let sealed = reader.get(&cut.certificate_locator).await?;
    let current = authority.open_regional_bucket(bucket, regional).await?;
    current.check_cut(bucket, through)?;
    let (body, certificate) = open_certificate(active, bucket, &current, &tenure, &cut.certificate_locator, &sealed)?;
    drop(current);
    if <[u8; 32]>::from(Sha256::digest(&certificate)) != cut.certificate_digest {
        return Err(fault("Database certificate disagrees with the Cell recovery manifest"));
    }
    if body.writer_epoch != cut.writer_epoch || through != body.through || cut.covered_version != body.through_version
        || cut.covered_time != body.through_time || cut.bucket_time != body.bucket_time
    {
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
        let live = authority.open_regional_bucket(bucket, regional).await?;
        live.check_cut(bucket, through)?;
        drop(live);
        let sealed = reader.get(&object.locator).await?;
        let current = authority.open_regional_bucket(bucket, regional).await?;
        current.check_cut(bucket, through)?;
        objects.push(open_object(active, bucket, object, &current.key, &sealed)?);
    }
    let image = check_recovery_image(&body, &chain, objects, builder, authority).await?;
    let observed = chain.last().ok_or_else(|| fault("Recovery needs an observed committed family head"))?.identity();
    Ok((image, CertificateReadOpening {
        certificate, bucket: body.bucket, writer_epoch: body.writer_epoch,
        covered: Lsn(body.through), bucket_time: body.bucket_time, certified: body.certified, observed,
    }))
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
        if base == target_mark { continue; }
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
    }
    *marks = target;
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

mod settlement;

#[cfg(test)]
mod tests;
