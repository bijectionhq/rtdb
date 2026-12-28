//! The recovery witness: every quorum-confirmed register of whole-Cell recovery over one conditional-register port.
//!
//! Production backs [`WitnessRegisters`] with an Amazon DynamoDB global table in multi-Region strong consistency
//! (MRSC) across exactly three regions: the Cell's serving region, its recovery region and a third region.
//! A conditional single-item put is a linearizable compare-and-set and a strongly consistent get is a
//! quorum-confirmed fresh read, and both keep working in the two regions that survive the loss of any one.
//! MRSC has no transactions, so every fact one protocol step must observe atomically lives in one item:
//! the Cell record holds the issuer chain, the latest publication and the writer generation or its settled fence.
//! The live buckets lie in [`BucketPage`]s beside it, so the Cell record does not grow with the Cell. They need no common
//! observation with it: a bucket is only ever closed and its floor only ever raised, so a page that is read after the Cell
//! record can refuse a certificate and never admits one that the record did not name.
//! Immutable facts (family revisions, barriers, manifests) are create-only items that never change once written. A barrier or
//! manifest of a large Cell exceeds one item and is stored in parts ([`create_immutable`]).
//! Witness time is the local wall clock read after the strongly consistent read returns, raised by the configured
//! clock-error bound. No record holds it, so a host clock that runs fast refuses only what its own process asks.
//! Witness time admits no reader: a recovery reader is admitted only on a fresh keeper round
//! ([`super::cell::admit_reader`]). It only refuses: a cut whose bucket it reads as expired, and a
//! loss decision or fence whose reader grant it reads as expired. What another process reads later comes from a keeper round:
//! the time of a census ([`super::cell::CellBarrier::census`]) and the bucket time of a park.
//! It destroys nothing either: a bucket's keys go only on a keeper round past its expiry ([`super::buckets::ExpiredBucket`]),
//! and only such a round rules out the newest publication of a database.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, sync::Arc, time::Duration};

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use bijection_effects::WallClock;
use rtdb_domain::lapse::{DeadlineVerdict, IrreversibleDeadline, OnlineBounds};
use rtdb_storage_encoding::{algebra::join::reaches, coord::Version, counter::next_u64};
use rtdb_value::{error::{Anomaly, ConflictKind, Kind, NotFoundKind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use rtdb_keys::errors::KEY_HOME;
use rtdb_recovery_proof::{
    Bucket, CertificateReadRefusal, ClosureLink, IssuerMark, Window, canonical, check_live_bucket,
    cell::{AdmittedLoss, BarrierDatabase, CellBarrier, CellCertificate, CellCoverageRead, CellManifest, CellRecoveryRead, CellRecoveryView, DatabaseCut, LiveBucket, ReaderGrant, RegionLoss, WriterFence, WriterGeneration},
    verified::{live_end, one_lives},
};
use crate::family_head::recovery::{
    CertificatePublications, CommittedCertificatePublication, fault, require_bucket_family, witness_step,
    buckets::DestroyedBucket, cell::{CoverageJournal, ShippedDatabaseCut, WriterJournal},
};
use exposure_slot::Naming;
use record_step::{ExposureStep, GrantStep, PageStep, PublicationStep, next_version, put_landed};
use rtdb_domain::storage_domain::StorageDomain;
use crate::{
    family_head::{FamilyAddress, FamilyWitness, FamilyWitnessRead, retired_floor::{expired, raised}},
};
use rtdb_recovery_proof::HeadIdentity;

pub mod authority;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod authority_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exposure_slot;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;
#[cfg(any(test, feature = "test-support"))]
pub mod memory;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_step;
pub(in crate::family_head) use record_step::{
    HeaderLayout, HeaderRevision, JournalRead, Resolution, after_advance, header_layout, header_revision, journal_read, resolution,
};
pub mod tenure;

/// The largest value the witness writes in one item, below DynamoDB's 400 KB item limit with room for the key and version
/// attributes.
pub const MAX_RECORD_BYTES: usize = 350 * 1024;
const ATTEMPTS: usize = 16;
/// How many bucket pages are read at once.
const PAGE_READS: usize = 32;
const RECORD: &[u8] = b"rtdb.recovery-witness-record/v3\0";
const PARTS: &[u8] = b"rtdb.recovery-witness-parts/v1\0";
const CHANGE: &[u8] = b"rtdb.recovery-witness-change/v1\0";

/// One witness item's partition key: a kind and hex-encoded components, so no component can forge another's path.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct WitnessKey(String);

impl WitnessKey {
    fn new(kind: &'static str, parts: &[&[u8]]) -> Self {
        Self(key::spell(kind, parts))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Record kinds used to scope the partner grants to one cell.
    pub const CELL: &'static str = "cell";
    pub const EXPOSURE: &'static str = "exposure";

    pub fn cell(cell: &str) -> Self {
        Self::new(Self::CELL, &[cell.as_bytes()])
    }

    fn buckets(cell: &str, page: u8) -> Self {
        Self::new("buckets", &[cell.as_bytes(), &[page]])
    }

    fn part(cell: &str, digest: [u8; 32], index: u32) -> Self {
        Self::new("part", &[cell.as_bytes(), &digest, &index.to_be_bytes()])
    }

    fn barrier(cell: &str, barrier: NonZeroU64) -> Self {
        Self::new("barrier", &[cell.as_bytes(), &barrier.get().to_be_bytes()])
    }

    fn parked(cell: &str, park: &ParkBinding) -> Self {
        Self::new("parked", &[
            cell.as_bytes(), park.database.as_bytes(), &park.segment.to_be_bytes(),
            &park.root, &park.through.to_be_bytes(),
        ])
    }

    fn manifest(cell: &str, digest: [u8; 32]) -> Self {
        Self::new("manifest", &[cell.as_bytes(), &digest])
    }

    fn family_tip(family: &FamilyAddress) -> Self {
        Self::new("family-tip", &[family.domain.as_str().as_bytes(), family.founder.as_bytes()])
    }

    fn family_revision(family: &FamilyAddress, revision: u64) -> Self {
        Self::new("family", &[family.domain.as_str().as_bytes(), family.founder.as_bytes(), &revision.to_be_bytes()])
    }

    fn publication(family: &FamilyAddress, database: Uuid, writer: NonZeroU64) -> Self {
        Self::new("publication", &[
            family.domain.as_str().as_bytes(), family.founder.as_bytes(), database.as_bytes(), &writer.get().to_be_bytes(),
        ])
    }

    fn tenure(domain: &str, database: Uuid, epoch: NonZeroU64, through: u64) -> Self {
        Self::new("tenure", &[domain.as_bytes(), database.as_bytes(), &epoch.get().to_be_bytes(), &through.to_be_bytes()])
    }

    /// The complete first component and its separator, so a longer cell name cannot match.
    pub fn exposure_prefix(cell: &str) -> String {
        key::spell(Self::EXPOSURE, &[cell.as_bytes(), b""])
    }

    pub fn exposure(cell: &str, operation: Uuid, source: Uuid) -> Self {
        Self::new(Self::EXPOSURE, &[cell.as_bytes(), operation.as_bytes(), source.as_bytes()])
    }
}

/// One item as a strongly consistent read returned it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Stored {
    pub version: NonZeroU64,
    pub value: Vec<u8>,
}

/// The definitive answer to a conditional put.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Put {
    Applied,
    /// The condition failed: the item is absent, present, or at another version than expected.
    Refused,
}

/// The witness backend: one table of single-item registers in three regions.
#[async_trait]
pub trait WitnessRegisters: Send + Sync {
    /// A strongly consistent read, linearized after every put acknowledged before the call began.
    /// A replica that cannot reach another region answers unavailable, never an older item.
    async fn get(&self, key: &WitnessKey) -> Result<Option<Stored>>;

    /// One conditional single-item put: `None` creates an absent item, `Some(version)` replaces exactly that
    /// version, and the stored item carries the next version (one on create).
    /// A concurrent cross-region write, a timeout or a lost reply is an error with prior use unknown,
    /// which the caller settles by reading the item again.
    async fn put(&self, key: &WitnessKey, expected: Option<NonZeroU64>, value: &[u8]) -> Result<Put>;
}

/// Witness time: the wall clock after a strongly consistent read, raised by the clock-error bound.
pub struct WitnessTime {
    clock: Arc<dyn WallClock>,
    error_bound: Duration,
}

impl WitnessTime {
    pub fn new(clock: Arc<dyn WallClock>, error_bound: Duration) -> Self {
        Self { clock, error_bound }
    }

    fn now(&self) -> Timestamp {
        Timestamp(self.clock.now().saturating_add(self.error_bound).as_micros())
    }
}

enum Settled {
    Applied,
    Superseded,
}

/// Compare-and-put whose ambiguous outcome is settled by an exact read: the next version holding these exact bytes
/// confirms the put. Any other readback leaves the original failure unresolved.
async fn compare_and_put(
    registers: &dyn WitnessRegisters, key: &WitnessKey, observed: Option<NonZeroU64>, value: &[u8],
) -> Result<Settled> {
    if !witness_step::record_size_admitted(value.len(), MAX_RECORD_BYTES) {
        return Err(fault("A recovery witness record exceeds the item bound"));
    }
    let next = next_version(observed.map(NonZeroU64::get))
        .ok_or_else(|| fault("Recovery witness version exhausted"))?;
    match registers.put(key, observed, value).await {
        Ok(Put::Applied) => Ok(Settled::Applied),
        Ok(Put::Refused) => Ok(Settled::Superseded),
        Err(error) => {
            // A register that cannot be read settles nothing, so the outcome of the put stays unknown.
            let Ok(read) = registers.get(key).await else {
                return Err(error.with_prior_use_unknown());
            };
            if put_landed(next, read.map(|current| (current.version.get(), current.value == value))) {
                Ok(Settled::Applied)
            } else {
                Err(error.with_prior_use_unknown())
            }
        }
    }
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    canonical(RECORD, value)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let body = bytes.strip_prefix(RECORD).ok_or_else(|| fault("Recovery witness record has another format"))?;
    serde_json::from_slice(body).map_err(|_| fault("Recovery witness record does not decode"))
}

enum Step<R, O> {
    /// The register already holds this outcome.
    Done(O),
    Write(R, O),
}

/// Read, decide and compare-and-put one register until a decision applies on the version it read.
async fn update<R, O>(
    registers: &dyn WitnessRegisters, key: &WitnessKey, mut decide: impl FnMut(Option<R>) -> Result<Step<R, O>>,
) -> Result<O>
where
    R: Serialize + DeserializeOwned,
{
    for _ in 0..ATTEMPTS {
        let current = registers.get(key).await?;
        let version = current.as_ref().map(|stored| stored.version);
        let record = current.map(|stored| decode::<R>(&stored.value)).transpose()?;
        match decide(record)? {
            Step::Done(outcome) => return Ok(outcome),
            Step::Write(next, outcome) => match compare_and_put(registers, key, version, &encode(&next)?).await? {
                Settled::Applied => return Ok(outcome),
                Settled::Superseded => continue,
            },
        }
    }
    Err(Anomaly::from_code(KEY_HOME, "The recovery witness register did not settle"))
}

/// Names the parts of an immutable value that one item does not hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PartsRecord {
    digest: [u8; 32],
    parts: u32,
}

/// Publish an immutable value of any size under `key`. One that exceeds an item is written in parts under its own digest
/// first, and `key` then names them, so the item at `key` alone decides between two values, as it does for a small one.
async fn create_immutable(registers: &dyn WitnessRegisters, cell: &str, key: &WitnessKey, value: &[u8]) -> Result<()> {
    if witness_step::record_size_admitted(value.len(), MAX_RECORD_BYTES) {
        return create_item(registers, key, value).await;
    }
    let digest = Sha256::digest(value).into();
    let mut parts = 0;
    for part in value.chunks(MAX_RECORD_BYTES) {
        create_item(registers, &WitnessKey::part(cell, digest, parts), part).await?;
        parts += 1;
    }
    create_item(registers, key, &canonical(PARTS, &PartsRecord { digest, parts })?).await
}

/// The value that [`create_immutable`] published under `key`.
async fn read_immutable(registers: &dyn WitnessRegisters, cell: &str, key: &WitnessKey) -> Result<Option<Vec<u8>>> {
    let Some(stored) = registers.get(key).await? else { return Ok(None) };
    let Some(parts) = stored.value.strip_prefix(PARTS) else {
        return Ok(Some(stored.value));
    };
    let named: PartsRecord = serde_json::from_slice(parts)
        .map_err(|_| fault("Recovery witness parts do not decode"))?;
    let mut value = Vec::new();
    for index in 0..named.parts {
        let part = registers.get(&WitnessKey::part(cell, named.digest, index)).await?
            .ok_or_else(|| fault("A recovery witness value lacks a part"))?;
        value.extend_from_slice(&part.value);
    }
    if <[u8; 32]>::from(Sha256::digest(&value)) != named.digest {
        return Err(fault("The parts of a recovery witness value disagree with its digest"));
    }
    Ok(Some(value))
}

/// Create one immutable item: an existing one must hold the same bytes.
async fn create_item(registers: &dyn WitnessRegisters, key: &WitnessKey, value: &[u8]) -> Result<()> {
    match compare_and_put(registers, key, None, value).await? {
        Settled::Applied => Ok(()),
        Settled::Superseded => {
            let stored = registers.get(key).await?;
            match witness_step::immutable_create_step(stored.is_some(), stored.as_ref().is_some_and(|s| s.value == value)) {
                witness_step::ImmutableCreateOutcome::Matched => Ok(()),
                witness_step::ImmutableCreateOutcome::Diverged => Err(fault("An immutable recovery witness item holds different bytes")),
                witness_step::ImmutableCreateOutcome::Missing => Err(fault("A refused recovery witness create left no item")),
            }
        }
    }
}

// Cell record.

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct LinkRecord {
    before: IssuerMark,
    position: u64,
    effect: [u8; 32],
}

impl From<LinkRecord> for ClosureLink {
    fn from(link: LinkRecord) -> Self {
        Self { before: link.before, position: link.position, effect: link.effect }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PublicationRecord {
    digest: [u8; 32],
    barrier: NonZeroU64,
    before: IssuerMark,
    successors: Vec<LinkRecord>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct LiveRecord {
    bucket: Bucket,
    width_micros: NonZeroU64,
    window_micros: NonZeroU64,
    restorable_floor: u64,
}

impl LiveRecord {
    fn window(&self) -> Window {
        Window { width_micros: self.width_micros, window_micros: self.window_micros }
    }

    fn live(&self) -> LiveBucket {
        LiveBucket { bucket: self.bucket.clone(), window: self.window(), restorable_floor: Version(self.restorable_floor) }
    }
}

/// The live buckets of those databases of one Cell whose identity hashes to this page ([`bucket_page`]).
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BucketPage {
    cell: String,
    page: u8,
    live: Vec<LiveRecord>,
    /// The latest expiry of a bucket that was destroyed on this page. A keeper round proved that it has passed, so no bucket
    /// that expires by then is registered here again, and a closed bucket needs no record of its own.
    closed_through: Timestamp,
}

/// The page of `database`'s buckets. A digest spreads the databases evenly, whatever their identities have in common.
fn bucket_page(database: Uuid) -> u8 {
    let digest: [u8; 32] = Sha256::digest(database.as_bytes()).into();
    digest[0]
}

impl BucketPage {
    /// The page as it was read, or the empty one that no registration wrote yet.
    fn checked(read: Option<Self>, cell: &str, page: u8) -> Result<Self> {
        match read {
            None => Ok(Self { cell: cell.to_owned(), page, live: Vec::new(), closed_through: Timestamp::MIN }),
            Some(read) if read.cell == cell && read.page == page => Ok(read),
            Some(_) => Err(fault("A recovery bucket page names another Cell or page")),
        }
    }

    fn live_bucket(&self, bucket: &Bucket) -> Option<&LiveRecord> {
        self.live.iter().find(|live| live.bucket == *bucket)
    }

    fn holds_epoch(&self, bucket: &Bucket) -> bool {
        self.live.iter().any(|live| live.bucket.database == bucket.database && live.bucket.epoch == bucket.epoch)
    }

    fn closed(&self, bucket: &Bucket) -> bool {
        expired(self.closed_through.0, None, bucket.expires_at.0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AdmittedRecord {
    loss: RegionLoss,
    reader_expires_at: Timestamp,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
enum WriterRecord {
    Serving { generation: NonZeroU64, admitted: Option<AdmittedRecord> },
    Retired(ReaderGrant),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CellRecord {
    cell: String,
    head: IssuerMark,
    latest: Option<PublicationRecord>,
    writer: WriterRecord,
    /// How many barriers were numbered. No clock numbers them, so none can hold back the ones after it.
    barriers: u64,
}

#[derive(Serialize)]
enum CellChange<'a> {
    AdmitLoss(&'a AdmittedRecord),
    RenewReader(&'a AdmittedRecord),
    Retire(&'a ReaderGrant),
}

impl CellRecord {
    fn publish_manifest(
        &mut self, manifest: &CellManifest, digest: [u8; 32], over: Option<[u8; 32]>,
        live: &BTreeMap<Uuid, Vec<&LiveBucket>>, now: Timestamp,
    ) -> Result<IssuerMark> {
        let lost = !matches!(self.writer, WriterRecord::Serving { admitted: None, .. });
        let latest = self.latest.as_ref().map(|latest| latest.barrier.get());
        match record_step::publication_step(lost, latest, manifest.barrier.get()) {
            PublicationStep::Publish => {}
            PublicationStep::Stale => return Err(fault("The Cell manifest does not advance the current publication")),
            PublicationStep::Lost => return Err(writer_fenced()),
        }
        if self.latest.as_ref().map(|latest| latest.digest) != over {
            return Err(Anomaly::from_code(
                Kind::Conflict(ConflictKind::Conflict).code(), "The newest point of the Cell changed under this publication",
            ));
        }
        let judged: Vec<_> = manifest.certified_here().map(|cut| live_end(cut, live, now)).collect();
        one_lives(&judged)?;
        let before = self.head;
        let position = next_u64(before.position, || fault("Cell witness position exhausted"))?;
        self.head = ClosureLink { before, position, effect: digest }.after()?;
        self.latest = Some(PublicationRecord { digest, barrier: manifest.barrier, before, successors: Vec::new() });
        Ok(before)
    }

    /// Append one non-publication change to the issuer chain and to the latest publication's successors.
    fn link(&mut self, change: &CellChange<'_>) -> Result<()> {
        let effect = Sha256::digest(canonical(CHANGE, change)?).into();
        let position = next_u64(self.head.position, || fault("Cell witness position exhausted"))?;
        let link = ClosureLink { before: self.head, position, effect };
        self.head = link.after()?;
        if let Some(latest) = &mut self.latest {
            latest.successors.push(LinkRecord { before: link.before, position, effect });
        }
        Ok(())
    }

    fn generation(&self) -> WriterGeneration {
        match &self.writer {
            WriterRecord::Serving { generation, admitted } => WriterGeneration::Serving {
                generation: *generation,
                admitted_loss: admitted.as_ref().map(|admitted| AdmittedLoss {
                    loss: admitted.loss.clone(), reader_expires_at: admitted.reader_expires_at,
                }),
            },
            WriterRecord::Retired(grant) => WriterGeneration::Retired(grant.clone()),
        }
    }

    fn view(&self, now: Timestamp, live_buckets: Vec<LiveBucket>) -> CellRecoveryView {
        CellRecoveryView {
            cell: self.cell.clone(),
            head: self.head,
            now,
            latest: self.latest.as_ref().map(|latest| latest.digest),
            live_buckets,
            writer: self.generation(),
        }
    }
}

/// Identity of a park candidate, selected only by the checked Cold checkpoint of the same tenure.
pub struct ParkBinding {
    pub database: Uuid,
    pub segment: u128,
    pub root: [u8; 32],
    pub through: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
enum BarrierEntry {
    Serving { database: Uuid, writer_epoch: NonZeroU64, position: u64, recorded_time: Timestamp },
    Parked(Box<DatabaseCut>),
    Unread { database: Uuid },
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BarrierRecord {
    cell: String,
    source_region: String,
    partner_region: String,
    prefix: String,
    barrier: NonZeroU64,
    census: Timestamp,
    databases: Vec<BarrierEntry>,
}

impl From<&CellBarrier> for BarrierRecord {
    fn from(barrier: &CellBarrier) -> Self {
        Self {
            cell: barrier.cell.clone(),
            source_region: barrier.source_region.clone(),
            partner_region: barrier.partner_region.clone(),
            prefix: barrier.prefix.clone(),
            barrier: barrier.barrier,
            census: barrier.census,
            databases: barrier.databases.iter().map(|at| match barrier.parked.get(&at.database) {
                Some(cut) => BarrierEntry::Parked(Box::new(cut.clone())),
                None => BarrierEntry::Serving {
                    database: at.database, writer_epoch: at.writer_epoch, position: at.position, recorded_time: at.recorded_time,
                },
            }).chain(barrier.unread.iter().map(|database| BarrierEntry::Unread { database: *database })).collect(),
        }
    }
}

impl From<BarrierRecord> for CellBarrier {
    fn from(record: BarrierRecord) -> Self {
        let mut parked = std::collections::BTreeMap::new();
        let mut unread = BTreeSet::new();
        let mut databases = Vec::with_capacity(record.databases.len());
        for entry in record.databases {
            match entry {
                BarrierEntry::Serving { database, writer_epoch, position, recorded_time } =>
                    databases.push(BarrierDatabase { database, writer_epoch, position, recorded_time }),
                BarrierEntry::Parked(cut) => {
                    let at = BarrierDatabase::from(cut.as_ref());
                    parked.insert(at.database, *cut);
                    databases.push(at);
                }
                BarrierEntry::Unread { database } => { unread.insert(database); }
            }
        }
        Self {
            cell: record.cell,
            source_region: record.source_region,
            partner_region: record.partner_region,
            prefix: record.prefix,
            barrier: record.barrier,
            census: record.census,
            databases,
            parked,
            unread,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FamilyRevisionRecord {
    identity: HeadIdentity,
    predecessor: Option<HeadIdentity>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct FamilyTipRecord {
    revision: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct NewestPublicationRecord {
    revision: NonZeroU64,
    cut: DatabaseCut,
}

/// The certified image of one parked checkpoint, and the family head that its certificate names.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ParkedRecord {
    cut: DatabaseCut,
    certified: HeadIdentity,
}

/// The recovery witness over its registers and clock. It holds no activation: the protocol steps that consume
/// its ports demand the activation themselves.
pub struct RecoveryWitness {
    registers: Arc<dyn WitnessRegisters>,
    time: WitnessTime,
}

impl RecoveryWitness {
    pub fn new(registers: Arc<dyn WitnessRegisters>, time: WitnessTime) -> Self {
        Self { registers, time }
    }

    fn registers(&self) -> &dyn WitnessRegisters {
        self.registers.as_ref()
    }

    /// One strongly consistent read of the Cell record with the witness time of that read.
    async fn read_cell(&self, cell: &str) -> Result<Option<(CellRecord, Timestamp)>> {
        let Some(stored) = self.registers.get(&WitnessKey::cell(cell)).await? else { return Ok(None) };
        let record = decode::<CellRecord>(&stored.value)?;
        if record.cell != cell {
            return Err(fault("The Cell witness record names another Cell"));
        }
        Ok(Some((record, self.time.now())))
    }

    async fn enrolled_cell(&self, cell: &str) -> Result<(CellRecord, Timestamp)> {
        self.read_cell(cell).await?
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The Cell is not enrolled in the recovery witness"))
    }

    async fn change_cell<O>(
        &self, cell: &str, mut decide: impl FnMut(&mut CellRecord, Timestamp) -> Result<O> + Send,
        done: impl Fn(&CellRecord) -> Option<O> + Send,
    ) -> Result<O> {
        let key = WitnessKey::cell(cell);
        let time = &self.time;
        update(self.registers(), &key, |record: Option<CellRecord>| {
            let mut record = record.ok_or_else(|| Anomaly::from_code(KEY_HOME, "The Cell is not enrolled in the recovery witness"))?;
            if record.cell != cell {
                return Err(fault("The Cell witness record names another Cell"));
            }
            if let Some(outcome) = done(&record) {
                return Ok(Step::Done(outcome));
            }
            let outcome = decide(&mut record, time.now())?;
            Ok(Step::Write(record, outcome))
        }).await
    }

    async fn read_page(&self, cell: &str, page: u8) -> Result<BucketPage> {
        let stored = self.registers.get(&WitnessKey::buckets(cell, page)).await?;
        BucketPage::checked(stored.map(|stored| decode(&stored.value)).transpose()?, cell, page)
    }

    async fn read_pages(&self, cell: &str, pages: Vec<u8>) -> Result<Vec<LiveBucket>> {
        let pages: Vec<BucketPage> = stream::iter(pages).map(|page| self.read_page(cell, page))
            .buffered(PAGE_READS).try_collect().await?;
        Ok(pages.iter().flat_map(|page| &page.live).map(LiveRecord::live).collect())
    }

    /// Every live bucket of the Cell, which its lifecycle owner registers, raises and closes.
    pub async fn live_buckets(&self, cell: &str) -> Result<Vec<LiveBucket>> {
        self.read_pages(cell, (0..=u8::MAX).collect()).await
    }

    async fn live_buckets_of(&self, cell: &str, databases: BTreeSet<Uuid>) -> Result<Vec<LiveBucket>> {
        let pages: BTreeSet<u8> = databases.iter().copied().map(bucket_page).collect();
        let mut live = self.read_pages(cell, pages.into_iter().collect()).await?;
        live.retain(|live| databases.contains(&live.bucket.database));
        Ok(live)
    }

    /// Changes the page of `database` by `decide`, which says whether it changed anything.
    async fn change_page(
        &self, cell: &str, database: Uuid, mut decide: impl FnMut(&mut BucketPage) -> Result<bool> + Send,
    ) -> Result<()> {
        let page = bucket_page(database);
        update(self.registers(), &WitnessKey::buckets(cell, page), |read: Option<BucketPage>| {
            let mut held = BucketPage::checked(read, cell, page)?;
            Ok(if decide(&mut held)? { Step::Write(held, ()) } else { Step::Done(()) })
        }).await
    }

    /// Enroll the Cell's issuer chain and its first writer generation. An exact retry returns the original record.
    pub async fn enroll_cell(&self, cell: &str, issuer: Uuid, generation: NonZeroU64) -> Result<()> {
        if cell.is_empty() || issuer.is_nil() {
            return Err(fault("Invalid Cell witness enrollment"));
        }
        update(self.registers(), &WitnessKey::cell(cell), |record: Option<CellRecord>| match record {
            None => Ok(Step::Write(CellRecord {
                cell: cell.to_owned(),
                head: IssuerMark { issuer, position: 0, chain: [0; 32] },
                latest: None,
                writer: WriterRecord::Serving { generation, admitted: None },
                barriers: 0,
            }, ())),
            Some(record) if record.cell == cell && record.head.issuer == issuer => Ok(Step::Done(())),
            Some(_) => Err(fault("The Cell is enrolled under another issuer")),
        }).await
    }

    /// Register one live bucket generation with its immutable class window and initial restorable floor. The caller created
    /// its keys before, which the key home refuses for a generation that was ever destroyed.
    pub async fn register_bucket(&self, cell: &str, bucket: &Bucket, window: Window, floor: Version) -> Result<()> {
        bucket.check(window, bucket.start)?;
        let entry = LiveRecord {
            bucket: bucket.clone(), width_micros: window.width_micros, window_micros: window.window_micros,
            restorable_floor: floor.0,
        };
        self.enrolled_cell(cell).await?;
        self.change_page(cell, bucket.database, |page| {
            let registered = page.live_bucket(bucket).map(|live| live.window() == window);
            match record_step::bucket_registration(registered, page.holds_epoch(bucket), page.closed(bucket)) {
                PageStep::Keep => Ok(false),
                PageStep::Write => {
                    page.live.push(entry.clone());
                    page.live.sort_by_key(|live| (live.bucket.database, live.bucket.epoch));
                    Ok(true)
                }
                PageStep::Refuse => {
                    Err(fault("The bucket generation was destroyed or registered with other coordinates"))
                }
            }
        }).await
    }

    /// Raise a live bucket's restorable floor. A lower or equal floor is already applied.
    pub async fn advance_floor(&self, cell: &str, bucket: &Bucket, floor: Version) -> Result<()> {
        self.change_page(cell, bucket.database, |page| {
            let live = page.live.iter_mut().find(|live| live.bucket == *bucket);
            match (record_step::bucket_floor(live.as_ref().map(|live| live.restorable_floor), floor.0), live) {
                (PageStep::Keep, _) => Ok(false),
                (PageStep::Write, Some(live)) => {
                    live.restorable_floor = floor.0;
                    Ok(true)
                }
                (PageStep::Refuse, _) | (PageStep::Write, None) => {
                    Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::KeyExpired).code(), "The recovery bucket is not live"))
                }
            }
        }).await
    }

    /// Record a bucket generation's destruction: it leaves the live set, and nothing that expires by its expiry is
    /// registered on its page again. That expiry has passed for certain, so no bucket that could still cover a cut is refused.
    pub async fn close_bucket(&self, cell: &str, destroyed: &DestroyedBucket) -> Result<()> {
        let bucket = destroyed.bucket();
        self.change_page(cell, bucket.database, |page| {
            let registered = page.live_bucket(bucket).is_some();
            match record_step::bucket_closure(registered, page.holds_epoch(bucket), page.closed(bucket)) {
                PageStep::Keep => Ok(false),
                PageStep::Write => {
                    page.live.retain(|live| live.bucket != *bucket);
                    page.closed_through = Timestamp(raised(Some(page.closed_through.0), bucket.expires_at.0));
                    Ok(true)
                }
                PageStep::Refuse => Err(fault("Bucket closure requires the exact live registration")),
            }
        }).await
    }

    fn decide_parked_record(held: Option<ParkedRecord>, cut: &DatabaseCut, certified: HeadIdentity) -> Result<Step<ParkedRecord, ()>> {
        let step = match held {
            None => witness_step::parked_record_step(false, false, 0, cut.bucket.epoch.get(), 0, certified.revision),
            Some(held) => witness_step::parked_record_step(
                true,
                held.cut.bucket == cut.bucket && held.certified == certified,
                held.cut.bucket.epoch.get(),
                cut.bucket.epoch.get(),
                held.certified.revision,
                certified.revision,
            ),
        };
        match step {
            witness_step::ParkedRecordStep::Done => Ok(Step::Done(())),
            witness_step::ParkedRecordStep::Refuse => Err(fault("A park certificate must advance its bucket or its family head")),
            witness_step::ParkedRecordStep::Write => Ok(Step::Write(ParkedRecord { cut: cut.clone(), certified }, ())),
        }
    }

    /// Record the confirmed shipment before the writer may fence and publish the Cold head. An
    /// abandoned candidate is selectable only if a Cold head actually commits this segment and root.
    pub async fn record_parked(&self, cell: &str, park: &ParkBinding, cut: ShippedDatabaseCut) -> Result<()> {
        let (cut, certified) = cut.into_parts();
        if !witness_step::park_binding_matches(cut.bucket.database == park.database, cut.covered_position == park.through) {
            return Err(fault("The recovery certificate disagrees with its park"));
        }
        let (record, now) = self.enrolled_cell(cell).await?;
        if !matches!(record.writer, WriterRecord::Serving { .. }) {
            return Err(writer_fenced());
        }
        let page = self.read_page(cell, bucket_page(cut.bucket.database)).await?;
        let live = page.live_bucket(&cut.bucket).ok_or_else(|| fault("The park certificate has no live bucket"))?;
        cut.check_live(&live.live(), now)?;
        update(self.registers(), &WitnessKey::parked(cell, park), |held| Self::decide_parked_record(held, &cut, certified)).await
    }

    /// The publication bound to this exact Cold checkpoint. Its live eligibility is checked by the census.
    /// `None` also if the family head moved since its certificate, because a restore refuses an image without the effects
    /// that a later head retired.
    pub async fn parked_cut(&self, cell: &str, park: &ParkBinding) -> Result<Option<DatabaseCut>> {
        let stored = self.registers.get(&WitnessKey::parked(cell, park)).await?;
        let Some(stored) = stored else { return Ok(None) };
        let ParkedRecord { cut, certified } = decode(&stored.value)?;
        if !witness_step::park_binding_matches(cut.bucket.database == park.database, cut.covered_position == park.through) {
            return Err(fault("The witnessed park certificate disagrees with the Cold checkpoint"));
        }
        let family = FamilyAddress { domain: StorageDomain::new(cut.bucket.domain.as_str())?, founder: cut.bucket.founder };
        let unmoved = FamilyWitnessRead::read_index(self, &family).await? == Some(certified);
        Ok(unmoved.then_some(cut))
    }

    /// The number of the next pass. Each call gives a higher one, so a pass that never published leaves a gap.
    pub async fn next_barrier(&self, cell: &str) -> Result<NonZeroU64> {
        self.change_cell(cell, |record, _| {
            let next = record.barriers.checked_add(1).and_then(NonZeroU64::new)
                .ok_or_else(|| fault("Cell barrier numbers exhausted"))?;
            record.barriers = next.get();
            Ok(next)
        }, |_| None).await
    }

    fn barrier_parked_admitted(barrier: &CellBarrier) -> bool {
        barrier.parked.iter().all(|(database, cut)| {
            barrier.databases.binary_search_by_key(database, |at| at.database)
                .is_ok_and(|index| barrier.databases.get(index).is_some_and(|at| barrier.admits_database(at, cut)))
        })
    }

    /// Reserve a barrier with its complete ordered census. The item is immutable once written.
    pub async fn reserve_barrier(&self, barrier: &CellBarrier) -> Result<()> {
        let valid = witness_step::barrier_census_valid(
            !barrier.cell.is_empty(),
            barrier.databases.is_sorted_by(|a, b| a.database < b.database),
            !barrier.databases.iter().any(|at| barrier.unread.contains(&at.database)),
            Self::barrier_parked_admitted(barrier),
        );
        if !valid {
            return Err(fault("A Cell barrier needs its complete census in database order"));
        }
        self.enrolled_cell(&barrier.cell).await?;
        let record = encode(&BarrierRecord::from(barrier))?;
        create_immutable(self.registers(), &barrier.cell, &WitnessKey::barrier(&barrier.cell, barrier.barrier), &record).await
    }

    /// Record a database's newest certificate publication for its family and writer generation.
    /// Every later publication keeps the bucket class and never moves the fixed expiry or covered position back, so
    /// an expired newest publication rules out every older one. A database without a new commit gets a new image in a new
    /// bucket, or when its family head moved, at the position that it had.
    pub async fn record_publication(&self, family: &FamilyAddress, cut: &DatabaseCut) -> Result<NonZeroU64> {
        require_bucket_family(family, &cut.bucket)?;
        let key = WitnessKey::publication(family, cut.bucket.database, cut.writer_epoch);
        update(self.registers(), &key, |record: Option<NewestPublicationRecord>| match record {
            None => Ok(Step::Write(NewestPublicationRecord { revision: NonZeroU64::MIN, cut: cut.clone() }, NonZeroU64::MIN)),
            Some(newest) if newest.cut == *cut => Ok(Step::Done(newest.revision)),
            Some(newest) => {
                let previous = &newest.cut;
                if !record_step::publication_advances(
                    previous.bucket.class == cut.bucket.class,
                    (previous.bucket.expires_at.0, previous.covered_position), (cut.bucket.expires_at.0, cut.covered_position),
                ) {
                    return Err(fault("A recovery publication goes back behind its database's newest publication"));
                }
                let revision = witness_step::next_revision_number(newest.revision.get())
                    .and_then(NonZeroU64::new)
                    .ok_or_else(|| fault("Recovery publication revision exhausted"))?;
                Ok(Step::Write(NewestPublicationRecord { revision, cut: cut.clone() }, revision))
            }
        }).await
    }

    /// Record the signed tenure statement `signed` of the writer holding cut `through` of writer epoch `epoch` of
    /// `database` in storage domain `domain`. `accepted` answers the key of a statement that proves the cut. The first one
    /// of each accepted key stands, and those that prove nothing any more are dropped.
    pub(super) async fn record_tenure(
        &self, domain: &str, database: Uuid, epoch: NonZeroU64, through: u64, signed: &[u8],
        accepted: impl Fn(&[u8]) -> Option<rtdb_crypto::KeyDigest> + Send + Sync,
    ) -> Result<()> {
        let key = WitnessKey::tenure(domain, database, epoch, through);
        let signer = accepted(signed);
        update(self.registers(), &key, |record: Option<TenureRecord>| {
            let mut statements = record.map_or_else(Vec::new, |record| record.statements);
            statements.retain(|held| accepted(held).is_some());
            if statements.iter().any(|held| accepted(held) == signer) { return Ok(Step::Done(())); }
            statements.push(signed.to_vec());
            Ok(Step::Write(TenureRecord { statements }, ()))
        }).await
    }

    /// The signed tenure statements recorded for cut `through` of writer epoch `epoch` of `database`, read strongly
    /// consistent from any surviving region.
    pub(super) async fn tenure_statements(
        &self, domain: &str, database: Uuid, epoch: NonZeroU64, through: u64,
    ) -> Result<Vec<Vec<u8>>> {
        let Some(stored) = self.registers.get(&WitnessKey::tenure(domain, database, epoch, through)).await? else {
            return Ok(Vec::new());
        };
        Ok(decode::<TenureRecord>(&stored.value)?.statements)
    }

    /// The live bucket generation and the witness time of one fresh observation of its page.
    pub async fn live_bucket(&self, cell: &str, bucket: &Bucket) -> Result<(LiveBucket, Timestamp)> {
        let page = self.read_page(cell, bucket_page(bucket.database)).await?;
        let now = self.time.now();
        let live = page.live_bucket(bucket).ok_or_else(|| Anomaly::from_code(
            Kind::NotFound(NotFoundKind::KeyExpired).code(), "The recovery bucket generation is not live",
        ))?;
        check_live_bucket(bucket, &live.bucket, live.window(), now)?;
        Ok((live.live(), now))
    }

    /// A fresh Cell view with the live buckets of `databases`.
    pub async fn view(&self, cell: &str, databases: &[Uuid]) -> Result<CellRecoveryView> {
        let (record, now) = self.enrolled_cell(cell).await?;
        let live = self.live_buckets_of(cell, databases.iter().copied().collect()).await?;
        Ok(record.view(now, live))
    }

    async fn read_family_revision(&self, family: &FamilyAddress, revision: u64) -> Result<Option<HeadIdentity>> {
        let Some(stored) = self.registers.get(&WitnessKey::family_revision(family, revision)).await? else {
            return Ok(None);
        };
        let record = decode::<FamilyRevisionRecord>(&stored.value)?;
        if record.identity.revision != revision
            || !record_step::revision_follows(record.predecessor.map(|head| head.revision), revision)
        {
            return Err(fault("The family witness journal holds a misplaced revision"));
        }
        Ok(Some(record.identity))
    }

    /// The manifest of a publication, by its digest.
    async fn published_manifest(&self, cell: &str, digest: [u8; 32]) -> Result<CellManifest> {
        let value = read_immutable(self.registers(), cell, &WitnessKey::manifest(cell, digest)).await?
            .ok_or_else(|| fault("The latest Cell publication has no manifest"))?;
        let manifest = decode::<CellManifest>(&value)?;
        if manifest.digest()? != digest {
            return Err(fault("The Cell manifest disagrees with its publication digest"));
        }
        Ok(manifest)
    }

    async fn advance_family_tip(&self, family: &FamilyAddress, revision: u64) -> Result<()> {
        update(self.registers(), &WitnessKey::family_tip(family), |record: Option<FamilyTipRecord>| match record {
            Some(tip) if reaches(Some(tip.revision), Some(revision)) => Ok(Step::Done(())),
            _ => Ok(Step::Write(FamilyTipRecord { revision }, ())),
        }).await
    }
}

fn covered_databases(manifest: &CellManifest) -> BTreeSet<Uuid> {
    manifest.databases.iter().map(|cut| cut.bucket.database).collect()
}

fn writer_fenced() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "The Cell writer generation is fenced")
}

#[async_trait]
impl FamilyWitnessRead for RecoveryWitness {
    /// The committed tip: from the tip hint, probe successive create-only revisions until one is absent.
    /// The absent probe is a strongly consistent read, so the returned revision was the tip at that read.
    async fn read_index(&self, family: &FamilyAddress) -> Result<Option<HeadIdentity>> {
        let hint = match self.registers.get(&WitnessKey::family_tip(family)).await? {
            Some(stored) => decode::<FamilyTipRecord>(&stored.value)?.revision,
            None => 0,
        };
        let mut tip = match hint {
            0 => None,
            revision => Some(self.read_family_revision(family, revision).await?
                .ok_or_else(|| fault("The family tip hint names an uncommitted revision"))?),
        };
        loop {
            let next = next_version(tip.map(|head| head.revision)).ok_or_else(|| fault("Family revision exhausted"))?;
            match self.read_family_revision(family, next).await? {
                Some(identity) => tip = Some(identity),
                None => return Ok(tip),
            }
        }
    }

    async fn committed_at(&self, family: &FamilyAddress, revision: u64) -> Result<HeadIdentity> {
        self.read_family_revision(family, revision).await?
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The family witness has not committed this revision"))
    }
}

#[async_trait]
impl FamilyWitness for RecoveryWitness {
    /// Create-only append of the exact successor revision after its committed predecessor.
    async fn compare_and_advance(
        &self, family: &FamilyAddress, expected: Option<HeadIdentity>, successor: HeadIdentity,
    ) -> Result<()> {
        if !record_step::revision_follows(expected.map(|head| head.revision), successor.revision) {
            return Err(fault("A family successor must follow its expected revision"));
        }
        if let Some(predecessor) = expected
            && self.read_family_revision(family, predecessor.revision).await? != Some(predecessor)
        {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), "The expected family head is not committed"));
        }
        let key = WitnessKey::family_revision(family, successor.revision);
        let record = encode(&FamilyRevisionRecord { identity: successor, predecessor: expected })?;
        match compare_and_put(self.registers(), &key, None, &record).await? {
            Settled::Applied => self.advance_family_tip(family, successor.revision).await,
            Settled::Superseded => Err(Anomaly::from_code(
                Kind::Conflict(ConflictKind::Conflict).code(), "Another family successor committed at this revision",
            )),
        }
    }
}

fn writer_loss_state(writer: &WriterRecord, loss: &RegionLoss) -> (NonZeroU64, Option<(bool, i64)>) {
    // A settled fence took the generation that its loss expected.
    match writer {
        WriterRecord::Serving { generation, admitted } =>
            (*generation, admitted.as_ref().map(|current| (current.loss == *loss, current.reader_expires_at.0))),
        WriterRecord::Retired(ReaderGrant { fence, expires_at }) =>
            (fence.loss.expected_writer_generation, Some((fence.loss == *loss, expires_at.0))),
    }
}

fn loss_covered(writer: &WriterRecord, loss: &RegionLoss, requested: Timestamp) -> Option<()> {
    let (same_loss, current_expiry) = match writer {
        WriterRecord::Serving { admitted: Some(current), .. } => (current.loss == *loss, current.reader_expires_at.0),
        WriterRecord::Retired(grant) => (grant.fence.loss == *loss, grant.expires_at.0),
        _ => return None,
    };
    witness_step::loss_already_covered(same_loss, current_expiry, requested.0).then_some(())
}

fn apply_admitted_writer(writer: &mut WriterRecord, admitted: &AdmittedRecord) {
    match writer {
        WriterRecord::Serving { admitted: held, .. } => *held = Some(admitted.clone()),
        WriterRecord::Retired(grant) => grant.expires_at = admitted.reader_expires_at,
    }
}

#[async_trait]
impl WriterJournal for RecoveryWitness {
    async fn read_generation(&self, source_cell: &str) -> Result<WriterGeneration> {
        Ok(self.enrolled_cell(source_cell).await?.0.generation())
    }

    /// Record Control's admitted loss decision against the serving generation, with its still-live reader grant.
    /// The same loss may renew its grant to a strictly later expiry, before its fence settles and after it. A grant no later
    /// than the recorded one is already covered. The settled fence itself never changes.
    /// The loss names the newest certified cut, and no later one is published over an admitted loss: an import reads only the newest
    /// cut, so a fence that names an older one would bring back nothing.
    async fn admit_loss(&self, admitted: &AdmittedLoss) -> Result<()> {
        let AdmittedLoss { loss, reader_expires_at } = admitted;
        let reader_expires_at = *reader_expires_at;
        let admitted = AdmittedRecord { loss: loss.clone(), reader_expires_at };
        self.change_cell(&loss.source_cell, |record, now| {
            let (generation, held) = writer_loss_state(&record.writer, loss);
            let newest = record.latest.as_ref().is_some_and(|latest| latest.digest == loss.manifest_digest);
            let change = match record_step::grant_step(
                generation.get(), loss.expected_writer_generation.get(), held, newest, reader_expires_at.0, now.0,
            ) {
                GrantStep::Admit => CellChange::AdmitLoss(&admitted),
                GrantStep::Renew => CellChange::RenewReader(&admitted),
                GrantStep::Outdated => return Err(Anomaly::from_code(
                    Kind::Conflict(ConflictKind::Conflict).code(),
                    "The declared loss does not name the newest certified cut of the Cell. Read the cut again",
                )),
                GrantStep::Refuse => return Err(writer_fenced()),
            };
            apply_admitted_writer(&mut record.writer, &admitted);
            record.link(&change)?;
            Ok(())
        }, |record| loss_covered(&record.writer, loss, reader_expires_at)).await
    }

    /// The lost writer's single retirement: the serving generation is exactly the loss's expected generation,
    /// the admitted decision and reader grant are exactly the receipt's, the grant is still live, and the
    /// receipt's generation is the expected one plus one. Only one compare from that serving state can apply.
    async fn compare_and_retire(&self, receipt: &ReaderGrant) -> Result<()> {
        let loss = &receipt.fence.loss;
        if !record_step::revision_follows(Some(loss.expected_writer_generation.get()), receipt.fence.generation.get()) {
            return Err(writer_fenced());
        }
        let admitted = AdmittedRecord { loss: loss.clone(), reader_expires_at: receipt.expires_at };
        self.change_cell(&loss.source_cell, |record, now| {
            match &record.writer {
                WriterRecord::Serving { generation, admitted: Some(current) } if record_step::retires(
                    generation.get(), loss.expected_writer_generation.get(), *current == admitted,
                    receipt.expires_at.0, now.0,
                ) => {}
                _ => return Err(writer_fenced()),
            }
            record.writer = WriterRecord::Retired(receipt.clone());
            record.link(&CellChange::Retire(receipt))?;
            Ok(())
        }, |record| matches!(&record.writer, WriterRecord::Retired(grant) if grant.fence == receipt.fence).then_some(())).await
    }
}

#[async_trait]
impl CoverageJournal for RecoveryWitness {
    async fn barrier(&self, cell: &str, barrier: NonZeroU64) -> Result<CellBarrier> {
        let value = read_immutable(self.registers(), cell, &WitnessKey::barrier(cell, barrier)).await?
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "The Cell barrier is not reserved"))?;
        let record = decode::<BarrierRecord>(&value)?;
        if !witness_step::barrier_record_matches(record.cell == cell, record.barrier == barrier) {
            return Err(fault("The Cell barrier record names another cut"));
        }
        Ok(record.into())
    }

    async fn newest(&self, cell: &str) -> Result<Option<CellManifest>> {
        match self.enrolled_cell(cell).await?.0.latest {
            Some(latest) => Ok(Some(self.published_manifest(cell, latest.digest).await?)),
            None => Ok(None),
        }
    }

    async fn publish(&self, manifest: &CellManifest, digest: [u8; 32]) -> Result<IssuerMark> {
        let requested = witness_step::publish_precheck(manifest.digest()? == digest, manifest.barrier)
            .ok_or_else(|| fault("The Cell manifest digest does not check"))?;
        let barrier = self.barrier(&manifest.cell, requested).await?;
        let replay = |record: &CellRecord| witness_step::replay_mark(
            record.latest.as_ref().map(|latest| (latest.digest == digest, latest.before)),
        );
        let observed = self.enrolled_cell(&manifest.cell).await?.0;
        if let Some(before) = replay(&observed) { return Ok(before); }
        let over = observed.latest.map(|latest| latest.digest);
        let previous = match over {
            Some(digest) => Some(self.published_manifest(&manifest.cell, digest).await?),
            None => None,
        };
        if barrier.point(manifest.certified_here().cloned().collect(), previous.as_ref())? != *manifest {
            return Err(fault("The Cell manifest is not the pass of its witnessed barrier over the newest point"));
        }
        create_immutable(
            self.registers(), &manifest.cell, &WitnessKey::manifest(&manifest.cell, digest), &encode(manifest)?,
        ).await?;
        // A bucket that closes after this read leaves a publication that names it, and every reader then refuses that database.
        let live = self.live_buckets_of(&manifest.cell, covered_databases(manifest)).await?;
        let live = rtdb_recovery_proof::cell::buckets_by_database(&live);
        self.change_cell(&manifest.cell, |record, now| {
            record.publish_manifest(manifest, digest, over, &live, now)
        }, replay).await
    }
}

#[async_trait]
impl CellCoverageRead for RecoveryWitness {
    /// The latest certificate and its view come from one strongly consistent read of the Cell record. The manifest it names is
    /// immutable, and the live buckets of its databases are read after it.
    async fn latest(&self, cell: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>> {
        let Some((record, now)) = self.read_cell(cell).await? else { return Ok(None) };
        let Some(latest) = &record.latest else { return Ok(None) };
        let manifest = self.published_manifest(cell, latest.digest).await?;
        let live = self.live_buckets_of(cell, covered_databases(&manifest)).await?;
        let certificate = CellCertificate {
            manifest,
            before: latest.before,
            successors: latest.successors.iter().cloned().map(ClosureLink::from).collect(),
        };
        Ok(Some((certificate, record.view(now, live))))
    }
}

#[async_trait]
impl CellRecoveryRead for RecoveryWitness {
    async fn read_index(&self, manifest: &CellManifest) -> Result<CellRecoveryView> {
        let (record, now) = self.enrolled_cell(&manifest.cell).await?;
        let live = self.live_buckets_of(&manifest.cell, covered_databases(manifest)).await?;
        Ok(record.view(now, live))
    }

    async fn give_up_exposure(
        &self, cell: &str, operation: Uuid, source: Uuid, replacement: Uuid, fenced: bool,
    ) -> Result<Option<Uuid>> {
        update(self.registers(), &WitnessKey::exposure(cell, operation, source), |slot: Option<ExposureSlot>| {
            let mut slot = slot.unwrap_or_default();
            let scope_matches = slot.named.as_ref().is_none_or(|named| {
                witness_step::exposure_scope_matches(
                    named.fence.loss.source_cell == cell,
                    named.fence.loss.operation == operation,
                    named.cut.bucket.database == source,
                )
            });
            let should_give_up = exposure_slot::gives_up(slot.names(replacement), fenced);
            match witness_step::give_up_exposure_step(
                slot.named.is_some(), scope_matches, should_give_up, slot.given_up.contains(&replacement),
            ) {
                witness_step::GiveUpStep::CorruptScope => Err(fault("The witness holds the exposure of another loss or source database")),
                witness_step::GiveUpStep::DoneKeep => Ok(Step::Done(slot.named.map(|named| named.replacement))),
                witness_step::GiveUpStep::DoneNone => Ok(Step::Done(None)),
                witness_step::GiveUpStep::WriteGiveUp => {
                    slot.named = None;
                    slot.given_up.insert(replacement);
                    Ok(Step::Write(slot, None))
                }
            }
        }).await
    }
}

#[async_trait]
impl CertificatePublications for RecoveryWitness {
    async fn newest_eligible(
        &self, family: &FamilyAddress, database: Uuid, writer: NonZeroU64, now: OnlineBounds,
    ) -> std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal> {
        let stored = self.registers.get(&WitnessKey::publication(family, database, writer)).await
            .map_err(CertificateReadRefusal::Unavailable)?;
        let Some(stored) = stored else { return Ok(None) };
        let newest = decode::<NewestPublicationRecord>(&stored.value).map_err(CertificateReadRefusal::Integrity)?;
        if !witness_step::publication_record_matches(newest.cut.bucket.database == database, newest.cut.writer_epoch == writer) {
            return Err(CertificateReadRefusal::Integrity(fault("The publication journal names another database or writer")));
        }
        require_bucket_family(family, &newest.cut.bucket).map_err(CertificateReadRefusal::Integrity)?;
        match IrreversibleDeadline::at(newest.cut.bucket.expires_at.0).judge(now.into_bounded_interval()) {
            DeadlineVerdict::Past => Ok(None),
            DeadlineVerdict::NotYet => Ok(Some(CommittedCertificatePublication { revision: newest.revision, cut: newest.cut })),
            DeadlineVerdict::Undetermined => Err(CertificateReadRefusal::Unavailable(Anomaly::from_code(
                rtdb_keys::errors::ROUND_UNDETERMINED,
                "The keeper round straddles the expiry of the newest recovery publication; a fresh round decides",
            ))),
        }
    }
}

/// One cut's writer tenure: a signed [`tenure::TenureStatement`] for each key of the source pool that signs certificates of
/// the cut. A reader verifies them under the keys that its installation names.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TenureRecord {
    statements: Vec<Vec<u8>>,
}

/// What the witness says of the replacements of one source, keyed by the exact loss operation and source database.
#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ExposureSlot {
    named: Option<ExposureRecord>,
    /// The replacements that are never named any more. None of them was ever born.
    given_up: BTreeSet<Uuid>,
}

impl ExposureSlot {
    /// Whether `replacement` is the one that is named, or `None` if nobody is.
    fn names(&self, replacement: Uuid) -> Option<bool> {
        self.named.as_ref().map(|named| named.replacement == replacement)
    }

    fn exposure_predecessor(&self, record: &ExposureRecord) -> Result<Option<HeadIdentity>> {
        let given_up = self.given_up.contains(&record.replacement);
        match (exposure_slot::naming(self.names(record.replacement), given_up), &self.named) {
            (Naming::Take, _) => Ok(None),
            (Naming::Stands, Some(named)) if record_step::same_exposure(
                named.cut == record.cut, named.region == record.region, named.fence == record.fence,
            ) => Ok(Some(named.observed_family)),
            _ if given_up => Err(fault("This replacement was given up, because nothing can be born under its id")),
            _ => Err(fault("Another replacement or cut is registered for this loss and source database")),
        }
    }
}

/// The exposure of a source's image to one replacement.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ExposureRecord {
    cut: DatabaseCut,
    region: String,
    fence: WriterFence,
    observed_family: HeadIdentity,
    replacement: Uuid,
}

impl RecoveryWitness {
    /// Register (or move to a newer family revision) the exact restore exposure for one loss and source database.
    async fn register_exposure_record(&self, record: ExposureRecord) -> Result<()> {
        let key = WitnessKey::exposure(&record.fence.loss.source_cell, record.fence.loss.operation, record.cut.bucket.database);
        update(self.registers(), &key, |slot: Option<ExposureSlot>| {
            let slot = slot.unwrap_or_default();
            let Some(held) = slot.exposure_predecessor(&record)? else {
                return Ok(Step::Write(ExposureSlot { named: Some(record.clone()), ..slot }, ()));
            };
            match record_step::exposure_step(
                held == record.observed_family, held.revision, record.observed_family.revision,
            ) {
                ExposureStep::Keep => Ok(Step::Done(())),
                ExposureStep::Move => Ok(Step::Write(ExposureSlot { named: Some(record.clone()), ..slot }, ())),
                ExposureStep::Refuse => Err(fault("A restore exposure cannot regress or replace a committed family revision")),
            }
        }).await
    }
}

#[cfg(test)]
mod tests;
