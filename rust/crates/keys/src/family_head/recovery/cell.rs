//! Whole-Cell coverage and regional succession over the independent key-home witness.

use super::{
    Bucket, ClosureLink, IssuerMark, RecoveryActivation, Window, canonical, check_live_bucket, fault,
    verify_issuer_interval,
};
use async_trait::async_trait;
use logkeeper_contract::{DeadlineVerdict, IrreversibleDeadline, OnlineBounds};
use rtdb_blob::ObjectKey;
use rtdb_crypto::{PublicKey, Signer, signed::Signed};
use rtdb_value::{
    error::{Anomaly, ConflictKind, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, num::NonZeroU64};
use uuid::Uuid;

const MANIFEST: &[u8] = b"rtdb.cell-recovery-manifest/v2\0";

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseCut {
    pub bucket: Bucket,
    pub writer_epoch: NonZeroU64,
    /// The certified keeper position of the source database.
    pub covered_position: u64,
    /// The source database's logical version at `covered_position`, in its own version space. It equals the position
    /// only on an aligned stream with no offset; consumers compare cuts by version, never by keeper position.
    pub covered_version: u64,
    pub covered_time: Timestamp,
    pub bucket_time: Timestamp,
    pub certificate_locator: String,
    /// Digest of the exact signed database certificate, which each region's seal read back there opens to.
    pub certificate_digest: [u8; 32],
}

impl DatabaseCut {
    /// The narrow grant containing this certificate and its signed inventory.
    pub fn object_prefix(&self) -> Result<ObjectKey> {
        let (prefix, _) = self.certificate_locator.rsplit_once('/')
            .ok_or_else(|| fault("Database recovery certificate has no prefix"))?;
        if !literal_prefix(prefix) {
            return Err(fault("A database recovery prefix must be a literal regional grant prefix"));
        }
        ObjectKey::new(prefix).map_err(|_| fault("Invalid database recovery prefix"))
    }

    pub fn check_live(&self, live: &LiveBucket, now: Timestamp) -> Result<()> {
        check_live_bucket(&self.bucket, &live.bucket, live.window, now)?;
        self.bucket.check(live.window, self.bucket_time)?;
        if self.covered_time > self.bucket_time || self.bucket_time > now {
            return Err(fault("The Cell certificate covers a future cut"));
        }
        if self.covered_position < live.restorable_floor {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "A certified Cell cut is retired"));
        }
        Ok(())
    }
}

/// A certificate and its dependencies read back from both regions, each opening under its own region's generation.
pub struct ShippedDatabaseCut(pub(super) DatabaseCut);

impl ShippedDatabaseCut {
    /// The confirmed cut, which the node holding the writer seat returns to the pass's coordinator.
    pub fn into_cut(self) -> DatabaseCut {
        self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CellManifest {
    pub cell: String,
    pub source_region: String,
    pub partner_region: String,
    /// The Cell history root. Loss readers are granted the selected database certificate’s object prefix.
    pub prefix: String,
    /// The consistent-cut reservation from the Cell witness.
    pub barrier: NonZeroU64,
    /// Strictly ordered by database identity, with one entry per database at the barrier.
    pub databases: Vec<DatabaseCut>,
}

impl CellManifest {
    pub fn digest(&self) -> Result<[u8; 32]> {
        self.check()?;
        Ok(Sha256::digest(canonical(MANIFEST, self)?).into())
    }

    fn check(&self) -> Result<()> {
        let prefix = ObjectKey::new(self.prefix.as_str()).map_err(|_| fault("Invalid Cell recovery prefix"))?;
        if self.prefix.split('/').count() < 2 || !literal_prefix(&self.prefix) {
            return Err(fault("A Cell recovery prefix must be a literal regional grant prefix"));
        }
        if self.cell.is_empty()
            || self.source_region.is_empty()
            || self.partner_region.is_empty()
            || self.source_region == self.partner_region
            || !self.databases.windows(2).all(|pair| pair[0].bucket.database < pair[1].bucket.database)
        {
            return Err(fault("Invalid Cell recovery manifest coordinates"));
        }
        let mut scopes = std::collections::BTreeSet::new();
        for database in &self.databases {
            let scope_key = database.object_prefix()?;
            let locator = ObjectKey::new(database.certificate_locator.as_str())
                .map_err(|_| fault("Invalid database recovery certificate locator"))?;
            let regions = database.bucket.regional_keys.each_ref().map(|key| key.region.as_str());
            if !scope_key.is_under(&prefix)
                || scope_key == prefix
                || !locator.is_under(&scope_key)
                || !regions.contains(&self.source_region.as_str())
                || !regions.contains(&self.partner_region.as_str())
                || !scopes.insert(scope_key)
            {
                return Err(fault("Database recovery certificate leaves its admitted Cell scope"));
            }
        }
        Ok(())
    }
}

/// A witness reservation for a consistent cut. The witness stores the complete database census and
/// dependency-closed vector at this barrier before any shippers can publish their coverage.
pub struct CellBarrier {
    pub cell: String,
    pub source_region: String,
    pub partner_region: String,
    pub prefix: String,
    pub barrier: NonZeroU64,
    pub databases: Vec<BarrierDatabase>,
    /// Immutable park publications selected by the census, keyed by database.
    pub parked: BTreeMap<Uuid, DatabaseCut>,
}

impl CellBarrier {
    pub fn shipment_prefix(&self) -> String {
        format!("{}/{:020}", self.prefix, self.barrier.get())
    }

    pub fn park_prefix(&self) -> String {
        park_prefix(&self.prefix)
    }

    pub fn admits_database(&self, at: &BarrierDatabase, cut: &DatabaseCut) -> bool {
        BarrierDatabase::from(cut) == *at && match self.parked.get(&at.database) {
            Some(parked) => cut == parked && under_prefix(cut, &self.park_prefix()),
            None => cut.bucket_time == cut.covered_time && under_prefix(cut, &self.shipment_prefix()),
        }
    }

    pub(super) fn admits(&self, cuts: &[DatabaseCut]) -> bool {
        self.databases.len() == cuts.len()
            && self.databases.iter().zip(cuts).all(|(at, cut)| self.admits_database(at, cut))
    }
}

pub fn park_prefix(cell_prefix: &str) -> String {
    format!("{cell_prefix}/park")
}

fn literal_prefix(prefix: &str) -> bool {
    prefix.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'_' | b'~' | b'-'))
}

fn under_prefix(cut: &DatabaseCut, prefix: &str) -> bool {
    cut.certificate_locator.strip_prefix(prefix).is_some_and(|suffix| suffix.starts_with('/'))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BarrierDatabase {
    pub database: Uuid,
    pub writer_epoch: NonZeroU64,
    pub position: u64,
    pub recorded_time: Timestamp,
}

impl From<&DatabaseCut> for BarrierDatabase {
    fn from(cut: &DatabaseCut) -> Self {
        Self {
            database: cut.bucket.database,
            writer_epoch: cut.writer_epoch,
            position: cut.covered_position,
            recorded_time: cut.covered_time,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CellCertificate {
    pub manifest: CellManifest,
    pub before: IssuerMark,
    /// Successors of the committed manifest link, in order, through the independently read tip.
    pub successors: Vec<ClosureLink>,
}

#[async_trait]
pub trait CoverageJournal: Send + Sync {
    /// Fetch the committed, ordered census and dependency-closed vector at this barrier.
    async fn barrier(&self, cell: &str, barrier: NonZeroU64) -> Result<CellBarrier>;

    /// Compare the manifest against the frozen census and dependency-closed positions at its barrier.
    /// Commit only when the complete vector agrees and the new coverage advances the current publication.
    /// Return the original committed link on exact retry.
    async fn publish(&self, manifest: &CellManifest, digest: [u8; 32]) -> Result<IssuerMark>;
}

pub async fn publish_cell_cut(
    _active: &RecoveryActivation,
    cell: &str,
    barrier_id: NonZeroU64,
    shipped: Vec<ShippedDatabaseCut>,
    journal: &dyn CoverageJournal,
) -> Result<CellCertificate> {
    let barrier = journal.barrier(cell, barrier_id).await?;
    let mut databases: Vec<_> = shipped.into_iter().map(|cut| cut.0).collect();
    databases.sort_unstable_by_key(|cut| cut.bucket.database);
    if barrier.cell != cell
        || barrier.barrier != barrier_id
        || !barrier.admits(&databases)
    {
        return Err(fault("Regional shipments disagree with the complete witnessed Cell cut"));
    }
    let manifest = CellManifest {
        cell: barrier.cell,
        source_region: barrier.source_region,
        partner_region: barrier.partner_region,
        prefix: barrier.prefix,
        barrier: barrier.barrier,
        databases,
    };
    let digest = manifest.digest()?;
    let before = journal.publish(&manifest, digest).await?;
    Ok(CellCertificate { manifest, before, successors: Vec::new() })
}

/// A keyless projection of the surviving key-home's live generation journal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveBucket {
    pub bucket: Bucket,
    pub window: Window,
    pub restorable_floor: u64,
}

/// Read independently of the certificate at a fresh quorum-confirmed ReadIndex.
/// The latest publication and the writer generation (the serving generation with its admitted loss, or the settled fence)
/// come from one authoritative observation. The live buckets are those of the databases that the reader asked for, read after
/// it: a bucket that is absent there is closed for good, and a floor never falls.
pub struct CellRecoveryView {
    pub cell: String,
    pub head: IssuerMark,
    pub now: Timestamp,
    pub latest: Option<[u8; 32]>,
    pub live_buckets: Vec<LiveBucket>,
    pub writer: WriterGeneration,
}

impl CellRecoveryView {
    /// The settled fence of the lost writer, if the Cell is retired.
    pub fn fence(&self) -> Option<&WriterFence> {
        match &self.writer {
            WriterGeneration::Retired(fence) => Some(fence),
            WriterGeneration::Serving { .. } => None,
        }
    }
}

#[async_trait]
pub trait CellRecoveryRead: CellCoverageRead {
    /// Return a fresh view for the exact source Cell, with the live generations of the manifest's databases.
    async fn read_index(&self, manifest: &CellManifest) -> Result<CellRecoveryView>;
}

#[async_trait]
pub trait CellCoverageRead: Send + Sync {
    /// Fetch the latest certificate and its independent live view at the same quorum-confirmed ReadIndex.
    async fn latest(&self, cell: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>>;
}

pub struct VerifiedCellCut<'a> {
    manifest: &'a CellManifest,
    digest: [u8; 32],
    /// Each certified bucket's exclusive end under its live class window, in manifest order.
    bucket_ends: Vec<Timestamp>,
    witnessed_now: Timestamp,
}

/// One database's certificate from a whole-Cell cut verified against the independent live view.
/// It carries the bucket end and witness time of that verification, so no consumer re-derives them.
#[derive(Clone, Copy, Debug)]
pub struct CertifiedDatabase<'a> {
    pub cut: &'a DatabaseCut,
    /// The exclusive end of the certified bucket, opened from its live class window.
    pub bucket_end: Timestamp,
    /// The witnessed time of the view against which the cut was verified.
    pub witnessed_now: Timestamp,
}

impl<'a> VerifiedCellCut<'a> {
    pub fn manifest(&self) -> &'a CellManifest {
        self.manifest
    }
    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn witnessed_now(&self) -> Timestamp {
        self.witnessed_now
    }

    pub fn database(&self, id: Uuid) -> Result<&'a DatabaseCut> {
        self.index(id).map(|index| &self.manifest.databases[index])
    }

    /// The verified certificate of one database, with its live bucket end and the view's witness time.
    pub fn certified(&self, id: Uuid) -> Result<CertifiedDatabase<'a>> {
        let index = self.index(id)?;
        Ok(CertifiedDatabase {
            cut: &self.manifest.databases[index],
            bucket_end: self.bucket_ends[index],
            witnessed_now: self.witnessed_now,
        })
    }

    fn index(&self, id: Uuid) -> Result<usize> {
        self.manifest
            .databases
            .binary_search_by_key(&id, |cut| cut.bucket.database)
            .map_err(|_| fault("Database is absent from the certified Cell cut"))
    }
}

/// `live` by database, since a large Cell has too many buckets to search them all for each cut.
pub(super) fn buckets_by_database(live: &[LiveBucket]) -> BTreeMap<Uuid, Vec<&LiveBucket>> {
    let mut held: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for live in live {
        held.entry(live.bucket.database).or_default().push(live);
    }
    held
}

pub fn verify_cell_cut<'a>(
    certificate: &'a CellCertificate,
    expected_cell: &str,
    view: &CellRecoveryView,
) -> Result<VerifiedCellCut<'a>> {
    let manifest = &certificate.manifest;
    let digest = manifest.digest()?;
    if expected_cell != manifest.cell
        || view.cell != manifest.cell
        || view.head.issuer.is_nil()
        || certificate.before.issuer != view.head.issuer
        || view.now == Timestamp::MIN
    {
        return Err(fault("Cell recovery certificate disagrees with the witnessed Cell"));
    }
    let position =
        certificate.before.position.checked_add(1).ok_or_else(|| fault("Cell witness position exhausted"))?;
    let manifest_link = ClosureLink { before: certificate.before, position, effect: digest };
    if certificate.successors.iter().any(|link| link.before.position.checked_add(1) != Some(link.position)) {
        return Err(fault("Cell recovery witness suffix is not contiguous"));
    }
    verify_issuer_interval(manifest_link.after()?, view.head, &certificate.successors)?;
    let mut bucket_ends = Vec::with_capacity(manifest.databases.len());
    let held = buckets_by_database(&view.live_buckets);
    for cut in &manifest.databases {
        let mut matches = held.get(&cut.bucket.database).into_iter().flatten().filter(|live| live.bucket == cut.bucket);
        let live = matches.next().ok_or_else(|| {
            Anomaly::from_code(
                Kind::NotFound(NotFoundKind::KeyExpired).code(),
                "A certified recovery generation is unavailable",
            )
        })?;
        if matches.next().is_some() {
            return Err(fault("The Cell witness repeats a recovery bucket"));
        }
        cut.check_live(live, view.now)?;
        bucket_ends.push(cut.bucket.end(live.window)?);
    }
    Ok(VerifiedCellCut { manifest, digest, bucket_ends, witnessed_now: view.now })
}

pub fn verify_latest_cell_cut<'a>(
    certificate: &'a CellCertificate,
    cell: &str,
    view: &CellRecoveryView,
) -> Result<VerifiedCoverage<'a>> {
    let verified = verify_cell_cut(certificate, cell, view)?;
    if view.latest != Some(verified.digest()) {
        return Err(fault("Cell coverage is not the latest witnessed publication"));
    }
    Ok(VerifiedCoverage(verified))
}

pub struct VerifiedCoverage<'a>(VerifiedCellCut<'a>);

impl<'a> VerifiedCoverage<'a> {
    pub fn cut(&self) -> &VerifiedCellCut<'a> {
        &self.0
    }
}

/// One database selected by the current Cell manifest and its independently witnessed loss fence.
/// The selection judges no time: a caller reads under it only once [`WriterFence::admit_reader`] admits a fresh keeper
/// round.
pub struct FencedDatabaseCut<'a> {
    cut: VerifiedCellCut<'a>,
    database: &'a DatabaseCut,
    fence: &'a WriterFence,
}

impl<'a> FencedDatabaseCut<'a> {
    pub fn cell_cut(&self) -> &VerifiedCellCut<'a> { &self.cut }
    pub fn database(&self) -> &'a DatabaseCut { self.database }
    pub fn fence(&self) -> &'a WriterFence { self.fence }
}

pub fn verify_fenced_database_cut<'a>(
    certificate: &'a CellCertificate, cell: &str, manifest_digest: [u8; 32], database: Uuid, view: &'a CellRecoveryView,
) -> Result<FencedDatabaseCut<'a>> {
    let VerifiedCoverage(cut) = verify_latest_cell_cut(certificate, cell, view)?;
    if cut.digest() != manifest_digest {
        return Err(Anomaly::from_code(super::KEY_HOME, "The requested recovery manifest is no longer selected"));
    }
    let fence = view.fence()
        .ok_or_else(|| Anomaly::from_code(super::KEY_HOME, "The source writer is not fenced"))?;
    fence.verify(&cut, view).map_err(|_| fault("Witnessed writer fence disagrees with the settled loss"))?;
    let database = cut.database(database).map_err(|_| Anomaly::from_code(
        Kind::NotFound(NotFoundKind::IncompleteHistory).code(), "The selected manifest has no cut for the requested database",
    ))?;
    Ok(FencedDatabaseCut { cut, database, fence })
}

/// One declared loss, bound to the independent writer authority, selected certified cut and replacement Cell.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RegionLoss {
    pub operation: Uuid,
    pub source_cell: String,
    pub replacement_cell: String,
    pub partner_region: String,
    pub manifest_digest: [u8; 32],
    pub expected_writer_generation: NonZeroU64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WriterFence {
    pub loss: RegionLoss,
    pub generation: NonZeroU64,
    pub reader_expires_at: Timestamp,
}

impl RegionLoss {
    pub fn check(&self, cut: &VerifiedCellCut<'_>) -> Result<()> {
        if self.operation.is_nil()
            || self.source_cell != cut.manifest().cell
            || self.replacement_cell.is_empty()
            || self.replacement_cell == self.source_cell
            || self.partner_region != cut.manifest().partner_region
            || self.manifest_digest != cut.digest()
        {
            return Err(fault("The declared regional loss disagrees with its certified Cell cut"));
        }
        Ok(())
    }
}

impl WriterFence {
    pub fn verify(&self, cut: &VerifiedCellCut<'_>, view: &CellRecoveryView) -> Result<()> {
        self.loss.check(cut)?;
        if view.cell != self.loss.source_cell
            || view.fence() != Some(self)
            || self.loss.expected_writer_generation.checked_add(1) != Some(self.generation)
        {
            return Err(Anomaly::from_code(
                Kind::Conflict(ConflictKind::Fenced).code(),
                "The declared loss has no matching settled writer fence",
            ));
        }
        Ok(())
    }

    /// Admits the partner-region reader on `now`, a fresh online keeper round, only while its grant has not ended:
    /// [`reader_live`] at the grant's expiry. No host clock decides it (Phase 20 G20).
    pub fn admit_reader(&self, now: OnlineBounds) -> Result<()> {
        reader_live(self.reader_expires_at, now)
    }

    /// Keeps `done`, the result of an act the reader just completed, only if a round of `clock` begun after it still
    /// admits the reader: Logkeeper's `Lease.use_precedes_end` covers an act at or before the admitting round's start, so
    /// a round taken before the act only refuses early. On refusal `done` is dropped.
    pub async fn keep_after<T>(&self, clock: &dyn KeeperClock, done: T) -> Result<T> {
        self.admit_reader(clock.round().await?)?;
        Ok(done)
    }
}

/// Whether a reader whose grant ends at `expires_at` may read on `now`, a fresh online keeper round: Logkeeper's
/// three-valued judgement ([`IrreversibleDeadline::judge`], `logkeeper_law::judge_witness` on the round's floor
/// `earliest_end_us` and ceiling `latest_begin_us`; Lean `Logkeeper.WitnessedTime.Ops.judge`). Only `NotYet` admits:
/// every span the round admits began strictly before the expiry (`BeforeSound`), so under X-7 the read is admitted in
/// a round that truly began before the grant ended, whatever any host clock reads. `Past` refuses `KeyExpired`.
/// `Undetermined` (a round that straddles the expiry) admits nothing either, but it is not evidence that the grant
/// ended: it refuses [`ROUND_UNDETERMINED`](crate::errors::ROUND_UNDETERMINED), and a fresh round decides. The verdict is true only at its own round
/// (`before_forget_false`), so every admission takes a fresh one ([`KeeperClock::round`]); this is the holder's half of
/// the grant as a Logkeeper `Lease` (`Lease.usable`, `use_precedes_end`). That law covers an act at or before the start
/// of the admitting round (`Lease.Independence.use_after_round_serves_late`), so each act is admitted on a round begun
/// after it completed and its result is discarded on refusal: each object read (`ScopedReader`), the regional open, the
/// exposure's image and the lineage key read. A round before an act only refuses early.
pub fn reader_live(expires_at: Timestamp, now: OnlineBounds) -> Result<()> {
    match IrreversibleDeadline::at(expires_at.0).judge(now.into_bounded_interval()) {
        DeadlineVerdict::NotYet => Ok(()),
        DeadlineVerdict::Past => Err(Anomaly::from_code(
            Kind::NotFound(NotFoundKind::KeyExpired).code(),
            "The scoped recovery reader has expired",
        )),
        DeadlineVerdict::Undetermined => Err(Anomaly::from_code(
            crate::errors::ROUND_UNDETERMINED,
            "The keeper round straddles the recovery reader's expiry; a fresh round decides",
        )),
    }
}

/// The keepers' clock of the node that reads under a recovery grant.
#[async_trait]
pub trait KeeperClock: Send + Sync {
    /// One fresh, verified online keeper round of this Cell's clock, begun after the call began.
    async fn round(&self) -> Result<OnlineBounds>;
}

/// Keeper rounds for tests: one keeper with no clock error answers at a settable instant, so the round's floor and
/// ceiling are that instant.
#[cfg(any(test, feature = "test-support"))]
pub mod keeper_rounds {
    use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

    use logkeeper_contract::{ClockBounds, OnlineBounds};
    use rtdb_value::error::Result;

    /// The round one exact keeper answers at `at`: floor `earliest_end_us` and ceiling `latest_begin_us` are both `at`.
    pub fn round_at(at: i64) -> OnlineBounds {
        let exact = ClockBounds { max_behind_us: 0, max_ahead_us: 0, max_rate_ppm: 0 };
        logkeeper_contract::quorum_online_bounds(&[at], 0, 0, exact).expect("one exact keeper is a valid round")
    }

    /// A [`super::KeeperClock`] answering [`round_at`] the instant it holds.
    #[derive(Clone)]
    pub struct KeeperAt(pub Arc<AtomicI64>);

    /// A [`super::KeeperClock`] whose every round answers `step` later than the one before, from `next`.
    pub struct KeeperSteps { pub next: AtomicI64, pub step: i64 }

    #[async_trait::async_trait]
    impl super::KeeperClock for KeeperSteps {
        async fn round(&self) -> Result<OnlineBounds> {
            Ok(round_at(self.next.fetch_add(self.step, Ordering::SeqCst)))
        }
    }

    #[async_trait::async_trait]
    impl super::KeeperClock for KeeperAt {
        async fn round(&self) -> Result<OnlineBounds> {
            Ok(round_at(self.0.load(Ordering::SeqCst)))
        }
    }
}

/// Installed at the writer acknowledgement boundary as well as the surviving Control side.
/// The shared authority orders old-Cell acknowledgements against revocation, including during partitions.
#[async_trait]
pub trait WriterAuthority: Send + Sync {
    /// Admit Control's loss decision with its reader grant against the serving generation, then compare the Cell
    /// generation and the admitted loss. Revoke the source Cell for every database, including new seats and in-flight
    /// authorizations, then commit the receipt in the key-home view.
    /// The exact operation ID returns its original receipt and cannot select a different intent or reader grant.
    async fn fence(&self, admitted: &AdmittedLoss) -> Result<WriterFence>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AdmittedLoss {
    pub loss: RegionLoss,
    pub reader_expires_at: Timestamp,
}

/// One Cell-wide generation, shared by every writer seat and fencing operation for that Cell.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WriterGeneration {
    Serving { generation: NonZeroU64, admitted_loss: Option<AdmittedLoss> },
    Retired(WriterFence),
}

impl WriterGeneration {
    pub fn admit(&self, expected: NonZeroU64) -> Result<()> {
        match self {
            Self::Serving { generation, .. } if *generation == expected => Ok(()),
            Self::Serving { .. } | Self::Retired(_) => Err(writer_fenced()),
        }
    }

    fn select_fence(&self, loss: &RegionLoss) -> Result<WriterFence> {
        match self {
            Self::Retired(fence) if fence.loss == *loss => {
                if loss.expected_writer_generation.checked_add(1) != Some(fence.generation) {
                    return Err(fault("The retired generation does not succeed the selected loss").with_prior_use_unknown());
                }
                Ok(fence.clone())
            }
            Self::Serving { generation, admitted_loss: Some(admitted) }
                if *generation == loss.expected_writer_generation && admitted.loss == *loss =>
            {
                let generation = generation.checked_add(1).ok_or_else(writer_fenced)?;
                Ok(WriterFence { loss: loss.clone(), generation, reader_expires_at: admitted.reader_expires_at })
            }
            Self::Serving { .. } | Self::Retired(_) => Err(writer_fenced()),
        }
    }
}

#[async_trait]
pub trait WriterJournal: Send + Sync {
    /// Fresh quorum ReadIndex of the Cell generation and admitted operator decision.
    async fn read_generation(&self, source_cell: &str) -> Result<WriterGeneration>;

    /// Record Control's admitted loss decision and its still-live reader grant against exactly the generation the
    /// loss expects. While the writer still serves, the same loss may renew its grant to a strictly later live expiry.
    /// A retry no later than the recorded grant, or than the grant of a fence already settled for this loss, is
    /// applied; a renewal after the fence settles, and any other decision, is fenced.
    async fn admit_loss(&self, admitted: &AdmittedLoss) -> Result<()>;

    /// Compare the live generation and complete admitted operator decision with its still-live reader grant,
    /// then permanently retire the Cell.
    /// The witnessed receipt becomes visible to both writer checks and the Cell recovery view.
    async fn compare_and_retire(&self, receipt: &WriterFence) -> Result<()>;
}

pub struct JournalWriterAuthority {
    _active: std::sync::Arc<RecoveryActivation>,
    journal: std::sync::Arc<dyn WriterJournal>,
}

impl JournalWriterAuthority {
    pub fn new(active: std::sync::Arc<RecoveryActivation>, journal: std::sync::Arc<dyn WriterJournal>) -> Self {
        Self { _active: active, journal }
    }
}

#[async_trait]
impl WriterAuthority for JournalWriterAuthority {
    async fn fence(&self, admitted: &AdmittedLoss) -> Result<WriterFence> {
        let loss = &admitted.loss;
        // Admit the loss, or renew its reader grant to a later expiry, while the writer still serves.
        let unrecorded = |current: &WriterGeneration| match current {
            WriterGeneration::Serving { admitted_loss: None, .. } => true,
            WriterGeneration::Serving { admitted_loss: Some(recorded), .. } => {
                recorded.loss == *loss && recorded.reader_expires_at < admitted.reader_expires_at
            }
            WriterGeneration::Retired(_) => false,
        };
        let mut current = self.journal.read_generation(&loss.source_cell).await?;
        if unrecorded(&current) {
            let admission = self.journal.admit_loss(admitted).await;
            current = self.journal.read_generation(&loss.source_cell).await.map_err(Anomaly::with_prior_use_unknown)?;
            if unrecorded(&current) {
                admission.map_err(Anomaly::with_prior_use_unknown)?;
                return Err(fault("The Cell writer journal did not record its admitted loss").with_prior_use_unknown());
            }
        }
        let selected = current.select_fence(loss)?;
        if selected.reader_expires_at != admitted.reader_expires_at {
            return Err(writer_fenced());
        }
        if matches!(current, WriterGeneration::Retired(_)) {
            return Ok(selected);
        }
        let compare = self.journal.compare_and_retire(&selected).await;
        let observed =
            self.journal.read_generation(&loss.source_cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        if let WriterGeneration::Retired(receipt) = observed
            && receipt == selected
        {
            return Ok(receipt);
        }
        compare.map_err(Anomaly::with_prior_use_unknown)?;
        Err(fault("The Cell writer journal did not return its committed fence").with_prior_use_unknown())
    }
}

fn writer_fenced() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "The Cell writer generation is fenced")
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BirthBinding {
    pub fence: WriterFence,
    pub source_database: Uuid,
    pub covered_position: u64,
    /// The source's logical version at the certified cut, which the replacement's `SucceedsLoss` start cut names.
    pub covered_version: u64,
    pub database_certificate_digest: [u8; 32],
    pub replacement_database: Uuid,
    pub replacement_birth_digest: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DeclaredLossBirth {
    pub binding: BirthBinding,
    /// Canonical detached COSE_Sign1 over the birth binding.
    pub signature: Vec<u8>,
}

impl BirthBinding {
    pub fn check(&self, cut: &VerifiedCellCut<'_>) -> Result<()> {
        self.fence.loss.check(cut)?;
        let database = cut.database(self.source_database)?;
        if self.covered_version == 0 || self.covered_position != database.covered_position
            || self.covered_version != database.covered_version
            || self.database_certificate_digest != database.certificate_digest
            || self.replacement_database.is_nil()
            || cut.manifest().databases.iter().any(|entry| entry.bucket.database == self.replacement_database)
            || self.replacement_birth_digest == [0; 32]
        {
            return Err(fault("Replacement birth disagrees with the certified source database"));
        }
        Ok(())
    }

    pub fn sign(self, cut: &VerifiedCellCut<'_>, signer: &dyn Signer) -> Result<DeclaredLossBirth> {
        self.check(cut)?;
        let signature = Signed::sign(&self, signer)?.into_detached()?;
        Ok(DeclaredLossBirth { binding: self, signature })
    }
}

impl DeclaredLossBirth {
    pub fn verify(
        &self,
        cut: &VerifiedCellCut<'_>,
        view: &CellRecoveryView,
        replacement_cell: &str,
        replacement_database: Uuid,
        replacement_birth_digest: [u8; 32],
        key: &PublicKey,
    ) -> Result<()> {
        self.binding.check(cut)?;
        self.binding.fence.verify(cut, view)?;
        self.verify_installation(replacement_cell, replacement_database, replacement_birth_digest, key)
    }

    pub fn verify_installation(
        &self,
        replacement_cell: &str,
        replacement_database: Uuid,
        replacement_birth_digest: [u8; 32],
        key: &PublicKey,
    ) -> Result<()> {
        if self.binding.fence.loss.replacement_cell != replacement_cell
            || self.binding.replacement_database != replacement_database
            || self.binding.replacement_birth_digest != replacement_birth_digest
        {
            return Err(fault("Replacement birth installation coordinates do not check"));
        }
        Signed::<BirthBinding>::attach(&self.binding, &self.signature)
            .and_then(|signed| signed.verify(key))
            .map_err(|_| fault("Replacement birth signature does not check"))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;

    struct Journal(Mutex<WriterGeneration>);

    #[async_trait]
    impl WriterJournal for Journal {
        async fn read_generation(&self, _: &str) -> Result<WriterGeneration> {
            Ok(match &*self.0.lock() {
                WriterGeneration::Serving { generation, admitted_loss } => {
                    WriterGeneration::Serving { generation: *generation, admitted_loss: admitted_loss.clone() }
                }
                WriterGeneration::Retired(fence) => WriterGeneration::Retired(fence.clone()),
            })
        }

        async fn admit_loss(&self, admitted: &AdmittedLoss) -> Result<()> {
            let mut state = self.0.lock();
            match &*state {
                WriterGeneration::Serving { generation, admitted_loss }
                    if *generation == admitted.loss.expected_writer_generation
                        && admitted_loss.as_ref().is_none_or(|current| {
                            current.loss == admitted.loss && current.reader_expires_at < admitted.reader_expires_at
                        }) =>
                {
                    *state = WriterGeneration::Serving { generation: *generation, admitted_loss: Some(admitted.clone()) };
                    Err(fault("Admission committed before reply loss"))
                }
                WriterGeneration::Serving { admitted_loss: Some(current), .. } if current == admitted => Ok(()),
                _ => Err(writer_fenced()),
            }
        }

        async fn compare_and_retire(&self, receipt: &WriterFence) -> Result<()> {
            let mut state = self.0.lock();
            assert_eq!(state.select_fence(&receipt.loss)?, *receipt);
            *state = WriterGeneration::Retired(receipt.clone());
            Err(fault("Fence committed before reply loss"))
        }
    }

    /// G20, tied to `Logkeeper.WitnessedTime.Ops.judge` through `judge_witness`: a reader is admitted only on `NotYet`,
    /// a round whose ceiling lies strictly before the expiry (`BeforeSound`). A round that reaches the expiry is
    /// `Past`, and a round that straddles it (floor before, ceiling at or past) is `Undetermined`: both refuse, but only
    /// `Past` says the grant ended (06's DeadlineVerdict rule: `undetermined` is never `Expired`). The
    /// straddling round is the host-clock countermodel: a node whose own clock reads below the expiry, as a slow wall
    /// clock plus its error bound did, is admitted by no keeper round that may have begun after it.
    #[test]
    fn a_recovery_reader_is_admitted_only_on_a_keeper_round_that_began_before_its_grant_ended() {
        use keeper_rounds::round_at;
        let expiry = Timestamp(500);
        assert!(reader_live(expiry, round_at(499)).is_ok());
        let expired = Kind::NotFound(NotFoundKind::KeyExpired);
        assert!(reader_live(expiry, round_at(500)).unwrap_err().is(&expired));
        assert!(reader_live(expiry, round_at(501)).unwrap_err().is(&expired));
        let straddling = logkeeper_contract::quorum_online_bounds(
            &[500], 0, 0, logkeeper_contract::ClockBounds { max_behind_us: 10, max_ahead_us: 10, max_rate_ppm: 0 },
        ).unwrap();
        assert!(straddling.earliest_end_us() < expiry.0 && straddling.latest_begin_us() >= expiry.0);
        let undetermined = reader_live(expiry, straddling).unwrap_err();
        assert_eq!(undetermined.code, crate::errors::ROUND_UNDETERMINED, "a round that straddles the expiry admits nothing");
        assert!(!undetermined.is(&expired), "and is no evidence the grant ended");
    }

    #[tokio::test]
    async fn an_act_is_kept_only_if_a_round_begun_after_it_still_admits_the_reader() {
        use keeper_rounds::KeeperSteps;
        let loss = RegionLoss {
            operation: Uuid::from_u128(12), source_cell: "source".into(), replacement_cell: "replacement".into(),
            partner_region: "west".into(), manifest_digest: [17; 32], expected_writer_generation: NonZeroU64::new(4).unwrap(),
        };
        let fence = WriterFence { loss, generation: NonZeroU64::new(5).unwrap(), reader_expires_at: Timestamp(500) };
        let crossing = KeeperSteps { next: std::sync::atomic::AtomicI64::new(499), step: 1 };
        fence.admit_reader(crossing.round().await.unwrap()).unwrap();
        let expired = Kind::NotFound(NotFoundKind::KeyExpired);
        assert!(fence.keep_after(&crossing, "opened").await.unwrap_err().is(&expired),
            "an act admitted before it began but completed at the expiry is dropped");
        let inside = KeeperSteps { next: std::sync::atomic::AtomicI64::new(497), step: 1 };
        fence.admit_reader(inside.round().await.unwrap()).unwrap();
        assert_eq!(fence.keep_after(&inside, "opened").await.unwrap(), "opened");
    }

    #[tokio::test]
    async fn a_committed_region_loss_fences_every_source_generation_and_replays_its_receipt() {
        let generation = NonZeroU64::new(4).unwrap();
        let loss = RegionLoss {
            operation: Uuid::from_u128(12),
            source_cell: "source".into(),
            replacement_cell: "replacement".into(),
            partner_region: "west".into(),
            manifest_digest: [17; 32],
            expected_writer_generation: generation,
        };
        let journal = std::sync::Arc::new(Journal(Mutex::new(WriterGeneration::Serving { generation, admitted_loss: None })));
        let authority = JournalWriterAuthority::new(std::sync::Arc::new(RecoveryActivation(())), journal.clone());
        assert!(journal.read_generation("source").await.unwrap().admit(generation).is_ok());
        let admitted = AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(60) };

        let fence = authority.fence(&admitted).await.unwrap();
        assert_eq!(fence.generation.get(), 5);
        assert_eq!(fence.reader_expires_at, Timestamp(60));
        let state = journal.read_generation("source").await.unwrap();
        assert!(state.admit(generation).is_err());
        assert!(state.admit(fence.generation).is_err());
        assert_eq!(authority.fence(&admitted).await.unwrap(), fence);
        let longer = AdmittedLoss { reader_expires_at: Timestamp(61), ..admitted.clone() };
        assert!(authority.fence(&longer).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
        let mut third = fence.clone();
        third.generation = NonZeroU64::new(6).unwrap();
        *journal.0.lock() = WriterGeneration::Retired(third);
        assert!(authority.fence(&admitted).await.unwrap_err().prior_use_unknown());
        let rebound = AdmittedLoss { loss: RegionLoss { replacement_cell: "elsewhere".into(), ..loss }, ..admitted };
        assert!(authority.fence(&rebound).await.is_err());
    }

    #[tokio::test]
    async fn an_admitted_loss_with_an_earlier_reader_grant_is_fenced_before_the_writer_retires() {
        let generation = NonZeroU64::new(4).unwrap();
        let loss = RegionLoss {
            operation: Uuid::from_u128(13),
            source_cell: "source".into(),
            replacement_cell: "replacement".into(),
            partner_region: "west".into(),
            manifest_digest: [17; 32],
            expected_writer_generation: generation,
        };
        let journal = std::sync::Arc::new(Journal(Mutex::new(WriterGeneration::Serving {
            generation,
            admitted_loss: Some(AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(60) }),
        })));
        let authority = JournalWriterAuthority::new(std::sync::Arc::new(RecoveryActivation(())), journal.clone());
        let other = AdmittedLoss { loss, reader_expires_at: Timestamp(30) };
        assert!(authority.fence(&other).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
        assert!(journal.read_generation("source").await.unwrap().admit(generation).is_ok());
    }

    #[tokio::test]
    async fn a_renewed_reader_grant_fences_the_unfenced_writer_once_and_no_renewal_follows() {
        let generation = NonZeroU64::new(4).unwrap();
        let loss = RegionLoss {
            operation: Uuid::from_u128(14),
            source_cell: "source".into(),
            replacement_cell: "replacement".into(),
            partner_region: "west".into(),
            manifest_digest: [17; 32],
            expected_writer_generation: generation,
        };
        let journal = std::sync::Arc::new(Journal(Mutex::new(WriterGeneration::Serving {
            generation,
            admitted_loss: Some(AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(60) }),
        })));
        let authority = JournalWriterAuthority::new(std::sync::Arc::new(RecoveryActivation(())), journal.clone());
        let renewed = AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(90) };

        let fence = authority.fence(&renewed).await.unwrap();
        assert_eq!((fence.generation.get(), fence.reader_expires_at), (5, Timestamp(90)));
        assert_eq!(authority.fence(&renewed).await.unwrap(), fence);
        let later = AdmittedLoss { loss, reader_expires_at: Timestamp(120) };
        assert!(authority.fence(&later).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
        assert!(matches!(journal.read_generation("source").await.unwrap(), WriterGeneration::Retired(settled) if settled == fence));
    }
}
