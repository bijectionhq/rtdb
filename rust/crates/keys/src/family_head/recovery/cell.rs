//! Whole-Cell coverage and regional succession over the independent key-home witness.

pub use super::{
    shipped::ShippedDatabaseCut,
    verified::{
        CertifiedDatabase, FencedDatabaseCut, VerifiedCellCut, VerifiedCoverage, verify_cell_cut,
        verify_fenced_database_cut, verify_latest_cell_cut,
    },
};
use super::{
    Bucket, ClosureLink, HeldRows, IssuerMark, RecoveryActivation, Window, canonical, check_live_bucket, fault,
};
use super::fence_step::{CellWriters, FenceStep, fence_step};
use super::succession_step::{SourceCut, takes_over};
use async_trait::async_trait;
use logkeeper_contract::{DeadlineVerdict, IrreversibleDeadline, OnlineBounds};
use rtdb_blob::ObjectKey;
use rtdb_crypto::{PublicKey, Signer, signed::Signed};
use rtdb_value::{
    coord::Version,
    counter::follows,
    error::{Anomaly, BusyKind, ConflictKind, Kind, NotFoundKind, Result, behind_what_stands},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod cell_step;
use cell_step as step;

const MANIFEST: &[u8] = b"rtdb.cell-recovery-manifest/v5\0";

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
    /// The version of the newest erase of whole rows that was open when the image was made. No import accepts the image then,
    /// so the data is copied and a loss of the region brings nothing of it back.
    pub open_erase: Option<u64>,
    pub held_rows: HeldRows,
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

    /// Whether an import that names this position and version of the source takes over what the certificate covers.
    pub fn is_taken_over_at(&self, position: u64, version: u64) -> bool {
        takes_over(SourceCut { position, version }, SourceCut { position: self.covered_position, version: self.covered_version })
    }

    pub fn check_live(&self, live: &LiveBucket, now: Timestamp) -> Result<()> {
        check_live_bucket(&self.bucket, &live.bucket, live.window, now)?;
        self.bucket.check(live.window, self.bucket_time)?;
        if !step::cut_settled(self.covered_time.0, self.bucket_time.0, now.0) {
            return Err(fault("The Cell certificate covers a future cut"));
        }
        if !step::cut_retained(self.covered_version, live.restorable_floor.0) {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "A certified Cell cut is retired"));
        }
        Ok(())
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
    /// The witness's reservation of this pass. A later pass has a higher number.
    pub barrier: NonZeroU64,
    /// A time before the census of this pass ([`CellBarrier::census`]).
    pub census: Timestamp,
    /// Strictly ordered by database identity: the cut of each database of the census that has one.
    pub databases: Vec<DatabaseCut>,
    /// Each database of the census that this pass did not certify, with the time of the earlier census that certified the cut it
    /// keeps, or `None` when it has no cut.
    pub behind: BTreeMap<Uuid, Option<Timestamp>>,
}

impl CellManifest {
    pub fn digest(&self) -> Result<[u8; 32]> {
        self.check()?;
        Ok(Sha256::digest(canonical(MANIFEST, self)?).into())
    }

    fn cut_of(&self, database: Uuid) -> Option<&DatabaseCut> {
        let index = self.databases.binary_search_by_key(&database, |cut| cut.bucket.database).ok()?;
        self.databases.get(index)
    }

    /// The cut that this point has for the database of `at`, if it is exactly that one.
    pub fn holding(&self, at: &BarrierDatabase) -> Option<&DatabaseCut> {
        self.cut_of(at.database).filter(|cut| BarrierDatabase::from(*cut) == *at)
    }

    /// Whether the census of this point holds `database`, with a cut or without one.
    pub fn names(&self, database: Uuid) -> bool {
        self.behind.contains_key(&database) || self.cut_of(database).is_some()
    }

    /// The time of the census that certified the cut of `database`, if it has one.
    pub fn census_of(&self, database: Uuid) -> Option<Timestamp> {
        let behind = self.behind.get(&database).map(|kept| kept.map(|census| census.0));
        step::census_time(behind, self.cut_of(database).is_some(), self.census.0).map(Timestamp)
    }

    /// The cuts that this pass certified. The others are kept from an earlier one.
    pub fn certified_here(&self) -> impl Iterator<Item = &DatabaseCut> {
        self.databases.iter().filter(|cut| !self.behind.contains_key(&cut.bucket.database))
    }

    fn check(&self) -> Result<()> {
        let prefix = ObjectKey::new(self.prefix.as_str()).map_err(|_| fault("Invalid Cell recovery prefix"))?;
        if self.prefix.split('/').count() < 2 || !literal_prefix(&self.prefix) {
            return Err(fault("A Cell recovery prefix must be a literal regional grant prefix"));
        }
        self.check_coordinates()?;
        let mut scopes = BTreeSet::new();
        for database in &self.databases {
            if !scopes.insert(self.checked_scope(&prefix, database)?) {
                return Err(outside_scope());
            }
        }
        Ok(())
    }

    fn check_coordinates(&self) -> Result<()> {
        let ordered = self.databases.is_sorted_by(|a, b| a.bucket.database < b.bucket.database);
        let kept = self.behind.iter().all(|(database, kept)| kept.is_some() == self.cut_of(*database).is_some());
        if !step::manifest_admitted(
            !self.cell.is_empty(), !self.source_region.is_empty(), !self.partner_region.is_empty(),
            self.source_region == self.partner_region, ordered, kept,
        ) {
            return Err(fault("Invalid Cell recovery manifest coordinates"));
        }
        Ok(())
    }

    /// The prefix of the certificate of `database`, which lies under the one of this Cell and is served by both regions.
    fn checked_scope(&self, prefix: &ObjectKey, database: &DatabaseCut) -> Result<ObjectKey> {
        let scope = database.object_prefix()?;
        let locator = ObjectKey::new(database.certificate_locator.as_str())
            .map_err(|_| fault("Invalid database recovery certificate locator"))?;
        let regions = database.bucket.regional_keys.each_ref().map(|key| key.region.as_str());
        let place = step::Place {
            under: scope.is_under(prefix),
            whole: scope == *prefix,
            locator_under: locator.is_under(&scope),
            source_served: regions.contains(&self.source_region.as_str()),
            partner_served: regions.contains(&self.partner_region.as_str()),
        };
        if step::place_admitted(place) { Ok(scope) } else { Err(outside_scope()) }
    }
}

fn outside_scope() -> Anomaly {
    fault("Database recovery certificate leaves its admitted Cell scope")
}

/// A witness reservation of one pass. The witness stores the complete database census at this barrier before any shipper can
/// publish its coverage.
pub struct CellBarrier {
    pub cell: String,
    pub source_region: String,
    pub partner_region: String,
    pub prefix: String,
    pub barrier: NonZeroU64,
    /// The floor of a keeper round that ended before the census began, so the cuts hold whatever was committed by then.
    pub census: Timestamp,
    pub databases: Vec<BarrierDatabase>,
    /// Immutable park publications selected by the census, keyed by database.
    pub parked: BTreeMap<Uuid, DatabaseCut>,
    /// Databases of the census whose cut could not be read. This pass certifies none of them.
    pub unread: BTreeSet<Uuid>,
}

impl CellBarrier {
    pub fn shipment_prefix(&self) -> String {
        format!("{}/{:020}", self.prefix, self.barrier.get())
    }

    pub fn park_prefix(&self) -> String {
        park_prefix(&self.prefix)
    }

    /// The time that selects the bucket of a new image of `at`. The commit alone would select the bucket of its own time, and that
    /// of a database without a later commit expires.
    pub fn bucket_time(&self, at: &BarrierDatabase) -> Timestamp {
        Timestamp(step::bucket_time(self.census.0, at.recorded_time.0))
    }

    pub fn admits_database(&self, at: &BarrierDatabase, cut: &DatabaseCut) -> bool {
        let parked = self.parked.get(&at.database);
        let prefix = if parked.is_some() { self.park_prefix() } else { self.shipment_prefix() };
        step::image_admitted(
            BarrierDatabase::from(cut) == *at, parked.map(|parked| cut == parked), cut.bucket_time == self.bucket_time(at),
            under_prefix(cut, &prefix),
        )
    }

    /// Whether `cut` certifies `at` in this pass: a new image of it, its parked one, or the one that `previous` has for exactly it.
    fn certifies(&self, at: &BarrierDatabase, cut: &DatabaseCut, previous: Option<&CellManifest>) -> bool {
        step::cut_certified(
            self.admits_database(at, cut), self.parked.contains_key(&at.database),
            previous.and_then(|point| point.holding(at)) == Some(cut),
        )
    }

    /// The point of a pass that certified `certified` over the point `previous`: every other database of the census keeps the
    /// cut it had there, or is named as having none. So one database takes no cut from another, and none loses its own.
    pub(super) fn point(&self, certified: Vec<DatabaseCut>, previous: Option<&CellManifest>) -> Result<CellManifest> {
        let mut held = self.certified_cuts(certified, previous)?;
        let census: BTreeSet<Uuid> = self.databases.iter().map(|at| at.database).chain(self.unread.iter().copied()).collect();
        if step::pass_empty(held.len(), census.len()) {
            return Err(Anomaly::from_code(
                Kind::Busy(BusyKind::UncertifiedCoverage).code(), "The recovery pass certified no database of its Cell",
            ));
        }
        let mut behind = BTreeMap::new();
        let missed: Vec<Uuid> = census.into_iter().filter(|database| !held.contains_key(database)).collect();
        for database in missed {
            let kept = previous.and_then(|point| point.census_of(database).zip(point.cut_of(database)));
            behind.insert(database, kept.map(|(census, _)| census));
            held.extend(kept.map(|(_, cut)| (database, cut.clone())));
        }
        Ok(CellManifest {
            cell: self.cell.clone(),
            source_region: self.source_region.clone(),
            partner_region: self.partner_region.clone(),
            prefix: self.prefix.clone(),
            barrier: self.barrier,
            census: self.census,
            databases: held.into_values().collect(),
            behind,
        })
    }

    /// `certified` by database, each of them the cut that this pass asks for and none of them twice.
    fn certified_cuts(&self, certified: Vec<DatabaseCut>, previous: Option<&CellManifest>) -> Result<BTreeMap<Uuid, DatabaseCut>> {
        let mut held = BTreeMap::new();
        for cut in certified {
            let admitted = self.asked(cut.bucket.database).is_some_and(|at| self.certifies(at, &cut, previous));
            if !admitted || held.insert(cut.bucket.database, cut).is_some() {
                return Err(fault("A regional shipment disagrees with the witnessed Cell barrier"));
            }
        }
        Ok(held)
    }

    fn asked(&self, database: Uuid) -> Option<&BarrierDatabase> {
        let index = self.databases.binary_search_by_key(&database, |at| at.database).ok()?;
        self.databases.get(index)
    }
}

pub fn park_prefix(cell_prefix: &str) -> String {
    format!("{cell_prefix}/park")
}

fn literal_prefix(prefix: &str) -> bool {
    prefix.bytes().all(step::prefix_byte)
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
    /// Fetch the committed, ordered census at this barrier.
    async fn barrier(&self, cell: &str, barrier: NonZeroU64) -> Result<CellBarrier>;

    /// The newest point that the witness took.
    async fn newest(&self, cell: &str) -> Result<Option<CellManifest>>;

    /// Compare the manifest with the census at its barrier and with the newest point ([`CellBarrier::point`]).
    /// Commit only when it is that pass over that point, advances it, and no loss is admitted.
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
    if barrier.cell != cell || barrier.barrier != barrier_id {
        return Err(fault("The witness returned another Cell barrier"));
    }
    let certified = shipped.into_iter().map(ShippedDatabaseCut::into_cut).collect();
    let manifest = barrier.point(certified, journal.newest(cell).await?.as_ref())?;
    let digest = manifest.digest()?;
    let before = journal.publish(&manifest, digest).await?;
    Ok(CellCertificate { manifest, before, successors: Vec::new() })
}

/// A keyless projection of the surviving key-home's live generation journal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveBucket {
    pub bucket: Bucket,
    pub window: Window,
    /// The oldest version of the database's own line that a restore may select.
    pub restorable_floor: Version,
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
    /// The settled fence of the lost writer with the grant that its loss has now, if the Cell is retired.
    pub fn grant(&self) -> Option<&ReaderGrant> {
        match &self.writer {
            WriterGeneration::Retired(grant) => Some(grant),
            WriterGeneration::Serving { .. } => None,
        }
    }

    /// The settled fence of the lost writer, if the Cell is retired.
    pub fn fence(&self) -> Option<&WriterFence> {
        self.grant().map(|grant| &grant.fence)
    }
}

#[async_trait]
pub trait CellRecoveryRead: CellCoverageRead {
    /// Return a fresh view for the exact source Cell, with the live generations of the manifest's databases.
    async fn read_index(&self, manifest: &CellManifest) -> Result<CellRecoveryView>;

    /// Takes from `replacement` the name that it has or could get for `source` under the loss `operation` of `cell`, for good. The
    /// caller knows that the id is spent, and `fenced` says that its head slot is fenced, so nothing was born under it.
    /// `Some` is the replacement that stays named, and then nothing changed. An error says nothing of whether there is one.
    async fn give_up_exposure(
        &self, cell: &str, operation: Uuid, source: Uuid, replacement: Uuid, fenced: bool,
    ) -> Result<Option<Uuid>>;
}

#[async_trait]
pub trait CellCoverageRead: Send + Sync {
    /// Fetch the latest certificate and its independent live view at the same quorum-confirmed ReadIndex.
    async fn latest(&self, cell: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>>;
}

/// `live` by database, since a large Cell has too many buckets to search them all for each cut.
pub(super) fn buckets_by_database(live: &[LiveBucket]) -> BTreeMap<Uuid, Vec<&LiveBucket>> {
    let mut held: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for live in live {
        held.entry(live.bucket.database).or_default().push(live);
    }
    held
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
}

/// A settled fence and the end of the partner reader's grant.
///
/// The fence never changes, so births, imports and exposures name it alone. Its loss may move the end of the grant to a later
/// time, so a reader takes that end from the witness and never from a request.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReaderGrant {
    pub fence: WriterFence,
    pub expires_at: Timestamp,
}

impl RegionLoss {
    pub fn check(&self, cut: &VerifiedCellCut<'_>) -> Result<()> {
        let loss = step::Declared {
            unnamed: self.operation.is_nil(),
            of_source: self.source_cell == cut.manifest().cell,
            unplaced: self.replacement_cell.is_empty(),
            in_place: self.replacement_cell == self.source_cell,
            to_partner: self.partner_region == cut.manifest().partner_region,
            of_cut: self.manifest_digest == cut.digest(),
        };
        if step::loss_declared(loss) { Ok(()) } else { Err(fault("The declared regional loss disagrees with its certified Cell cut")) }
    }
}

impl WriterFence {
    /// The grant that this fence has in `view`, if it is the settled fence of the lost Cell and names the certified cut.
    pub fn verify<'v>(&self, cut: &VerifiedCellCut<'_>, view: &'v CellRecoveryView) -> Result<&'v ReaderGrant> {
        self.loss.check(cut)?;
        view.grant()
            .filter(|grant| view.cell == self.loss.source_cell && grant.fence == *self
                && follows(self.generation.get(), self.loss.expected_writer_generation.get()))
            .ok_or_else(|| Anomaly::from_code(
                Kind::Conflict(ConflictKind::Fenced).code(),
                "The declared loss has no matching settled writer fence",
            ))
    }
}

impl ReaderGrant {
    /// Admits the partner-region reader on `now`, a fresh online keeper round, only while its grant has not ended:
    /// [`reader_live`] at the grant's expiry. No host clock decides it (Phase 20 G20).
    pub fn admit_reader(&self, now: OnlineBounds) -> Result<()> {
        reader_live(self.expires_at, now)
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
    #[allow(clippy::expect_used, reason = "Test support: one exact keeper always gives a valid round.")]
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
    /// The exact operation ID returns its original fence and cannot select a different intent. The same loss with a later
    /// live expiry renews the grant, before the fence and after it.
    async fn fence(&self, admitted: &AdmittedLoss) -> Result<ReaderGrant>;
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
    Retired(ReaderGrant),
}

impl WriterGeneration {
    pub fn admit(&self, expected: NonZeroU64) -> Result<()> {
        let serving = match self {
            Self::Serving { generation, .. } => Some(generation.get()),
            Self::Retired(_) => None,
        };
        if step::writer_serves(serving, expected.get()) { Ok(()) } else { Err(writer_fenced()) }
    }

    /// Whether `admitted` is still to be recorded here: no loss is, or the same one with an earlier end of its grant.
    fn lacks(&self, admitted: &AdmittedLoss) -> bool {
        let recorded = match self {
            Self::Serving { admitted_loss, .. } =>
                admitted_loss.as_ref().map(|recorded| (recorded.loss == admitted.loss, recorded.reader_expires_at.0)),
            Self::Retired(grant) => Some((grant.fence.loss == admitted.loss, grant.expires_at.0)),
        };
        step::loss_unrecorded(recorded, admitted.reader_expires_at.0)
    }

    fn select_fence(&self, loss: &RegionLoss) -> Result<ReaderGrant> {
        let writers = match self {
            Self::Serving { generation, admitted_loss } => CellWriters::Serving {
                generation: generation.get(), admitted: admitted_loss.as_ref().is_some_and(|admitted| admitted.loss == *loss),
            },
            Self::Retired(ReaderGrant { fence, .. }) =>
                CellWriters::Retired { generation: fence.generation.get(), same_loss: fence.loss == *loss },
        };
        match (fence_step(writers, loss.expected_writer_generation.get()), self) {
            (FenceStep::Standing, Self::Retired(grant)) => Ok(grant.clone()),
            (FenceStep::Retire(generation), Self::Serving { admitted_loss: Some(admitted), .. }) => Ok(ReaderGrant {
                fence: WriterFence {
                    loss: loss.clone(),
                    generation: NonZeroU64::new(generation).ok_or_else(writer_fenced)?,
                },
                expires_at: admitted.reader_expires_at,
            }),
            (FenceStep::Broken, _) =>
                Err(fault("The retired generation does not succeed the selected loss").with_prior_use_unknown()),
            (FenceStep::Refuse | FenceStep::Standing | FenceStep::Retire(_), _) => Err(writer_fenced()),
        }
    }
}

#[async_trait]
pub trait WriterJournal: Send + Sync {
    /// Fresh quorum ReadIndex of the Cell generation and admitted operator decision.
    async fn read_generation(&self, source_cell: &str) -> Result<WriterGeneration>;

    /// Record Control's admitted loss decision and its still-live reader grant against exactly the generation the
    /// loss expects, and only if the loss names the newest certified cut. The same loss may renew its grant to a strictly
    /// later live expiry, also once its fence has settled: the fence stays as it is, and only the end of the grant moves.
    /// A retry no later than the recorded grant is applied. Any other decision is fenced.
    async fn admit_loss(&self, admitted: &AdmittedLoss) -> Result<()>;

    /// Compare the live generation and complete admitted operator decision with its still-live reader grant,
    /// then permanently retire the Cell.
    /// The witnessed receipt becomes visible to both writer checks and the Cell recovery view.
    async fn compare_and_retire(&self, receipt: &ReaderGrant) -> Result<()>;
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
    async fn fence(&self, admitted: &AdmittedLoss) -> Result<ReaderGrant> {
        let loss = &admitted.loss;
        // Admit the loss, or renew its reader grant to a later expiry.
        let unrecorded = |current: &WriterGeneration| current.lacks(admitted);
        let mut current = self.journal.read_generation(&loss.source_cell).await?;
        let sent = unrecorded(&current);
        if sent {
            let admission = self.journal.admit_loss(admitted).await;
            current = self.journal.read_generation(&loss.source_cell).await.map_err(Anomaly::with_prior_use_unknown)?;
            if unrecorded(&current) {
                admission.map_err(Anomaly::with_prior_use_unknown)?;
                return Err(fault("The Cell writer journal did not record its admitted loss").with_prior_use_unknown());
            }
        }
        // The admission that this call sent may stand, although another decision followed it.
        let selected = behind_what_stands(sent, current.select_fence(loss))?;
        if selected.expires_at != admitted.reader_expires_at {
            // The loss is recorded, by this call or an earlier one, and its grant was renewed since.
            return behind_what_stands(true, Err(writer_fenced()));
        }
        if matches!(current, WriterGeneration::Retired(_)) {
            return Ok(selected);
        }
        self.retire(&loss.source_cell, selected).await
    }
}

impl JournalWriterAuthority {
    /// Retires `source_cell` under `selected` and returns the receipt that the journal then holds.
    async fn retire(&self, source_cell: &str, selected: ReaderGrant) -> Result<ReaderGrant> {
        let compare = self.journal.compare_and_retire(&selected).await;
        let observed = self.journal.read_generation(source_cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        if let WriterGeneration::Retired(receipt) = observed
            && receipt.fence == selected.fence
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
        let birth = step::Birth {
            unnamed: self.replacement_database.is_nil(),
            known: cut.manifest().names(self.replacement_database),
            blank: step::digest_blank(&self.replacement_birth_digest),
        };
        if !step::birth_bound(
            database.is_taken_over_at(self.covered_position, self.covered_version),
            self.database_certificate_digest == database.certificate_digest, birth,
        ) {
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
        let bound = step::installation_bound(
            self.binding.fence.loss.replacement_cell == replacement_cell,
            self.binding.replacement_database == replacement_database,
            self.binding.replacement_birth_digest == replacement_birth_digest,
        );
        if !bound {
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
                WriterGeneration::Retired(grant) => WriterGeneration::Retired(grant.clone()),
            })
        }

        async fn admit_loss(&self, admitted: &AdmittedLoss) -> Result<()> {
            let mut state = self.0.lock();
            match &mut *state {
                WriterGeneration::Retired(grant)
                    if grant.fence.loss == admitted.loss && grant.expires_at < admitted.reader_expires_at =>
                {
                    grant.expires_at = admitted.reader_expires_at;
                    Err(fault("Renewal committed before reply loss"))
                }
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

        async fn compare_and_retire(&self, receipt: &ReaderGrant) -> Result<()> {
            let mut state = self.0.lock();
            assert_eq!(state.select_fence(&receipt.fence.loss)?, *receipt);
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
        let grant = ReaderGrant {
            fence: WriterFence { loss, generation: NonZeroU64::new(5).unwrap() }, expires_at: Timestamp(500),
        };
        let crossing = KeeperSteps { next: std::sync::atomic::AtomicI64::new(499), step: 1 };
        grant.admit_reader(crossing.round().await.unwrap()).unwrap();
        let expired = Kind::NotFound(NotFoundKind::KeyExpired);
        assert!(grant.keep_after(&crossing, "opened").await.unwrap_err().is(&expired),
            "an act admitted before it began but completed at the expiry is dropped");
        let inside = KeeperSteps { next: std::sync::atomic::AtomicI64::new(497), step: 1 };
        grant.admit_reader(inside.round().await.unwrap()).unwrap();
        assert_eq!(grant.keep_after(&inside, "opened").await.unwrap(), "opened");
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

        let grant = authority.fence(&admitted).await.unwrap();
        assert_eq!((grant.fence.generation.get(), grant.expires_at), (5, Timestamp(60)));
        let state = journal.read_generation("source").await.unwrap();
        assert!(state.admit(generation).is_err());
        assert!(state.admit(grant.fence.generation).is_err());
        assert_eq!(authority.fence(&admitted).await.unwrap(), grant);
        let mut third = grant.clone();
        third.fence.generation = NonZeroU64::new(6).unwrap();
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
    async fn a_reader_grant_is_renewed_before_the_fence_and_after_it_and_the_fence_stays_the_same() {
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

        let settled = authority.fence(&renewed).await.unwrap();
        assert_eq!((settled.fence.generation.get(), settled.expires_at), (5, Timestamp(90)));
        assert_eq!(authority.fence(&renewed).await.unwrap(), settled);
        let later = AdmittedLoss { loss: loss.clone(), reader_expires_at: Timestamp(120) };
        let longer = ReaderGrant { expires_at: Timestamp(120), ..settled };
        assert_eq!(authority.fence(&later).await.unwrap(), longer);
        let outrun = authority.fence(&renewed).await.unwrap_err();
        assert!(outrun.is(&Kind::Conflict(ConflictKind::Fenced)) && outrun.prior_use_unknown(), "the same loss stands under a longer grant");
        let other = AdmittedLoss { loss: RegionLoss { operation: Uuid::from_u128(15), ..loss }, reader_expires_at: Timestamp(150) };
        let refused = authority.fence(&other).await.unwrap_err();
        assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)) && !refused.prior_use_unknown(), "nothing of another loss was sent");
        assert_eq!(journal.read_generation("source").await.unwrap(), WriterGeneration::Retired(longer));
    }
}
