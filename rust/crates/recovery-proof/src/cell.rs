//! The certified cut of a whole Cell, the loss that spends it and the birth of each replacement.

use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet, btree_map::Entry}, num::NonZeroU64};

use async_trait::async_trait;
use rtdb_crypto::{PublicKey, Signer, signed::Signed};
use rtdb_storage_encoding::{coord::Version, counter::follows, object::path::below};
use rtdb_value::{error::{Anomaly, ConflictKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    Bucket, ClosureLink, HeldRows, IssuerMark, Window, canonical, check_live_bucket, checked_name, fault,
    fence_step::{CellWriters, FenceStep, fence_step},
    succession_step::{SourceCut, takes_over},
    verified::VerifiedCellCut,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod cell_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_w43_step;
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
    pub fn object_prefix(&self) -> Result<&str> {
        let (prefix, _) = self.certificate_locator.rsplit_once('/')
            .ok_or_else(|| fault("Database recovery certificate has no prefix"))?;
        if !literal_prefix(prefix) {
            return Err(fault("A database recovery prefix must be a literal regional grant prefix"));
        }
        checked_name(prefix, "Invalid database recovery prefix")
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
            return Err(Anomaly::from_code(public::CUT_RETIRED.code(), "A certified Cell cut is retired"));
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
        step::census_member(self.behind.contains_key(&database), self.cut_of(database).is_some())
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
        let prefix = checked_name(&self.prefix, "Invalid Cell recovery prefix")?;
        if self.prefix.split('/').count() < 2 || !literal_prefix(&self.prefix) {
            return Err(fault("A Cell recovery prefix must be a literal regional grant prefix"));
        }
        self.check_coordinates()?;
        let mut scopes = BTreeSet::new();
        for database in &self.databases {
            if !scopes.insert(self.checked_scope(prefix, database)?) {
                return Err(outside_scope());
            }
        }
        Ok(())
    }

    fn check_coordinates(&self) -> Result<()> {
        let ordered = self.databases.is_sorted_by(|a, b| a.bucket.database < b.bucket.database);
        let kept = self.behind.iter().all(|(database, time)| {
            step::retention_matches(time.map(|at| at.0), self.cut_of(*database).is_some())
        });
        if !step::manifest_admitted(
            !self.cell.is_empty(), !self.source_region.is_empty(), !self.partner_region.is_empty(),
            self.source_region == self.partner_region, ordered, kept,
        ) {
            return Err(fault("Invalid Cell recovery manifest coordinates"));
        }
        Ok(())
    }

    /// The prefix of the certificate of `database`, which lies under the one of this Cell and is served by both regions.
    fn checked_scope<'a>(&self, prefix: &str, database: &'a DatabaseCut) -> Result<&'a str> {
        let scope = database.object_prefix()?;
        let locator = checked_name(&database.certificate_locator, "Invalid database recovery certificate locator")?;
        let regions = database.bucket.regional_keys.each_ref().map(|key| key.region.as_str());
        let whole = scope == prefix;
        let place = step::Place {
            under: cell_w43_step::is_within(whole, below(scope, prefix)),
            whole,
            locator_under: cell_w43_step::is_within(locator == scope, below(locator, scope)),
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
    pub fn point(&self, certified: Vec<DatabaseCut>, previous: Option<&CellManifest>) -> Result<CellManifest> {
        let mut held = self.certified_cuts(certified, previous)?;
        let census: BTreeSet<Uuid> = self.databases.iter().map(|at| at.database).chain(self.unread.iter().copied()).collect();
        if step::pass_empty(held.len(), census.len()) {
            return Err(Anomaly::from_code(
                public::UNCERTIFIED_COVERAGE.code(), "The recovery pass certified no database of its Cell",
            ));
        }
        let mut behind = BTreeMap::new();
        let missed: Vec<Uuid> = census.into_iter().filter(|database| !held.contains_key(database)).collect();
        for database in missed {
            let kept = previous.and_then(|point| {
                let missed = point.behind.get(&database).map(|time| time.map(|at| at.0));
                step::retained_cut(missed, point.census.0, point.cut_of(database))
            });
            behind.insert(database, kept.map(|(census, _)| Timestamp(census)));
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
            let admitted = self.asked(cut.bucket.database).map(|at| self.certifies(at, &cut, previous));
            let vacant = match held.entry(cut.bucket.database) {
                Entry::Vacant(slot) => Some(slot),
                Entry::Occupied(_) => None,
            };
            let slot = step::shipment_slot(admitted, vacant)
                .ok_or_else(|| fault("A regional shipment disagrees with the witnessed Cell barrier"))?;
            slot.insert(cut);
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
pub fn buckets_by_database(live: &[LiveBucket]) -> BTreeMap<Uuid, Vec<&LiveBucket>> {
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
            .filter(|grant| step::settled_grant(
                view.cell == self.loss.source_cell,
                grant.fence == *self,
                follows(self.generation.get(), self.loss.expected_writer_generation.get()),
            ))
            .ok_or_else(|| Anomaly::from_code(
                Kind::Conflict(ConflictKind::Fenced).code(),
                "The declared loss has no matching settled writer fence",
            ))
    }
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
    pub fn lacks(&self, admitted: &AdmittedLoss) -> bool {
        let recorded = match self {
            Self::Serving { admitted_loss, .. } =>
                admitted_loss.as_ref().map(|recorded| (recorded.loss == admitted.loss, recorded.reader_expires_at.0)),
            Self::Retired(grant) => Some((grant.fence.loss == admitted.loss, grant.expires_at.0)),
        };
        step::loss_unrecorded(recorded, admitted.reader_expires_at.0)
    }

    pub fn select_fence(&self, loss: &RegionLoss) -> Result<ReaderGrant> {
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

/// The refusal of a writer whose Cell generation is no longer the serving one.
pub fn writer_fenced() -> Anomaly {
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
