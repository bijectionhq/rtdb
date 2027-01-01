//! The committed packets that prove a cut, and what lets the log below one go.
//!
//! The proof of a commit covers a whole append. The writer that appended it holds the packet until the archive has it, so a
//! packet is looked for in that memory first and in the archive after it. A record whose packet is in neither is committed all
//! the same: its evidence comes with a later read.

use std::{convert::Infallible, sync::Arc};

use rtdb_effects::plan::{drive, lent};
use rtdb_fold_core::ancestry::Ancestor;
use rtdb_frame_evidence::stored_frame::StoredFrame;
use rtdb_history::lineage::ForkedBirth;
use rtdb_log::{CommittedPacket, RtdbLog};
use rtdb_reclaim_ledger::{
    collection::{CollectionRecords, LogRetirement, TrimBasis, TrimEvidence, TrimRefusal},
    seal_archive::{AccountedHistory, Archive},
};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn, Version};
use rtdb_unit_store::{birth_records::replaced_regions, publication::UploadTag, unit_store::{LineageStore, UnitStore}};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer_retention::standing::Standings;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use super::{errors::records_kept, kept_packets::ArchiveFeed, writer::WriteView};
pub use super::kept_packets::KeptPackets;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod archive_prefix;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod births_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_place;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod holder_step;
mod home_archive;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod home_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod own_birth;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod packs;
pub use home_archive::{
    CertifiedHomePage, HOME_OWNER, HomeArchive, owner_certificate_required, single_log_page_cut, single_log_scope_owner,
};

#[cfg(test)]
pub(crate) use packs::{ERASURE_RESERVE_RECORDS, KEPT_EVIDENCE_QUOTAS};
pub(crate) use packs::{evidence_has_room, spent_past_limit, takes_reserve};
use birth_place::BirthAt;
use holder_step::{Behind, Named};
use own_birth::BirthWord;

fn invalid_evidence() -> Anomaly { rtdb_log::StorageRefusal::IntegrityFault.anomaly() }

fn not_applied() -> Anomaly { Anomaly::from_code(crate::errors::CUT_NOT_APPLIED, "The requested cut is not applied here") }

/// What opens the cut of an evidenced read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CutOpening {
    /// The packet that holds the frame this database committed at the cut.
    Frame(Box<CommittedPacket>),
    /// The packet that holds this database's birth record, and the cut is the one it was born at.
    Birth(Box<CommittedPacket>),
    /// The same packet, and the cut lies below the one the birth states. It proves nothing of this cut by itself: only that
    /// the history through `through`, which holds the cut, is what this database began with.
    Inherited { birth: Box<CommittedPacket>, through: Version },
}

impl CutOpening {
    pub fn into_frame(self) -> Option<CommittedPacket> {
        match self {
            Self::Frame(packet) => Some(*packet),
            Self::Birth(_) | Self::Inherited { .. } => None,
        }
    }
}

/// Whose line held a position of a database's history.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PositionHolder {
    /// The database's own.
    Own,
    /// That of a database it was born of, over one birth or more. The id is absent where the birth record that would name it
    /// is gone.
    Ancestor(Option<DatabaseId>),
}

/// The position of the birth record in every log.
pub(super) const BIRTH: Lsn = Lsn(own_birth::BIRTH);

/// Whether `version` lies below this database's birth record, on history the database began with.
fn born_above(state: &rtdb_tx::replay::Committed, version: Version) -> Result<bool> {
    Ok(evidence_step::born_above_version(version.0, state.stream.version(BIRTH)?.0))
}

/// The cut that the birth in `packet` was imported at. `None` where there is no birth or no import.
fn imported_from(packet: Option<&CommittedPacket>) -> Result<Option<Cut>> {
    Ok(packet.map(forked).transpose()?.flatten()
        .filter(|birth| birth.import_cut().is_some()).and_then(ForkedBirth::point).map(|point| point.cut.basis))
}

/// The holder that `named` says, as a database. `source` is the one behind the listed ancestors.
fn named_holder(named: Named, listed: &[Ancestor], source: Option<DatabaseId>) -> Result<PositionHolder> {
    Ok(match named {
        Named::Own => PositionHolder::Own,
        Named::Listed(at) => PositionHolder::Ancestor(Some(DatabaseId(listed.get(at).ok_or_else(invalid_evidence)?.database_id))),
        Named::Source => PositionHolder::Ancestor(source),
        Named::Unknown => PositionHolder::Ancestor(None),
    })
}

fn births_refusal(refusal: births_run::Refusal<Anomaly>) -> Anomaly {
    match refusal {
        births_run::Refusal::Failed(error) => error,
        births_run::Refusal::Foreign => invalid_evidence(),
    }
}

/// The database that the birth record in `packet` was born of. `None` where the database began its own history.
pub(super) fn forked(packet: &CommittedPacket) -> Result<Option<ForkedBirth>> {
    let frame = packet.frame(BIRTH).ok_or_else(invalid_evidence)?;
    let birth = StoredFrame::decode(&frame.body)?.opening.header.birth().ok_or_else(invalid_evidence)?;
    Ok(birth.forked())
}

/// The version through which `child` began with the history of the database that it was born of.
fn inherited_through(birth: &CommittedPacket, child: DatabaseId) -> Result<Version> {
    let born = forked(birth)?.filter(|fork| fork.child() == child).ok_or_else(invalid_evidence)?;
    Ok(born.point().map_or(Version(0), |point| point.cut.basis.version()))
}

/// What `birth` says of a cut below the record: it states the cut, or a later one.
fn opens_inherited_cut(birth: CommittedPacket, cut: Cut) -> Result<CutOpening> {
    let inherited = inherited_through(&birth, cut.database)?;
    let birth = Box::new(birth);
    match own_birth::says(inherited.0, cut.version().0) {
        BirthWord::States => Ok(CutOpening::Birth(birth)),
        BirthWord::Holds => Ok(CutOpening::Inherited { birth, through: inherited }),
        BirthWord::Silent => Err(Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", cut.position().into())),
    }
}

/// Refuses evidence of a cut this database inherited, naming the version it was born at.
pub fn inherited_cut(position: u64, through: Version) -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut was inherited, and no frame of this database's log holds it")
        .with_context("position", position.into()).with_context(INHERITED_THROUGH, through.0.into())
}

/// The context of a refused cut that this database inherited: the version it was born at.
pub const INHERITED_THROUGH: &str = "inherited_through";

impl WriteView<'_> {
    /// Where this writer's packets are, in its memory and in the archive.
    pub(super) fn packets(&self) -> ArchiveSource { self.database.archive_source() }

    /// Opens an already-applied cut: the packet of its own frame, or that of this database's birth for history it began
    /// with. `None` while the packet is in neither memory nor the archive.
    pub async fn read_cut_opening(&self, position: u64) -> Result<Option<CutOpening>> {
        self.packets().cut_opening(self.database.require_prefix()?, self.database.log().as_ref(), position).await
    }

    /// The packet that committed an applied cut of this database. `None` as in [`Self::read_cut_opening`].
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<CommittedPacket>> {
        self.packets().cut_packet(self.database.require_prefix()?, self.database.log().as_ref(), position).await
    }

    /// The packet that holds the record at `at`, which this reader has applied.
    pub(super) async fn applied_packet(&self, at: Lsn) -> Result<Option<CommittedPacket>> {
        if !evidence_step::within_head(at.0, self.database.require_prefix()?.head.0) { return Err(not_applied()); }
        self.packets().holding(self.database.log().as_ref(), at).await
    }

    /// The birth record of the most distant ancestor that this cell lists, and what its absence says of whoever stands behind.
    async fn oldest_birth(&self, oldest: Uuid) -> Result<(Option<CommittedPacket>, Behind)> {
        let birth = self.ancestor_birth(oldest).await?;
        let replaced = birth.is_none() && !replaced_regions(&self.database.store, oldest).await?.is_empty();
        let behind = if evidence_step::unknown_predecessor(birth.is_some(), replaced) { Behind::Unknown } else { Behind::Nobody };
        Ok((birth, behind))
    }

    /// This database's own birth record, for a reader that can't answer about `position` without it.
    async fn succeeding_birth(&self, position: u64) -> Result<CommittedPacket> {
        self.packets().birth(self.database.log().as_ref()).await?.ok_or_else(||
            Anomaly::from_code(crate::errors::SEAL_UNAVAILABLE, "The packet of the birth record is not archived yet")
                .with_context("position", position.into()))
    }

    /// What stands behind the listed ancestors, with the database that an imported birth names as its source.
    async fn behind_ancestors(
        &self, meta: &rtdb_fold_persisted::history::DbHead, position: u64,
    ) -> Result<(Option<DatabaseId>, Behind)> {
        let listed = meta.ancestors();
        let (birth, behind) = match birth_place::birth_at(listed.len(), meta.succeeds_loss().is_some()) {
            BirthAt::Listed(at) =>
                self.oldest_birth(Uuid::from_bytes(listed.get(at).ok_or_else(invalid_evidence)?.database_id)).await?,
            BirthAt::Own => (Some(self.succeeding_birth(position).await?), Behind::Nobody),
            BirthAt::Nowhere => (None, Behind::Nobody),
        };
        Ok(imported_from(birth.as_ref())?.map_or((None, behind), |cut|
            (Some(DatabaseId(cut.database_id())), Behind::Source { through: cut.position() })))
    }

    /// Whose line held `position`, which this database's history covers ([`Ancestor::holder`]). A chain of births names the
    /// database that wrote the position and not the direct parent. The head of a regional replacement names nobody before
    /// it, because the source lies in another cell. Its birth record does. What the source itself inherited is not known here,
    /// so the source stands for all of it.
    pub async fn position_holder(&self, position: u64) -> Result<PositionHolder> {
        let meta = Arc::clone(&self.database.require_prefix()?.transactions.head().meta);
        let listed = meta.ancestors();
        let found = Ancestor::holder(listed, position);
        let (source, behind) = if holder_step::looks_behind(found, listed.len()) {
            self.behind_ancestors(&meta, position).await?
        } else {
            (None, Behind::Nobody)
        };
        named_holder(holder_step::names(found, listed.len(), behind, position), listed, source)
    }

    /// The packets of the births that lead from this database to `issuer`, one of its ancestors, the nearest first. They prove
    /// to whoever asked this database that `issuer` wrote a part of its history. `None` where one of them is gone, or where the
    /// way leaves this cell before it reaches `issuer`: nobody can prove the ancestry then.
    pub async fn births_from(&self, issuer: DatabaseId) -> Result<Option<Vec<CommittedPacket>>> {
        let meta = Arc::clone(&self.database.require_prefix()?.transactions.head().meta);
        let port = BirthsPort { view: self, births: Vec::new() };
        let (own, ancestor) = (self.database.options.database.as_u128(), u128::from_be_bytes(issuer.0));
        let Ok((led, port)) = drive(lent(births_run::begin(own, ancestor, meta.ancestors().len()), port), |(ask, mut port)| async move {
            let told = port.tell_birth(ask).await.unwrap_or_else(births_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        Ok(led.map_err(births_refusal)?.then_some(port.births))
    }

    /// The packet of the birth of `ancestor`, from its archive.
    async fn ancestor_birth(&self, ancestor: Uuid) -> Result<Option<CommittedPacket>> {
        let options = &self.database.options;
        Archive::new(&self.database.store, &options.domain, ancestor, self.database.log().as_ref()).birth().await
    }

    /// Resolves the Home log position that the stream maps to the requested version.
    pub(super) fn cut_lsn(&self, version: Version) -> Result<Lsn> { self.database.require_prefix()?.stream.own_lsn(version) }

    /// What archives the packets of this writer under its uploads.
    pub(super) fn archive_feed(&self, epoch: super::AppendAuthority) -> ArchiveFeed { self.database.archive_feed(epoch) }

    /// The ledger's trim decision for a checkpoint. It reads the root object back as this database's own, since a replacement
    /// writer has nothing else to recover from.
    pub(super) async fn trim_decision(
        &self, log: &dyn RtdbLog, evidence: TrimEvidence,
    ) -> Result<std::result::Result<TrimBasis, TrimRefusal>> {
        CollectionRecords::new(self.database.store.as_ref())
            .trim_basis(log, evidence, self.database.options.parent_roots.as_ref()).await
    }

    /// [`Self::trim_decision`] for a caller that can only try again later.
    pub(super) async fn trim_basis(&self, log: &dyn RtdbLog, evidence: TrimEvidence) -> Result<TrimBasis> {
        self.trim_decision(log, evidence).await?.map_err(records_kept)
    }

    pub async fn drop_parked_history(&self, log: &dyn RtdbLog, seal: &rtdb_log::DurableRoot) -> Result<()> {
        if !evidence_step::trim_owner(seal.cursor().database().uuid().as_u128(), self.database.options.database.as_u128()) { return Err(invalid_evidence()); }
        let basis = self.trim_basis(log, TrimEvidence::Parked(seal.clone())).await?;
        self.trim_history(log, &basis).await.map(drop)
    }

    pub(super) async fn trim_history(&self, log: &dyn RtdbLog, basis: &TrimBasis) -> Result<LogRetirement> {
        let options = &self.database.options;
        let through = basis.cursor().through();
        if !evidence_step::trim_owner(basis.cursor().database().uuid().as_u128(), options.database.as_u128()) { return Err(invalid_evidence()); }
        let store = self.database.store.as_ref();
        let accounted = AccountedHistory::read(store, &options.domain, options.database, through).await?
            .ok_or_else(|| Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED, "The archive does not cover the trim position"))?;
        let records = CollectionRecords::new(store);
        self.arm_collection(options.database).await?;
        records.request_trim(basis, &accounted).await?;
        // A collection could have completed between the first scheduling request and the durable intent.
        self.arm_collection(options.database).await?;
        records.retire_through(log, basis, &accounted).await
    }

    /// Stores the due of a collection of `database`, which any node of its pool carries out.
    async fn arm_collection(&self, database: Uuid) -> Result<()> {
        match &self.database.options.due_reporter {
            Some(reporter) => reporter.arm_erase_collection(database).await,
            None => Ok(()),
        }
    }
}

impl super::WriterCore {
    /// Where the packets of this database are, for a reader that runs beside the writer.
    pub(super) fn archive_source(&self) -> ArchiveSource {
        ArchiveSource {
            store: Arc::clone(&self.store), domain: self.options.domain.clone(), units: self.options.units.clone(),
            database: self.options.database, standings: Arc::clone(&self.options.standings), kept: self.kept_packets.clone(),
        }
    }

    pub(super) fn archive_feed(&self, epoch: super::AppendAuthority) -> ArchiveFeed {
        let (store, database) = (Arc::clone(&self.store), self.options.database);
        ArchiveFeed {
            kept: self.kept_packets.clone(), tag: UploadTag::writer(Arc::clone(&store), database, epoch.epoch), store,
            domain: self.options.domain.clone(), units: self.options.units.clone(), log: Arc::clone(self.log()), database,
            incidents: Arc::clone(&self.options.incidents),
        }
    }

    /// Archives the full packs of what is kept, beside the writer. A failed attempt leaves every proof here, so the next
    /// commit tries again.
    pub(super) fn archive_full_packs(&mut self, epoch: super::AppendAuthority) {
        let finished = self.archiving.as_ref().map(|task| task.is_finished());
        if !evidence_step::archive_available(finished) || !self.kept_packets.owes_pack() { return; }
        let feed = self.archive_feed(epoch);
        self.archiving = Some(AbortOnDropHandle::new(rtdb_effects::task::spawn(async move {
            if let Err(error) = feed.archive_full().await {
                tracing::warn!(database = %feed.database, code = error.code.name, "Full packs of the log were not archived; the writer retries");
            }
        })));
    }
}

/// Where the committed packets of one database are: the archive, and the memory of its writer if that writer runs here.
#[derive(Clone)]
pub struct ArchiveSource {
    pub store: Arc<UnitStore>,
    pub domain: String,
    pub units: LineageStore,
    pub database: Uuid,
    pub standings: Arc<dyn Standings>,
    /// Empty where no writer of the database runs beside this reader.
    pub kept: KeptPackets,
}

impl ArchiveSource {
    /// Also looks at what the writer behind `kept` has not archived yet.
    pub fn beside(self, kept: KeptPackets) -> Self { Self { kept, ..self } }

    fn archive<'a>(&'a self, log: &'a dyn RtdbLog) -> Archive<'a> { Archive::new(&self.store, &self.domain, self.database, log) }

    /// The packet that holds the record at `at`. The log proved it to its writer, or proves it now.
    pub(super) async fn holding(&self, log: &dyn RtdbLog, at: Lsn) -> Result<Option<CommittedPacket>> {
        if let Some(packet) = self.kept.holding(at) { return Ok(Some(packet)); }
        self.archive(log).cut(at).await
    }

    /// The first position through `through` whose packet the archive lacks.
    pub(super) async fn first_unarchived(&self, log: &dyn RtdbLog, through: Lsn) -> Result<Option<Lsn>> {
        self.archive(log).first_unarchived(archive_prefix::archive_range(BIRTH, through)).await
    }

    pub(super) async fn birth(&self, log: &dyn RtdbLog) -> Result<Option<CommittedPacket>> {
        if let Some(packet) = self.kept.holding(BIRTH) { return Ok(Some(packet)); }
        self.archive(log).birth().await
    }

    async fn cut_opening(
        &self, state: &rtdb_tx::replay::Committed, log: &dyn RtdbLog, position: u64,
    ) -> Result<Option<CutOpening>> {
        let cut = Cut::new(self.database.into_bytes(), position);
        if !born_above(state, cut.version())? {
            return Ok(self.cut_packet(state, log, position).await?.map(|packet| CutOpening::Frame(Box::new(packet))));
        }
        self.birth(log).await?.map(|birth| opens_inherited_cut(birth, cut)).transpose()
    }

    /// The packet that holds the frame of the applied cut at `position`.
    async fn cut_packet(
        &self, state: &rtdb_tx::replay::Committed, log: &dyn RtdbLog, position: u64,
    ) -> Result<Option<CommittedPacket>> {
        let cut = Cut::new(self.database.into_bytes(), position);
        let at = state.stream.own_lsn(cut.version())?;
        if !evidence_step::within_head(at.0, state.head.0) { return Err(not_applied()); }
        let packet = self.holding(log, at).await?;
        if packet.as_ref().is_some_and(|packet| packet.frame(at).is_none_or(|frame| !frame.cut.is_at(cut.database_id(), position))) {
            return Err(invalid_evidence());
        }
        Ok(packet)
    }

    /// Opens a cut already applied by `follower`, mirroring [`WriteView::read_cut_opening`].
    pub async fn follower_read_cut_opening(
        &self, follower: &rtdb_tx::follower::Follower, position: u64,
    ) -> Result<Option<CutOpening>> {
        self.cut_opening(follower.committed().ok_or_else(not_applied)?, follower.log().as_ref(), position).await
    }

    /// The packet of a cut already applied by `follower`, mirroring [`WriteView::adapter_cut_evidence`].
    pub async fn follower_cut_evidence(
        &self, follower: &rtdb_tx::follower::Follower, position: u64,
    ) -> Result<Option<CommittedPacket>> {
        self.cut_packet(follower.committed().ok_or_else(not_applied)?, follower.log().as_ref(), position).await
    }
}

/// The calls of [`births_run`]. Each birth on the way is kept, the nearest first.
struct BirthsPort<'r, 'a> {
    view: &'r WriteView<'a>,
    births: Vec<CommittedPacket>,
}

impl BirthsPort<'_, '_> {
    /// The packet of the birth record of `database`, which is this one or one of its ancestors.
    async fn birth_of(&self, database: u128) -> Result<Option<CommittedPacket>> {
        let own = self.view.database;
        if birth_place::is_own_birth(database, own.options.database.as_u128()) {
            return self.view.packets().birth(own.log().as_ref()).await;
        }
        self.view.ancestor_birth(Uuid::from_u128(database)).await
    }

    async fn tell_birth(&mut self, ask: births_run::Ask) -> Result<births_run::Told<Anomaly>> {
        let Some(birth) = self.birth_of(ask.of).await? else { return Ok(births_run::Told::Birth(None)) };
        let Some(fork) = forked(&birth)? else { return Ok(births_run::Told::Birth(None)) };
        let Some(point) = fork.point() else { return Ok(births_run::Told::Birth(None)) };
        self.births.push(birth);
        Ok(births_run::Told::Birth(Some(births_run::Birth {
            child: u128::from_be_bytes(fork.child().0), source: u128::from_be_bytes(point.cut.basis.database_id()),
        })))
    }
}
