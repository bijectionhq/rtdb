//! How a database opens on its log: for reads from the installed root, and for writes on a hold that a takeover won.

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, RootBasis, RootCut};
use rtdb_dr_recovery::family_head::recovery::image::AppliedClosure;
use std::sync::Arc;

use rtdb_log::{CommittedPacket, Generation, State, StorageRefusal, Writer};
use rtdb_storage_encoding::coord::{Lsn, Version, WriterEpoch};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use super::{WriterCore, AppendAuthority};
use super::writer::{Serving, Tip};
use super::admission::AdmissionState;
use crate::home_log::LogSeat;

use rtdb_tx::{log_entry::GenesisAppend, replay::Committed};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadHead {
    /// Every commit that was acknowledged before the reader opened.
    Latest,
    /// Exactly the installed root, which a parked log ends at.
    Recorded,
}

pub(crate) enum TerminalRead {
    RetainedOnly,
    EndedMember,
}

/// What a writer opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opened {
    /// The generation that the takeover won. Its epoch names the tenure.
    pub generation: Generation,
    /// The position of the installed root that the writer opened from.
    pub root_through: Lsn,
    /// The last position that the writer applied when it opened.
    pub through: Lsn,
    pub version: Version,
    /// The end of the log after the takeover, before the writer appended.
    pub found: Lsn,
    /// The packet of the genesis, if this open appended it.
    pub birth: Option<CommittedPacket>,
}

/// Keep the selected frontier with the decoded root. A park may have
/// raised the checkpoint's marker over unchanged encoded bytes.
pub(super) struct OpeningRoot {
    pub(super) root: rtdb_fold_persisted::durable_roots::Opened<ColdRoot>,
    pub(super) last_masking: Lsn,
    /// Whether the seat that opens from it read it itself, before its takeover.
    looked: bool,
}

#[derive(Clone, Copy)]
enum WriterOpening {
    Checkpoint { through: Lsn, digest: [u8; 32] },
    Prewarmed(Lsn),
}

pub(super) struct WriterState {
    /// Where this database's writer seat is in its lifecycle, with the prefix each phase holds.
    pub(super) phase: SeatPhase,
    /// The highest writer epoch the seat started serving: [`SeatPhase::occupy`] starts a writer only above it.
    pub(super) epochs: SeatEpochs,
    pub(super) witnessed: Arc<crate::witnessed_time::WitnessedTime>,
    pub(super) assigned_follower: std::sync::Weak<()>,
    /// The cold root a read-only seat opened from, used when handing a [`rtdb_tx::follower::Follower`] to a `Replica`
    /// or promoting a pre-warmed reader directly into a writer during two-phase `TakeOver`.
    pub(super) opening_root: Option<OpeningRoot>,
    /// The family erases that the root this database opened from still owed. A root that it cuts carries those that were not
    /// resolved at its cut ([`WriterCore::unresolved_birth_erases`]).
    pub(super) opening_debt: Vec<AppliedClosure>,
    /// The prefix actually installed before suffix replay, absent on a birth or unfinished open.
    writer_opening: Option<WriterOpening>,
    /// The root that the log goes on from, as this writer last knew it.
    pub(super) installed_root: Option<rtdb_log::DurableRoot>,
    /// Through where a suspended writer read its records and found nothing but erasure ([`super::suspension`]).
    pub(super) records_read: u64,
    /// What the writer this database opens admits under its suspension register ([`super::suspension`]).
    pub(super) admission: AdmissionState,
    /// Control-plane grant handed at `open_writer_with_grant` and narrowed via `restrict` (Pass C §3.4).
    pub(super) grant: super::SeatGrant,
    /// Whether the log needs space, whichever writer this seat installs next ([`super::log_pressure`]).
    pub(super) log_pressure: super::log_pressure::LogPressure,
}

impl WriterState {
    pub(super) fn unseated() -> Self {
        Self {
            phase: SeatPhase::Unseated { prefix: Health::Unloaded },
            epochs: SeatEpochs::fresh(),
            witnessed: Arc::default(),
            assigned_follower: std::sync::Weak::new(),
            opening_root: None,
            opening_debt: Vec::new(),
            writer_opening: None,
            installed_root: None,
            records_read: 0,
            admission: AdmissionState::default(),
            grant: super::SeatGrant::default(),
            log_pressure: Default::default(),
        }
    }

    /// Leaves the seat this database opened, withdrawing any writer on it.
    pub(super) fn unseat(&mut self) {
        self.log_pressure = Default::default();
        self.phase.unseat();
    }
}

/// The prefix a phase without a writer holds of its log ([`phase::Health`]).
pub(super) type Health = phase::Health<Committed, Anomaly>;

/// The writer epoch and opened root position of the seat this database's open won. A parked seat still publishes under it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SeatOpened {
    pub(super) authority: AppendAuthority,
    pub(super) at: Lsn,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mode;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opening_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod phase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seat_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod serving;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod view;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod warm_prefix;
use opening_step::{Reached, passed_over, work};
use view::Departure;
use warm_prefix::{Branch, Warm, WonLog, reusable};
pub(super) use mode::{ServesNow, WriterMode};

/// A writer on the seat it opened, apart from the prefix it appends over ([`phase::Occupant`]).
pub(super) type Occupant = phase::Occupant<super::Speculation, SeatOpened, WriterMode>;

impl Occupant {
    /// Withdraws the writer's speculative pipeline.
    pub(super) fn withdraw(mut self) {
        self.writer.pipeline.withdraw();
    }
}

/// The writer seat's lifecycle over this database's prefix, its faults and its writer: the Verus-checked [`phase::Phase`],
/// whose writer transitions are the seat machine's steps. A writer exists only on the seat it opened and over a
/// recovered prefix; a phase with no writer holds whatever its [`Health`] says of the prefix.
pub(super) type SeatPhase = phase::Phase<Committed, Anomaly, SeatOpened, super::Speculation, WriterMode>;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod occupancy;
pub use occupancy::{SeatEpochs, SeatOccupancy};

impl SeatPhase {
    pub(super) fn ready_mut(&mut self) -> Option<&mut Committed> {
        match self {
            Self::Writing { prefix, .. } => Some(prefix),
            Self::Unseated { prefix: Health::Ready(prefix) } | Self::Vacant { prefix: Health::Ready(prefix), .. }
            | Self::Parked { prefix: Health::Ready(prefix), .. } | Self::HandedOff { prefix: Health::Ready(prefix) } => Some(prefix),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn occupant_mut(&mut self) -> Option<&mut Occupant> {
        match self {
            Self::Writing { occupant, .. } => Some(occupant),
            _ => None,
        }
    }

    pub(super) fn writer_mut(&mut self) -> Option<&mut super::Speculation> {
        match self {
            Self::Writing { occupant, .. } => Some(&mut occupant.writer),
            _ => None,
        }
    }

    /// The writer, while it is serving.
    pub(super) fn serving(&self) -> Option<&super::Speculation> {
        self.serving_writer()
    }

    /// The word that the writer on this seat serves, lent while it does.
    pub(super) fn serves_now(&self) -> Option<ServesNow<'_>> { self.occupant()?.mode.serves_now() }

    pub(super) fn serving_mut(&mut self) -> Option<&mut super::Speculation> {
        match self {
            Self::Writing { occupant, .. } if occupant.serves() => Some(&mut occupant.writer),
            _ => None,
        }
    }

    /// The writer epoch of the writer on this seat, serving or recovering.
    pub(super) fn epoch(&self) -> Option<AppendAuthority> {
        self.writer().map(|writer| writer.writer_epoch)
    }

    /// The seat this database opened, while it holds one.
    pub(super) fn opened(&self) -> Option<SeatOpened> { self.opened_seat() }

    /// Withdraws the writer, if one is on the seat: the seat stays opened and vacant, its prefix ready
    /// ([`SeatPhase::vacate`], the machine's withdrawal).
    pub(super) fn withdraw(&mut self) {
        let _ = self.vacate().map(Occupant::withdraw);
    }

    /// Takes the prefix, and the writer with it, for a replay or an apply that may leave none: what is not put back
    /// ([`Self::reoccupy`]) is dropped together ([`SeatPhase::take_out`], the machine's take).
    pub(super) fn take_prefix(&mut self) -> (Option<Committed>, Option<Occupant>) {
        self.take_out()
    }

    /// Puts back the writer [`Self::take_prefix`] took over the ready prefix installed since; with no ready prefix, or on
    /// any other seat, the writer is withdrawn ([`SeatPhase::put_back`], the machine's reoccupy).
    pub(super) fn reoccupy(&mut self, occupant: Option<Occupant>) {
        let Some(occupant) = occupant else { return };
        let same = self.opened() == Some(occupant.opened);
        if let Some(left) = self.put_back(occupant, same) {
            left.withdraw();
        }
    }

    /// Withdraws any writer and records `health` as the prefix the seat keeps.
    pub(super) fn fail(&mut self, health: impl FnOnce(Option<Committed>) -> Health) {
        self.withdraw();
        let (prefix, _) = self.take_prefix();
        self.hold(health(prefix));
    }

    /// Opens the seat of a won hold, keeping the prefix this database read until the open installs its own.
    pub(super) fn open_seat(&mut self, opened: SeatOpened) -> Result<()> {
        self.reopen(opened)
            .map_err(|()| Anomaly::from_code(crate::errors::OPEN_WRITER, "An active writer reopens only through a fresh database"))
    }

    /// Starts `writer` serving on the vacant seat this database opened, over the ready prefix `serving` replayed, when its
    /// epoch lies above every epoch the seat served ([`SeatPhase::start`] through [`SeatEpochs::seat`]). An epoch serves
    /// here at most once, so a withdrawn writer's epoch is never served again. A refused token spends no epoch.
    pub(super) fn occupy(&mut self, writer: super::Speculation, serving: Serving, epochs: &mut SeatEpochs) -> Result<()> {
        let admitted = match self {
            Self::Vacant { prefix: Health::Ready(prefix), .. } => admits_token(&writer, prefix, &serving),
            _ => false,
        };
        let epoch = writer.writer_epoch.epoch.0;
        self.start(writer, WriterMode::Serving(serving), epoch, epochs, admitted).map_err(|_refused| rtdb_log::errors::no_writer())
    }

    /// Serves again with the recovering writer on this seat, over the prefix `serving` replayed.
    pub(super) fn serve(&mut self, serving: Serving) -> Result<()> {
        match self {
            Self::Writing { prefix, occupant } if admits_token(&occupant.writer, prefix, &serving) => {
                occupant.mode = WriterMode::Serving(serving);
                Ok(())
            }
            _ => Err(rtdb_log::errors::no_writer()),
        }
    }

    /// Leaves the seat this database opened, withdrawing any writer on it.
    pub(super) fn unseat(&mut self) {
        let _ = self.depart(Departure::Unseated).map(Occupant::withdraw);
    }

    /// An adapter handoff withdrew the writer: no writer opens here until the next open.
    pub(super) fn hand_off(&mut self) {
        let _ = self.depart(Departure::HandedOff).map(Occupant::withdraw);
    }

    /// Starts a park of the serving writer: admission refuses new batches until [`Self::end_parking`].
    pub(super) fn begin_parking(&mut self) -> Result<Lsn> {
        self.hold_batches().map(|opened| opened.at).ok_or_else(rtdb_log::errors::no_writer)
    }
}

/// The time that the last census of the parked database, or the last restore time read from it, promised to the batches after it.
///
/// One read holds for the whole tenure, but only a read after the takeover. A census makes its fence durable and answers from a
/// parked log only if it finds the log parked again afterwards. So the fence of every such answer precedes the takeover, and
/// this read finds it. Behind a log that a writer holds a census writes no fence
/// (`RTDB.Read.RestoreTimeFence.every_promise_is_read`).
async fn restore_time_fence(
    reader: Option<Arc<dyn crate::RestoreTimeFenceReader>>, cell: rtdb_store::register::Cell, db: rtdb_store::register::Db,
) -> Result<Timestamp> {
    let Some(reader) = reader else { return Ok(Timestamp::MIN) };
    Ok(reader.read(&cell, db).await?.map_or(Timestamp::MIN, Timestamp))
}

/// Whether `serving` was formed for `writer` over `prefix`: for the prefix's database, at the writer's epoch, ending where the
/// prefix and the writer's acknowledged end stand.
fn admits_token(writer: &super::Speculation, prefix: &Committed, serving: &Serving) -> bool {
    let database = prefix.transactions.cut().basis.database;
    let admitted = serving.starts(database, writer.writer_epoch.epoch, prefix.head.0, writer.acknowledged.0);
    let replayed = serving.replayed();
    tracing::debug!(admitted, epoch = serving.epoch(), image = replayed.image(), start = replayed.start(), head = serving.head(), covered = ?replayed.covered(),
        "Judged a writer's serving token");
    admitted
}

pub struct SeatLifecycle<'a> {
    pub(super) database: &'a mut WriterCore,
}

impl WriterCore {
    pub fn seat_lifecycle(&mut self) -> SeatLifecycle<'_> {
        SeatLifecycle { database: self }
    }
}

pub struct SeatStatus<'a> {
    pub(super) database: &'a WriterCore,
}

impl WriterCore {
    pub fn seat_status(&self) -> SeatStatus<'_> {
        SeatStatus { database: self }
    }
}

impl WriterCore {
    /// Owes the chain's erase jobs over files the replayed log published and no root names, and over the sketch pages of a
    /// root that follows a replayed sketch drop. A job that ran before their writer stopped passed them over, since a job walks
    /// the files of registered roots. Each publication states the ledgers that its files were masked under, so only the erases
    /// past the oldest of these marks are owed. They run for the next root, which names the files. A publication the opened root
    /// already holds owes nothing here, so a failover between a root and the next publication runs no job.
    fn owe_erases_over_replayed_files(&mut self) -> Result<()> {
        if let Some(mark) = self.require_prefix()?.unrooted_mark().cloned() { self.erasure_work().masked_under(&mark); }
        Ok(())
    }

    /// The log goes on from `image`, so its installed root stands for the publication that the replay did not read.
    fn restore_root_history(&mut self, image: &ColdImage, installed: &rtdb_log::DurableRoot) -> Result<()> {
        if image.basis.own().is_none() || image.through != installed.cursor().through() { return Ok(()); }
        let database = self.options.database;
        let root = image.parked_publication(database)?;
        let state = self.seat.phase.ready_mut().ok_or_else(rtdb_log::errors::no_writer)?;
        state.root_history.observe_seal(database, root, installed)
    }

    pub(super) async fn resume_root_observations(&mut self) -> Result<()> {
        if let Some(register) = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .read_root_register(self.options.database).await?
        {
            let state = self.seat.phase.ready_mut().ok_or_else(rtdb_log::errors::no_writer)?;
            register.resume_seals(&mut state.root_history);
        }
        if self.withheld_root().is_some() {
            self.erasure_work().masked_under(&rtdb_fold_core::erasure::LedgerMark::empty());
        }
        Ok(())
    }

    pub(super) fn withheld_root(&self) -> Option<rtdb_reclaim_ledger::collection::RegisteredRoot> {
        let state = self.seat.phase.prefix()?;
        let newest = state.newest_root()?;
        let root = (newest.root_publish.through.0, newest.root_publish.root);
        (!state.root_history.covers(root)).then_some(root)
    }
}

impl WriterCore {
    /// Holds the family erases `root` still owes ([`ColdRoot::owed`]) in this database's erasure reader, so its reads
    /// admit them under the family mask from its first read and its writer resolves each in its own history before it
    /// serves. A regional replacement's imported birth root carries them (RG-833), and so does each root cut below their
    /// resolution, with a writer or without one, and a fork born on such a root.
    pub(super) fn hold_birth_erases(&mut self, root: &ColdRoot) -> Result<()> {
        self.erasure_reader.owe_from_birth(root.owed())?;
        self.seat.opening_debt = root.owed().to_vec();
        Ok(())
    }

    fn prepare_empty_loss_birth(
        &mut self, lost: Uuid, terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<GenesisAppend> {
        use rtdb_history::lineage::{ForkOrigin, ForkedBirth, LossStart};
        let child = self.options.database;
        let birth = ForkedBirth::new(child.into(), ForkOrigin::SucceedsLoss {
            lost: lost.into(), start: LossStart::Empty,
        }, terms)?;
        self.db_log.set_fork_birth(birth);
        Ok(GenesisAppend::EmptyLoss)
    }

    fn prepare_imported_birth(
        &mut self, cold: &ColdRoot, imported: &rtdb_fold_persisted::durable_roots::ImportedRoot,
    ) -> Result<GenesisAppend> {
        // A regional replacement succeeds its source's declared loss at the certified cut, in the source's
        // version space; an in-Cell successor of a replacement that never flushed succeeds that replacement.
        use rtdb_history::lineage::{ForkPoint, ForkedBirth};
        use rtdb_storage_encoding::coord::{Cut, TimedCut};
        let predecessor = imported.predecessor();
        let point = ForkPoint {
            cut: TimedCut {
                basis: Cut::new(predecessor.into_bytes(), imported.birth_version().0),
                system_time: imported.root_publish.t_through,
            },
        };
        let birth = ForkedBirth::imported(
            self.options.database.into(), predecessor.into(), point, rtdb_log::root_digest(&cold.encode()?),
            imported.terms,
        )?;
        self.db_log.set_fork_birth(birth);
        Ok(GenesisAppend::Imported)
    }

    pub(super) async fn prepare_birth_append(
        &mut self, cold: &ColdRoot, unwritten: bool,
    ) -> Result<Option<GenesisAppend>> {
        if !unwritten { return Ok(None); }
        Ok(match cold {
            ColdRoot::Fork(_) => Some(self.prepare_fork_birth()?),
            ColdRoot::Empty { lost, terms, .. } => Some(self.prepare_empty_birth(*lost, *terms)?),
            ColdRoot::Imported(imported) => Some(self.prepare_imported_birth(cold, imported)?),
            ColdRoot::Root(_) => None,
        })
    }

    fn prepare_fork_birth(&mut self) -> Result<GenesisAppend> {
        let origin = self.require_prefix()?.pending_fork().ok_or_else(||
            Anomaly::from_code(crate::errors::FORK_PARENT, "The registered fork cut is missing"))?;
        self.db_log.set_fork_birth(origin);
        Ok(GenesisAppend::Forked)
    }

    /// The birth of an empty database: a new one, or the successor of one that was `lost` before it had a root.
    fn prepare_empty_birth(&mut self, lost: Option<Uuid>, terms: rtdb_history::lineage::BirthTerms) -> Result<GenesisAppend> {
        match lost {
            Some(lost) => self.prepare_empty_loss_birth(lost, terms),
            None => Ok(GenesisAppend::Created { terms }),
        }
    }
}

impl WriterCore {
    /// Makes a new root due where the log publishes a newer one than the installed root at `opened`. The writer before this one
    /// published it and did not install it, so nothing may be collected against it. When `passed_damaged` is true, the
    /// installed root object itself was damaged and recovery fell back to an older intact root below it.
    fn replace_passed_root(&mut self, opened: Lsn, passed_damaged: bool) -> Result<()> {
        let newest = self.require_prefix()?.newest_root().map(|root| (root.at, root.root_publish.clone()));
        if let Some((at, root_publish)) = newest.filter(|(_, publish)| passed_over(opened.0, Some(publish.through.0))) {
            self.unnamed_root = Some(at);
            if passed_damaged {
                self.damaged_root = Some(super::registered(&root_publish));
                self.options.incidents.record(rtdb_observe::Incident::new(
                    crate::incidents::ROOT_OBJECT_DAMAGED_TOTAL, crate::errors::ROOT_DAMAGED.name,
                    format!("The root object at {} does not open. The writer recovered from the root at {} and the log above it, so no \
                        committed record is lost, and it cuts a new root", root_publish.through.0, opened.0),
                ).with_database(self.options.database.to_string()));
            }
        }
        Ok(())
    }

    fn root_damaged_error(error: Anomaly) -> Anomaly {
        let object = error.context.get("object").and_then(|v| v.as_str()).map(str::to_owned);
        let detail = match &object {
            Some(key) => format!("{error} (object: {key})"),
            None => error.to_string(),
        };
        let damaged = Anomaly::from_code(crate::errors::ROOT_DAMAGED, detail);
        match object {
            Some(key) => damaged.with_context("object", key.into()),
            None => damaged,
        }
    }

    /// The root that the log goes on from, with its image, read directly from storage.
    async fn installed_root(&self) -> Result<(rtdb_log::DurableRoot, ColdImage)> {
        let installed = self.log().durable_root(self.db_log.database_id()).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| Anomaly::gone("The database has no log"))?;
        let stored = rtdb_fold_persisted::durable_roots::StoredRoots(self.store.as_ref());
        let read = stored.image_of_root(self.options.database, &installed).await;
        let image = seat_step::root_image(read).map_err(|failure| match failure {
            seat_step::RootFailure::Missing =>
                Anomaly::from_code(crate::errors::ROOT_DAMAGED, "The log of the database names no root image"),
            seat_step::RootFailure::Read(error) if error.code == rtdb_fold_persisted::errors::ROOT_MALFORMED =>
                Self::root_damaged_error(error),
            seat_step::RootFailure::Read(error) => error,
        })?;
        Ok((installed, image))
    }

    /// Advances `image` to a newer published root recorded in the root register at or below `end`, if one opens.
    /// Reclamation can collect superseded intermediate roots above the log's installed durable root once a newer root
    /// is published in the register, even while unarchived log packets keep the installed durable root behind.
    async fn newer_published_root(&self, image: ColdImage, end: Lsn) -> Result<ColdImage> {
        if let Some(newer) = rtdb_fold_persisted::durable_roots::publication::PublishedCut::newest_image_through(
            self.store.as_ref(), self.options.database, end,
        ).await?
            && newer.through > image.through
        {
            return Ok(newer);
        }
        Ok(image)
    }

    /// Like [`Self::installed_root`], but when a newer published root already stands in the root register at or below
    /// the log tip, opens from it so writer recovery never trips over a superseded intermediate root collected before
    /// the installed durable root advanced. When the installed root object is damaged, opens from an undamaged newer
    /// registered root if one already replaced it, or else falls back to the newest intact root below it so a writer
    /// can replay the whole log above that older root.
    async fn installed_root_for_writer(&self) -> Result<(rtdb_log::DurableRoot, ColdImage, Option<Anomaly>)> {
        match self.installed_root().await {
            Ok((installed, image)) => {
                let end = self.db_log.tip().await?;
                let image = self.newer_published_root(image, end).await?;
                Ok((installed, image, None))
            }
            Err(damaged) if damaged.code == crate::errors::ROOT_DAMAGED => self.root_around_damage(damaged).await,
            Err(error) => Err(error),
        }
    }

    /// The root that a writer opens from where the installed one is damaged: a newer undamaged one, or else the newest older one
    /// with the damage it passed over.
    async fn root_around_damage(&self, damaged: Anomaly) -> Result<(rtdb_log::DurableRoot, ColdImage, Option<Anomaly>)> {
        let installed = self.log().durable_root(self.db_log.database_id()).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| Anomaly::gone("The database has no log"))?;
        let end = self.db_log.tip().await?;
        if let Ok(Some(newer)) = self.replay_base(end).await?.undamaged()
            && newer.through > installed.cursor().through()
        {
            return Ok((installed, newer, None));
        }
        let (older, _) = self.replay_base(installed.cursor().through()).await?.or_older();
        seat_step::recovered_root(installed, older, damaged)
    }

    /// The newest root at or below `end` that a replay can begin from.
    async fn replay_base(&self, end: Lsn) -> Result<rtdb_fold_persisted::durable_roots::ReplayBase> {
        rtdb_fold_persisted::durable_roots::newest_replay_base(self.store.as_ref(), self.options.database, Some(end)).await
    }

    /// The root that a reader opens from: the newest published one at or below `end`. An undamaged one stands for a damaged
    /// installed root.
    async fn readable_root(&self, end: Lsn) -> Result<ColdImage> {
        match self.installed_root().await {
            Ok((_, image)) => self.newer_published_root(image, end).await,
            Err(damaged) if damaged.code == crate::errors::ROOT_DAMAGED => self.undamaged_root(end, damaged).await,
            Err(error) => Err(error),
        }
    }

    /// The newest root at or below `end`, unless it is damaged too.
    async fn undamaged_root(&self, end: Lsn, damaged: Anomaly) -> Result<ColdImage> {
        let Ok(Some(newer)) = self.replay_base(end).await?.undamaged() else { return Err(damaged) };
        Ok(newer)
    }

    /// The root that an ended member is read from. `retained_only` refuses one that the log does not name.
    async fn terminal_root(&self, end: Lsn, retained_only: bool) -> Result<ColdImage> {
        if self.log().durable_root(self.db_log.database_id()).await.map_err(StorageRefusal::anomaly)?.is_some() {
            return Ok(self.installed_root().await?.1);
        }
        if retained_only { return Err(Anomaly::gone("The database has no retained closing root")); }
        let (older, _) = self.replay_base(end).await?.or_older();
        older.ok_or_else(|| Anomaly::gone("The database has no retained replay root"))
    }

    async fn hydrate_reader(&self, image: ColdImage) -> Result<(OpeningRoot, Committed)> {
        let opening = OpeningRoot { root: image.opened()?, last_masking: image.last_masking, looked: false };
        let state = Committed::from_cold(
            self.options.database, &self.catalogs, self.options.adapter_receipt_retention, &opening.root,
        ).await?;
        Ok((opening, state))
    }

    /// Stands on the prefix `state` of the root `opening`, and applies the log through `through` where that is further.
    async fn stand_on_root(&mut self, opening: OpeningRoot, state: Committed, through: Lsn) -> Result<()> {
        self.hold_birth_erases(opening.root.root())?;
        self.seat.opening_root = Some(opening);
        self.install_committed(state);
        // The root can be newer than the end that was asked for before it was read.
        if opening_step::needs_suffix(self.require_prefix()?.head.0, through.0) { self.catch_up(through).await?; }
        Ok(())
    }
}

/// The root and the hold that a writer opens on.
struct WriterLease {
    installed: rtdb_log::DurableRoot,
    root: ColdImage,
    base: rtdb_fold_persisted::durable_roots::Opened<ColdRoot>,
    seat: Arc<LogSeat>,
    writer_epoch: AppendAuthority,
    /// The end of the log, asked for after the takeover. Only this hold can append above it.
    through: Lsn,
    /// If opening fell back to an older intact root below a damaged installed root, the error for the damaged root.
    passed_damaged: Option<Anomaly>,
}

impl WriterLease {
    /// The refusal of a replay. Over an older root than the installed one, it is the damage that the opening passed over.
    fn replay_refusal(&self, error: Anomaly) -> Anomaly {
        match &self.passed_damaged {
            Some(damaged) => damaged.clone(),
            None => error,
        }
    }
}

struct LoadedHead {
    state: Committed,
    ledgers_preloaded: bool,
    restore_time_fence: Timestamp,
    opening: Option<WriterOpening>,
}

impl SeatLifecycle<'_> {
    /// Opens a read-only database from the installed root. A reader of the latest head holds every commit that was
    /// acknowledged before it opened.
    pub(crate) async fn open_reader(&mut self, read_head: ReadHead) -> Result<()> {
        let database = &mut *self.database;
        let end = database.db_log.fresh_end().await?;
        let image = database.readable_root(end).await?;
        let through = match read_head { ReadHead::Latest => end, ReadHead::Recorded => image.through };
        let (opening, state) = database.hydrate_reader(image).await?;
        database.stand_on_root(opening, state, through).await?;
        if let Some(opening) = &database.seat.opening_root { database.leave_settled_rows(opening.root.root()).await?; }
        database.erasure_work().refresh_ledgers_now().await
    }

    /// Reads what a writer would open from, before a takeover stops the present one: this build decodes the root and
    /// replays every record above it that the log holds now. It appends and records nothing. [`Self::open_writer`] then
    /// goes on from this prefix, so only what the old writer still added is read after the takeover.
    ///
    /// The erase ledgers are not read here. The open does that, and it can put a lost mark back.
    pub async fn look(&mut self) -> Result<()> {
        let database = &mut *self.database;
        let end = settled_end(database.db_log.fresh_end().await)?;
        let (_, image) = database.installed_root().await?;
        let image = match end {
            Some(end) => database.newer_published_root(image, end).await?,
            None => image,
        };
        let through = end.unwrap_or(image.through);
        let (opening, state) = database.hydrate_reader(image).await?;
        database.stand_on_root(OpeningRoot { looked: true, ..opening }, state, through).await
    }

    /// Opens an ended database for reads. A retained closing image is authoritative, including its owed birth erases. Only an
    /// ended member without one replays the suffix above its last root instead.
    pub(crate) async fn open_terminal_reader(&mut self, read: TerminalRead) -> Result<()> {
        let database = &mut *self.database;
        let end = terminal_end(&database.db_log.state().await?)?;
        let retained_only = matches!(read, TerminalRead::RetainedOnly);
        let image = database.terminal_root(end, retained_only).await?;
        if seat_step::missing_closing_root(image.through.0, end.0, retained_only) {
            return Err(Anomaly::gone("The database has no retained closing root"));
        }
        let (opening, state) = database.hydrate_reader(image).await?;
        database.stand_on_root(opening, state, end).await?;
        if !seat_step::terminal_complete(database.require_prefix()?.head.0, end.0) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::INCOMPLETE, "The ended member has no settled readable suffix"));
        }
        database.erasure_work().refresh_ledgers_now().await
    }

    pub fn seat_grant(&self) -> super::SeatGrant { self.database.seat.grant }

    /// Opens the writer seat on the hold of `writer` under `grant` (Pass C §1.4, §3.4). The open can append records of the writer's own. Any failure withdraws the
    /// writer, and with it the hold: the caller takes the log over again.
    pub async fn open_writer_with_grant(&mut self, writer: Writer, grant: super::SeatGrant) -> Result<Opened> {
        self.database.seat.grant = grant;
        let opened = self.open_writer(writer).await?;
        let admitted: Result<()> = async {
            // A woken fork family member resolves every family erase its chain holds before it serves or decides. A fork that was
            // just born is told here too, so it writes no row of its own before. An erase pass counts on that: it does not wait
            // for a fork that is born after it looked at the members.
            self.database.erasure_work().hold_family_closure().await?;
            self.database.erasure_work().require_family_resolved()?;
            Ok(())
        }.await;
        if let Err(error) = admitted {
            self.withdraw().await;
            self.database.seat.unseat();
            return Err(error);
        }
        Ok(opened)
    }

    /// Narrows the seated grant in place and drains wider-grant commits before returning `Drained`
    /// (Pass C §1.4, §3.4, T39a).
    pub fn restrict(&mut self, narrowing: super::Narrowing) -> Result<super::Drained> {
        let next = self.database.seat.grant.narrow(narrowing);
        self.database.seat.grant = next;
        let epoch = self.database.seat.phase.epoch().map_or(0, |a| a.epoch.0);
        self.database.seat.admission.suspension =
            next.to_admission(rtdb_store::register::Db(self.database.options.database), epoch);
        let through = self.database.require_prefix()?.head.0;
        Ok(super::Drained { through })
    }

    fn require_log_quota(&self) -> Result<()> {
        let options = &self.database.options;
        if let Some(quota) = options.log_quota_bytes {
            let unpublished = options.limits.unpublished_bytes;
            if !seat_step::quota_covers_unpublished(quota, unpublished) {
                return Err(Anomaly::from_code(rtdb_log::errors::QUOTA_BELOW_UNPUBLISHED, format!(
                    "The per-database quota of {quota} bytes is below the bound of {unpublished} bytes on what a database holds unpublished",
                )));
            }
        }
        Ok(())
    }

    /// Installs this database as the writer of its log on the hold of `writer`, which only a takeover forms.
    ///
    /// The takeover fenced every earlier writer and settled what it left in flight. So the log ends at one tip that only this
    /// hold can move, and a replay to that tip holds every acknowledged record. It opens from the installed root and replays
    /// the records above it, asks the log once more who holds it, and only then appends. The first writer of a birth appends
    /// the genesis at the first position of its log. What the root of a fork cannot show is checked by
    /// [`SeatLifecycle::check_root_basis`].
    pub async fn open_writer(&mut self, writer: Writer) -> Result<Opened> {
        self.require_log_quota()?;
        self.database.require_locally_clear()?;
        if self.database.seat.phase.writer().is_some() {
            return Err(Anomaly::from_code(crate::errors::OPEN_WRITER,
                "An active writer reopens only through a fresh database"));
        }
        let lease = self.lease_writer(writer).await?;
        let opened = self.open_leased(&lease).await;
        if opened.is_err() { lease.seat.close(); }
        opened
    }

    async fn open_leased(&mut self, lease: &WriterLease) -> Result<Opened> {
        let prewarmed_root = self.database.seat.opening_root.take();
        self.database.seat.writer_opening = None;
        self.database.clear_exact_mirror();
        // Changing the birth set after the ledgers were read would invalidate the merged masks.
        self.database.hold_birth_erases(lease.base.root())?;
        let LoadedHead { state, ledgers_preloaded, restore_time_fence, opening } = self.read_head(lease, prewarmed_root.as_ref()).await?;
        let opening = self.install_opening(lease, state, ledgers_preloaded, opening).await?;
        let first = self.first_record(lease).await?;
        let bears = first.is_some();
        let (writer_epoch, opened) = (lease.writer_epoch, lease.root.through);
        // Finish the park that this writer woke from, before it has append authority.
        self.database.flush_writer().give_up_parked(writer_epoch).await?;
        lease.seat.require_current().await.map_err(StorageRefusal::anomaly)?;
        // The replay ran to the end of the log and nothing was appended since. Any other end refuses the open.
        let kept = Tip::read(self.database.db_log.database_id(), writer_epoch.epoch, lease.through.0).opens(opened.0)
            .map_err(|protected| rtdb_log::errors::tip_regressed(lease.through, Lsn(protected)))?;
        let serving = self.database.require_prefix()?.replayed()
            .and_then(|replayed| kept.serving(replayed))
            .ok_or_else(rtdb_log::errors::no_writer)?;
        self.database.start_writer(writer_epoch, serving, restore_time_fence, first).await?;
        self.database.open_automatic_expiry().await?;
        self.database.bound_reclaim.restart();
        self.database.bound_seed.restart();
        self.database.seat.writer_opening = opening;
        let birth = if bears { self.database.write_view().applied_packet(Lsn(seat_step::birth_position(lease.through.0))).await? } else { None };
        let state = self.database.require_prefix()?;
        Ok(Opened {
            generation: lease.seat.won(), root_through: opened, through: state.head, version: state.stream.version(state.head)?,
            found: lease.through, birth,
        })
    }

    async fn lease_writer(&mut self, writer: Writer) -> Result<WriterLease> {
        if writer.database() != self.database.db_log.database_id() { return Err(rtdb_log::errors::no_writer()); }
        let seat = LogSeat::new(&self.database.db_log, writer, Arc::clone(&self.database.seat.witnessed));
        let writer_epoch = seat.authority();
        let (root, tip) = bijection_effects::join2(self.database.installed_root_for_writer(), self.database.db_log.tip()).await;
        let ((installed, root, passed_damaged), through) = (root?, tip?);
        let base = root.opened()?;
        self.database.seat.admission.suspension = self.database.seat.grant
            .to_admission(rtdb_store::register::Db(self.database.options.database), writer_epoch.epoch.0);
        self.database.db_log = self.database.db_log.seated(seat);
        self.database.seat.installed_root = Some(installed.clone());
        self.database.seat.records_read = 0;
        self.database.seat.phase.open_seat(SeatOpened { authority: writer_epoch, at: root.through })?;
        let seat = Arc::clone(self.database.db_log.seat().ok_or_else(rtdb_log::errors::no_writer)?);
        Ok(WriterLease { installed, root, base, seat, writer_epoch, through, passed_damaged })
    }

    async fn read_reservation_policy(&self) -> Result<Option<crate::ReservationPolicy>> {
        let options = &self.database.options;
        let crate::ReservationPolicy::Controlled(reader) = &options.reservation_policy else { return Ok(None) };
        let cell = rtdb_store::register::Cell::new(options.place.cell.as_str());
        let limits = reader.read(&cell, rtdb_store::register::Db(options.database)).await?;
        Ok(Some(crate::ReservationPolicy::Fixed(limits)))
    }

    /// Loads all that the open reads beside the log. Every load runs to its end, and the first failure in this order is the one
    /// reported.
    async fn read_head(&mut self, lease: &WriterLease, prewarmed_root: Option<&OpeningRoot>) -> Result<LoadedHead> {
        let own_look = prewarmed_root.is_some_and(|opening| opening.looked);
        let prewarmed = self.branch_prefix(lease, prewarmed_root).await?;
        let opening = prewarmed.as_ref().filter(|_| !own_look).map(|state| WriterOpening::Prewarmed(state.head));
        let options = &self.database.options;
        let fence = restore_time_fence(
            options.restore_time_fence_reader.clone(),
            rtdb_store::register::Cell::new(options.place.cell.as_str()), rtdb_store::register::Db(options.database),
        );
        let ((state, limits, restore_time_fence), ledgers_preloaded) = bijection_effects::join2(
            bijection_effects::join3(self.open_prefix(&lease.base, prewarmed), self.read_reservation_policy(), fence), self.preload_leased(lease),
        ).await;
        let (state, limits, restore_time_fence, ledgers_preloaded) = (state?, limits?, restore_time_fence?, ledgers_preloaded?);
        if let Some(policy) = limits { self.database.options.reservation_policy = policy; }
        Ok(LoadedHead { state, ledgers_preloaded, restore_time_fence, opening })
    }

    async fn open_prefix(
        &self, base: &rtdb_fold_persisted::durable_roots::Opened<ColdRoot>, prefix: Option<Committed>,
    ) -> Result<Committed> {
        match prefix {
            Some(state) => {
                self.database.create_keys().await?;
                Ok(state)
            }
            None => Committed::from_cold(
                self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, base,
            ).await,
        }
    }

    async fn preload_ledgers(&self, cold: &ColdRoot) -> Result<bool> {
        let db_id = self.database.options.database;
        if !seat_step::preload_own_ledgers_eligible(cold.depth(), cold.lost().is_some()) { return Ok(false); }
        let store = Arc::clone(&self.database.store);
        let erasure_reader = Arc::clone(&self.database.erasure_reader);
        let lost = rtdb_unit_store::lineage::loss_links(store.as_ref(), [db_id]).await?;
        let chain: Vec<Uuid> = std::iter::once(db_id)
            .chain(rtdb_unit_store::lineage::through_losses(db_id, Vec::new(), &lost))
            .collect();
        super::erasure::leave_settled_rows(&erasure_reader, store.as_ref(), &chain, cold).await;
        preloaded(erasure_reader.refresh(std::future::ready(Ok(chain)), rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased).await)
    }

    /// Reads the ledgers beside the root. A record above the root can name an erase, so they serve only a log that ends there.
    async fn preload_leased(&self, lease: &WriterLease) -> Result<bool> {
        if !opening_step::preload_at_root(lease.through.0, lease.root.through.0) { return Ok(false); }
        self.preload_ledgers(lease.base.root()).await
    }

    async fn branch_prefix(&mut self, lease: &WriterLease, prewarmed_root: Option<&OpeningRoot>) -> Result<Option<Committed>> {
        let root = &lease.root;
        let Some(prefix) = take_reusable_prewarmed(
            &mut self.database.seat.phase,
            prewarmed_root.filter(|opening| opening.last_masking == root.last_masking).map(|opening| opening.root.root()),
            lease.base.root(),
            root.through,
            lease.through,
            lease.writer_epoch.epoch,
        ) else { return Ok(None) };
        let stands = self.stands_on_branch(&prefix, root.through).await?;
        Ok(stands.then_some(prefix))
    }

    /// Whether `prefix` ends at the root, or the log still holds the records that it applied above it.
    async fn stands_on_branch(&self, prefix: &Committed, root: Lsn) -> Result<bool> {
        let log = &self.database.db_log;
        Ok(prefix.head == root || prefix.verify_branch_prefix(log.log().as_ref(), log.codec()).await?)
    }

    async fn install_opening(
        &mut self, lease: &WriterLease, state: Committed, ledgers_preloaded: bool, opening: Option<WriterOpening>,
    ) -> Result<Option<WriterOpening>> {
        let (root, cold, opened) = (&lease.root, lease.base.root(), lease.root.through);
        // The preload took the database for a founder. A root of its own does not say that it succeeds a loss, its fold does.
        let founder = { let meta = &state.transactions.head().meta; opening_step::founder(meta.ancestors().is_empty(), meta.succeeds_loss().is_some()) };
        let work = work(Reached { opened: opened.0, through: lease.through.0, preloaded: ledgers_preloaded, founder });
        self.database.install_committed(state);
        if ledgers_preloaded { self.database.erasure().report_ledger_growth(0); }
        // Until a record of its own lands, a birth rests on its basis alone. Whoever wrote that record passed this check.
        if seat_step::at_opening_root(lease.through.0, opened.0) { self.check_root_basis(cold, &root.basis).await?; }
        let opening = opening.or_else(|| match cold {
            ColdRoot::Root(root) => Some(WriterOpening::Checkpoint { through: opened, digest: root.root_publish.root }),
            _ => None,
        });
        self.replay_opening(lease, work).await?;
        self.resume_history(lease).await?;
        Ok(opening)
    }

    async fn replay_opening(&mut self, lease: &WriterLease, work: opening_step::Work) -> Result<()> {
        let writer_epoch = lease.writer_epoch;
        if work.replay {
            self.database.catch_up(lease.through).await.map_err(|error| lease.replay_refusal(error))?;
        }
        if work.masks_stand {
            self.database.publish_exact_mirror();
        } else {
            self.database.leave_settled_rows(lease.base.root()).await?;
            self.database.erasure_work().refresh_ledgers_as(writer_epoch).await?;
        }
        if self.database.erasure().put_silent_mark_back(writer_epoch).await {
            self.database.erasure_work().refresh_ledgers_as(writer_epoch).await?;
        }
        Ok(())
    }

    async fn resume_history(&mut self, lease: &WriterLease) -> Result<()> {
        let replayed = self.database.require_prefix()?;
        self.database.seat.witnessed.resume(replayed.witnessed, replayed.witnessed_bound());
        if !opening_step::epoch_admitted(replayed.epoch.0, lease.writer_epoch.epoch.0) {
            return Err(rtdb_log::errors::no_writer());
        }
        self.database.owe_erases_over_replayed_files()?;
        self.database.restore_root_history(&lease.root, &lease.installed)?;
        self.database.resume_root_observations().await?;
        self.database.replace_passed_root(lease.root.through, lease.passed_damaged.is_some())
    }

    /// The genesis that the first writer of a birth owes its log.
    async fn first_record(&mut self, lease: &WriterLease) -> Result<Option<GenesisAppend>> {
        let unwritten = seat_step::at_opening_root(self.database.require_prefix()?.head.0, lease.root.through.0);
        self.database.prepare_birth_append(lease.base.root(), unwritten).await
    }

    /// What the installed root cannot show of a birth, with `cold`'s fold installed: the parent root object that the basis of
    /// a fork child names holds the publication that the child's `ForkRoot` inherits ([`crate::errors::FORK_BASIS`]). An open
    /// whose read of that object fails is refused.
    async fn check_root_basis(&self, cold: &ColdRoot, basis: &RootBasis) -> Result<()> {
        let ColdRoot::Fork(fork) = cold else { return Ok(()) };
        let parent = fork_parent(basis, fork)?;
        let image = rtdb_fold_persisted::durable_roots::object_at(
            self.database.store.as_ref(), fork.parent, parent.through, rtdb_fold_persisted::durable_roots::RootNamed::Object(parent.digest),
        ).await?;
        if inherits_root(&image.decode()?, fork) { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::FORK_BASIS, OTHER_PARENT_ROOT))
    }

    /// Withdraws the writer, and takes its seat once every append in flight has answered. The hold stays with the log until the
    /// next takeover.
    pub async fn withdraw(&mut self) {
        self.database.writes().withdraw_writer();
        let Some(seat) = self.database.db_log.seat().cloned() else { return };
        seat.close();
        seat.quiet().await;
    }

    /// Starts a park of the seated writer: admission refuses new batches until [`Self::end_parking`].
    pub(super) fn begin_parking(&mut self) -> Result<Lsn> {
        self.database.seat.phase.begin_parking()
    }

    /// Ends the park [`Self::begin_parking`] started: parked once its fence withdrew the writer, else admitting again.
    pub(super) fn end_parking(&mut self, fenced: bool) {
        self.database.seat.phase.end_parking(fenced);
    }
}

impl SeatStatus<'_> {
    /// What the seat holds ([`SeatOccupancy`]): [`SeatOccupancy::HandedOff`] once an adapter handoff
    /// ([`SeatLifecycle::adapter_handoff`]) withdrew the writer of this database, and no writer was
    /// opened here since. A writer recovering an interrupted write still occupies its seat.
    pub fn occupancy(&self) -> SeatOccupancy {
        self.database.seat.phase.occupancy()
    }

    /// The log position through which the current writer reused a pre-warmed read-only prefix when it opened,
    /// replaying only the cutover delta `(through..=head]` without cold root hydration.
    pub fn prewarmed_through(&self) -> Option<Lsn> {
        match self.database.seat.writer_opening {
            Some(WriterOpening::Prewarmed(at)) => Some(at),
            Some(WriterOpening::Checkpoint { .. }) | None => None,
        }
    }

    /// The serving writer's cold replay base, independent of subsequent publications.
    pub fn opened_checkpoint(&self) -> Option<(u64, [u8; 32])> {
        self.database.seat.phase.serving()?;
        match self.database.seat.writer_opening {
            Some(WriterOpening::Checkpoint { through, digest }) => Some((through.0, digest)),
            Some(WriterOpening::Prewarmed(_)) | None => None,
        }
    }
}

const OTHER_PARENT_ROOT: &str = "A fork child's basis names another parent root than its ForkRoot";

/// The cut of the parent root that `basis` names. Refuses a basis that is no fork's or names another parent.
fn fork_parent<'b>(basis: &'b RootBasis, fork: &rtdb_fold_persisted::durable_roots::ForkRoot) -> Result<&'b RootCut> {
    let RootBasis::Fork { parent } = basis else {
        return Err(Anomaly::from_code(crate::errors::FORK_BASIS, "A fork child's root is not on a `RootBasis::Fork`"));
    };
    if parent.database != fork.parent { return Err(Anomaly::from_code(crate::errors::FORK_BASIS, OTHER_PARENT_ROOT)); }
    Ok(parent)
}

/// Whether the parent's root object is the one that `fork` inherited.
fn inherits_root(parent: &ColdRoot, fork: &rtdb_fold_persisted::durable_roots::ForkRoot) -> bool {
    let ColdRoot::Root(root) = parent else { return false };
    seat_step::fork_inherited_root_matches(
        root.root_publish.through.0, fork.at, root.root_publish.frontier.0, fork.frontier.0, root.root_publish.root == fork.root,
    )
}

/// The fresh end of the log. `None` where a crashed writer left an open segment with an unsettled tail, which only a takeover
/// fences. The installed root is hydrated then, so that the takeover can proceed.
fn settled_end(fresh: Result<Lsn>) -> Result<Option<Lsn>> {
    match fresh {
        Ok(end) => Ok(Some(end)),
        Err(error) if error.code == rtdb_log::errors::LOG_UNAVAILABLE => Ok(None),
        Err(error) => Err(error),
    }
}

/// Where the log of an ended member stops. Refuses one that can still go on.
fn terminal_end(state: &State) -> Result<Lsn> {
    match state {
        State::Closed { through } | State::Lost { through } => Ok(*through),
        State::Writing(_) | State::Parked { .. } => Err(rtdb_log::errors::no_writer()),
    }
}

/// Whether the ledgers were read. A lost mark leaves them unread: this writer puts it back once its prefix is installed.
fn preloaded<T>(refreshed: Result<T>) -> Result<bool> {
    match refreshed {
        Ok(_) => Ok(true),
        Err(error) if error.code == rtdb_erase_ledger::errors::MASKING_MARK_MISSING => Ok(false),
        Err(error) => Err(error),
    }
}

/// Reuses a pre-warmed read-only [`Committed`] prefix when promoting onto a won log only if its root
/// identity and branch continuity guarantee exact agreement with the won log branch.
fn take_reusable_prewarmed(
    phase: &mut SeatPhase,
    prewarmed_root: Option<&ColdRoot>,
    cold: &ColdRoot,
    opened: Lsn,
    through: Lsn,
    writer_epoch: WriterEpoch,
) -> Option<Committed> {
    let root_matches = prewarmed_root == Some(cold);
    let prefix = phase.take_prefix().0?;
    // A later writer publication cannot attest a writerless root's inherited obligations.
    // Reopen across a change of debt, even when both catalogs have the same digest.
    let branch = match (prewarmed_root, cold) {
        (Some(previous), ColdRoot::Root(root)) => Some(Branch {
            replayed: !prefix.records.is_empty(),
            owes: !previous.owed().is_empty() || !root.owed.is_empty(),
            same_depth: root.depth == prefix.transactions.head().meta.fork_depth(),
            ends_at_publication: root.through.0 == root.root_publish.through.0,
            applied: prefix.contains_root_publish(&root.root_publish),
        }),
        _ => None,
    };
    // The opening judged the won root. A prefix that opened a newer image is replayed again from that root.
    let warm = Warm { image: prefix.replayed().map(|replayed| replayed.image()), head: prefix.head.0, epoch: prefix.epoch.0 };
    let won = WonLog { opened: opened.0, through: through.0, epoch: writer_epoch.0 };
    reusable(warm, won, root_matches, branch).then_some(prefix)
}

#[cfg(test)]
#[tokio::test]
async fn a_regressed_seat_keeps_its_prefix_but_refuses_refresh_and_append_authority() {
    use super::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.writer(DATABASE, 1).await;
    let cut = database.head().cut();
    database.seat.phase.fail(|prefix| Health::Regressed {
        error: Anomaly::from_code(rtdb_value::error::Code::new("rtdb/log-regressed", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "The log moved backwards"),
        prefix,
    });

    assert_eq!(database.head().cut(), cut);
    assert_eq!(database.refresh().await.unwrap_err().code.name, "rtdb/log-regressed");
    assert_eq!(database.authority().err().unwrap().code.name, "rtdb/log-regressed");
    assert!(database.seat.phase.ready().is_none());
}

#[cfg(test)]
#[tokio::test]
async fn a_database_without_a_recovered_prefix_answers_no_head_instead_of_an_empty_one() {
    use super::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.reader(DATABASE).await;
    assert!(database.applied_head().is_ok());
    database.seat.phase.fail(|_| Health::Unloaded);

    let refused = |error: Option<Anomaly>| assert_eq!(error.expect("a refusal").code.name, "rtdb/no-writer");
    refused(database.applied_head().err());
    refused(database.pin_read(rtdb_storage_encoding::coord::Version(0)).err());
    refused(database.history_floor().err());
    refused(database.history_window().err());
    refused(database.durable_transactions().err());
    refused(database.fork_history().last_restored().err());
    refused(database.erasure_work().refresh_ledgers().await.err());
}

#[cfg(test)]
#[tokio::test]
async fn a_recovering_writer_occupies_its_seat_and_every_withdrawal_vacates_it() {
    use super::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.writer(DATABASE, 1).await;
    let epoch = database.authority().unwrap().epoch;
    assert_eq!(database.seat_status().occupancy(), SeatOccupancy::Occupied(epoch));

    database.seat.phase.recover();
    assert_eq!(database.role(), super::Role::Follower);
    assert_eq!(database.seat_status().occupancy(), SeatOccupancy::Occupied(epoch));
    assert!(database.seat_status().occupancy().holds(epoch.0));
    assert!(!database.seat_status().occupancy().releases(epoch.0));

    database.seat.phase.withdraw();
    assert_eq!(database.seat_status().occupancy(), SeatOccupancy::Vacated);
    assert!(database.seat_status().occupancy().releases(epoch.0));

    database.seat.phase.hand_off();
    assert_eq!(database.seat_status().occupancy(), SeatOccupancy::HandedOff);
    assert!(!database.seat_status().occupancy().holds(epoch.0));
    assert!(!database.seat_status().occupancy().releases(epoch.0));

    database.seat.phase.unseat();
    assert_eq!(database.seat_status().occupancy(), SeatOccupancy::Vacated);
}

#[cfg(test)]
#[tokio::test]
async fn a_refused_serving_token_spends_no_epoch() {
    use super::test_support::{Cell, DATABASE};

    for refused in [true, false] {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        // The token names the head that the writer acknowledged when it began to serve. A recovery gives one with no append since.
        database.seat.phase.recover();
        database.writes().recover_writer().await.unwrap();
        let epoch = database.authority().unwrap().epoch;
        let Some(Occupant { mut writer, mode: WriterMode::Serving(serving), .. }) = database.seat.phase.vacate() else {
            panic!("a seated writer serves")
        };
        // The token was formed for the end that this writer acknowledged, and for no other.
        if refused { writer.acknowledged = Lsn(writer.acknowledged.0 + 1); }

        let mut epochs = SeatEpochs::fresh();
        let seated = database.seat.phase.occupy(writer, serving, &mut epochs);
        assert_eq!(seated.err().map(|error| error.code.name), refused.then_some("rtdb/no-writer"));
        assert_eq!(epochs.served, (!refused).then_some(epoch.0), "only a writer that serves spends its epoch");
        let occupancy = if refused { SeatOccupancy::Vacated } else { SeatOccupancy::Occupied(epoch) };
        assert_eq!(database.seat_status().occupancy(), occupancy);
    }
}

#[cfg(test)]
#[test]
fn a_seat_is_released_exactly_when_no_writer_at_its_epoch_holds_it_and_no_handoff_redirects() {
    let held = WriterEpoch(7);
    let cases = [
        (SeatOccupancy::Occupied(held), true, false),
        (SeatOccupancy::Occupied(WriterEpoch(8)), false, true),
        (SeatOccupancy::HandedOff, false, false),
        (SeatOccupancy::Vacated, false, true),
    ];
    for (occupancy, holds, releases) in cases {
        assert_eq!((occupancy.holds(held.0), occupancy.releases(held.0)), (holds, releases), "{occupancy:?}");
    }
}

#[cfg(test)]
#[tokio::test]
async fn prewarm_requires_the_applied_publication_and_cannot_infer_birth_debt() {
    use super::{test_support::{Cell, DATABASE}, tests::put};
    use rtdb_dr_recovery::family_head::recovery::{family_state::FamilyEraseEffect, image::AppliedClosure};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
    let mut reader = cell.reader(DATABASE).await;
    writer.flush_writer().flush().await.unwrap().unwrap();
    reader.refresh().await.unwrap();
    let root = rtdb_fold_persisted::durable_roots::newest_root(cell.store.as_ref(), DATABASE).await.unwrap().unwrap();
    let selected = ColdRoot::Root(root.clone());
    let through = reader.state().head;
    let epoch = reader.state().epoch;
    let prior = reader.seat.opening_root.take().unwrap();
    let mut changed = root.clone();
    changed.root_publish.writer_history_floor ^= 1;
    assert!(!reader.state().contains_root_publish(&changed.root_publish));
    changed = root.clone();
    changed.root_publish.chain[0] ^= 1;
    assert!(!reader.state().contains_root_publish(&changed.root_publish));
    let reused = take_reusable_prewarmed(&mut reader.seat.phase, Some(prior.root.root()), &selected, root.through, through, epoch).unwrap();
    reader.seat.phase.install(reused);
    let mut owing = root.clone();
    owing.owed.push(AppliedClosure {
        issuer: Uuid::from_u128(17), position: 3,
        erase: FamilyEraseEffect { t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 5, units: [[1; 32]].into() },
    });
    assert!(take_reusable_prewarmed(&mut reader.seat.phase, Some(prior.root.root()), &ColdRoot::Root(owing),
        root.through, through, epoch).is_none());
    let reopened = cell.reader(DATABASE).await;
    assert!(!reopened.state().contains_root_publish(&root.root_publish));
}

#[cfg(test)]
#[tokio::test]
async fn prewarmed_reader_promotes_to_writer_replaying_only_cutover_delta() {
    use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};
    use super::test_support::{Cell, DATABASE};

    let put = |id: i64| GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None,
        anchor: Default::default(),
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual([(id as u8).max(1); 16]).unwrap(),
        require: vec![],
        window: Window::default(),
        guards: vec![],
        otherwise: Effects::default(),
        requires: vec![],
        then: RowEffect::Put {
            table: TableRef::new("public", "items"),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                cells: [("v".into(), TxCell::Value(Value::Utf8(format!("v{id}"))))].into(),
            }],
            if_absent: false,
        }
        .into(),
    };

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut first = cell.writer(DATABASE, 1).await;
    first.options.flush_max_age = std::time::Duration::from_secs(60);
    first.flush_cut.policy.max_age = std::time::Duration::from_secs(60);
    let epoch_a = first.authority().unwrap().epoch;
    let writer_a = crate::WriterHandle::new(first);
    let mut originals = Vec::new();
    for id in 1..=5 {
        originals.push((id, writer_a.transact(put(id)).await.unwrap()));
    }

    // Phase 1: Target B hydrates cold root and tails the live segment while Writer A serves writes.
    let mut target_b = cell.logs.opener(2).opened_reader(DATABASE, super::seat::ReadHead::Latest).await.unwrap();
    assert_eq!(target_b.role(), super::Role::Follower);
    let prewarmed_through = target_b.state().head;
    assert!(prewarmed_through.0 >= 5);

    // Writer A keeps serving undisturbed during Phase 1 (2 delta batches).
    for id in 6..=7 {
        originals.push((id, writer_a.transact(put(id)).await.unwrap()));
    }
    let parked_cut = writer_a.watch_applied().position();
    let delta = parked_cut.0 - prewarmed_through.0;
    assert!((2..=4).contains(&delta), "expected 2 delta batches (plus at most 2 flush records), got {delta}");

    // Phase 2: Node A withdraws cleanly, then Node B takes over and promotes.
    writer_a.withdraw().await.unwrap();
    let end = writer_a.watch_applied().position();
    let won = target_b.db_log.log().open_writer(DATABASE.into()).await.unwrap();
    target_b.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(target_b.seat_status().prewarmed_through(), Some(prewarmed_through));
    assert_eq!(target_b.seat_status().opened_checkpoint(), None);
    let head_after_open = target_b.state().head;
    assert!(
        head_after_open.0 >= end.0 && head_after_open.0 <= end.0 + 1,
        "expected successor head at the withdrawn end ({end:?}) or +1 boundary cut, got {head_after_open:?}"
    );
    assert!(matches!(target_b.role(), super::Role::Writer(epoch) if epoch.0 > epoch_a.0));

    target_b.options.flush_max_age = std::time::Duration::from_secs(60);
    target_b.flush_cut.policy.max_age = std::time::Duration::from_secs(60);
    let mut cold = cell.reader(DATABASE).await;
    let writer_b = crate::WriterHandle::new(target_b);
    for (id, original) in originals {
        let status = cold.writes().tx_status(&original.key).await.unwrap();
        assert_eq!(writer_b.tx_status(&original.key).await.unwrap(), status);
        let retry = writer_b.transact(put(id)).await.unwrap();
        assert!(retry.replayed);
        for observed in [status, retry] {
            assert_eq!(observed.basis, original.basis);
            assert_eq!(observed.system_time, original.system_time);
            assert_eq!(observed.outcome, original.outcome);
        }
    }
    writer_b.transact(put(8)).await.unwrap();
    assert!(writer_b.watch_applied().position() > head_after_open);
}

#[cfg(test)]
#[tokio::test]
async fn a_superseded_writer_names_no_hold_and_refuses_restore() {
    use super::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer_a = cell.writer(DATABASE, 1).await;

    // Externally take over while writer A remains locally seated.
    let _writer_b = cell.writer(DATABASE, 2).await;

    let refused = writer_a.db_log.seat().unwrap().require_current().await.err().expect("a superseded writer names no hold");
    assert_eq!(refused, StorageRefusal::Fenced);
    assert!(writer_a.forks().restore_to(Timestamp(10)).await.is_err());
}

/// Paired history (changed branch during pre-warmed promotion):
/// Target B pre-warms Branch 1 through `Lsn(5)`. Before Phase 2, Branch 2 replaces the history at `Lsn(1..=5)` with
/// different committed records. Promoting Target B onto Branch 2 MUST reject stale prefix reuse
/// (`prewarmed_through() == None`) and hydrate cleanly from Branch 2 rather than serving Branch 1 or faulting.
#[cfg(test)]
#[tokio::test]
async fn prewarmed_reader_rejects_changed_branch_and_rehydrates_from_new_cold_root() {
    use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};
    use super::test_support::{Cell, DATABASE};

    let put = |id: i64, tag: &str| GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None,
        anchor: Default::default(),
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual([(id as u8).max(1); 16]).unwrap(),
        require: vec![],
        window: Window::default(),
        guards: vec![],
        otherwise: Effects::default(),
        requires: vec![],
        then: RowEffect::Put {
            table: TableRef::new("public", "items"),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                cells: [("v".into(), TxCell::Value(Value::Utf8(format!("{tag}-{id}"))))].into(),
            }],
            if_absent: false,
        }
        .into(),
    };

    // Branch 1: Target B pre-warms through Lsn >= 5.
    let branch_1 = Cell::new();
    branch_1.create(DATABASE).await;
    let writer_1 = crate::WriterHandle::new(branch_1.writer(DATABASE, 1).await);
    for id in 1..=5 {
        writer_1.transact(put(id, "branch1")).await.unwrap();
    }
    let mut prewarmed = branch_1.reader(DATABASE).await;
    assert!(prewarmed.state().head.0 >= 5);

    // Branch 2: Distinct history on the same logical database id with different committed records at Lsn 1..=6.
    let branch_2 = Cell::new();
    branch_2.create(DATABASE).await;
    let first_2 = branch_2.writer(DATABASE, 1).await;
    let epoch_2 = first_2.authority().unwrap().epoch;
    let writer_2 = crate::WriterHandle::new(first_2);
    for id in 1..=6 {
        writer_2.transact(put(id, "branch2")).await.unwrap();
    }
    let mut target_b = branch_2.logs.opener(2).opened_reader(DATABASE, super::seat::ReadHead::Latest).await.unwrap();
    writer_2.withdraw().await.unwrap();
    let won_2 = target_b.db_log.log().open_writer(DATABASE.into()).await.unwrap();

    // Target B stands in branch 2's cell with the prefix that it pre-warmed from branch 1. The promotion must reject that prefix.
    target_b.seat.phase.take_prefix();
    target_b.seat.phase.install(prewarmed.seat.phase.take_prefix().0.expect("the reader holds its prefix"));
    target_b.seat.opening_root = prewarmed.seat.opening_root.take();
    target_b.seat_lifecycle().open_writer(won_2).await.unwrap();
    assert_eq!(target_b.seat_status().prewarmed_through(), None, "changed branch must reject prewarmed prefix reuse");
    assert!(matches!(target_b.role(), super::Role::Writer(epoch) if epoch.0 > epoch_2.0));
}

/// Paired history (stale fence & stale callbacks after takeover):
/// Once writer B takes over, superseded writer A's `park_cold`, `report_due` (emits zero due reports),
/// `report_collection`, and `retire_staged_payload_keys` all fail closed without touching successor B's work.
#[cfg(test)]
#[tokio::test]
async fn superseded_writer_refuses_stale_park_due_report_and_staged_payload_retirement() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use super::test_support::{Cell, DATABASE};

    #[derive(Default)]
    struct CountingDueReporter(AtomicUsize);


    impl rtdb_fold_contract::obligations::DueReporter for CountingDueReporter {
        fn report<'a>(
            &'a self, _: Uuid, _: rtdb_history::attachment::due::ReportPosition, _: &'a rtdb_history::attachment::due::DueSet,
        ) -> futures::future::BoxFuture<'a, Result<()>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer_a = cell.writer(DATABASE, 1).await;
    let reporter = Arc::new(CountingDueReporter::default());
    writer_a.options.due_reporter = Some(reporter.clone());

    // Successor writer B takes over and installs a newer tenure.
    let _writer_b = cell.writer(DATABASE, 2).await;

    // Superseded writer A cannot retire staged payload keys, cannot park, and emits zero due reports once withdrawn.
    assert!(writer_a.retire_staged_payload_keys().await.is_err());
    assert!(writer_a.seat_lifecycle().park_cold().await.is_err());
    assert!(writer_a.flush_read().report_collection().await.is_err());
    let before = reporter.0.load(Ordering::Relaxed);
    writer_a.erasure().report_due().await;
    assert_eq!(reporter.0.load(Ordering::Relaxed), before, "withdrawn/superseded writer must emit zero due reports");
}
