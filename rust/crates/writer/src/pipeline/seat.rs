//! The writer's entry points on the head register (IDEAL §2, SPEC r4 §3): a writer is installed on a `Hot` head whose
//! CAS it won, and appends only to that head's segment.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot};
use rtdb_keys::family_head::recovery::image::AppliedClosure;
use crate::recovery::{Withdrawn, Won, walk_for_read, walk_recorded, walk_through_for_read};
use std::sync::Arc;

use logkeeper_contract::{
    Head, HeadVersion, Lsn, Predecessor, Refusal, RootBasis, TenureEvidence, TenureSigner, Unknown,
    UnknownCause, Versioned, WriteError,
};
use rtdb_log::{DatabaseLog, checked_head, log_anomaly, write_anomaly, seat::{RecoveryError, Seat}, segment_log::SeatedLog};
use rtdb_value::{error::{Anomaly, Result}, coord::{Version, WriterEpoch}};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use super::{WriterCore, AppendAuthority};
use super::writer::{Serving, claim_head, opened_from};
use super::admission::AdmissionState;

use rtdb_tx::replay::{Committed, SegmentOpening, SegmentStart};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadHead {
    Latest,
    Recorded,
}

pub(crate) enum TerminalRead {
    RetainedOnly,
    EndedMember,
}

/// What [`SeatLifecycle::roll`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Roll {
    /// The writer needs no roll.
    NotDue,
    /// It rolled in place off a segment whose end the roll's fence recovered.
    InPlace(Lsn),
    /// It settled its unknown appends live, through the end it holds, and kept its segment: a quorum held every batch
    /// it sent ([`rtdb_log::seat::Recovered::Resumed`]). A roll its segment's age calls for is still owed.
    Resumed(Lsn),
    /// Its segment may be fenced: it rolled nothing, and seals onward by teardown.
    Fenced,
    /// The seat writes no more: the roll failed after its fence went out, or another node quarantined the head.
    Lost,
}

/// The first record a writer opening on its segment owes there.
pub(super) enum FirstRecord {
    /// A birth's genesis append, which no writer appended yet.
    Genesis(rtdb_tx::log_entry::GenesisAppend),
    /// A claim's boundary cut at `end`, the end of the sealed segment its segment continues, while the segment holds
    /// nothing yet.
    Boundary { end: Lsn },
}

/// Keep the selected frontier with the decoded root. A park may have
/// raised the checkpoint's marker over unchanged encoded bytes.
pub(super) struct OpeningRoot {
    pub(super) root: rtdb_fold_persisted::durable_roots::Opened<ColdRoot>,
    pub(super) last_masking: Lsn,
    /// Whether the seat that opens from it read it itself, before its seal.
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
    pub(super) witnessed: Arc<rtdb_log::WitnessedTime>,
    /// The head register a reader queries once the control plane hands it over.
    pub(super) fresh: Option<rtdb_log::FreshProbe>,
    /// The head register this database was opened or seated at, whatever the seat: every read admission reads the
    /// floor in force from it (`CutView` CV1), so a cut below the retired floor refuses `cut-retired` on a writer, a
    /// follower, a cut view and a recorded, sealed or ended-member reader alike.
    pub(super) register: Option<DatabaseLog>,
    pub(super) assigned_follower: std::sync::Weak<()>,
    /// The cold root a read-only seat opened from, used when handing a [`rtdb_tx::follower::Follower`] to a `Replica`
    /// or promoting a pre-warmed reader directly into a writer during two-phase `TakeOver`.
    pub(super) opening_root: Option<OpeningRoot>,
    /// The family erases that the root this database opened from still owed. A root that it cuts carries those that were not
    /// resolved at its cut ([`WriterCore::unresolved_birth_erases`]).
    pub(super) opening_debt: Vec<AppliedClosure>,
    /// The prefix actually installed before suffix replay, absent on a birth or unfinished open.
    writer_opening: Option<WriterOpening>,
    /// What the writer this database opens admits under its suspension register ([`super::suspension`]).
    pub(super) admission: AdmissionState,
    /// Control-plane grant handed at `open_writer_with_grant` and narrowed via `restrict` (Pass C §3.4).
    pub(super) grant: super::SeatGrant,
    /// Equivocation evidence captured for the acting side to record in `Standing` (Pass C T40).
    pub(super) equivocation: super::ReportedEquivocation,
    /// Under a decided suspension, the head through which this writer read its rolled segments: none ending above it
    /// drops ([`WriterCore::drop_limit`](super::WriterCore)).
    pub(super) segments_read: u64,
    /// Whether the log needs space, whichever writer this seat installs next ([`super::log_pressure`]).
    pub(super) log_pressure: super::log_pressure::LogPressure,
    pub(super) fence_open: super::fences::FenceOpen,
    pub(super) fence_drains: std::collections::BTreeMap<rtdb_typed::fence::FenceNamespace, super::fences::FenceDrain>,
}

impl WriterState {
    pub(super) fn unseated() -> Self {
        Self {
            phase: SeatPhase::Unseated { prefix: Health::Unloaded },
            epochs: SeatEpochs::fresh(),
            witnessed: Arc::new(rtdb_log::WitnessedTime::new()),
            fresh: None,
            register: None,
            assigned_follower: std::sync::Weak::new(),
            opening_root: None,
            opening_debt: Vec::new(),
            writer_opening: None,
            admission: AdmissionState::default(),
            grant: super::SeatGrant::default(),
            equivocation: Default::default(),
            segments_read: 0,
            log_pressure: Default::default(),
            fence_open: Default::default(),
            fence_drains: Default::default(),
        }
    }

    /// Leaves the seat this database opened, withdrawing any writer on it and the fence enrollment its open ordered.
    pub(super) fn unseat(&mut self) {
        self.fence_open = Default::default();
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
mod recovery_cause;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod phase;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roll_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seat_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod serving;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tenure_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod view;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod warm_prefix;
use opening_step::{Reached, clean_wake, passed_over, work};
use roll_step::{AfterFailure, after_failure};
use tenure_step::{EndHeard, RollCause, read_stands, read_through, reads_on, roll_starts};
use view::Departure;
use warm_prefix::{Branch, Warm, WonLog, reusable};
pub(super) use mode::{ServesNow, WriterMode};
pub(super) use recovery_cause::RecoveryCause;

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
pub(super) use occupancy::{fence_follows, move_keeps_writer};
pub(super) use tenure_step::fence_sent;
#[cfg(test)]
pub(super) use tenure_step::roll_waits;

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

    /// Opens the seat a won head names, keeping the prefix this database read until the open installs its own.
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
        self.start(writer, WriterMode::Serving(serving), epoch, epochs, admitted).map_err(|_refused| rtdb_log::no_writer())
    }

    /// Serves again with the recovering writer on this seat, over the prefix `serving` replayed.
    pub(super) fn serve(&mut self, serving: Serving) -> Result<()> {
        match self {
            Self::Writing { prefix, occupant } if admits_token(&occupant.writer, prefix, &serving) => {
                occupant.mode = WriterMode::Serving(serving);
                Ok(())
            }
            _ => Err(rtdb_log::no_writer()),
        }
    }

    /// Leaves the seat this database opened, withdrawing any writer on it.
    pub(super) fn unseat(&mut self) {
        let _ = self.depart(Departure::Unseated).map(Occupant::withdraw);
    }

    /// An adapter handoff or quarantine withdrew the writer: no writer opens here until the next open.
    pub(super) fn hand_off(&mut self) {
        let _ = self.depart(Departure::HandedOff).map(Occupant::withdraw);
    }

    /// Starts a park of the serving writer: admission refuses new batches until [`Self::end_parking`].
    pub(super) fn begin_parking(&mut self) -> Result<Lsn> {
        self.hold_batches().map(|opened| opened.at).ok_or_else(rtdb_log::no_writer)
    }
}

/// The time that the last census of the parked database, or the last restore time read from it, promised to the batches after it.
///
/// One read holds for the whole tenure, but only a read after the head names this writer. A census makes its fence durable and
/// answers from a parked head only if it sees that head again afterwards. So the fence of every such answer precedes the write
/// that moved the head, and this read finds it. Behind a head that names a writer a census writes no fence
/// (`RTDB.Read.CensusFence.every_promise_is_read`).
async fn census_fence(
    reader: Option<Arc<dyn crate::CensusFenceReader>>, cell: rtdb_store::register::Cell, db: rtdb_store::register::Db,
) -> Result<Timestamp> {
    let Some(reader) = reader else { return Ok(Timestamp::MIN) };
    Ok(reader.read(&cell, db).await?.map_or(Timestamp::MIN, Timestamp))
}

/// The refusal of a claim whose fresh round found another writer's head, or a head below the predecessor's sealed end.
fn fenced_claim() -> Anomaly {
    rtdb_log::segment_log::segment_log_error(rtdb_log::SegmentLogError::Fenced)
}

/// Whether `serving` was formed for `writer` over `prefix`: for the prefix's database, at the writer's epoch, ending where the
/// prefix and the writer's acknowledged end stand.
fn admits_token(writer: &super::Speculation, prefix: &Committed, serving: &Serving) -> bool {
    let database = prefix.transactions.cut().basis.database;
    let admitted = serving.starts(database, writer.writer_epoch.epoch, prefix.head.0, writer.acknowledged.0);
    let replayed = serving.replayed();
    tracing::debug!(admitted, segment = serving.segment(), epoch = serving.epoch(), settled = ?serving.settled(), fenced = serving.fenced(), acknowledged = serving.acknowledged(),
        image = replayed.image(), start = replayed.start(), head = serving.head(), covered = ?replayed.covered(),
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
    pub(super) fn segment_opening(&self) -> Result<SegmentOpening> {
        let stand = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
        let head = self.seat.phase.prefix().ok_or_else(rtdb_log::no_writer)?.head;
        SegmentStart::of(&stand.segment.genesis).opening(rtdb_value::coord::Lsn(head.0))
            .ok_or_else(|| Anomaly::from_code(crate::errors::ROOT_UNSETTLED, "The applied prefix does not reach the segment"))
    }

    /// Owes the chain's erase jobs over files the replayed log published and no root names, and over the sketch pages of a
    /// root that follows a replayed sketch drop. A job that ran before their writer stopped passed them over, since a job walks
    /// the files of registered roots. Each publication states the ledgers that its files were masked under, so only the erases
    /// past the oldest of these marks are owed. They run for the next root, which names the files. A publication the opened root
    /// already holds owes nothing here, so a failover between a root and the next publication runs no job.
    fn owe_erases_over_replayed_files(&mut self) -> Result<()> {
        if let Some(mark) = self.require_prefix()?.unrooted_mark().cloned() { self.erasure_work().masked_under(&mark); }
        Ok(())
    }

    /// Rebuild the skipped prefix from checkpoint evidence. The suffix was
    /// already folded by catch_up, including coverage with a lost reply. The seal stands for `image` only if the log woke
    /// from that very image (`Opening::parked`).
    fn restore_root_history(&mut self, image: &ColdImage, woken: bool) -> Result<()> {
        let database = self.options.database;
        let state = self.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?;
        if woken && let RootBasis::Checkpoint(seal) = &image.basis {
            let root = image.parked_publication(database)?;
            state.root_history.observe_seal(database, root, seal)?;
        }
        Ok(())
    }

    pub(super) async fn resume_root_observations(&mut self) -> Result<()> {
        if let Some(register) = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .read_root_register(self.options.database).await?
        {
            let state = self.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?;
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

impl SeatStatus<'_> {
    pub(super) async fn tenure(&self, epoch: WriterEpoch) -> Result<(TenureSigner, TenureEvidence)> {
        if self.database.authority()?.epoch != epoch {
            return Err(rtdb_log::log_error(Refusal::Fenced));
        }
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        if seat.epoch != epoch {
            return Err(rtdb_log::log_error(Refusal::Fenced));
        }
        let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
        if !seat.matches_observed(&observed) {
            return Err(rtdb_log::log_error(Refusal::Fenced));
        }
        seat.writer.tenure().await.map_err(rtdb_log::log_error)
    }

    /// The writer tick's head observation, needed only while the seat has no current lease.
    pub async fn observe_head(&self) -> Result<()> {
        if let Some(seat) = self.database.db_log.seat().filter(|seat| !seat.has_head_lease()) {
            seat.writer.observe_head_at(&seat.log, seat.epoch.0).await.map_err(log_anomaly)?;
        }
        Ok(())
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
    ) -> Result<rtdb_tx::log_entry::GenesisAppend> {
        use rtdb_history::lineage::{ForkOrigin, ForkedBirth, LossStart};
        let child = self.options.database;
        let birth = ForkedBirth::new(child.into(), ForkOrigin::SucceedsLoss {
            lost: lost.into(), start: LossStart::Empty,
        }, terms)?;
        self.db_log.set_fork_birth(birth, None);
        Ok(rtdb_tx::log_entry::GenesisAppend::EmptyLoss)
    }

    fn prepare_imported_birth(
        &mut self, cold: &ColdRoot, imported: &rtdb_fold_persisted::durable_roots::ImportedRoot,
    ) -> Result<rtdb_tx::log_entry::GenesisAppend> {
        // A regional replacement succeeds its source's declared loss at the certified cut, in the source's
        // version space; an in-Cell successor of a replacement that never flushed succeeds that replacement.
        use rtdb_history::lineage::{ForkPoint, ForkedBirth};
        use rtdb_value::coord::{Cut, TimedCut};
        let predecessor = imported.predecessor();
        let point = ForkPoint {
            cut: TimedCut {
                basis: Cut::new(predecessor.into_bytes(), imported.birth_version().0),
                system_time: imported.root_publish.t_through,
            },
            filter: None,
        };
        let birth = ForkedBirth::imported(
            self.options.database.into(), predecessor.into(), point, logkeeper_contract::root_digest(&cold.encode()?),
            imported.terms,
        )?;
        self.db_log.set_fork_birth(birth, None);
        Ok(rtdb_tx::log_entry::GenesisAppend::Imported)
    }

    pub(super) async fn prepare_birth_append(
        &mut self, cold: &ColdRoot, unwritten: bool,
    ) -> Result<Option<rtdb_tx::log_entry::GenesisAppend>> {
        if !unwritten {
            return Ok(None);
        }
        Ok(match cold {
            ColdRoot::Fork(fork) => {
                let (origin, catalog) = self.require_prefix()?.pending_fork().ok_or_else(||
                    Anomaly::from_code(crate::errors::FORK_PARENT, "The registered fork cut is missing"))?;
                let child = self.options.database;
                let staged = fork.filtered_child(fork.parent, child).map(|image| image.sealed_filter.clone());
                let opening = self.options.record_keys.open_staged_fork_filter(child, fork).await?;
                if !seat_step::birth_filter_consistent(opening.is_some(), staged.is_some()) {
                    return Err(rtdb_log::seal_pack::malformed());
                }
                self.db_log.set_fork_birth(origin, staged);
                Some(rtdb_tx::log_entry::GenesisAppend::Forked { catalog, opening })
            }
            ColdRoot::Empty { lost: Some(lost), terms, .. } => Some(self.prepare_empty_loss_birth(*lost, *terms)?),
            ColdRoot::Imported(imported) => Some(self.prepare_imported_birth(cold, imported)?),
            ColdRoot::Empty { lost: None, lineage_policy, terms, .. } =>
                Some(rtdb_tx::log_entry::GenesisAppend::Created { lineage_policy: *lineage_policy, terms: *terms }),
            ColdRoot::Root(_) => None,
        })
    }
}

impl WriterCore {
    /// Refuses an open whose replay could not start at `opened`. The walk passed over a newer root object that does not open,
    /// and a drop that stopped partway already took records above `opened`, so the older root does not reach the log.
    fn require_replay_from(&self, opened: Lsn) -> Result<()> {
        let Some(image) = self.require_prefix()?.replayed().map(|replayed| replayed.image()) else { return Ok(()) };
        if !passed_over(opened.0, Some(image)) { return Ok(()); }
        let database = self.options.database;
        let refused = Anomaly::from_code(crate::errors::ROOT_DAMAGED, format!(
            "The root object at {image} of {database} does not open, and the log no longer holds every record above the older root at {}. \
             The section \"A root object that does not open\" of dev/architecture/writer.md says what to do", opened.0,
        ));
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ROOT_OBJECT_DAMAGED_TOTAL, refused.code.name, refused.to_string(),
        ).with_database(database.to_string()));
        Err(refused)
    }

    /// Makes a new root due where the replay started at `opened`, below the newest root that the log publishes. The walk
    /// passes over the object of a published root only when it does not open.
    fn replace_passed_root(&mut self, opened: Lsn) -> Result<()> {
        let Some(newest) = self.require_prefix()?.newest_root().map(|root| root.root_publish.clone()) else { return Ok(()) };
        if !passed_over(opened.0, Some(newest.through.0)) { return Ok(()); }
        self.damaged_root = Some(super::flush::registered(&newest));
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ROOT_OBJECT_DAMAGED_TOTAL, crate::errors::ROOT_DAMAGED.name,
            format!("The root object at {} does not open. The writer recovered from the root at {} and the log above it, so no \
                committed record is lost, and it cuts a new root", newest.through.0, opened.0),
        ).with_database(self.options.database.to_string()));
        Ok(())
    }

    async fn hydrate_reader(&mut self, database: Uuid, image: ColdImage) -> Result<(OpeningRoot, Committed)> {
        let opening = OpeningRoot { root: image.opened()?, last_masking: image.last_masking, looked: false };
        let state = Committed::from_cold(
            database, &self.catalogs, self.options.adapter_receipt_retention, &opening.root,
        ).await?;
        Ok((opening, state))
    }
}

impl SeatLifecycle<'_> {
    async fn reader_recorded_cut(log: &DatabaseLog, head: &Versioned<Head>) -> Result<Option<rtdb_log::scoped_head::RecordedCut>> {
        if matches!(head.value, Head::Cold(_)) && let Some(registers) = log.scoped_heads() {
            let observed = registers.observe_restore_basis(&log.db).await.map_err(log_anomaly)?;
            if observed.head != *head {
                return Err(Anomaly::from_code(crate::errors::RECORDED_CUT, "The cold head changed before its recorded cut was opened"));
            }
            return Ok(Some(observed.cut));
        }
        Ok(None)
    }

    async fn resolve_reader_through(database: &WriterCore, read_head: ReadHead, recorded: Lsn) -> Result<Lsn> {
        let seated = database.db_log.seat().map(|_| &database.db_log);
        let heard = match (read_head, seated) {
            (ReadHead::Latest, Some(log)) => Some(match log.head().await {
                Ok(end) => EndHeard::At(end.0),
                Err(rtdb_log::SegmentLogError::Fenced) => EndHeard::Replaced,
                Err(error) => return Err(rtdb_log::segment_log::segment_log_error(error)),
            }),
            _ => None,
        };
        read_through(read_head == ReadHead::Recorded, seated.is_some(), recorded.0, heard).map(Lsn).ok_or_else(|| {
            Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "The segment was replaced while a reader opened on it; read the head again")
        })
    }

    async fn finish_open_reader(&mut self, read_head: ReadHead, through: Lsn) -> Result<()> {
        let database = &mut *self.database;
        let (at_recorded, seated) = (read_head == ReadHead::Recorded, database.db_log.seat().is_some());
        if reads_on(at_recorded, seated, database.require_prefix()?.head.0, through.0) {
            database.catch_up(through).await?;
        }
        if !read_stands(at_recorded, database.require_prefix()?.head.0, through.0) {
            return Err(Anomaly::from_code(crate::errors::RECORDED_CUT, "The read prefix does not match the recorded head cut"));
        }
        if let Some(opening) = &database.seat.opening_root { database.leave_settled_rows(opening.root.root()).await?; }
        if at_recorded || !seated {
            database.erasure_work().refresh_ledgers_now().await?;
        } else {
            database.erasure_work().refresh_ledgers().await?;
        }
        Ok(())
    }

    /// Opens a read-only seat from the checked Cold head or the root selected by the Hot predecessor walk. A reader of the
    /// latest head holds every commit that was acknowledged before it opened, or refuses `rtdb/head-moved` where its segment
    /// was replaced since `head` was read. The caller then reads the head again: this head can answer no more.
    pub(crate) async fn open_reader(
        &mut self, log: DatabaseLog, head: Versioned<Head>, store: &UnitStore,
        read_head: ReadHead,
    ) -> Result<()> {
        let recorded_cut = Self::reader_recorded_cut(&log, &head).await?;
        let database = &mut *self.database;
        let (root, recorded) = match head.value {
            cold @ Head::Cold(..) => (ColdImage::of_cold_head(&cold).ok_or_else(rtdb_log::no_writer)?, cold.recorded()),
            Head::Hot { segment: id, writer, genesis } => {
                if writer != genesis.writer { return Err(rtdb_log::no_writer()); }
                let segment = logkeeper_contract::SegmentRef { id, genesis };
                let (root, tail) = match read_head {
                    ReadHead::Recorded => walk_recorded(&log, store, &segment).await?,
                    ReadHead::Latest => walk_for_read(&log, store, &segment).await?,
                };
                let recorded = segment.genesis.predecessor_end();
                let monotonic = Arc::clone(&database.options.monotonic);
                let seat = SeatedLog {
                    log: log.clone(), writer: Arc::new(Seat::reading(segment, tail, move || monotonic.now().into_std())), epoch: WriterEpoch(head.version.0),
                    witnessed: Arc::clone(&database.seat.witnessed),
                };
                database.db_log = database.db_log.seated(seat);
                (root, recorded)
            }
            Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. } => return Err(Anomaly::ended()),
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        let observed = database.db_log.observe();
        let (opening, mut state) = database.hydrate_reader(log.database(), root).await?;
        state.set_recorded_cut(recorded_cut);
        let through = Self::resolve_reader_through(database, read_head, recorded).await?;
        database.hold_birth_erases(opening.root.root())?;
        database.seat.opening_root = Some(opening);
        database.install_committed(state, observed).await?;
        database.seat_lifecycle().read_fresh(rtdb_log::FreshProbe::new(log.clone()));
        self.finish_open_reader(read_head, through).await
    }

    /// Reads what a writer over `head` would open from, before a seal replaces `head`: this build decodes the root and
    /// replays every record above it that a quorum holds now. It appends and records nothing. [`Self::open_writer`] then
    /// goes on from this prefix, so only what the old writer still added is read after the seal.
    ///
    /// The erase ledgers are not read here. The open does that, and it can put a lost mark back.
    pub async fn look(&mut self, log: DatabaseLog, head: Versioned<Head>) -> Result<crate::recovery::Way> {
        rtdb_log::checked_head(&log, &head.value)?;
        let database = &mut *self.database;
        let version = head.version;
        let epoch = WriterEpoch(version.0);
        let (root, below, through, way) = match head.value {
            cold @ Head::Cold(..) => {
                let root = ColdImage::of_cold_head(&cold).ok_or_else(rtdb_log::no_writer)?;
                rtdb_fold_persisted::durable_roots::restore_birth_object(
                    database.store.as_ref(), log.database(), epoch.0, &root,
                ).await?;
                let through = root.through;
                (root, through, through, crate::recovery::Way::parked(version))
            }
            Head::Hot { segment: id, writer, genesis } => {
                if writer != genesis.writer { return Err(rtdb_log::no_writer()); }
                let below = genesis.predecessor_end();
                let segment = logkeeper_contract::SegmentRef { id, genesis };
                let looked = crate::recovery::look(&log, database.store.as_ref(), version, &segment).await?;
                let monotonic = Arc::clone(&database.options.monotonic);
                database.db_log = database.db_log.seated(SeatedLog {
                    log: log.clone(), writer: Arc::new(Seat::reading(segment, looked.tail, move || monotonic.now().into_std())),
                    epoch, witnessed: Arc::clone(&database.seat.witnessed),
                });
                (looked.root, below, looked.through, looked.way)
            }
            Head::End { .. } => return Err(rtdb_log::no_writer()),
        };
        let observed = database.db_log.observe();
        let (opening, state) = database.hydrate_reader(log.database(), root).await?;
        database.hold_birth_erases(opening.root.root())?;
        database.seat.opening_root = Some(OpeningRoot { looked: true, ..opening });
        database.install_committed(state, observed).await?;
        if seat_step::look_needs_catch_up(database.require_prefix()?.head.0, below.0) {
            database.catch_up(below).await?;
        }
        if seat_step::look_needs_catch_up(database.require_prefix()?.head.0, through.0) {
            match database.catch_up(through).await {
                Ok(()) => {}
                // Logkeeper refuses page reads on a fenced segment until a successor head records its fenced end;
                // let the seal proceed so `open_writer` replays the certified suffix immediately after.
                Err(error) if error.code == rtdb_log::errors::WRITER_FENCED => {}
                Err(error) => return Err(error),
            }
        }
        Ok(way)
    }

    /// A retained closing image is authoritative, including its owed birth erases.
    /// Only an ended member without one can replay a fenced suffix instead.
    pub(crate) async fn open_terminal_reader(
        &mut self, log: DatabaseLog, head: Versioned<Head>, read: TerminalRead,
    ) -> Result<()> {
        let database = &mut *self.database;
        let incomplete = || Anomaly::from_code(crate::errors::INCOMPLETE, "The ended member has no settled readable suffix");
        let (image, suffix) = match ColdImage::of_end_head(&head.value) {
            Some(image) => (image, None),
            None => {
                let TerminalRead::EndedMember = read else {
                    return Err(Anomaly::gone("The database has no retained sealed root"));
                };
                let Head::End { end, .. } = &head.value else { return Err(rtdb_log::no_writer()); };
                let (segment, _) = log.segment_holding_from(&head.value, *end).await.map_err(rtdb_log::log_error)?
                    .into_segment_or_loss()?
                    .ok_or_else(incomplete)?;
                let store = database.options.domain_objects.as_ref();
                let (image, tail) = walk_through_for_read(&log, store, &segment, Some(*end)).await?;
                (image, Some((*end, segment, tail)))
            }
        };
        let observed = database.db_log.observe();
        let (opening, mut state) = database.hydrate_reader(log.database(), image).await?;
        let reader;
        if let Some((through, segment, tail)) = suffix {
            let monotonic = Arc::clone(&database.options.monotonic);
            reader = database.db_log.clone().seated(SeatedLog {
                log: log.clone(), writer: Arc::new(Seat::reading(segment, tail, move || monotonic.now().into_std())),
                epoch: WriterEpoch(head.version.0), witnessed: Arc::clone(&database.seat.witnessed),
            });
            let retention = database.options.adapter_receipt_retention;
            state = Committed::read_through(&reader, &database.catalogs, retention, through, Some(state))
                .await.map_err(rtdb_tx::replay::ReplayError::into_anomaly)?;
            if state.head != through { return Err(incomplete()); }
        }
        database.hold_birth_erases(opening.root.root())?;
        database.seat.opening_root = Some(opening);
        database.seat.register = Some(log);
        database.install_committed(state, observed).await?;
        database.erasure_work().refresh_ledgers_now().await?;
        Ok(())
    }

    pub fn seat_grant(&self) -> super::SeatGrant { self.database.seat.grant }

    /// Installs `grant` and opens the writer seat, reporting the initial `DueSet` before returning
    /// to the serving region (Pass C §1.4, §3.4, T11a-S). Any post-open failure withdraws the writer.
    pub async fn open_writer_with_grant(&mut self, won: Won, grant: super::SeatGrant) -> Result<Version> {
        self.database.seat.grant = grant;
        let opened = self.open_writer(won).await?;
        let admitted: Result<()> = async {
            // A woken fork family member resolves every family erase its chain holds before it serves or decides. A fork that was
            // just born is told here too, so it writes no row of its own before. An erase pass counts on that: it does not wait
            // for a fork that is born after it looked at the members.
            self.database.erasure_work().hold_family_closure().await?;
            self.database.erasure_work().require_family_resolved()?;
            if let Some(reporter) = self.database.options.due_reporter.clone() {
                let (position, set) = self.database.erasure().due_report(false, crate::due::Disposition::Serving).await?;
                reporter.report(self.database.options.database, position, &set).await?;
            }
            Ok(())
        }.await;
        if let Err(error) = admitted {
            if let Some(seat) = self.database.db_log.seat().cloned() {
                let _ = seat.writer.withdraw().await;
            }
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

    /// Installs this database as the writer of the `Hot` head `won` names, and reports the position it opened at.
    ///
    /// It reads the head first and refuses `rtdb/no-writer` unless the head names the segment `won.writer` writes: a
    /// writer appends nothing until it has observed its own CAS (SPEC r4 §2.3). The segment identifies the tenure, since
    /// only this capability appends to it; the epoch is the one the head records for it. A seal that began the tenure
    /// recorded its own version. A self-seal kept the epoch of the writer it continues at a higher version, and an
    /// annex write moves the version alone. The seat's grant is admitted at that epoch. It opens from `won.root`, replays the
    /// records above it from `won.tail` and its own segment, settles what a previous writer left
    /// pending, and only then appends. A fork child's first writer appends `Forked` as the first record of its own,
    /// right after the parent root's `through`.
    /// A segment that woke from a parked or lost head must name the root in its genesis, on a basis that verifies
    /// (`opened_from`). What a fork's basis cannot show is checked by [`SeatLifecycle::check_root_basis`].
    pub async fn open_writer(&mut self, won: Won) -> Result<Version> {
        // SHARD-v2 R59: the cell's per-database Logkeeper quota backstops U, so it refuses no write before U's escrow does.
        rtdb_log::backstop(won.log.limits.quota_bytes, self.database.options.limits.unpublished_bytes)?;
        self.database.check_quarantine(&won.log).await?;
        if self.database.seat.phase.writer().is_some() {
            return Err(Anomaly::from_code(crate::errors::OPEN_WRITER,
                "An active writer reopens only through a fresh database"));
        }
        let observed = won.log.observe_head().await.map_err(log_anomaly)?;
        let Won { log, writer, version: _, root, tail } = won;
        let empty_tail = tail.is_empty();
        let oldest = tail.first().unwrap_or_else(|| writer.segment()).clone();
        let monotonic = self.database.monotonic();
        let writer = Seat::leased(&log, &observed, writer, tail, move || monotonic.now().into_std())
            .map_err(|_| rtdb_log::no_writer())?;
        let segment = writer.segment();
        // Head versions only grow and a tenure keeps its first, so epochs order this writer's entries after every
        // earlier tenure's.
        let writer_epoch = observed.authority();
        self.database.seat.admission.suspension = self.database.seat.grant
            .to_admission(rtdb_store::register::Db(self.database.options.database), writer_epoch.epoch.0);
        let base = root.opened()?;
        let cold = base.root();
        let opened = root.through;
        let start = opened_from(&log, &oldest, &root)?;
        let clean_cold = clean_wake(
            empty_tail, opened.0, observed.head.value.recorded().0, matches!(segment.genesis.predecessor, Predecessor::Segment { .. }),
        );
        // Also when an earlier writer sealed the woken segment and its own open was refused.
        let woken = start.parked();
        if self.database.seat.fresh.as_ref().is_none_or(|probe| probe.db() != log.database()) {
            self.read_fresh(rtdb_log::FreshProbe::new(log.clone()));
        }
        let append_capacity = log.append_capacity().cloned();
        let cell_write_fence = log.cell_write_fence().cloned();
        self.database.db_log = self.database.db_log.seated(SeatedLog {
            log, writer: Arc::new(writer
                .with_append_capacity(append_capacity)
                .with_cell_write_fence(cell_write_fence)
                .with_archive_limit(rtdb_log::seal_pack::MAX_RECORDS)), epoch: writer_epoch.epoch,
            witnessed: Arc::clone(&self.database.seat.witnessed),
        });
        self.database.seat.phase.open_seat(super::seat::SeatOpened { authority: writer_epoch, at: opened })?;
        let prewarmed_root = self.database.seat.opening_root.take();
        self.database.seat.writer_opening = None;
        let mut opening = None;
        self.database.clear_exact_mirror();
        // A look before the seal of a clean wake read this very root, and no record can stand above it.
        let looked = match &prewarmed_root {
            Some(opening) if clean_cold && opening.last_masking == root.last_masking => take_reusable_prewarmed(
                &mut self.database.seat.phase, Some(opening.root.root()), cold, opened, opened, writer_epoch.epoch,
            ),
            _ => None,
        };
        // A clean wake can use the parallel ledger refresh as its only refresh.
        // Changing the birth set afterwards would invalidate the merged masks.
        self.database.hold_birth_erases(cold)?;
        let log = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log.clone();
        // What follows reads a birth root from the store, and so will a recovery of this tenure.
        rtdb_fold_persisted::durable_roots::restore_birth_object(
            self.database.store.as_ref(), self.database.options.database, writer_epoch.epoch.0, &root,
        ).await?;
        let mut parked_checked: Option<Option<rtdb_log::SegmentRetirementProbe>> = None;
        let needs_cold_put = seat_step::open_writer_needs_cold_put(
            matches!(cold, ColdRoot::Root(_)),
            matches!(root.basis, RootBasis::Checkpoint(_)),
        );
        let census_fence = census_fence(
            self.database.options.census_fence_reader.clone(),
            rtdb_store::register::Cell::new(log.db.cell.as_str()), rtdb_store::register::Db(self.database.options.database),
        );
        let observed = self.database.db_log.observe();
        let (state, claim, ledgers_preloaded, census_fence) = if clean_cold {
            let db_id = self.database.options.database;
            let cell = rtdb_store::register::Cell::new(log.db.cell.as_str());
            let db_reg = rtdb_store::register::Db(db_id);
            let reservation_reader = match &self.database.options.reservation_policy {
                crate::ReservationPolicy::Controlled(reader) => Some(Arc::clone(reader)),
                crate::ReservationPolicy::Fixed(_) => None,
            };
            let preload_own_ledgers = seat_step::preload_own_ledgers_eligible(cold.depth(), cold.lost().is_some());
            let store = Arc::clone(&self.database.store);
            let erasure_reader = Arc::clone(&self.database.erasure_reader);
            let stand = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
            let parked_checkpoint = match &stand.segment.genesis.predecessor {
                Predecessor::Checkpoint(checkpoint) => Some(checkpoint.clone()),
                _ => None,
            };

            let state_fut = async {
                match looked {
                    Some(mut state) => {
                        self.database.create_keys().await?;
                        state.set_recorded_cut(None);
                        Ok(state)
                    }
                    None => Committed::from_cold(
                        db_id, &self.database.catalogs, self.database.options.adapter_receipt_retention, &base,
                    ).await,
                }
            };
            let claim_fut = claim_head(&self.database.db_log, writer_epoch.epoch);
            let policy_fut = bijection_effects::join2(
                async {
                    match reservation_reader {
                        Some(reader) => reader.read(&cell, db_reg).await.map(Some),
                        None => Ok(None),
                    }
                },
                census_fence,
            );
            let ledger_fut = async {
                if !preload_own_ledgers {
                    return Ok(false);
                }
                let lost = rtdb_lineage::lineage::loss_links(store.as_ref(), [db_id]).await?;
                let chain = rtdb_lineage::lineage::through_losses(db_id, Vec::new(), &lost);
                super::erasure::leave_settled_rows(&erasure_reader, store.as_ref(), &chain, cold).await;
                match erasure_reader.refresh(std::future::ready(Ok(chain)), rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased).await {
                    Ok(_) => Ok::<bool, Anomaly>(true),
                    // This writer puts a lost mark back once its prefix is installed.
                    Err(error) if error.code == rtdb_erase_ledger::errors::MASKING_MARK_MISSING => Ok(false),
                    Err(error) => Err(error),
                }
            };
            let parked_fut = async {
                match &parked_checkpoint {
                    Some(checkpoint) => super::cut_evidence::probe_parked_segment(&log, store.as_ref(), &self.database.options, checkpoint)
                        .await.map_err(log_anomaly),
                    None => Ok(None),
                }
            };
            let cold_put_fut = async {
                if needs_cold_put {
                    rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(
                        store.as_ref(), db_id, writer_epoch.epoch.0, &root,
                    ).await?;
                }
                Ok::<(), Anomaly>(())
            };

            // Every load runs to its end; the first failure in this order is the one reported.
            let ((state, claim, (limits, census_fence)), (ledgers_preloaded, parked, cold_put)) = bijection_effects::join2(
                bijection_effects::join3(state_fut, claim_fut, policy_fut),
                bijection_effects::join3(ledger_fut, parked_fut, cold_put_fut),
            ).await;
            let (state, claim, limits, census_fence) = (state?, claim?.ok_or_else(fenced_claim)?, limits?, census_fence?);
            let (ledgers_preloaded, parked, ()) = (ledgers_preloaded?, parked?, cold_put?);
            if let Some(limits) = limits {
                self.database.options.reservation_policy = crate::ReservationPolicy::Fixed(limits);
            }
            parked_checked = Some(parked);
            (state, claim, ledgers_preloaded, census_fence)
        } else {
            if let crate::ReservationPolicy::Controlled(reader) = &self.database.options.reservation_policy {
                let cell = rtdb_store::register::Cell::new(log.db.cell.as_str());
                let database = rtdb_store::register::Db(self.database.options.database);
                let limits = reader.read(&cell, database).await?;
                self.database.options.reservation_policy = crate::ReservationPolicy::Fixed(limits);
            }
            let (claim, census_fence) = bijection_effects::join2(
                claim_head(&self.database.db_log, writer_epoch.epoch), census_fence,
            ).await;
            let (claim, census_fence) = (claim?.ok_or_else(fenced_claim)?, census_fence?);
            let through = Lsn(claim.head());
            let own_look = prewarmed_root.as_ref().is_some_and(|opening| opening.looked);
            let prewarmed = match take_reusable_prewarmed(
                &mut self.database.seat.phase,
                prewarmed_root.as_ref().filter(|opening| opening.last_masking == root.last_masking).map(|opening| opening.root.root()),
                cold,
                opened,
                through,
                writer_epoch.epoch,
            ) {
                Some(prefix) if prefix.head == opened || prefix.verify_branch_prefix(&self.database.db_log).await? => Some(prefix),
                Some(_) | None => None,
            };
            let state = match prewarmed {
                Some(mut state) => {
                    self.database.create_keys().await?;
                    state.set_recorded_cut(None);
                    if !own_look { opening = Some(WriterOpening::Prewarmed(state.head)); }
                    state
                }
                None => Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, &base).await?,
            };
            (state, claim, false, census_fence)
        };
        let through = Lsn(claim.head());
        // The preload took the database for a founder. A root of its own does not say that it succeeds a loss, its fold does.
        let founder = { let meta = &state.transactions.head().meta; meta.ancestors().is_empty() && meta.succeeds_loss().is_none() };
        let work = work(Reached {
            clean: clean_cold, opened: opened.0, through: through.0, preloaded: ledgers_preloaded, founder,
        });
        let state = state.with_log_shape(&self.database.db_log);
        self.database.install_committed(state, observed).await?;
        if ledgers_preloaded { self.database.erasure().report_ledger_growth(0); }
        // Until a record of its own lands, a birth rests on its basis alone. Whoever wrote that record passed this check.
        if through == opened {
            self.check_root_basis(cold, &root.basis).await?;
        }
        if opening.is_none() && let ColdRoot::Root(root) = cold {
            opening = Some(WriterOpening::Checkpoint {
                through: opened,
                digest: root.root_publish.root,
            });
        }
        if work.archive {
            self.database.recover_archive_prefix(opened).await?;
        }
        // On a clean Cold wake `tail` is empty (so `recover_archive_prefix` has no tail segments);
        // only replay if the segment already holds records above `opened`.
        if work.replay {
            self.database.catch_up(through).await?;
            self.database.require_replay_from(opened)?;
        }
        if work.masks_stand {
            self.database.publish_exact_mirror();
        } else {
            self.database.leave_settled_rows(cold).await?;
            self.database.erasure_work().refresh_ledgers_as(writer_epoch).await?;
        }
        if self.database.erasure().put_silent_mark_back(writer_epoch).await {
            self.database.erasure_work().refresh_ledgers_as(writer_epoch).await?;
        }
        let replayed = self.database.require_prefix()?;
        self.database.seat.witnessed.resume(replayed.witnessed, replayed.witnessed_bound());
        if self.database.require_prefix()?.epoch > writer_epoch.epoch {
            return Err(rtdb_log::no_writer());
        }
        self.database.owe_erases_over_replayed_files()?;
        self.database.restore_root_history(&root, woken)?;
        self.database.resume_root_observations().await?;
        self.database.replace_passed_root(opened)?;
        let stand = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
        self.database.write_view().keep_rolled_evidence(writer_epoch, &stand).await?;
        let unwritten = self.database.require_prefix()?.head == opened;
        if seat_step::empty_birth_needs_put(matches!(cold, ColdRoot::Empty { .. }), unwritten) {
            // An empty birth has no inherited catalog to register before it opens.
            rtdb_fold_persisted::durable_roots::put_birth_root(self.database.store.as_ref(), self.database.options.database, &root, None).await?;
        }
        if seat_step::fallback_cold_put_needed(clean_cold, needs_cold_put) {
            rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(self.database.store.as_ref(), self.database.options.database, writer_epoch.epoch.0, &root).await?;
        }
        let is_birth = !matches!(cold, ColdRoot::Root(_));
        // An unwritten birth appends its genesis first, whose birth root is the basis at the boundary its segment may
        // continue; any other claim of a segment that continues a sealed one opens it with the boundary cut.
        let first = match self.database.prepare_birth_append(cold, unwritten).await? {
            Some(genesis) => Some(FirstRecord::Genesis(genesis)),
            None => match self.database.segment_opening()? {
                SegmentOpening::Boundary(end) => Some(FirstRecord::Boundary { end: Lsn(end.0) }),
                SegmentOpening::Written | SegmentOpening::Beacon => None,
            },
        };
        let birth_at = is_birth.then(|| rtdb_log::segment_log::next(opened)).transpose()?;
        // A wake continues a checkpoint, so its parked segment is outside the rolled tail.
        // Finish the park after the claim checks and before installing append authority.
        let stand = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
        if let Predecessor::Checkpoint(checkpoint) = &stand.tail.first().unwrap_or(&stand.segment).genesis.predecessor {
            let parked = match parked_checked {
                Some(parked) => parked,
                None => super::cut_evidence::probe_parked_segment(&log, self.database.store.as_ref(), &self.database.options, checkpoint)
                    .await.map_err(log_anomaly)?,
            };
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.database.store.as_ref());
            match parked {
                None => {}
                Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: None }) => {
                    let header = checkpoint.genesis();
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent {
                        base: header.base.0,
                        end: checkpoint.through.0,
                        begins_log: false, predecessor: None,
                    };
                    records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(header.id().0), extent).await?;
                    let _ = records.settle_observed_tombstone(&log, header.id(), extent).await;
                }
                Some(rtdb_log::SegmentRetirementProbe::Tombstoned { opened: Some(segment) }) => {
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent::fenced(&segment.genesis, checkpoint.through);
                    records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(segment.id.0), extent).await?;
                    let _ = records.settle_observed_tombstone(&log, segment.id, extent).await;
                    crate::recovery::walk_covered_predecessors(&log, self.database.store.as_ref(), &segment, None).await?;
                }
                Some(rtdb_log::SegmentRetirementProbe::Undropped { segment, key: rtdb_log::SegmentKeyState::Live }) => {
                    let walked_unretired = crate::recovery::walk_covered_predecessors(
                        &log, self.database.store.as_ref(), &segment, None,
                    ).await?;
                    let older_outstanding = records.outstanding_segment_drops(log.database()).await?
                        .into_iter()
                        .any(|(_, record)| record.extent.end < segment.genesis.base.0);
                    let (mut seal_selected, mut has_archive) = (false, false);
                    if !walked_unretired && !older_outstanding {
                        // A park that stopped between its seal and its register write left this root pending.
                        self.database.flush_read().register_roots(writer_epoch, None).await?;
                        seal_selected = records.read_root_register(log.database()).await?.is_some_and(|register| register.selects_seal(checkpoint));
                        has_archive = seal_selected && self.database.write_view().archive_account(&log, &segment, checkpoint.through).await?.is_some();
                    }
                    if !seat_step::parked_drop_is_current(walked_unretired, older_outstanding, seal_selected, has_archive) {
                        // An older segment goes first. Once the register has moved past the park's own seal, the segment
                        // goes under the newest root in this writer's own drop pass, so it never keeps a successor out. Nor does a
                        // record that the archive lacks: the segment then stays and the drop pass reports it.
                        let extent = rtdb_reclaim_ledger::collection::SegmentExtent::fenced(&segment.genesis, checkpoint.through);
                        records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(segment.id.0), extent).await?;
                    } else {
                        self.database.write_view().drop_parked_history(&log, &segment, checkpoint).await?;
                    }
                }
                Some(rtdb_log::SegmentRetirementProbe::Undropped { segment, .. }) => {
                    crate::recovery::walk_covered_predecessors(&log, self.database.store.as_ref(), &segment, None).await?;
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent::fenced(&segment.genesis, checkpoint.through);
                    records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(segment.id.0), extent).await?;
                }
                Some(rtdb_log::SegmentRetirementProbe::Unresolved { .. }) => {
                    let header = checkpoint.genesis();
                    let extent = rtdb_reclaim_ledger::collection::SegmentExtent {
                        base: header.base.0,
                        end: checkpoint.through.0,
                        begins_log: false, predecessor: None,
                    };
                    records.record_outstanding_segment_drop(log.database(), Uuid::from_u128(header.id().0), extent).await?;
                }
            }
        }
        // The replay ran through the claimed head and nothing was appended since. Any other end refuses the open.
        let serving = self.database.require_prefix()?.replayed()
            .and_then(|replayed| claim.opens(start)?.serving(replayed))
            .ok_or_else(rtdb_log::no_writer)?;
        self.database.start_writer(writer_epoch, serving, census_fence, first, birth_at).await?;
        self.database.start_fence_open()?;
        let state = self.database.require_prefix()?;
        let version = state.stream.version(state.head)?;
        self.database.open_automatic_expiry().await?;
        self.database.bound_reclaim.restart();
        self.database.bound_seed.restart();
        self.database.seat.writer_opening = opening;
        Ok(version)
    }

    async fn load_fork_parent_image(
        &self,
        fork: &rtdb_fold_persisted::durable_roots::ForkRoot,
        parent: &logkeeper_contract::Checkpoint,
    ) -> Result<ColdImage> {
        match fork.checkpoint_image(parent)? {
            Some(image) => Ok(image),
            None => rtdb_fold_persisted::durable_roots::object_at(
                self.database.store.as_ref(),
                fork.parent,
                parent.through,
                rtdb_fold_persisted::durable_roots::RootNamed::Checkpoint(&parent.reference()),
            ).await,
        }
    }

    /// What Logkeeper's check of `basis`, the basis `cold` was installed on, cannot see, with `cold`'s fold installed:
    /// - a fork child's `RootBasis::Fork` caps the parent checkpoint at its own `through`, and the parent root object
    ///   that checkpoint names holds the publication the child's `ForkRoot` inherits ([`FORK_ROOT_BASIS`]); the object, read
    ///   from the store, is remembered for Logkeeper's `RootFetch`, and an open whose read of it fails is refused;
    async fn check_root_basis(&self, cold: &ColdRoot, basis: &RootBasis) -> Result<()> {
        match (cold, basis) {
            (ColdRoot::Fork(fork), RootBasis::Fork { parent, cap }) => {
                if !seat_step::fork_basis_matches(Uuid::from_u128(parent.db.db.0) == fork.parent, cap.0, parent.through.0) {
                    return Err(Anomaly::from_code(crate::errors::FORK_BASIS, "A fork child's basis names another parent root than its ForkRoot"));
                }
                let image = self.load_fork_parent_image(fork, parent).await?;
                let inherited = match image.decode()? {
                    ColdRoot::Root(root) => seat_step::fork_inherited_root_matches(
                        root.root_publish.through.0, fork.at, root.root_publish.frontier.0, fork.frontier.0, root.root_publish.root == fork.root,
                    ),
                    _ => false,
                };
                if !parent.names(&image.root) || !inherited {
                    return Err(Anomaly::from_code(crate::errors::FORK_BASIS, "A fork child's basis names another parent root than its ForkRoot"));
                }
                self.database.options.parent_roots.remember_object(parent.db.clone(), &image);
                Ok(())
            }
            (ColdRoot::Fork(_), _) => Err(Anomaly::from_code(crate::errors::FORK_BASIS, "A fork child's head is not on a `RootBasis::Fork`")),
            _ => Ok(()),
        }
    }

    /// The writer's roll in place, when it must roll ([`SeatStatus::needs_reseal`]) and its segment is unfenced
    /// ([`Seat::unfenced`]): the segment's lifetime or record count, or a lost member. Its seat's capability seals
    /// the head onto a fresh segment and `K_S` ([`Seat::roll`]), handing over the checkpoint of the newest
    /// root published in the old segment, while the database, its seat and its epoch stay and the appends in flight on the old
    /// segment return first.
    /// A fenced reseal never rolls in place: it answers [`Roll::Fenced`], and the writer seals onward by teardown.
    /// A fence that lands after the check makes the roll lose the head CAS to the fencer's seal, over the same fence
    /// certificate: that answers [`Roll::Fenced`] or [`Roll::Lost`], and is never retried in place.
    /// A check no quorum answered is no fence: it fails and leaves the writer as it was.
    /// Any other refusal decided before any fence leaves the writer on its old segment and fails; after any other, the
    /// seat holds no capability and appends nothing more ([`Roll::Lost`]).
    ///
    /// A quarantined head is not rolled: the writer is withdrawn and the roll answers [`Roll::Lost`], which no caller
    /// retries. The register refuses a mark that lands after the check here, and the check repeats on the fresh segment.
    ///
    /// A roll the segment's age alone calls for waits while any flush cut is unpublished, since the new segment's
    /// boundary cut would supersede it and discard its upload; a forced roll never waits.
    /// Once rolled, the writer's first record on the fresh segment is its boundary cut, which the roll reserves ahead of
    /// any batch already queued.
    pub async fn roll(&mut self) -> Result<Roll> { self.roll_for(RollCause::Segment).await }

    /// The roll that lets the keepers release this segment's bytes ([`super::log_pressure`]). It waits for an unpublished
    /// cut as an age roll does, and leaves the boundary cut's upload to the writer loop, which serves writes meanwhile.
    pub(super) async fn roll_for_space(&mut self) -> Result<Roll> { self.roll_for(RollCause::Space).await }

    /// The roll that ends an unpublished cut from before a floor raise. That cut's root holds what the raise lets go, and the
    /// boundary cut takes its rows at the head after the raise.
    pub(super) async fn roll_past_cut(&mut self) -> Result<Roll> { self.roll_for(RollCause::Raise).await }

    async fn settle_roll_onward_error(
        seat: &SeatedLog, segment_id: logkeeper_contract::SegmentId, error: RecoveryError,
    ) -> std::result::Result<Option<rtdb_log::seat::Recovered>, RecoveryError> {
        match error {
            error @ RecoveryError::Write(WriteError::Unknown(Unknown { cause: UnknownCause::Equivocated { .. } })) => Err(error),
            RecoveryError::Write(WriteError::Unknown(_)) if seat.stand().unknown_seen() => {
                seat.writer.recover_append(&seat.log, segment_id, seat.epoch.0).await
            }
            error => Err(error),
        }
    }

    async fn run_roll_attempt(
        &mut self,
        cause: RollCause,
        writer_epoch: AppendAuthority,
        seat: &SeatedLog,
        segment: &logkeeper_contract::SegmentRef,
    ) -> Result<Roll> {
        let rolled = if seat.stand().unknown_seen() {
            seat.writer.recover_append(&seat.log, segment.id, seat.epoch.0).await
        } else {
            match seat.writer.unfenced(seat.log.segments().as_ref()).await {
                Ok(true) => {}
                Err(refusal @ (Refusal::Unreachable | Refusal::Busy)) => return Err(rtdb_log::log_error(refusal)),
                Ok(false) | Err(_) => return Ok(Roll::Fenced),
            }
            let published = rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint::newest_in(self.database.store.as_ref(), self.database.options.database, segment.id).await?;
            match seat.writer.roll_onward(segment.id, published.map(|published| published.into_checkpoint())).await {
                Ok(end) => Ok(Some(rtdb_log::seat::Recovered::Rolled { end })),
                Err(error) => Self::settle_roll_onward_error(seat, segment.id, error).await,
            }
        };
        self.finish_roll_attempt(cause, writer_epoch, seat, segment, rolled).await
    }

    async fn finish_roll_attempt(
        &mut self,
        cause: RollCause,
        writer_epoch: AppendAuthority,
        seat: &SeatedLog,
        segment: &logkeeper_contract::SegmentRef,
        rolled: std::result::Result<Option<rtdb_log::seat::Recovered>, RecoveryError>,
    ) -> Result<Roll> {
        match rolled {
            Ok(Some(rtdb_log::seat::Recovered::Resumed { through })) => {
                self.database.writes().recover_writer().await?;
                Ok(Roll::Resumed(Lsn(through.end())))
            }
            Ok(Some(rtdb_log::seat::Recovered::Rolled { end })) => {
                self.finish_rolled_in_place(cause, writer_epoch, seat, segment, Lsn(end.end())).await
            }
            Ok(None) => Ok(Roll::NotDue),
            Err(RecoveryError::Settlement(refusal)) => Err(self.database.writes().settlement_refused(refusal).await),
            Err(RecoveryError::Write(error)) => self.handle_roll_error(seat, error).await,
        }
    }

    async fn finish_rolled_in_place(
        &mut self,
        cause: RollCause,
        writer_epoch: AppendAuthority,
        seat: &SeatedLog,
        segment: &logkeeper_contract::SegmentRef,
        end: Lsn,
    ) -> Result<Roll> {
        let opened = async {
            self.database.write_view().keep_segment_evidence(writer_epoch, &seat.log, segment, end).await?;
            // An interrupted append may have left this epoch recovering. Settle the durable prefix
            // after the roll before reporting a serving writer that can cover the old segment.
            self.database.writes().recover_writer().await?;
            self.database.flush_writer().cut_owed_boundary(cause == RollCause::Segment).await?;
            seat.log.quarantined().await.map_err(log_anomaly)
        }.await;
        match opened {
            Ok(false) => Ok(Roll::InPlace(end)),
            Ok(true) => { self.database.writes().withdraw_writer(); Ok(Roll::Lost) }
            Err(error) => { self.database.writes().withdraw_writer(); Err(error) }
        }
    }

    async fn handle_roll_error(&mut self, seat: &SeatedLog, error: WriteError) -> Result<Roll> {
        if let WriteError::Definite(Refusal::Equivocated { held, sent })
            | WriteError::Unknown(Unknown { cause: UnknownCause::Equivocated { held, sent } }) = error
        {
            return Err(self.database.writes().equivocated(held.map(|held| *held), *sent).await);
        }
        let quarantined = rtdb_log::refusal::refused_by_quarantine(&error);
        // A fencer's seal won the head, or a call drained after the check was answered `Fenced` or `Unknown`.
        let overtaken = matches!(error, WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Fenced));
        match after_failure(seat.writer.holds().await, quarantined, overtaken) {
            AfterFailure::Lost => Ok(Roll::Lost),
            AfterFailure::Withdraw => { self.database.writes().withdraw_writer(); Ok(Roll::Lost) }
            AfterFailure::TearDown => Ok(Roll::Fenced),
            AfterFailure::Stay => Err(write_anomaly(error)),
        }
    }

    async fn roll_for(&mut self, cause: RollCause) -> Result<Roll> {
        let status = self.database.seat_status();
        let cut_pending = self.database.seat.phase.prefix().is_some_and(|state| state.cut.is_some());
        if !roll_starts(cause, status.needs_reseal(), cut_pending, status.reseal_forced()) {
            return Ok(Roll::NotDue);
        }
        let seat = self.database.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        self.database.check_quarantine(&seat.log).await?;
        if seat.log.quarantined().await.map_err(log_anomaly)? {
            self.database.writes().withdraw_writer();
            return Ok(Roll::Lost);
        }
        let segment = seat.segment();
        let writer_epoch = self.database.seat.phase.epoch().ok_or_else(rtdb_log::no_writer)?;
        self.run_roll_attempt(cause, writer_epoch, &seat, &segment).await
    }

    /// Withdraws the writer, as a fence of its segment does, and takes the capability to write the segment out of its
    /// seat once every append and checkpoint in flight has returned: what the writer's self-seal consumes. `None` when
    /// no writer is seated here, or its capability was already taken.
    pub async fn withdraw(&mut self) -> Option<Withdrawn> {
        self.database.writes().withdraw_writer();
        let seat = self.database.db_log.seat()?.clone();
        let writer = seat.writer.withdraw().await?;
        Some(Withdrawn { log: seat.log, writer })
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
    /// A member of this writer's segment fenced or expired it, or was lost, or the segment nears its lifetime: the writer
    /// must roll, in place ([`SeatLifecycle::roll`]) or by a self-seal ([`SeatLifecycle::withdraw`], then
    /// [`Withdrawn::reseal`]).
    pub fn needs_reseal(&self) -> bool {
        seat_step::needs_reseal_flags(
            self.database.seat.admission.quarantined,
            self.database.db_log.seat().is_some_and(|seat| seat.writer.needs_reseal()),
        )
    }

    /// The writer must roll whatever it has in flight: quarantine, a lost or fencing member, or the segment's hard
    /// lifetime or record count. A roll the segment's age alone calls for is not forced.
    pub fn reseal_forced(&self) -> bool {
        seat_step::needs_reseal_flags(
            self.database.seat.admission.quarantined,
            self.database.db_log.seat().is_some_and(|seat| seat.writer.reseal_forced()),
        )
    }

    /// When this writer's segment comes due to roll by its age alone (`Seat::roll_due`); `None` with no seat.
    pub fn roll_due(&self) -> Option<tokio::time::Instant> {
        self.database.db_log.seat().map(|seat| seat.writer.roll_due())
    }

    /// What the seat holds ([`SeatOccupancy`]): [`SeatOccupancy::HandedOff`] once an adapter handoff
    /// ([`SeatLifecycle::adapter_handoff`]) fenced this database's segment and withdrew its writer, and no writer was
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

/// Reuses a pre-warmed read-only [`Committed`] prefix when promoting onto a won `Hot` head only if its root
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

/// The head version a seal over `seat` expects: the head's, while it still matches `seat`'s active segment and tenure,
/// else `rtdb/no-writer`.
pub(super) async fn seat_version(seat: &SeatedLog) -> Result<HeadVersion> {
    let observed = seat.log.observe_head().await.map_err(log_anomaly)?;
    if !seat.matches_observed(&observed) {
        return Err(rtdb_log::no_writer());
    }
    Ok(observed.head.version)
}

/// The code of a fork child whose head's basis is not a `Fork` naming the parent root its `ForkRoot` names.
pub const FORK_ROOT_BASIS: &str = "rtdb/fork-basis";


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
    refused(database.pin_read(rtdb_value::coord::Version(0)).err());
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

    database.seat.phase.recover(RecoveryCause::Other);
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
        database.seat.phase.recover(RecoveryCause::Other);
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
    use rtdb_keys::family_head::recovery::{family_state::FamilyEraseEffect, image::AppliedClosure};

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
    use logkeeper_contract::{Next, SealEnvelope, Sealed};
    use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_value::{id::{EntityId, TableRef}, value::Value};
    use super::test_support::{Cell, DATABASE};

    let put = |id: i64| GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None,
        client_admission_tag: None,
        write_admission: None,
        anchor: Default::default(),
        key: rtdb_value::retry_identity::RetryIdentity::perpetual([(id as u8).max(1); 16]).unwrap(),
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
    let writer_a = crate::WriterHandle::new(cell.writer(DATABASE, 1).await);
    let mut originals = Vec::new();
    for id in 1..=5 {
        originals.push((id, writer_a.transact(put(id)).await.unwrap()));
    }

    // Phase 1: Target B hydrates cold root and tails the live segment while Writer A serves writes.
    let mut target_b = cell.reader(DATABASE).await;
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

    // Phase 2: Node A fences its segment cleanly, then Node B seals the successor epoch and promotes.
    let fenced = writer_a.fence_for_move(crate::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
    // The fence flushes and settles, so the segment ends above the last write.
    let end = fenced.end();
    let log_b = cell.logs.database_log(Arc::new(cell.logs.handle(2)), DATABASE);
    let sealed = log_b
        .heads()
        .seal(SealEnvelope::new(&log_b.db, fenced.version(), Next::Hot { checkpoint: None, last_allowed: None }))
        .await
        .unwrap();
    let Sealed::Hot { head, writer } = sealed else { panic!("expected Hot seal") };
    let won = Won::failover(log_b, writer, cell.store.as_ref(), head).await.unwrap();

    target_b.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(target_b.seat_status().prewarmed_through(), Some(prewarmed_through));
    assert_eq!(target_b.seat_status().opened_checkpoint(), None);
    // Successor replays (prewarmed_through..=end] and appends its 1 claim boundary cut.
    let head_after_open = target_b.state().head;
    assert!(
        head_after_open.0 >= end.0 && head_after_open.0 <= end.0 + 1,
        "expected successor head at the fenced end ({end:?}) or +1 boundary cut, got {head_after_open:?}"
    );
    assert!(matches!(target_b.role(), super::Role::Writer(epoch) if epoch.0 > fenced.version().0));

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
async fn a_superseded_writer_refuses_tenure_signing_and_restore() {
    use logkeeper_contract::Next;
    use rtdb_value::error::{ConflictKind, Kind};
    use super::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer_a = cell.writer(DATABASE, 1).await;
    let epoch_a = writer_a.authority().unwrap().epoch;

    // Externally fence writer A's segment and seal a successor epoch while writer A remains locally seated.
    let log_b = cell.logs.database_log(Arc::new(cell.logs.handle(2)), DATABASE);
    let head = log_b.head().await.unwrap();
    let segment = head.value.segment().expect("hot head carries segment");
    log_b.fence(&segment).await.unwrap();
    crate::cell_logs::seal_after_quiet(&log_b, head.version, Next::Hot { checkpoint: None, last_allowed: None })
        .await
        .unwrap();

    let tenure_err = writer_a.seat_status().tenure(epoch_a).await.err().expect("superseded tenure must refuse signing");
    assert!(tenure_err.is(&Kind::Conflict(ConflictKind::Fenced)));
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
    use rtdb_value::{id::{EntityId, TableRef}, value::Value};
    use super::test_support::{Cell, DATABASE};

    let put = |id: i64, tag: &str| GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None,
        client_admission_tag: None,
        write_admission: None,
        anchor: Default::default(),
        key: rtdb_value::retry_identity::RetryIdentity::perpetual([(id as u8).max(1); 16]).unwrap(),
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
    let writer_2 = crate::WriterHandle::new(branch_2.writer(DATABASE, 1).await);
    for id in 1..=6 {
        writer_2.transact(put(id, "branch2")).await.unwrap();
    }
    let mut target_b = branch_2.reader(DATABASE).await;
    let fenced_2 = writer_2.fence_for_move(crate::MoveBasis::Settled).await.unwrap().confirmed().unwrap();
    let log_b = branch_2.logs.database_log(Arc::new(branch_2.logs.handle(2)), DATABASE);
    let logkeeper_contract::Sealed::Hot { head, writer } = log_b
        .heads()
        .seal(logkeeper_contract::SealEnvelope::new(
            &log_b.db,
            fenced_2.version(),
            logkeeper_contract::Next::Hot { checkpoint: None, last_allowed: None },
        ))
        .await
        .unwrap()
    else {
        panic!("expected Hot seal on branch 2");
    };
    let won_2 = Won::failover(log_b, writer, branch_2.store.as_ref(), head).await.unwrap();

    // Target B stands in branch 2's cell with the prefix that it pre-warmed from branch 1. The promotion must reject that prefix.
    target_b.seat.phase.take_prefix();
    target_b.seat.phase.install(prewarmed.seat.phase.take_prefix().0.expect("the reader holds its prefix"));
    target_b.seat.opening_root = prewarmed.seat.opening_root.take();
    target_b.seat_lifecycle().open_writer(won_2).await.unwrap();
    assert_eq!(target_b.seat_status().prewarmed_through(), None, "changed branch must reject prewarmed prefix reuse");
    assert!(matches!(target_b.role(), super::Role::Writer(epoch) if epoch.0 > fenced_2.version().0));
}

/// Paired history (stale fence & stale callbacks after takeover):
/// Once writer B takes over, superseded writer A's `park_cold`, `report_due` (emits zero due reports),
/// `report_collection`, and `retire_staged_payload_keys` all fail closed without touching successor B's work.
#[cfg(test)]
#[tokio::test]
async fn superseded_writer_refuses_stale_park_due_report_and_staged_payload_retirement() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use logkeeper_contract::Next;
    use super::test_support::{Cell, DATABASE};

    #[derive(Default)]
    struct CountingDueReporter(AtomicUsize);

    impl crate::due::DueReporter for CountingDueReporter {
        fn report<'a>(
            &'a self, _: Uuid, _: crate::due::ReportPosition, _: &'a crate::due::DueSet,
        ) -> futures::future::BoxFuture<'a, Result<()>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer_a = cell.writer(DATABASE, 1).await;
    let reporter = Arc::new(CountingDueReporter::default());
    writer_a.options.due_reporter = Some(reporter.clone());

    // Successor writer B fences A's segment and installs a newer Hot tenure.
    let log_b = cell.logs.database_log(Arc::new(cell.logs.handle(2)), DATABASE);
    let head = log_b.head().await.unwrap();
    let segment = head.value.segment().expect("hot head carries segment");
    log_b.fence(&segment).await.unwrap();
    crate::cell_logs::seal_after_quiet(&log_b, head.version, Next::Hot { checkpoint: None, last_allowed: None })
        .await
        .unwrap();

    // Superseded writer A cannot retire staged payload keys, cannot park, and emits zero due reports once withdrawn.
    assert!(writer_a.retire_staged_payload_keys().await.is_err());
    assert!(writer_a.seat_lifecycle().park_cold().await.is_err());
    assert!(writer_a.flush_read().report_collection().await.is_err());
    let before = reporter.0.load(Ordering::Relaxed);
    writer_a.erasure().report_due().await;
    assert_eq!(reporter.0.load(Ordering::Relaxed), before, "withdrawn/superseded writer must emit zero due reports");
}
