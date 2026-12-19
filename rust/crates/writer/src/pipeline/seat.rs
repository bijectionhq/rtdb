//! The writer's entry points on the head register (IDEAL §2, SPEC r4 §3): a writer is installed on a `Hot` head whose
//! CAS it won, and appends only to that head's segment.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot};
use crate::recovery::{Withdrawn, Won, walk_for_read, walk_recorded, walk_through_for_read};
use std::sync::Arc;

use logkeeper_contract::{
    Head, HeadVersion, Lsn, Predecessor, Refusal, RootBasis, TenureEvidence, TenureSigner, Versioned, WriteError, root_digest,
};
use rtdb_log::{DatabaseLog, checked_head, fence_refused, log_anomaly, write_anomaly, seat::Seat, segment_log::SeatedLog};
use rtdb_value::{error::{Anomaly, Result}, coord::{Version, WriterEpoch}};
#[cfg(test)]
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use super::{WriterCore, AppendAuthority};
use super::admission::AdmissionState;

use rtdb_tx::replay::Committed;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadHead {
    Latest,
    Recorded,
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
    /// The roll failed after its fence went out: the seat holds no capability.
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
    pub(super) root: ColdRoot,
    pub(super) last_masking: Lsn,
}

pub(super) struct WriterState {
    /// Where this database's writer seat is in its lifecycle, with the prefix each phase holds.
    pub(super) phase: SeatPhase,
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
    /// The roots this writer may not register as published while one is its newest: the one it opened with that no record
    /// shows published ([`super::WriterCore::withhold_unpublished_root`]), and each it appends, until the chain's erase
    /// jobs ran or are armed for it and the register returned its exact identity as winner.
    pub(super) withheld_roots: Vec<rtdb_reclaim_ledger::collection::RegisteredRoot>,
    /// The log position through which the most recent writer open reused a pre-warmed read-only prefix, skipping cold
    /// root hydration and replaying only `(prewarmed_through..=head]`.
    pub(super) prewarmed_through: Option<Lsn>,
    /// What the writer this database opens admits under its suspension register ([`super::suspension`]).
    pub(super) admission: AdmissionState,
    /// Control-plane grant handed at `open_writer_with_grant` and narrowed via `restrict` (Pass C §3.4).
    pub(super) grant: super::SeatGrant,
    /// Equivocation evidence captured for the acting side to record in `Standing` (Pass C T40).
    pub(super) equivocation: Option<super::EquivocationReport>,
    /// Under a decided suspension, the head through which this writer read its rolled segments: none ending above it
    /// drops ([`WriterCore::drop_limit`](super::WriterCore)).
    pub(super) segments_read: u64,
    pub(super) fence_open: super::fences::FenceOpen,
    pub(super) fence_drains: std::collections::BTreeMap<rtdb_typed::fence::FenceNamespace, super::fences::FenceDrain>,
}

impl WriterState {
    pub(super) fn unseated() -> Self {
        Self {
            phase: SeatPhase::Unseated { prefix: Health::Unloaded },
            witnessed: Arc::new(rtdb_log::WitnessedTime::new()),
            fresh: None,
            register: None,
            assigned_follower: std::sync::Weak::new(),
            opening_root: None,
            withheld_roots: Vec::new(),
            prewarmed_through: None,
            admission: AdmissionState::default(),
            grant: super::SeatGrant::default(),
            equivocation: None,
            segments_read: 0,
            fence_open: Default::default(),
            fence_drains: Default::default(),
        }
    }

    /// Leaves the seat this database opened, withdrawing any writer on it and the fence enrollment its open ordered.
    pub(super) fn unseat(&mut self) {
        self.fence_open = Default::default();
        self.phase.unseat();
    }
}

/// The prefix a phase without a writer holds of its log.
pub(super) enum Health {
    Unloaded,
    Ready(Committed),
    Regressed { error: Anomaly, prefix: Option<Committed> },
    Unavailable(Option<Committed>),
}

impl Health {
    fn prefix(&self) -> Option<&Committed> {
        match self {
            Self::Ready(prefix) => Some(prefix),
            Self::Regressed { prefix, .. } | Self::Unavailable(prefix) => prefix.as_ref(),
            Self::Unloaded => None,
        }
    }

    fn take_ready(&mut self) -> Option<Committed> {
        match std::mem::replace(self, Self::Unloaded) {
            Self::Ready(prefix) => Some(prefix),
            other => {
                *self = other;
                None
            }
        }
    }
}

/// The writer epoch and opened root position of the seat this database's open won.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SeatOpened {
    pub(super) epoch: WriterEpoch,
    pub(super) at: Lsn,
}

/// Why a failed write entered recovery: segment expiry keeps its definite refusal until rolled by
/// the caller or cell, whereas any other failure rolls an unfenced forced-reseal capability in place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RecoveryCause {
    Expired,
    Other,
}

/// Whether a writer's decisions are admitted from the speculative head it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WriterMode {
    /// The writer decides and appends.
    Serving,
    /// A failed write left the writer's speculative head behind its log: it decides nothing until
    /// [`super::Writes::recover_writer`] rebuilds it from the fenced durable prefix.
    Recovering(RecoveryCause),
}

/// What a writer admits while its seat is not parking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Admits {
    Batches,
    /// A park is flushing this seat: admission refuses new batches until it returns.
    NothingWhileParking,
}

/// A writer on the seat it opened, apart from the prefix it appends over.
pub(super) struct Occupant {
    pub(super) writer: super::Speculation,
    pub(super) opened: SeatOpened,
    pub(super) mode: WriterMode,
    pub(super) admits: Admits,
}

impl Occupant {
    /// Withdraws the writer's speculative pipeline.
    pub(super) fn withdraw(mut self) {
        self.writer.pipeline.withdraw();
    }
}

/// The writer seat's lifecycle. A writer exists only on the seat it opened and over a recovered prefix; a phase with no
/// writer holds whatever its [`Health`] says of the prefix. Every transition swaps the whole phase.
pub(super) enum SeatPhase {
    /// No seat this database opened: a reader, or a writer whose seat was sealed, moved or abandoned.
    Unseated { prefix: Health },
    /// The seat this database opened with no writer on it: the open has not started its writer yet, or a fence, a
    /// failure or a shutdown withdrew it.
    Vacant { prefix: Health, opened: SeatOpened },
    /// A writer appending over its recovered prefix on the seat it opened.
    Writing { prefix: Committed, occupant: Occupant },
    /// A park's fence withdrew the writer; [`SeatLifecycle::seal_parked`] seals the head next.
    Parked { prefix: Health, opened: SeatOpened },
    /// An adapter handoff or a quarantine withdrew the writer until the next [`SeatLifecycle::open_writer`].
    HandedOff { prefix: Health },
}

/// What the writer seat holds, as the node residency that seated it judges it: the one projection of [`SeatPhase`]
/// every residency verdict reads (`spec/writer.allium` `SeatOccupancy`). Every failure on the seat ends in
/// [`Self::Vacated`] or [`Self::HandedOff`], or keeps it [`Self::Occupied`] by a writer that retries its own recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeatOccupancy {
    /// A writer at this epoch holds the seat: serving, or recovering an interrupted write, which it retries in the
    /// background while it holds the seat.
    Occupied(WriterEpoch),
    /// An adapter handoff or a quarantine withdrew the writer: requests follow the successor the head names.
    HandedOff,
    /// No writer will append on this seat again without a fresh open: a fence, a failed roll or recovery, a park, a
    /// shutdown or an unseat withdrew it, or none was started.
    Vacated,
}

impl SeatOccupancy {
    /// Whether a writer at `epoch` holds the seat.
    pub fn holds(self, epoch: u64) -> bool {
        matches!(self, Self::Occupied(held) if held.0 == epoch)
    }

    /// Whether the residency holding this seat at `epoch` must release it: no writer at `epoch` holds it, and no
    /// adapter handoff left it redirecting to a successor.
    pub fn releases(self, epoch: u64) -> bool {
        !self.holds(epoch) && self != Self::HandedOff
    }
}

impl SeatPhase {
    /// The seat's occupancy: the only place a phase is judged for residency.
    pub(super) fn occupancy(&self) -> SeatOccupancy {
        match self {
            Self::Writing { occupant, .. } => SeatOccupancy::Occupied(occupant.writer.writer_epoch.epoch),
            Self::HandedOff { .. } => SeatOccupancy::HandedOff,
            Self::Unseated { .. } | Self::Vacant { .. } | Self::Parked { .. } => SeatOccupancy::Vacated,
        }
    }

    fn health(&self) -> Option<&Health> {
        match self {
            Self::Unseated { prefix } | Self::Vacant { prefix, .. } | Self::Parked { prefix, .. } | Self::HandedOff { prefix } => Some(prefix),
            Self::Writing { .. } => None,
        }
    }

    fn health_mut(&mut self) -> Option<&mut Health> {
        match self {
            Self::Unseated { prefix } | Self::Vacant { prefix, .. } | Self::Parked { prefix, .. } | Self::HandedOff { prefix } => Some(prefix),
            Self::Writing { .. } => None,
        }
    }

    /// The recovered prefix this database reads, also one a fault left standing.
    pub(super) fn prefix(&self) -> Option<&Committed> {
        match self {
            Self::Writing { prefix, .. } => Some(prefix),
            phase => phase.health().and_then(Health::prefix),
        }
    }

    /// The prefix, while it is a ready one: a writer's, or a reader's no fault left behind.
    pub(super) fn ready(&self) -> Option<&Committed> {
        match self {
            Self::Writing { prefix, .. } => Some(prefix),
            phase => match phase.health() {
                Some(Health::Ready(prefix)) => Some(prefix),
                _ => None,
            },
        }
    }

    pub(super) fn ready_mut(&mut self) -> Option<&mut Committed> {
        match self {
            Self::Writing { prefix, .. } => Some(prefix),
            phase => match phase.health_mut() {
                Some(Health::Ready(prefix)) => Some(prefix),
                _ => None,
            },
        }
    }

    /// The fault a regressed log left: sticky until the database is opened afresh.
    pub(super) fn regressed(&self) -> Option<&Anomaly> {
        match self.health() {
            Some(Health::Regressed { error, .. }) => Some(error),
            _ => None,
        }
    }

    pub(super) fn occupant(&self) -> Option<&Occupant> {
        match self {
            Self::Writing { occupant, .. } => Some(occupant),
            _ => None,
        }
    }

    pub(super) fn occupant_mut(&mut self) -> Option<&mut Occupant> {
        match self {
            Self::Writing { occupant, .. } => Some(occupant),
            _ => None,
        }
    }

    /// The writer on this seat, serving or recovering.
    pub(super) fn writer(&self) -> Option<&super::Speculation> {
        self.occupant().map(|occupant| &occupant.writer)
    }

    pub(super) fn writer_mut(&mut self) -> Option<&mut super::Speculation> {
        match self {
            Self::Writing { occupant, .. } => Some(&mut occupant.writer),
            _ => None,
        }
    }

    /// The writer, while it is serving.
    pub(super) fn serving(&self) -> Option<&super::Speculation> {
        self.occupant().filter(|occupant| occupant.mode == WriterMode::Serving).map(|occupant| &occupant.writer)
    }

    pub(super) fn serving_mut(&mut self) -> Option<&mut super::Speculation> {
        match self {
            Self::Writing { occupant, .. } if occupant.mode == WriterMode::Serving => Some(&mut occupant.writer),
            _ => None,
        }
    }

    /// Whether a writer is on the seat and a failed write left it recovering.
    pub(super) fn recovering(&self) -> bool {
        self.recovery_cause().is_some()
    }

    /// Why a recovering writer entered recovery, or `None` when not recovering.
    pub(super) fn recovery_cause(&self) -> Option<RecoveryCause> {
        match self.occupant()?.mode {
            WriterMode::Serving => None,
            WriterMode::Recovering(cause) => Some(cause),
        }
    }

    /// The writer epoch of the writer on this seat, serving or recovering.
    pub(super) fn epoch(&self) -> Option<AppendAuthority> {
        self.writer().map(|writer| writer.writer_epoch)
    }

    /// The seat this database opened, while it holds one.
    pub(super) fn opened(&self) -> Option<SeatOpened> {
        match self {
            Self::Vacant { opened, .. } | Self::Parked { opened, .. } => Some(*opened),
            Self::Writing { occupant, .. } => Some(occupant.opened),
            Self::Unseated { .. } | Self::HandedOff { .. } => None,
        }
    }

    pub(super) fn handed_off(&self) -> bool {
        matches!(self, Self::HandedOff { .. })
    }

    pub(super) fn parking(&self) -> bool {
        self.occupant().is_some_and(|occupant| occupant.admits == Admits::NothingWhileParking)
    }

    /// Takes the phase whole, leaving a vacant seat with no prefix in its place.
    fn take(&mut self) -> Self {
        let left = match self.opened() {
            Some(opened) => Self::Vacant { prefix: Health::Unloaded, opened },
            None if self.handed_off() => Self::HandedOff { prefix: Health::Unloaded },
            None => Self::Unseated { prefix: Health::Unloaded },
        };
        std::mem::replace(self, left)
    }

    /// Installs `prefix` as the ready prefix, keeping any writer on it.
    pub(super) fn install(&mut self, prefix: Committed) {
        match self {
            Self::Writing { prefix: held, .. } => *held = prefix,
            phase => *phase.health_mut().expect("every writer-less phase holds a health") = Health::Ready(prefix),
        }
    }

    /// Withdraws the writer, if one is on the seat: the seat stays opened and vacant, its prefix ready.
    pub(super) fn withdraw(&mut self) {
        if let Self::Writing { .. } = self {
            let Self::Writing { prefix, occupant } = self.take() else { unreachable!("matched a writing phase") };
            let opened = occupant.opened;
            occupant.withdraw();
            *self = Self::Vacant { prefix: Health::Ready(prefix), opened };
        }
    }

    /// Takes the prefix, and the writer with it, for a replay or an apply that may leave none: what is not put back
    /// ([`Self::reoccupy`]) is dropped together.
    pub(super) fn take_prefix(&mut self) -> (Option<Committed>, Option<Occupant>) {
        match self {
            Self::Writing { .. } => match self.take() {
                Self::Writing { prefix, occupant } => (Some(prefix), Some(occupant)),
                _ => unreachable!("matched a writing phase"),
            },
            phase => (phase.health_mut().and_then(Health::take_ready), None),
        }
    }

    /// Puts back the writer [`Self::take_prefix`] took over the ready prefix installed since; with no ready prefix, or on
    /// any other seat, the writer is withdrawn.
    pub(super) fn reoccupy(&mut self, occupant: Option<Occupant>) {
        let Some(occupant) = occupant else { return };
        match self {
            Self::Vacant { prefix: Health::Ready(_), opened } if *opened == occupant.opened => {
                let Self::Vacant { prefix: Health::Ready(prefix), .. } = self.take() else { unreachable!("matched a ready vacant seat") };
                *self = Self::Writing { prefix, occupant };
            }
            _ => occupant.withdraw(),
        }
    }

    /// Withdraws any writer and records `health` as the prefix the seat keeps.
    pub(super) fn fail(&mut self, health: impl FnOnce(Option<Committed>) -> Health) {
        self.withdraw();
        let held = self.health_mut().expect("a withdrawn seat holds a health");
        let prefix = held.take_ready();
        *held = health(prefix);
    }

    /// Opens the seat a won head names, keeping the prefix this database read until the open installs its own.
    pub(super) fn open_seat(&mut self, opened: SeatOpened) -> Result<()> {
        let prefix = match self.take() {
            Self::Writing { prefix, occupant } => {
                *self = Self::Writing { prefix, occupant };
                return Err(Anomaly::from_code(crate::errors::OPEN_WRITER, "An active writer reopens only through a fresh database"));
            }
            Self::Unseated { prefix } | Self::Vacant { prefix, .. } | Self::Parked { prefix, .. } | Self::HandedOff { prefix } => prefix,
        };
        *self = Self::Vacant { prefix, opened };
        Ok(())
    }

    /// Starts `writer` serving on the vacant seat this database opened, over its ready prefix.
    pub(super) fn occupy(&mut self, writer: super::Speculation) -> Result<()> {
        match self.take() {
            Self::Vacant { prefix: Health::Ready(prefix), opened } => {
                *self = Self::Writing { prefix, occupant: Occupant { writer, opened, mode: WriterMode::Serving, admits: Admits::Batches } };
                Ok(())
            }
            other => {
                *self = other;
                Err(rtdb_log::no_writer())
            }
        }
    }

    /// Sets whether the writer on this seat serves or recovers.
    pub(super) fn set_mode(&mut self, mode: WriterMode) {
        if let Self::Writing { occupant, .. } = self {
            occupant.mode = mode;
        }
    }

    /// Withdraws any writer and leaves the opened seat for the writer-less phase `left` builds over its prefix.
    fn leave_seat(&mut self, left: impl FnOnce(Health) -> Self) {
        self.withdraw();
        let prefix = match self.take() {
            Self::Unseated { prefix } | Self::Vacant { prefix, .. } | Self::Parked { prefix, .. } | Self::HandedOff { prefix } => prefix,
            Self::Writing { .. } => unreachable!("withdrawn above"),
        };
        *self = left(prefix);
    }

    /// Leaves the seat this database opened, withdrawing any writer on it.
    pub(super) fn unseat(&mut self) {
        self.leave_seat(|prefix| Self::Unseated { prefix });
    }

    /// An adapter handoff or quarantine withdrew the writer: no writer opens here until the next open.
    pub(super) fn hand_off(&mut self) {
        self.leave_seat(|prefix| Self::HandedOff { prefix });
    }

    /// Starts a park of the serving writer: admission refuses new batches until [`Self::end_parking`].
    pub(super) fn begin_parking(&mut self) -> Result<Lsn> {
        match self {
            Self::Writing { occupant, .. } if occupant.admits == Admits::Batches => {
                occupant.admits = Admits::NothingWhileParking;
                Ok(occupant.opened.at)
            }
            _ => Err(rtdb_log::no_writer()),
        }
    }

    /// Ends the park [`Self::begin_parking`] started: parked once its fence withdrew the writer, else admitting again.
    pub(super) fn end_parking(&mut self, fenced: bool) {
        match self {
            Self::Writing { occupant, .. } => occupant.admits = Admits::Batches,
            Self::Vacant { .. } if fenced => {
                let Self::Vacant { prefix, opened } = self.take() else { unreachable!("matched a vacant seat") };
                *self = Self::Parked { prefix, opened };
            }
            _ => {}
        }
    }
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
    /// The boundary the seat's segment owes its boundary cut at: the end of the sealed segment it continues, while
    /// nothing is written on it yet. A segment that continues no sealed one, or that holds records already (a writer
    /// reopened on its own segment), owes none.
    pub(super) fn owed_boundary(&self) -> Option<Lsn> {
        let segment = self.db_log.seat()?.segment();
        let continues = matches!(segment.genesis.predecessor, Predecessor::Segment { .. });
        let end = segment.genesis.predecessor_end();
        (continues && self.seat.phase.prefix()?.head == end).then_some(end)
    }

    /// Owes the chain's erase jobs over files the replayed log published and no root names. The writer that published them
    /// kept the mark they were masked under in memory alone, and a job that ran before it stopped passed them over, since
    /// a job walks the files of registered roots. The mark is lost, so they are owed from the start of every ledger and
    /// run for the next root, which names the files. A publication the opened root already holds owes nothing here, so a
    /// failover between a root and the next publication runs no job.
    fn owe_erases_over_replayed_files(&mut self) {
        if self.state().holds_unrooted_publication() {
            self.erasure_work().masked_under(&rtdb_fold_core::erasure::LedgerMark::empty());
        }
    }

    /// Withholds the newest root of the state a writer opens with, `image` among its sources, when neither the root
    /// register publishes it nor a genesis of the retained segments names it as the root its database woke from. A
    /// failover opens from the newest certified root object listed, and an erase may have overtaken that root before its
    /// `RootPublish`: it is a sound replay base, since the log above it replays the erase, but not a published root.
    ///
    /// Until a root published over it is covered, the root is registered pending beside the last root the register does
    /// publish, and no fork starts from it. A writer registers a root only after it ran or armed the chain's erase jobs
    /// for it, so a root the register does not publish may have missed them even where its `RootPublish` landed: they run
    /// from the start of every ledger over the root that replaces it, which an idle database cuts for that alone.
    ///
    /// An imported birth root, the one root at position 0, is exempt: no erase overtakes a birth, and it alone records
    /// the family erases the database owes, so it is never replaced for its registration.
    async fn withhold_unpublished_root(&mut self, image: &ColdImage) -> Result<()> {
        self.seat.withheld_roots.clear();
        let Some(newest) = self.state().newest_root() else { return Ok(()) };
        let (at, root) = (newest.at, (newest.root_publish.through.0, newest.root_publish.root));
        if at == Lsn(0) { return Ok(()); }
        let stand = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
        let woken = at == image.through && stand.tail.iter().chain(std::iter::once(&stand.segment))
            .any(|segment| crate::recovery::names(&segment.genesis.predecessor, image) == Some(true));
        if woken { return Ok(()); }
        let register = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .read_root_register(self.options.database).await?;
        if register.as_ref().is_some_and(|register| register.root_published().any(|published| published == root))
            && !rtdb_effects::buggify!("writer.seat.withhold_newest_root", 120_000)
        {
            return Ok(());
        }
        // Record every unpublished root in the retained log as withheld, not only the newest:
        // if an earlier root stayed pending and was later dropped from the root register when a
        // newer pending root superseded it, `newest_retained` must skip every unpublished root
        // rather than falling back to one absent from the inventory.
        let published: std::collections::BTreeSet<_> = register.iter()
            .flat_map(rtdb_reclaim_ledger::collection::RootRegister::root_published)
            .collect();
        let state = self.state();
        let unpublished: Vec<_> = state.entry_sections.iter().enumerate().filter_map(|(offset, sections)| {
            let lsn = Lsn(state.floor.0 + offset as u64);
            (lsn >= state.log_floor && lsn > Lsn(0)).then_some(sections)
                .and_then(|s| s.decode_section::<rtdb_fold_persisted::sections::RootPublish>().ok().flatten())
                .map(|rp| (rp.0.through.0, rp.0.root))
        }).chain(state.root_publishes.iter().flat_map(|(previous, newest)| {
            previous.iter().chain(std::iter::once(newest))
                .filter(|rp| rp.at >= state.log_floor && rp.at > Lsn(0))
                .map(|rp| (rp.root_publish.through.0, rp.root_publish.root))
        })).filter(|candidate| !published.contains(candidate)).collect();
        for candidate in unpublished {
            if !self.seat.withheld_roots.contains(&candidate) {
                self.seat.withheld_roots.push(candidate);
            }
        }
        if !self.seat.withheld_roots.contains(&root) {
            self.seat.withheld_roots.push(root);
        }
        self.erasure_work().masked_under(&rtdb_fold_core::erasure::LedgerMark::empty());
        Ok(())
    }

    /// This state's newest root, while it is withheld ([`WriterState::withheld_roots`]).
    pub(super) fn withheld_root(&self) -> Option<rtdb_reclaim_ledger::collection::RegisteredRoot> {
        let newest = self.seat.phase.prefix()?.newest_root()?;
        let root = (newest.root_publish.through.0, newest.root_publish.root);
        self.seat.withheld_roots.contains(&root).then_some(root)
    }

    /// Whether `root` is withheld on this writer incarnation and must not be selected as a published basis.
    pub(super) fn is_withheld(&self, root: rtdb_reclaim_ledger::collection::RegisteredRoot) -> bool {
        self.seat.withheld_roots.contains(&root)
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

    pub fn writer_epoch_on(&self, segment: logkeeper_contract::SegmentId) -> Option<u64> {
        let epoch = self.database.authority().ok()?.epoch;
        (self.database.db_log.seat()?.segment().id == segment).then_some(epoch.0)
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
    /// cuts a root. A regional replacement's imported birth root carries them (RG-833), and so do the boundary root
    /// recovered from its history without a writer and a fork born on that root. A root a writer cut owes none, its own
    /// ledger recording every resolution.
    pub(super) fn hold_birth_erases(&self, root: &ColdRoot) -> Result<()> {
        let owed: Vec<_> = root.owed().iter().map(|owed| rtdb_erase_ledger::erase_ledger::BirthOwedErase {
            issuer: owed.issuer.into_bytes(),
            position: owed.position,
            t_e: owed.erase.t_e,
            erase_by: owed.erase.erase_by,
            inflight_micros: owed.erase.inflight_micros,
            units: owed.erase.units.clone(),
        }).collect();
        self.erasure_reader.owe_from_birth(&owed)
    }

    pub(super) async fn prepare_birth_append(
        &mut self, cold: &ColdRoot, unwritten: bool,
    ) -> Result<Option<rtdb_tx::log_entry::GenesisAppend>> {
        if !unwritten {
            return Ok(None);
        }
        Ok(match cold {
            ColdRoot::Fork(fork) => {
                let (origin, catalog) = self.state().pending_fork().ok_or_else(||
                    Anomaly::from_code(crate::errors::FORK_PARENT, "The registered fork cut is missing"))?;
                let child = self.options.database;
                let staged = fork.filtered_child(fork.parent, child).map(|image| image.sealed_filter.clone());
                let opening = self.options.record_keys.open_staged_fork_filter(child, fork).await?;
                if opening.is_none() && staged.is_some() {
                    return Err(rtdb_log::seal_pack::malformed());
                }
                self.db_log.set_fork_birth(origin, staged);
                Some(rtdb_tx::log_entry::GenesisAppend::Forked { catalog, opening })
            }
            ColdRoot::Empty { lost: Some(lost), .. } => {
                use rtdb_history::lineage::{ForkOrigin, ForkedBirth, LossStart};
                let child = self.options.database;
                let birth = ForkedBirth::new(child.into(), ForkOrigin::SucceedsLoss {
                    lost: (*lost).into(), start: LossStart::Empty,
                })?;
                self.db_log.set_fork_birth(birth, None);
                Some(rtdb_tx::log_entry::GenesisAppend::EmptyLoss)
            }
            ColdRoot::Imported(imported) => {
                // A regional replacement succeeds its source's declared loss at the certified cut, in the source's
                // version space; an in-Cell successor of a replacement that never flushed succeeds that replacement.
                use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart};
                use rtdb_value::coord::{Cut, TimedCut};
                let predecessor = imported.predecessor();
                let point = ForkPoint {
                    cut: TimedCut {
                        basis: Cut::new(predecessor.into_bytes(), imported.birth_version().0),
                        system_time: imported.root_publish.t_through,
                    },
                    filter: None,
                };
                let birth = ForkedBirth::new(self.options.database.into(), ForkOrigin::SucceedsLoss {
                    lost: predecessor.into(), start: LossStart::At(point),
                })?;
                self.db_log.set_fork_birth(birth, None);
                Some(rtdb_tx::log_entry::GenesisAppend::Imported)
            }
            ColdRoot::Empty { lost: None, .. } => Some(rtdb_tx::log_entry::GenesisAppend::Created),
            ColdRoot::Root(_) => None,
        })
    }
}

impl SeatLifecycle<'_> {
    /// Opens a read-only seat from a checked head and its committed tail, optionally replaying from an older root.
    pub(crate) async fn open_reader(
        &mut self, log: DatabaseLog, head: Versioned<Head>, store: &UnitStore, opening: Option<ColdRoot>,
        read_head: ReadHead,
    ) -> Result<()> {
        let database = &mut *self.database;
        let recorded = head.value.recorded();
        let recorded_cut = if matches!(head.value, Head::Cold(_)) && let Some(registers) = &log.scoped_heads {
            let observed = registers.observe_restore_basis(&log.db).await.map_err(log_anomaly)?;
            if observed.head != head {
                return Err(Anomaly::from_code(crate::errors::RECORDED_CUT, "The cold head changed before its recorded cut was opened"));
            }
            Some(observed.cut)
        } else {
            None
        };
        let root = match head.value {
            cold @ Head::Cold(..) => ColdImage::of_cold_head(&cold).ok_or_else(rtdb_log::no_writer)?,
            hot @ Head::Hot { .. } => {
                let segment = hot.segment().ok_or_else(rtdb_log::no_writer)?;
                let (root, tail) = match read_head {
                    ReadHead::Recorded => walk_recorded(&log, store, &segment).await?,
                    ReadHead::Latest => walk_for_read(&log, store, &segment).await?,
                };
                let monotonic = Arc::clone(&database.options.monotonic);
                let seat = SeatedLog {
                    log: log.clone(), writer: Arc::new(Seat::reading(segment, tail, move || monotonic.now().into_std())), epoch: WriterEpoch(head.version.0),
                    witnessed: Arc::clone(&database.seat.witnessed),
                };
                database.db_log = database.db_log.seated(seat);
                root
            }
            Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. } => return Err(Anomaly::ended()),
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
        };
        let last_masking = root.last_masking;
        let root = match opening {
            Some(opening) => opening,
            None => root.decode()?,
        };
        // A root of roots, or a placement naming a shard's own database, opens home's log with its versions read from its headers (`from_cold`).
        let mut state = Committed::from_cold(log.database(), &database.catalogs, database.options.adapter_receipt_retention, &root).await?;
        state.set_recorded_cut(recorded_cut);
        let seated = database.db_log.seat().map(|_| &database.db_log);
        let through = match (read_head, seated) {
            (ReadHead::Latest, Some(log)) => match log.head().await {
                Ok(end) => end,
                Err(rtdb_log::SegmentLogError::Fenced) => state.head,
                Err(error) => return Err(rtdb_log::segment_log::segment_log_error(error)),
            },
            _ => recorded,
        };
        database.hold_birth_erases(&root)?;
        database.seat.opening_root = Some(OpeningRoot { root, last_masking });
        database.install_committed(state).await?;
        database.seat_lifecycle().read_fresh(rtdb_log::FreshProbe::new(log.clone()));
        if read_head == ReadHead::Recorded {
            if database.db_log.seat().is_some() && database.state().head < through {
                database.catch_up(through).await?;
            }
            if database.state().head != through {
                return Err(Anomaly::from_code(crate::errors::RECORDED_CUT, "The read prefix does not match the recorded head cut"));
            }
            database.erasure_work().refresh_ledgers_now().await?;
        } else if database.db_log.seat().is_some() {
            if database.state().head != through {
                database.catch_up(through).await?;
            }
            database.erasure_work().refresh_ledgers().await?;
        } else {
            database.erasure_work().refresh_ledgers_now().await?;
        }
        Ok(())
    }

    /// Opens a read-only seat at a checked terminal `Head::End` that retains its closing root, refreshing all
    /// lineage erase and custody revocation masks afresh. A regional replacement that ended before its first root of its
    /// own retains its imported birth root, whose owed family erases the reader holds as its live seats do.
    pub(crate) async fn open_sealed_reader(
        &mut self, log: DatabaseLog, head: Versioned<Head>,
    ) -> Result<()> {
        let database = &mut *self.database;
        let image = ColdImage::of_end_head(&head.value)
            .ok_or_else(|| Anomaly::gone("The database has no retained sealed root"))?;
        let root = image.decode()?;
        let state = Committed::from_cold(
            log.database(), &database.catalogs, database.options.adapter_receipt_retention, &root,
        ).await?;
        database.hold_birth_erases(&root)?;
        database.seat.opening_root = Some(OpeningRoot { root, last_masking: image.last_masking });
        database.seat.register = Some(log);
        database.install_committed(state).await?;
        database.erasure_work().refresh_ledgers_now().await?;
        Ok(())
    }

    /// Opens an ended member whose checked final cut names a fenced suffix instead of a root. The suffix replays over
    /// the root its segment opened from, so a regional replacement that never flushed replays over its imported birth
    /// root and holds that root's owed family erases.
    pub(crate) async fn open_ended_member_reader(
        &mut self, log: DatabaseLog, head: Versioned<Head>, store: &UnitStore,
    ) -> Result<()> {
        let Head::End { end, .. } = &head.value else { return Err(rtdb_log::no_writer()); };
        if ColdImage::of_end_head(&head.value).is_some() {
            return self.open_sealed_reader(log, head).await;
        }
        let through = *end;
        let incomplete = || Anomaly::from_code(crate::errors::INCOMPLETE, "The ended member has no settled readable suffix");
        let (segment, _) = log.segment_holding_from(&head.value, through).await.map_err(rtdb_log::log_error)?
            .into_segment_or_loss()?
            .ok_or_else(incomplete)?;
        let (image, tail) = walk_through_for_read(&log, store, &segment, Some(through)).await?;
        let database = &mut *self.database;
        let root = image.decode()?;
        let state = Committed::from_cold(log.database(), &database.catalogs, database.options.adapter_receipt_retention, &root).await?;
        let monotonic = Arc::clone(&database.options.monotonic);
        let reader = database.db_log.clone().seated(SeatedLog {
            log: log.clone(), writer: Arc::new(Seat::reading(segment, tail, move || monotonic.now().into_std())),
            epoch: WriterEpoch(head.version.0), witnessed: Arc::clone(&database.seat.witnessed),
        });
        use rtdb_tx::replay::ReplayError;
        let retention = database.options.adapter_receipt_retention;
        let state = Committed::read_through(&reader, &database.catalogs, retention, through, Some(state))
            .await.map_err(ReplayError::into_anomaly)?;
        if state.head != through { return Err(incomplete()); }
        database.hold_birth_erases(&root)?;
        database.seat.opening_root = Some(OpeningRoot { root, last_masking: image.last_masking });
        database.seat.register = Some(log);
        database.install_committed(state).await?;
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
            // A woken fork family member resolves every family erase its chain holds before it serves or decides.
            self.database.erasure_work().hold_family_closure().await?;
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
        let through = self.database.state().head.0;
        Ok(super::Drained { through })
    }

    /// Returns any equivocation report captured by this writer so the acting cell records
    /// quarantine in `Standing` (Pass C T40).
    pub fn take_equivocation(&mut self) -> Option<super::EquivocationReport> {
        self.database.seat.equivocation.take()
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
    /// When the genesis names the root it opens from, the root's basis is checked as [`SeatLifecycle::check_root_basis`]
    /// checks it.
    pub async fn open_writer(&mut self, won: Won) -> Result<Version> {
        // SHARD-v2 R59: the cell's per-database Logkeeper quota backstops U, so it refuses no write before U's escrow does.
        rtdb_log::backstop(won.log.limits.quota_bytes, self.database.options.limits.unpublished_bytes)?;
        self.database.check_quarantine(&won.log).await?;
        if self.database.seat.phase.writer().is_some() {
            return Err(Anomaly::from_code(crate::errors::OPEN_WRITER,
                "An active writer reopens only through a fresh database"));
        }
        let installed_version = {
            let installed = won.writer.installed_head();
            if !installed.value.segment().is_some_and(|segment| segment.id == won.segment().id) {
                return Err(rtdb_log::no_writer());
            }
            installed.version
        };
        let observed = won.log.observe_head().await.map_err(log_anomaly)?;
        if observed.head.version < installed_version
            || !observed.matches_segment_tenure(won.segment(), observed.writer_epoch, false)
        {
            return Err(rtdb_log::no_writer());
        }
        // Head versions only grow and a tenure keeps its first, so epochs order this writer's entries after every
        // earlier tenure's.
        let writer_epoch = AppendAuthority { epoch: WriterEpoch(observed.writer_epoch) };
        self.database.seat.admission.suspension = self.database.seat.grant
            .to_admission(rtdb_store::register::Db(self.database.options.database), writer_epoch.epoch.0);
        let cold = won.root.decode()?;
        let opened = won.root.through;
        let clean_cold = won.tail.is_empty()
            && opened == observed.head.value.recorded()
            && matches!(
                won.segment().genesis.predecessor,
                Predecessor::Empty | Predecessor::Checkpoint(_) | Predecessor::Root { .. }
            );
        let named = match &won.segment().genesis.predecessor {
            Predecessor::Root { digest, through, chain, basis } if root_digest(&won.root.root) == *digest => {
                if *through != opened {
                    return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The root a wake opens from is not exact where its genesis names it"));
                }
                basis.check(&won.log.db, *through, chain, won.root.last_masking, Some(&won.root.root), won.log.verifier.as_ref())
                    .map_err(|_| fence_refused())?;
                Some(basis.clone())
            }
            _ => None,
        };
        let Won { log, writer, version: _, root, tail } = won;
        if self.database.seat.fresh.as_ref().is_none_or(|probe| probe.db() != log.database()) {
            self.read_fresh(rtdb_log::FreshProbe::new(log.clone()));
        }
        let monotonic = self.database.monotonic();
        let lease_clock = Arc::clone(&monotonic);
        let append_capacity = log.append_capacity().cloned();
        let cell_write_fence = log.cell_write_fence().cloned();
        self.database.db_log = self.database.db_log.seated(SeatedLog {
            log, writer: Arc::new(Seat::new(writer, tail, move || monotonic.now().into_std())
                .with_lease_clock(move || lease_clock.through_suspend())
                .with_append_capacity(append_capacity)
                .with_cell_write_fence(cell_write_fence)
                .with_archive_limit(rtdb_log::seal_pack::MAX_RECORDS)), epoch: writer_epoch.epoch,
            witnessed: Arc::clone(&self.database.seat.witnessed),
        });
        self.database.seat.phase.open_seat(super::seat::SeatOpened { epoch: writer_epoch.epoch, at: opened })?;
        let prewarmed_root = self.database.seat.opening_root.take();
        self.database.seat.prewarmed_through = None;
        self.database.clear_exact_mirror();
        // A clean wake can use the parallel ledger refresh as its only refresh.
        // Changing the birth set afterwards would invalidate the merged masks.
        self.database.hold_birth_erases(&cold)?;
        let log = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.log.clone();
        let mut parked_checked: Option<Option<rtdb_log::SegmentRetirementProbe>> = None;
        let mut cold_put_done = false;
        let (through, ledgers_preloaded, has_ancestors) = if clean_cold {
            let db_id = self.database.options.database;
            let cell = rtdb_store::register::Cell::new(log.db.cell.as_str());
            let db_reg = rtdb_store::register::Db(db_id);
            let reservation_reader = match &self.database.options.reservation_policy {
                crate::ReservationPolicy::Controlled(reader) => Some(Arc::clone(reader)),
                crate::ReservationPolicy::Fixed(_) => None,
            };
            let preload_own_ledgers = cold.depth() == 0 && cold.lost().is_none();
            let store = Arc::clone(&self.database.store);
            let erasure_reader = Arc::clone(&self.database.erasure_reader);
            let erase_ledger_bytes = self.database.options.erase_ledger_bytes;
            let stand = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
            let parked_checkpoint = match &stand.segment.genesis.predecessor {
                Predecessor::Checkpoint(checkpoint) => Some(checkpoint.clone()),
                _ => None,
            };
            let needs_cold_put = matches!(cold, ColdRoot::Root(_)) && matches!(root.basis, RootBasis::Checkpoint(_));

            let state_fut = Committed::from_cold(
                db_id, &self.database.catalogs, self.database.options.adapter_receipt_retention, &cold,
            );
            let head_fut = async {
                self.database.db_log.head().await.map_err(rtdb_log::segment_log::segment_log_error)
            };
            let reservation_fut = async {
                match reservation_reader {
                    Some(reader) => reader.read(&cell, db_reg).await.map(Some),
                    None => Ok(None),
                }
            };
            let ledger_fut = async {
                if !preload_own_ledgers {
                    return Ok(false);
                }
                let lost = rtdb_lineage::lineage::loss_links(store.as_ref(), [db_id]).await?;
                let chain = rtdb_lineage::lineage::through_losses(db_id, Vec::new(), &lost);
                let _ = erasure_reader.refresh(
                    &chain, erase_ledger_bytes, rtdb_erase_ledger::erase_ledger::AncestorMarks::Leased,
                ).await?;
                Ok::<bool, Anomaly>(true)
            };
            let parked_fut = async {
                match &parked_checkpoint {
                    Some(checkpoint) => log.probe_parked_retirement(checkpoint).await.map_err(log_anomaly),
                    None => Ok(None),
                }
            };
            let cold_put_fut = async {
                if needs_cold_put {
                    rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(
                        store.as_ref(), db_id, writer_epoch.epoch.0, &root,
                    ).await?;
                }
                Ok::<bool, Anomaly>(needs_cold_put)
            };

            // Every load runs to its end; the first failure in this order is the one reported.
            let ((state, through, limits), (ledgers_preloaded, parked, did_put)) = logkeeper_contract::effects::join2(
                logkeeper_contract::effects::join3(state_fut, head_fut, reservation_fut),
                logkeeper_contract::effects::join3(ledger_fut, parked_fut, cold_put_fut),
            ).await;
            let (state, through, limits) = (state?, through?, limits?);
            let (ledgers_preloaded, parked, did_put) = (ledgers_preloaded?, parked?, did_put?);
            if let Some(limits) = limits {
                self.database.options.reservation_policy = crate::ReservationPolicy::Fixed(limits);
            }
            parked_checked = Some(parked);
            cold_put_done = did_put;
            let has_ancestors = !state.transactions.head().meta.ancestors().is_empty();
            let state = state.with_frame_facts(self.database.db_log.facts());
            self.database.install_committed(state).await?;
            if let Some(basis) = &named {
                self.check_root_basis(&cold, basis).await?;
            }
            (through, ledgers_preloaded, has_ancestors)
        } else {
            if let crate::ReservationPolicy::Controlled(reader) = &self.database.options.reservation_policy {
                let cell = rtdb_store::register::Cell::new(log.db.cell.as_str());
                let database = rtdb_store::register::Db(self.database.options.database);
                let limits = reader.read(&cell, database).await?;
                self.database.options.reservation_policy = crate::ReservationPolicy::Fixed(limits);
            }
            let through = self.database.db_log.head().await.map_err(rtdb_log::segment_log::segment_log_error)?;
            let prewarmed = match take_reusable_prewarmed(
                &mut self.database.seat.phase,
                prewarmed_root.as_ref().filter(|opening| opening.last_masking == root.last_masking).map(|opening| &opening.root),
                &cold,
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
                    self.database.seat.prewarmed_through = Some(state.head);
                    state
                }
                None => Committed::from_cold(self.database.options.database, &self.database.catalogs, self.database.options.adapter_receipt_retention, &cold).await?,
            };
            let state = state.with_frame_facts(self.database.db_log.facts());
            self.database.install_committed(state).await?;
            if let Some(basis) = &named {
                self.check_root_basis(&cold, basis).await?;
            }
            (through, false, true)
        };
        if !clean_cold {
            self.database.recover_archive_prefix(opened).await?;
        }
        // On a clean Cold wake `tail` is empty (so `recover_archive_prefix` has no tail segments);
        // only replay if the segment already holds records above `opened`.
        if !clean_cold || through != opened {
            self.database.catch_up(through).await?;
        }
        if clean_cold && ledgers_preloaded && !has_ancestors && through == opened {
            self.database.publish_exact_mirror();
        } else {
            self.database.erasure_work().refresh_ledgers().await?;
        }
        self.database.seat.witnessed.resume(self.database.state().witnessed);
        if self.database.state().epoch > writer_epoch.epoch {
            return Err(rtdb_log::no_writer());
        }
        self.database.owe_erases_over_replayed_files();
        self.database.withhold_unpublished_root(&root).await?;
        self.database.write_view().keep_rolled_evidence(writer_epoch).await?;
        let unwritten = self.database.state().head == opened;
        if matches!(cold, ColdRoot::Empty { .. }) && unwritten {
            // An empty birth has no inherited catalog to register before it opens.
            rtdb_fold_persisted::durable_roots::put_birth_root(self.database.store.as_ref(), self.database.options.database, &root, None).await?;
        }
        if !cold_put_done && matches!(cold, ColdRoot::Root(_)) && matches!(root.basis, RootBasis::Checkpoint(_)) {
            rtdb_fold_persisted::durable_roots::publication::put_cold_if_missing(self.database.store.as_ref(), self.database.options.database, writer_epoch.epoch.0, &root).await?;
        }
        let is_birth = !matches!(cold, ColdRoot::Root(_));
        // An unwritten birth appends its genesis first, whose birth root is the basis at the boundary its segment may
        // continue; any other claim of a segment that continues a sealed one opens it with the boundary cut.
        let first = match self.database.prepare_birth_append(&cold, unwritten).await? {
            Some(genesis) => Some(FirstRecord::Genesis(genesis)),
            None => self.database.owed_boundary().map(|end| FirstRecord::Boundary { end }),
        };
        let claimed = matches!(first, Some(FirstRecord::Boundary { .. }));
        let birth_at = is_birth.then(|| rtdb_log::segment_log::next(opened)).transpose()?;
        // A wake continues a checkpoint, so its parked segment is outside the rolled tail.
        // Finish the park after the claim checks and before installing append authority.
        let stand = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
        if let Predecessor::Checkpoint(checkpoint) = &stand.tail.first().unwrap_or(&stand.segment).genesis.predecessor {
            let parked = match parked_checked {
                Some(parked) => parked,
                None => log.probe_parked_retirement(checkpoint).await.map_err(log_anomaly)?,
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
                    if walked_unretired || older_outstanding {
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
        self.database.start_writer(writer_epoch, first, birth_at).await?;
        if claimed {
            self.database.flush_writer().complete_empty_boundary(writer_epoch).await;
        }
        self.database.start_fence_open();
        let state = self.database.state();
        let version = state.stream.version(state.head)?;
        self.database.open_automatic_expiry().await?;
        Ok(version)
    }

    /// What Logkeeper's check of `basis`, the basis `cold` was installed on, cannot see, with `cold`'s fold installed:
    /// - a fork child's `RootBasis::Fork` caps the parent checkpoint at its own `through`, and the parent root object
    ///   that checkpoint names holds the publication the child's `ForkRoot` inherits ([`FORK_ROOT_BASIS`]); the object, read
    ///   from the store, is remembered for Logkeeper's `RootFetch`, and an open whose read of it fails is refused;
    async fn check_root_basis(&self, cold: &ColdRoot, basis: &RootBasis) -> Result<()> {
        match (cold, basis) {
            (ColdRoot::Fork(fork), RootBasis::Fork { parent, cap }) => {
                if Uuid::from_u128(parent.db.db.0) != fork.parent || *cap != parent.through {
                    return Err(Anomaly::from_code(crate::errors::FORK_BASIS, "A fork child's basis names another parent root than its ForkRoot"));
                }
                let image = match fork.checkpoint_image(parent)? {
                    Some(image) => image,
                    None => rtdb_fold_persisted::durable_roots::object_at(self.database.store.as_ref(), fork.parent, parent.through, rtdb_fold_persisted::durable_roots::RootNamed::Checkpoint(&parent.reference())).await?,
                };
                let inherited = matches!(image.decode()?, ColdRoot::Root(root)
                    if root.root_publish.through.0 == fork.at && root.root_publish.root == fork.root);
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
    /// A roll the segment's age alone calls for waits while any flush cut is unpublished, since the new segment's
    /// boundary cut would supersede it and discard its upload; a forced roll never waits.
    /// Once rolled, the writer's first record on the fresh segment is its boundary cut, which the roll reserves ahead of
    /// any batch already queued.
    pub async fn roll(&mut self) -> Result<Roll> {
        let status = self.database.seat_status();
        if !status.needs_reseal() {
            return Ok(Roll::NotDue);
        }
        let cut_pending = self.database.seat.phase.prefix().is_some_and(|state| state.cut.is_some());
        if roll_waits(cut_pending, status.reseal_forced()) {
            return Ok(Roll::NotDue);
        }
        let seat = self.database.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        self.database.check_quarantine(&seat.log).await?;
        let segment = seat.segment();
        let writer_epoch = self.database.seat.phase.epoch().ok_or_else(rtdb_log::no_writer)?;
        let rolled = if seat.stand().unknown_seen() {
            seat.writer.recover_append(&seat.log, segment.id, seat.epoch.0).await
        } else {
            match seat.writer.unfenced(seat.log.segments.as_ref()).await {
                Ok(true) => {}
                // No quorum answered, so the writer stays and its next tick asks again: tearing it down would end no
                // fence, and its reseal needs the same quorum.
                Err(refusal @ (Refusal::Unreachable | Refusal::Busy)) => return Err(rtdb_log::log_error(refusal)),
                Ok(false) | Err(_) => return Ok(Roll::Fenced),
            }
            let published = rtdb_fold_persisted::durable_roots::publication::PublishedCheckpoint::newest_in(self.database.store.as_ref(), self.database.options.database, segment.id).await?;
            match seat.writer.roll(segment.id, published.map(|published| published.into_checkpoint())).await {
                Err(WriteError::Unknown(_)) if seat.stand().unknown_seen() => {
                    seat.writer.recover_append(&seat.log, segment.id, seat.epoch.0).await
                }
                outcome => outcome.map(|end| Some(rtdb_log::seat::Recovered::Rolled { end })),
            }
        };
        match rolled {
            Ok(Some(rtdb_log::seat::Recovered::Resumed { through })) => {
                // No segment opened, so no boundary cut or rolled evidence is owed: only the recovering prefix settles.
                self.database.writes().recover_writer().await?;
                Ok(Roll::Resumed(through))
            }
            Ok(Some(rtdb_log::seat::Recovered::Rolled { end })) => {
                let opened = async {
                    let head = seat.installed_head().ok_or_else(rtdb_log::no_writer)?;
                    self.database.write_view().keep_segment_evidence(writer_epoch, &seat.log, &head, &segment, end).await?;
                    // An interrupted append may have left this epoch recovering. Settle the durable prefix
                    // after the roll before reporting a serving writer that can cover the old segment.
                    self.database.writes().recover_writer().await?;
                    self.database.flush_writer().cut_owed_boundary().await
                }.await;
                if let Err(error) = opened {
                    // The fresh continuing segment is already installed on the seat; withdraw so no
                    // later append can open it without its boundary cut (`rtdb/multi-replay`).
                    self.database.writes().withdraw_writer();
                    return Err(error);
                }
                Ok(Roll::InPlace(end))
            }
            Ok(None) => Ok(Roll::NotDue),
            Err(_) if !seat.writer.holds().await => Ok(Roll::Lost),
            // A fencer's seal won the head, or a call drained after the check was answered `Fenced` or `Unknown`: final,
            // the writer tears down rather than roll in place.
            Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Fenced)) => Ok(Roll::Fenced),
            Err(error) => Err(write_anomaly(error)),
        }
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
        self.database.seat.admission.quarantined || self.database.db_log.seat().is_some_and(|seat| seat.writer.needs_reseal())
    }

    /// The writer must roll whatever it has in flight: quarantine, a lost or fencing member, or the segment's hard
    /// lifetime or record count. A roll the segment's age alone calls for is not forced.
    pub fn reseal_forced(&self) -> bool {
        self.database.seat.admission.quarantined || self.database.db_log.seat().is_some_and(|seat| seat.writer.reseal_forced())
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
        self.database.seat.prewarmed_through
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
    if prefix.head < opened || prefix.head > through || prefix.epoch > writer_epoch {
        return None;
    }
    if prefix.head > opened && prefix.records.is_empty() {
        return None;
    }
    // A later writer publication cannot attest a writerless root's inherited obligations.
    // Reopen across a change of debt, even when both catalogs have the same digest.
    let same_branch_root = match (prewarmed_root, cold) {
        (Some(previous), ColdRoot::Root(root)) if !prefix.records.is_empty() => {
            previous.owed().is_empty() && root.owed.is_empty()
                && root.depth == prefix.transactions.head().meta.fork_depth()
                && root.through.0 == root.root_publish.through.0
                && prefix.contains_root_publish(&root.root_publish)
        }
        _ => false,
    };
    if root_matches || same_branch_root {
        Some(prefix)
    } else {
        None
    }
}

/// Whether a due roll waits: only one the segment's age alone calls for, while a cut is unpublished, since the fresh
/// segment's boundary cut would supersede that cut and discard its upload. A liveness rule; safety never rests on it.
pub(super) fn roll_waits(cut_pending: bool, forced: bool) -> bool {
    cut_pending && !forced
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
async fn a_recovering_writer_occupies_its_seat_and_every_withdrawal_vacates_it() {
    use super::test_support::{Cell, DATABASE};

    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut database = cell.writer(DATABASE, 1).await;
    let epoch = database.authority().unwrap().epoch;
    assert_eq!(database.seat_status().occupancy(), SeatOccupancy::Occupied(epoch));

    database.seat.phase.set_mode(WriterMode::Recovering(RecoveryCause::Other));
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
    let reused = take_reusable_prewarmed(&mut reader.seat.phase, Some(&prior.root), &selected, root.through, through, epoch).unwrap();
    reader.seat.phase.install(reused);
    let mut owing = root.clone();
    owing.owed.push(AppliedClosure {
        issuer: Uuid::from_u128(17), position: 3,
        erase: FamilyEraseEffect { t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 5, units: [[1; 32]].into() },
    });
    assert!(take_reusable_prewarmed(&mut reader.seat.phase, Some(&prior.root), &ColdRoot::Root(owing),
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
    let fenced = writer_a.fence_for_move().await.unwrap();
    let log_b = cell.logs.database_log(Arc::new(cell.logs.handle(2)), DATABASE);
    let sealed = log_b
        .heads
        .seal(SealEnvelope::new(&log_b.db, fenced.version(), Next::Hot { checkpoint: None, last_allowed: None }))
        .await
        .unwrap();
    let Sealed::Hot { head, writer } = sealed else { panic!("expected Hot seal") };
    let won = Won::failover(log_b, writer, cell.store.as_ref(), head).await.unwrap();

    target_b.seat_lifecycle().open_writer(won).await.unwrap();
    assert_eq!(target_b.seat_status().prewarmed_through(), Some(prewarmed_through));
    // Successor replays (prewarmed_through..=parked_cut] and appends its 1 claim boundary cut.
    let head_after_open = target_b.state().head;
    assert!(
        head_after_open >= parked_cut && head_after_open.0 <= parked_cut.0 + 1,
        "expected successor head at parked_cut ({parked_cut:?}) or +1 boundary cut, got {head_after_open:?}"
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
    use logkeeper_contract::{Next, SealEnvelope};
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
    log_b.maintenance.fence(&segment).await.unwrap();
    log_b
        .heads
        .seal(SealEnvelope::new(&log_b.db, head.version, Next::Hot { checkpoint: None, last_allowed: None }))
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
    let mut target_b = branch_1.reader(DATABASE).await;
    assert!(target_b.state().head.0 >= 5);

    // Branch 2: Distinct history on the same logical database id with different committed records at Lsn 1..=6.
    let branch_2 = Cell::new();
    branch_2.create(DATABASE).await;
    let writer_2 = crate::WriterHandle::new(branch_2.writer(DATABASE, 1).await);
    for id in 1..=6 {
        writer_2.transact(put(id, "branch2")).await.unwrap();
    }
    let fenced_2 = writer_2.fence_for_move().await.unwrap();
    let log_b = branch_2.logs.database_log(Arc::new(branch_2.logs.handle(2)), DATABASE);
    let logkeeper_contract::Sealed::Hot { head, writer } = log_b
        .heads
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

    // Point target_b at branch 2's store and promote: verify_branch_prefix MUST reject branch 1's cached prefix!
    target_b.store = Arc::clone(&branch_2.store);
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
    use logkeeper_contract::{Next, SealEnvelope};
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
    log_b.maintenance.fence(&segment).await.unwrap();
    log_b
        .heads
        .seal(SealEnvelope::new(&log_b.db, head.version, Next::Hot { checkpoint: None, last_allowed: None }))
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
