//! Seats a writer.

use std::convert::Infallible;
use std::ops::ControlFlow;

use super::*;
use super::seat_run::{self, Unfinished};
use super::super::ledger_loss::LedgerReads;
use crate::observed::{LogPlace, Observed};
use rtdb_cell_registers::records::{Opening, QuarantineEvidenceRecord, Recorded, SeatedWriter, StandingRecord};
use rtdb_effects::plan::drive;
use rtdb_log::{MutationError, StorageRefusal, Writer};
use rtdb_store::register::Tagged;
use rtdb_writer::WriterCore;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seating_step;
use seating_step::{After, after_write};

/// How many times a writer that opened asks for its seat again while nothing that it was judged over changed.
const SEAT_RETRIES: u32 = 3;

pub(super) use seating_step::SeatWrite;

/// Where a seat stands: the version of the database, the last record that its writer found, and the epoch at which it opened.
#[derive(Clone, Copy)]
pub(super) struct Answer {
    pub(super) version: u64,
    pub(super) lsn: u64,
    pub(super) epoch: u64,
}

impl Answer {
    pub(super) fn sealed(self) -> SealOutcome {
        SealOutcome::Sealed { version: self.version, lsn: self.lsn, writer_epoch: self.epoch }
    }
}

/// What a standing admits of the writer that opens under it.
#[derive(Clone, Copy)]
pub(super) struct Admitted {
    pub(super) kind: SeatKind,
    pub(super) grant: SeatGrant,
    /// The lowest epoch that may serve.
    pub(super) floor: u64,
}

impl Admitted {
    pub(super) fn under(db: Db, standing: &Standing, pool: &Pool, cell: &Cell) -> Result<Self> {
        let kind = seat_kind(standing);
        let selected = match standing {
            Standing::Live { service: Service::Resuming { selected, .. }, .. } => selected.successor_from,
            Standing::Live { .. } | Standing::Ended(_) => 0,
        };
        Ok(Self { kind, grant: seat_grant(db, standing, kind, pool, cell)?, floor: seating_step::admission_floor(standing_floor(standing), selected) })
    }
}

/// The database that was judged, with what a writer opens from.
struct Below {
    observed: Observed,
    core: WriterCore,
}

/// The log that a seat took, before its writer opened on it.
pub(super) struct Taken {
    pub(super) core: WriterCore,
    pub(super) writer: Writer,
    pub(super) admitted: Admitted,
    pub(super) tenure: SealedTenure,
}

/// The writer that opened, before it is seated.
pub(super) struct Fresh {
    seat: Arc<Seat>,
    opened: Opened,
    opening: Opening,
    admitted: Admitted,
    tenure: SealedTenure,
}

/// The database whose log was taken, and the log.
struct Won {
    judged: Tagged<StandingRecord>,
    write: SeatWrite,
    taken: Taken,
}

/// A writer that opened over the record `judged`.
struct Candidate {
    judged: Tagged<StandingRecord>,
    write: SeatWrite,
    fresh: Fresh,
}

/// What came of opening a writer on a log that was taken.
pub(super) enum OpenedWriter {
    Fresh(Fresh),
    /// The log below it is at fault, which the tenancy owes from now on.
    Faulted(QuarantineEvidenceRecord),
}

type SeatAct = seat_run::Act<Observed, SealOver, Below, Won, Candidate>;
type SeatTold = seat_run::Told<Observed, SealOver, Below, Won, Candidate, Answer, QuarantineEvidenceRecord, Anomaly>;

/// The incident that `error` states of the log that a writer opened at `epoch`, if it is one.
pub(super) fn fault_of(db: Db, epoch: u64, error: &Anomaly) -> Option<QuarantineEvidenceRecord> {
    seating_step::quarantine_fault(error.code == rtdb_log::errors::LOG_CORRUPTED, error.code == rtdb_log::errors::LOG_REGRESSED)
        .then(|| QuarantineEvidenceRecord { database: db, writer_epoch: epoch, fault: error.code.name.to_owned() })
}

/// Whether `refused` says that the evidence of the log proves no single history. A takeover that is only late, unreachable or
/// beaten by another one is refused otherwise.
fn contradicts(refused: &MutationError) -> bool {
    matches!(refused, MutationError::Refused(StorageRefusal::IntegrityFault))
}

/// Raises an incident, at every attempt, for a takeover that the log refused because its evidence contradicts itself. The
/// standing stays unmarked, because one false answer must not end a database.
fn report_contradicted_log(db: Db, refused: &MutationError) {
    if contradicts(refused) {
        tracing::error!(target: "rtdb::incident", %db, ?refused,
            "Possible key compromise: the evidence of this log contradicts itself, so no node can take the database over; find and stop the keeper that holds the false records");
    }
}

/// Takes the log of `observed` for this pool. A log that a late destination took comes back by an adoption.
/// The backend fences the writer before it, so nothing is appended below the takeover any more.
pub(in crate::lifecycle) async fn take_log(
    log: &rtdb_cell_registers::pool_logs::ScopedLog, observed: &Observed,
) -> std::result::Result<Writer, MutationError> {
    let id = DatabaseId::from(observed.db.0);
    let taken = if observed.log == LogPlace::Returning { log.log.adopt(id).await } else { log.log.open_writer(id).await };
    taken.inspect_err(|refused| report_contradicted_log(observed.db, refused))
}

/// Only a write that can be retried leaves the revision undecided.
fn settled_seat(db: Db, after: After, revision: u64, why: Option<Anomaly>) -> Result<Option<u64>> {
    match after {
        After::Seated => Ok(Some(revision)),
        After::Again => Ok(None),
        After::Moved => Err(head_moved(db, "the writer or standing changed while opening")),
        After::Unsettled => Err(why.unwrap_or_else(|| crate::lifecycle::pool_heads::seal_unsettled(db))),
    }
}

impl Seats {
    /// Opens a writer of `db` over the record at `expected_version` and seats it. The standing in that record says what the
    /// writer admits ([`seat_kind`], [`seat_grant`]) and from which epoch on it may serve, and a seat under a pending Resume
    /// completes it. A writer that this node holds answers while the record names it. One whose tenure ended is released first.
    ///
    /// `permit` is what the caller established about the writer that it replaces. [`SealOver::admit`] judges it here, against
    /// the record that the seat replaces.
    pub async fn seat(&self, db: Db, expected_version: u64, permit: Permit) -> Result<SealOutcome> {
        let Ok(end) = drive(seat_run::begin(expected_version), |act| async move {
            Ok::<_, Infallible>(self.seat_act(db, permit, act).await.unwrap_or_else(seat_run::Told::Failed))
        }).await;
        match end {
            Ok(seat_run::End::Seated(answer)) => Ok(answer.sealed()),
            Ok(seat_run::End::Faulted(incident)) => Ok(SealOutcome::Equivocated(incident)),
            Err(why) => Err(unseated(db, expected_version, why)),
        }
    }

    /// Carries out one act of the seat. The [`seat_run`] says which one is next.
    async fn seat_act(&self, db: Db, permit: Permit, act: SeatAct) -> Result<SeatTold> {
        use seat_run::{Act, Told};

        match act {
            Act::Hold => self.held_seat(db).await,
            Act::Release => {
                self.release(db).await;
                Ok(Told::Released)
            }
            Act::Read => self.read_seat(db, permit).await,
            Act::Look(observed) => Ok(Told::Looked(self.look(observed).await?)),
            Act::Take { look, over: _ } => self.take_seat(look).await,
            Act::Open(won) => self.open_seat(db, won).await,
            Act::Seat(candidate) => Ok(self.install_seat(db, candidate).await),
            Act::Close(candidate) => {
                self.close_fresh(db, &candidate.fresh).await;
                Ok(Told::Closed)
            }
        }
    }

    async fn held_seat(&self, db: Db) -> Result<SeatTold> {
        use seat_run::Told;
        let Some(held) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else { return Ok(Told::Vacant) };
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let tenure = self.names_tenure(&observed, &held.seat).map(|serving| serving.holds(held.writer_epoch()));
        Ok(match seating_step::held_answer(tenure, observed.writer()) {
            Some(writer) => Told::Named(Answer { version: observed.version(), lsn: writer.opened_at().0, epoch: writer.epoch() }),
            None => Told::Left,
        })
    }

    async fn take_seat(&self, Below { observed, core }: Below) -> Result<SeatTold> {
        use seat_run::Told;
        let admitted = Admitted::under(observed.db, &observed.standing, &self.pool, &self.cell)?;
        let writer = self.take(&observed).await?;
        let write = seating_step::seat_write(observed.standing.is_resuming());
        Ok(match SealedTenure::select(writer.generation().epoch().0, admitted.floor) {
            Some(tenure) => Told::Taken(Won { judged: observed.record, write, taken: Taken { core, writer, admitted, tenure } }),
            None => Told::Outside(writer.generation().epoch().0),
        })
    }

    async fn open_seat(&self, db: Db, Won { judged, write, taken }: Won) -> Result<SeatTold> {
        use seat_run::Told;
        Ok(match self.open_taken(db, taken).await? {
            OpenedWriter::Fresh(fresh) => Told::Opened(Candidate { judged, write, fresh }),
            OpenedWriter::Faulted(incident) => Told::Faulted(incident),
        })
    }

    async fn install_seat(&self, db: Db, candidate: Candidate) -> SeatTold {
        use seat_run::Told;
        match self.install(db, &candidate.judged, candidate.write, &candidate.fresh).await {
            Ok(answer) => Told::Seated(answer),
            Err(why) => Told::Refused(candidate, why),
        }
    }

    async fn read_seat(&self, db: Db, permit: Permit) -> Result<SeatTold> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        observed.record.value.require_not_moving()?;
        let refusal = LedgerReads::of(self.databases.opener()).refusal(db, observed.life()).await;
        let ended = observed.standing.is_ended();
        if !ended { self.require_in_pool(&observed).await?; }
        let found = seat_run::Found {
            version: observed.version(),
            ended,
            // An entry that cannot be read stops the seat too, for now or for good: the open would refuse then over a log that is
            // open. Nothing else is decided by this read. The open judges every other state, and puts a lost mark back.
            lost: seating_step::ledger_evidence(refusal),
            over: self.seal_over(&observed, permit),
        };
        Ok(seat_run::Told::Read(observed, found))
    }

    /// Refuses a database whose log another pool has.
    async fn require_in_pool(&self, observed: &Observed) -> Result<()> {
        if !observed.left() { return Ok(()); }
        Err(self.records.departure(&self.cell, &self.pool, observed.db, observed.life()).await?.refusal())
    }

    /// [`take_log`], for a node that may still write in its cell. A cell that another region replaced takes no log over.
    pub(super) async fn take(&self, observed: &Observed) -> Result<Writer> {
        self.databases.opener().admit_write().await?;
        take_log(&self.own, observed).await.map_err(MutationError::anomaly)
    }

    /// Reads what a writer opens from, down to a root that this build decodes, and changes nothing.
    async fn look(&self, observed: Observed) -> Result<Below> {
        let db = observed.db;
        let mut core = self.databases.opener().writer_core(db.0).await?;
        // The log answers no reader of this pool before it came back.
        if observed.log != LogPlace::Returning {
            core.seat_lifecycle().look().await.inspect_err(|refused| self.report_damaged_root(db, refused))?;
        }
        Ok(Below { observed, core })
    }

    /// The permission to replace the writer that `observed` names, which must be the one that `permit` covers.
    pub(super) fn seal_over(&self, observed: &Observed, permit: Permit) -> Result<SealOver> {
        SealOver::admit(&self.me, observed.version(), observed.writer().map(|writer| writer.key), permit)
            .ok_or_else(|| head_moved(observed.db, "the evidence covers another version or writer"))
    }

    /// Opens a writer on the log that a seat took. Any refusal lets the log go: it stays open without a seat, and the next writer
    /// takes it over.
    pub(super) async fn open_taken(&self, db: Db, taken: Taken) -> Result<OpenedWriter> {
        let Taken { mut core, writer, admitted, tenure } = taken;
        // Only the birth record states the feed key. A database without one goes by its own id.
        let named = self.records.named(&self.cell, db).await?;
        let provided = named.map(|named| named.value.feed_key).unwrap_or_default();
        let opened = match core.seat_lifecycle().open_writer_with_grant(writer, admitted.grant).await {
            Ok(opened) => opened,
            Err(error) => {
                self.report_damaged_root(db, &error);
                let Some(incident) = fault_of(db, tenure.epoch(), &error) else { return Err(error) };
                // Owed until the act that asked records it, so a caller that leaves meanwhile loses nothing.
                self.residency.tenancy(db).owe_incident(incident.clone());
                return Ok(OpenedWriter::Faulted(incident));
            }
        };
        let seat = SeatedWriter::new(self.node.clone(), self.me, WriterEpoch(tenure.epoch()), opened.found);
        Ok(OpenedWriter::Fresh(Fresh {
            seat: Arc::new(Seat::new(WriterHandle::new(core))),
            opened: Opened {
                feed_key: rtdb_domain::feed_key::at_birth(&provided, db.0),
                rolled: seating_step::has_tail(opened.root_through.0, opened.found.0),
            },
            opening: Opening { seat, birth: opened.birth },
            admitted, tenure,
        }))
    }

    /// Records the writer over what it was `judged` over, and seats it. It has acknowledged nothing before.
    pub(super) async fn install(
        &self, db: Db, judged: &Tagged<StandingRecord>, write: SeatWrite, fresh: &Fresh,
    ) -> Result<Answer> {
        let version = self.record_seat(db, judged, write, &fresh.opening).await?;
        let seated = &fresh.opening.seat;
        let named = Named::read(&self.me, Some((seated.key, seated.epoch())));
        let tenure = fresh.tenure.confirm(Serving::read(occupancy(&fresh.seat).epoch(), named)).ok_or_else(|| not_held(db))?;
        self.residency.tenancy(db).swap_state(TenancyState::Held(Seated {
            tenure, grant: fresh.admitted.grant, seat: Arc::clone(&fresh.seat), opened: fresh.opened.clone(), kind: fresh.admitted.kind,
        }));
        Ok(Answer { version, lsn: seated.opened_at().0, epoch: tenure.epoch() })
    }

    /// Ends a writer that got no seat.
    pub(super) async fn close_fresh(&self, db: Db, fresh: &Fresh) {
        self.close(&self.residency.tenancy(db), &fresh.seat, fresh.tenure.epoch()).await;
    }

    /// Answers the version of the record that names the writer of `opening`. A write that lost to a change of another fact, such as
    /// the floor, is sent again over the record as it is now. One that lost to another writer, a move, a loss or a new standing is
    /// refused, because nobody judged that for this seat.
    pub(super) async fn record_seat(&self, db: Db, judged: &Tagged<StandingRecord>, write: SeatWrite, opening: &Opening) -> Result<u64> {
        let mut prior = judged.clone();
        let mut left = SEAT_RETRIES;
        loop {
            let why = match self.attempt_seat(&prior, write, opening).await {
                ControlFlow::Break(version) => return Ok(version),
                ControlFlow::Continue(why) => why,
            };
            let now = self.records.read_standing(&self.cell, db).await?.ok_or_else(no_head)?;
            let after = after_write(now.value.seat() == Some(&opening.seat), now.value.seats_as(&judged.value), left);
            if let Some(version) = settled_seat(db, after, now.value.revision(), why)? { return Ok(version); }
            (prior, left) = (now, seating_step::remaining_retries(left));
        }
    }

    /// Only a conflict or a write without an answer needs a fresh read.
    async fn attempt_seat(
        &self, prior: &Tagged<StandingRecord>, write: SeatWrite, opening: &Opening,
    ) -> ControlFlow<u64, Option<Anomaly>> {
        let sent = own_write(self.send_seat(prior, write, opening),
            |answer| matches!(answer, Ok(Recorded::Written(CasOutcome::Conflict)))).await;
        match sent {
            Ok(Recorded::Stands) => ControlFlow::Break(prior.value.revision()),
            Ok(Recorded::Written(CasOutcome::Applied(_))) => ControlFlow::Break(seats_step::applied_revision(prior.value.revision())),
            Ok(Recorded::Written(CasOutcome::Conflict)) => ControlFlow::Continue(None),
            Err(error) => ControlFlow::Continue(Some(error)),
        }
    }

    async fn send_seat(&self, prior: &Tagged<StandingRecord>, write: SeatWrite, opening: &Opening) -> Result<Recorded> {
        match write {
            SeatWrite::Serve => self.records.seat_writer(&self.cell, prior, opening).await,
            SeatWrite::Resume => self.records.seat_resumed(&self.cell, prior, opening).await,
        }
    }

    /// Tells an operator of a damaged root object: no retry ends that by itself.
    pub(super) fn report_damaged_root(&self, db: Db, refused: &Anomaly) {
        if refused.code != rtdb_writer::errors::ROOT_DAMAGED { return; }
        self.databases.opener().incidents().record(rtdb_observe::Incident::new(
            rtdb_writer::incidents::ROOT_OBJECT_DAMAGED_TOTAL, refused.code.name, refused.to_string(),
        ).with_database(db.0.to_string()));
    }

    /// Releases a writer of `db` that withdrew by itself, checked on every writer tick and after an append error, and answers
    /// whether it did. The due of the next writer is armed where this node still owes one, so the database is served again also
    /// when nobody asks for it.
    pub async fn release_withdrawn(&self, db: Db) -> bool {
        let Some(held) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else { return false };
        if !occupancy(&held.seat).releases(held.writer_epoch()) { return false; }
        self.release(db).await;
        self.arm_next_writer(db).await;
        true
    }

    /// The due judges the database once more as it fires: it keeps a writer that opened meanwhile, and ends where none is owed.
    /// So a database that cannot be read now arms it too. A due that cannot be armed is only logged.
    async fn arm_next_writer(&self, db: Db) {
        let owed = self.owed_here(db).await;
        if !seating_step::arms_next(owed.as_ref().ok().copied()) { return; }
        let due = [crate::dues::database_dues::DatabaseDue::now(&self.pool, db, DueKind::Awake, self.node.as_str())];
        if let Err(error) = self.registers.arm_database_dues(&self.cell, db, Some(&self.pool), &due).await {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name,
                "A writer withdrew and the due for the next one is not armed; the next request seats it");
        }
    }

    async fn owed_here(&self, db: Db) -> Result<bool> {
        let Some(observed) = self.observe(db).await? else { return Ok(false) };
        Ok(decide::place(&observed, &self.me).is_some_and(|place| owes_writer(&place, &observed.standing)))
    }
}

/// Whether this node owes the database a writer: the record names this node, and the database is to be served. A parked, moved or
/// ended one, one of another node's writer, and one that is suspended or quarantined get none.
fn owes_writer(place: &Place, standing: &Standing) -> bool {
    let (serving, quarantined) = match standing {
        Standing::Live { service, quarantine, .. } => (matches!(service, Service::Serving { .. }), quarantine.is_some()),
        Standing::Ended(_) => (false, false),
    };
    seating_step::owes_seat(matches!(place, Place::Here), serving, quarantined)
}

/// Why a seat of `db` that was asked for at `expected` holds no writer.
fn unseated(db: Db, expected: u64, why: Unfinished<Anomaly>) -> Anomaly {
    match why {
        Unfinished::Failed(error) => error,
        Unfinished::Ended => ended(db),
        Unfinished::Moved(found) => head_moved(db, format!("expected version {expected}, found {found}")),
        Unfinished::Outside(epoch) => Anomaly::from_code(rtdb_cell_registers::errors::SEAT_EPOCH,
            format!("{db}: the log opened at writer epoch {epoch}, which its standing retired")),
        Unfinished::Unsettled => Anomaly::from_code(rtdb_cell_registers::errors::SEAT, format!("A step of {db}'s seat answered another one")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dues::due_store::DueStore;
    use uuid::Uuid;
    use crate::{residency::Residency, test_support::hosted_cell::HostedCell};
    use super::super::movement::tests::TestDatabases;

    #[test]
    fn only_a_log_whose_evidence_contradicts_itself_makes_a_refused_takeover_an_incident() {
        assert!(contradicts(&MutationError::Refused(StorageRefusal::IntegrityFault)));
        for passing in [
            MutationError::Unknown, MutationError::Refused(StorageRefusal::Transient), MutationError::Refused(StorageRefusal::Fenced),
            MutationError::Refused(StorageRefusal::Changed), MutationError::Refused(StorageRefusal::Unauthorized),
        ] {
            assert!(!contradicts(&passing), "{passing:?}");
        }
    }

    #[test]
    fn a_lost_writer_is_owed_only_where_this_node_still_serves_the_database() {
        use rtdb_cell_registers::standing::{Quarantine, SuspensionParty};

        let cut = SuspensionCut { head_version: 5, head_position: 9, cut_version: rtdb_storage_encoding::coord::Version(9), time_micros: None, frame_digest: None };
        let marked = Quarantine { evidence_digest: [1; 32], verified_through: None };
        let suspended = Standing::Live {
            service: Service::Suspended {
                identity: SuspensionId { database_id: Uuid::from_u128(1), writer_epoch: 4, retry_key: b"k".to_vec(), began_by: SuspensionParty::caller("owner") },
                fence: cut, cut, verified_through: 9, non_erase_at: None, retired_through: 0, fence_sealed: None, relied_on: false,
            },
            quarantine: None,
            retired_move: None, unbound: false,
        };
        let quarantined = match Standing::default() {
            Standing::Live { service, retired_move, unbound, .. } => Standing::Live { service, quarantine: Some(marked), retired_move, unbound },
            Standing::Ended(_) => unreachable!(),
        };
        let serving = Standing::default();
        assert!(owes_writer(&Place::Here, &serving));
        for standing in [&suspended, &quarantined] { assert!(!owes_writer(&Place::Here, standing)); }
        for place in [
            Place::Writer([7; 32]), Place::Ended { moved: None }, Place::Ended { moved: Some(Pool::new("other")) },
            Place::Parked { version: 5 }, Place::Unseated { version: 5 },
        ] {
            assert!(!owes_writer(&place, &serving), "{place:?}");
        }
    }

    fn seats(cell: &HostedCell) -> Seats {
        Seats::new(SeatsParts {
            cell: Cell::new("cell"),
            pool: Pool::new("pool"),
            node: NodeId::new("node-2"),
            me: [2; 32],
            own: cell.logs().observer_pool(),
            databases: Arc::new(TestDatabases::of(cell)),
            registers: cell.logs().registers(),
            residency: Arc::new(Residency::new(8, 4)),
        })
    }

    /// No writer opens over a lost entry. A parked log stays parked, where a Suspend and a Drop need no writer, and an open one
    /// keeps its writer. A Drop of the open one takes the log over and seats nobody.
    #[tokio::test]
    async fn a_wake_over_a_lost_erase_entry_is_refused_before_it_takes_the_log() {
        for hot in [false, true] {
            let cell = HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10)));
            let db = Db(Uuid::from_u128(0x70a));
            cell.create(db.0).await;
            if hot { drop(cell.writer(db.0, 1).await); }
            cell.lose_erase_entry(db.0, 5).await;
            let seats = seats(&cell);
            let before = seats.observe(db).await.unwrap().unwrap();
            let permit = match before.writer() {
                Some(writer) => Permit::Absent { version: before.version(), writer: writer.key },
                None => Permit::Own,
            };
            let refused = seats.seat(db, before.version(), permit).await.err().expect("no writer opens");
            assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
            let after = seats.observe(db).await.unwrap().unwrap();
            assert_eq!((&after.log, after.version()), (&before.log, before.version()), "the log and the record are untouched");
            assert!(seats.held(db).is_none());
            if !hot { continue; }

            let stale = seats.seal_unopened(db, before.version() - 1, permit, &before.standing).await.err().expect("another version");
            assert_eq!(stale.code, rtdb_log::errors::HEAD_MOVED);
            let (version, epoch) = seats.seal_unopened(db, before.version(), permit, &before.standing).await.unwrap();
            let after = seats.observe(db).await.unwrap().unwrap();
            assert_eq!((after.writer_epoch(), after.version()), (epoch, version));
            assert!(epoch > before.writer_epoch());
            assert_eq!(after.standing, before.standing);
            assert!(seats.held(db).is_none(), "nothing can append at that epoch");
        }
    }

    #[tokio::test]
    async fn a_seat_records_its_writer_and_a_later_one_ends_its_tenure() {
        let cell = HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10)));
        let db = Db(Uuid::from_u128(0x70b));
        cell.create(db.0).await;
        let seats = seats(&cell);
        let parked = seats.observe(db).await.unwrap().unwrap();
        let SealOutcome::Sealed { version, writer_epoch, .. } = seats.seat(db, parked.version(), Permit::Own).await.unwrap() else {
            panic!("the log is sound")
        };
        let seated = seats.observe(db).await.unwrap().unwrap();
        assert_eq!((seated.version(), seated.writer().map(SeatedWriter::epoch)), (version, Some(writer_epoch)));
        let again = seats.seat(db, version, Permit::Own).await.unwrap();
        assert_eq!(again, SealOutcome::Sealed { version, lsn: seated.writer().unwrap().opened_at().0, writer_epoch });
        assert_eq!(seats.seat(db, parked.version(), Permit::Own).await.unwrap(), again, "the held writer answers a stale wake");

        cell.writer(db.0, 1).await;
        seats.hygiene(db).await.unwrap();
        assert!(seats.held(db).is_none(), "the record names another writer");
    }
}
