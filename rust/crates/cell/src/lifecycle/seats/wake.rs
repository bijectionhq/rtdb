//! Seats a writer or rolls its segment.

use std::convert::Infallible;

use super::*;
use super::roll_run::{self, Act, End, Told, Unfinished};
use super::seat_run::{self, Order, Unfinished as Unseated};
use super::super::ledger_loss::LedgerReads;
use rtdb_effects::plan::{drive, lent};
use rtdb_log::seat::Continued;
use rtdb_writer::{WriterHandle, recovery::Withdrawn};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wake_w50_step;
use wake_w50_step::Opening;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seating_step;
use seating_step::{Gate, Link, Outside};

/// What a look before the seal read: the database that holds the replayed prefix, the way down from the head, and that head.
pub(super) struct Looked {
    database: WriterHandle,
    way: Way,
    head: Head,
    /// The root that a parked head stands on, read back.
    parked: Option<RootImage>,
}

/// The look of a seat that was refused because the old writer is not silent, for the next try over the same head. It lives as
/// long as the attempts of one wake.
#[derive(Default)]
pub struct KeptLook(Option<Looked>);

impl KeptLook {
    fn take_at(&mut self, version: HeadVersion) -> Option<Looked> {
        self.0.take().filter(|looked| looked.way.is_of(version))
    }
}

/// What a seat was asked for: the standing that its caller decided on, and the grant that this standing admits.
struct Asked<'a> {
    db: Db,
    permit: Permit,
    kind: SeatKind,
    grant: SeatGrant,
    standing: &'a Standing,
    order: Order,
}

/// Where a seat stands: the version of the head, its end and the writer epoch.
struct Answer {
    version: u64,
    lsn: u64,
    epoch: u64,
}

/// A head as it was read, with the root that it names where it is parked.
struct ReadHead {
    current: HeadObservation,
    parked: Option<RootImage>,
}

/// The head that was judged, with what a writer opens from below it.
struct Below {
    current: HeadObservation,
    looked: Looked,
}

/// One takeover seal of `db` over the head `decided`.
struct HotSeal<'a> {
    db: Db,
    log: &'a DatabaseLog,
    over: &'a SealOver,
    decided: &'a Versioned<Head>,
    continues: Option<Continued<'a>>,
}

/// The head that the seal of a seat installed, with the only capability that writes its segment.
struct WonHead {
    head: Versioned<Head>,
    writer: Box<dyn LogWriter>,
    looked: Looked,
    tenure: SealedTenure,
}

/// The writer that a seat opened, before it is seated.
struct Fresh {
    seat: Arc<Seat>,
    opened: Opened,
    tenure: SealedTenure,
    recorded: u64,
}

type RollAct = Act<Withdrawn, Withdrawn, Won, Reopened, Seated>;
type RollTold = Told<Withdrawn, Withdrawn, Won, Reopened, Seated, Anomaly>;
type SeatAct = seat_run::Act<ReadHead, SealOver, Below, WonHead, Fresh>;
type SeatTold = seat_run::Told<ReadHead, SealOver, Below, WonHead, Fresh, Answer, rtdb_writer::EquivocationReport, Anomaly>;

/// What a roll holds for the sessions of its database while no writer is seated.
struct Gap {
    reopening: Option<Reopening>,
    held: Option<Box<dyn Send>>,
}

/// The fresh writer of a roll, before it is seated.
struct Reopened {
    seat: Arc<Seat>,
    opened: Opened,
    epoch: u64,
}

impl Seats {
    /// Seals `db`'s head at `expected_version` to `Open{me}` and opens its writer under the grant `next_standing`
    /// admits ([`seat_kind`], [`seat_grant`]). `next_standing` is the standing its caller read and decided on: a seat
    /// never writes one, and the seal refuses a head whose standing changed since. A writer already held here answers the committed head while that head names its tenure: a wake keeps it. One whose
    /// tenure ended is released, and the seat seals onward from the head. The seat refuses an epoch below
    /// `writer_epoch`, the successor of every retired epoch: such a writer would serve nothing.
    ///
    /// `permit` is what its caller established about the writer it replaces. [`SealOver::admit`] judges it here, against
    /// the head the seal compares.
    ///
    /// `kept` is the look of the try before, which this one uses while the head has the same version.
    pub async fn seat(
        &self, db: Db, expected_version: u64, permit: Permit, writer_epoch: u64, next_standing: &Standing, kept: &mut KeptLook,
    ) -> Result<SealOutcome> {
        let kind = seat_kind(next_standing);
        let grant = seat_grant(next_standing, kind, &self.pool, &self.cell)?;
        let resuming = matches!(next_standing, Standing::Live { service: Service::Resuming { .. }, .. });
        let order = Order { expected: expected_version, floor: writer_epoch, resuming };
        let asked = &Asked { db, permit, kind, grant, standing: next_standing, order };
        let Ok((end, _)) = drive(lent(seat_run::begin(asked.order), kept), |(act, kept)| async move {
            let told = self.seat_act(asked, act, kept).await;
            Ok::<_, Infallible>((told.unwrap_or_else(seat_run::Told::Failed), kept))
        }).await;
        match end {
            Ok(seat_run::End::Sealed(Answer { version, lsn, epoch })) => Ok(SealOutcome::Sealed { version, lsn, writer_epoch: epoch }),
            Ok(seat_run::End::Equivocated(report)) => Ok(SealOutcome::Equivocated(report)),
            Err(why) => Err(unseated(db, order, why)),
        }
    }

    /// Carries out one act of the seat that was `asked` for. The [`seat_run`] says which one is next.
    async fn seat_act(&self, asked: &Asked<'_>, act: SeatAct, kept: &mut KeptLook) -> Result<SeatTold> {
        use seat_run::{Act, Found, Told};

        let Asked { db, permit, kind, grant, standing, order } = *asked;
        let log = self.log(db);
        Ok(match act {
            Act::Hold => {
                let Some(held) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else { return Ok(Told::Vacant) };
                let observed = self.observe(db).await?.ok_or_else(no_head)?;
                let named = self.names_tenure(&observed, &held.seat, held.writer_epoch());
                if Serving::read(occupancy(&held.seat).epoch(), named).is_none() { return Ok(Told::Left); }
                let (version, epoch) = (observed.head.version.0, observed.writer_epoch.0);
                Told::Named {
                    same: held.kind == kind && held.grant == grant,
                    version, epoch, answer: Answer { version, lsn: observed.head.value.recorded().0, epoch },
                }
            }
            Act::Release => {
                self.release(db).await;
                Told::Released
            }
            Act::Read => {
                let current = self.observe(db).await?.ok_or_else(no_head)?;
                let ledgers = LedgerReads::of(self.databases.opener());
                let roots = self.databases.opener().parent_roots();
                // Logkeeper seals over a root that it cannot read, so the root of a parked head is read back here, before any seal.
                let (moving, refusal, parked) = bijection_effects::join3(
                    log.require_not_moving(&current.head), ledgers.refusal(db, &current.head.value),
                    roots.image_of_head(&log.db, &current.head),
                ).await;
                moving.map_err(log_error)?;
                let (parked, unkept) = match parked {
                    Ok(parked) => (parked, None),
                    Err(unread) => (None, Some(unread)),
                };
                let found = Found {
                    version: current.head.version.0,
                    standing: crate::head_evidence::live_standing(&log, &current.head).await? == *standing,
                    ended: matches!(decide::place(&current.head, self.me, &self.pool)?, Place::Ended { .. }),
                    // An entry that cannot be read stops the seat too, for now or for good: the open would refuse over a head
                    // that is `Open` then. Nothing else is decided by this read. The open judges every other state, and puts a
                    // lost mark back.
                    lost: match refusal { Ok(refused) => refused, Err(_) => None },
                    over: self.seal_over(db, &current.head, permit),
                    unkept,
                };
                Told::Head(ReadHead { current, parked }, found)
            }
            Act::Look(ReadHead { current, parked }) => {
                let looked = match kept.take_at(current.head.version) {
                    Some(looked) => looked,
                    None => self.look(db, &log, &current.head, parked).await?,
                };
                Told::Looked(Below { current, looked })
            }
            Act::Seal { look: Below { current, looked }, over } => {
                let sealed = if order.resuming {
                    use rtdb_log::database_scope::ResumeSeat;
                    match log.resume_seat_at(&current).await.map_err(write_error)? {
                        ResumeSeat::Installed { head, writer } => Sealed::Hot { head, writer },
                        ResumeSeat::Replayed(head) => {
                            let version = head.version.0;
                            let answer = Answer { version, lsn: head.value.recorded().0, epoch: version };
                            return Ok(Told::Replayed { version, answer });
                        }
                    }
                } else {
                    let continues = continued_loss(looked.parked.as_ref())?;
                    match self.seal_hot(db, over, &current.head, &looked.way, continues).await? {
                        Ok(sealed) => sealed,
                        Err(refusal) => {
                            if matches!(refusal, Cause::NotSilent { .. }) { kept.0 = Some(looked); }
                            return Err(super::seat_refused_with_rate(db, refusal, log.clock_bounds().max_rate_ppm));
                        }
                    }
                };
                let Sealed::Hot { head, writer } = sealed else {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::SEAT, "A seat installed a head that is not Hot"));
                };
                // A wake, a failover and a handoff each begin a tenure, whose epoch is the version of its seal.
                match SealedTenure::select(head.version.0, order.floor, order.resuming) {
                    Some(tenure) => Told::Won(WonHead { head, writer, looked, tenure }),
                    None => Told::Outside(head.version.0),
                }
            }
            Act::Open(WonHead { head, writer, looked, tenure }) => {
                let recorded = head.value.recorded().0;
                let (seat, opened) = self.open(db, log, head, writer, looked, grant).await?;
                Told::Opened(Fresh { seat, opened, tenure, recorded })
            }
            Act::Heed(fresh) => match fresh.seat.writer().take_equivocation().await {
                Ok(Some(report)) => {
                    // Owed until the act that asked records it, so a caller that leaves during the close loses nothing.
                    self.residency.tenancy(db).owe_incident(report.clone());
                    Told::Equivocated(fresh, report)
                }
                Ok(None) => Told::Clean(fresh),
                Err(error) => Told::Refused(fresh, error),
            },
            Act::Confirm(fresh) => {
                let Role::Writer(WriterEpoch(opened_epoch)) = fresh.seat.writer().status().role else {
                    return Ok(Told::Strayed(fresh));
                };
                // The seal carried the decided standing, so the head at its exact version still holds it.
                let confirmed = self.reobserve(db, &fresh.seat, fresh.tenure.epoch()).await.and_then(|(version, found)| {
                    fresh.tenure.confirm(opened_epoch, version.0, found)
                        .ok_or_else(|| head_moved(db, "the writer or standing changed while opening"))
                });
                let tenure = match confirmed {
                    Ok(tenure) => tenure,
                    Err(error) => return Ok(Told::Refused(fresh, error)),
                };
                let answer = Answer { version: fresh.tenure.epoch(), lsn: fresh.recorded, epoch: tenure.epoch() };
                self.residency.tenancy(db).swap_state(TenancyState::Held(Seated {
                    tenure, grant, seat: fresh.seat, opened: fresh.opened, kind,
                }));
                Told::Seated(answer)
            }
            Act::Close(fresh) => {
                self.close(&self.residency.tenancy(db), &fresh.seat).await;
                Told::Closed
            }
        })
    }

    /// Reads what a seat over `head` opens from, down to a root that this build decodes, and changes nothing.
    async fn look(&self, db: Db, log: &DatabaseLog, head: &Versioned<Head>, parked: Option<RootImage>) -> Result<Looked> {
        let database = self.databases.writer_database(DatabaseId::from(db.0)).await?;
        let way = database.look(log.clone(), head.clone()).await.inspect_err(|refused| self.report_damaged_root(db, refused))?;
        Ok(Looked { database, way, head: head.value.clone(), parked })
    }

    /// The permission to seal over `head`, which must be the head `permit` covers.
    pub(super) fn seal_over(&self, db: Db, head: &Versioned<Head>, permit: Permit) -> Result<SealOver> {
        let hot = match &head.value {
            Head::Open { writer, .. } => Some(*writer),
            _ => None,
        };
        SealOver::admit(&self.me, head.version.0, hot, permit)
            .ok_or_else(|| head_moved(db, "the evidence covers another head version or writer"))
    }

    /// The `Open` seal of `db` with the permission `over`, over the head `decided` its caller judged. A seal Logkeeper could not
    /// settle is never answered as a refusal (API-v1 §5.3): [`hot_run`] says what follows, and [`hot_act`] carries it out. A
    /// wake's seal prepares itself again over annex writes unless they changed the standing in `decided`, which answers
    /// `HeadMoved`. A handoff seal is exact at the handed-off version, so an annex write there answers `HeadMoved` too.
    ///
    /// No selection identifies an `Open`, and one that landed gives this node nothing, so a definite refusal of a resend
    /// after an unknown send is the caller's answer as it is (Logkeeper `SealSends` is not needed here): a delayed
    /// original that lands later is an orphan the next seal fences, never a writer this node believes it holds.
    ///
    /// `way` is the look at `decided`, without which nothing is sealed.
    pub(super) async fn seal_hot(
        &self, db: Db, over: SealOver, decided: &Versioned<Head>, way: &Way, continues: Option<Continued<'_>>,
    ) -> Result<std::result::Result<Sealed, Cause>> {
        if !way.is_of(decided.version) { return Err(head_moved(db, "the look before the seal was at another head")); }
        let log = self.log(db);
        let seal = &HotSeal { db, log: &log, over: &over, decided, continues };
        // Once for the whole takeover, within `FENCE_WAIT`: the seal below fences the segment whatever this found.
        log.keep_open_votes(&decided.value).await;
        let begun = hot_run::begin::<_, _, _, Anomaly>(SEAL_ATTEMPTS - 1, over.pinned());
        let Ok(end) = drive(begun, |act| async move {
            Ok::<_, Infallible>(hot_act(seal, act).await.unwrap_or_else(hot_run::Told::Failed))
        }).await;
        match end {
            Ok(sealed) => Ok(Ok(sealed)),
            Err(hot_run::Unfinished::Refused(refusal)) => Ok(Err(refusal)),
            Err(hot_run::Unfinished::Moved(head)) => Ok(Err(Cause::HeadMoved { current: Box::new(head) })),
            Err(hot_run::Unfinished::Unsettled | hot_run::Unfinished::Mixed) => Err(crate::lifecycle::pool_heads::seal_unsettled(db)),
            Err(hot_run::Unfinished::Failed(error)) => Err(error),
        }
    }

    /// Opens a writer on the `Open` head `won` this node's seal installed. A wake opens from the `Sealed` head it
    /// sealed, with no tail; a failover or planned move opens from the newest root object, with the fenced
    /// segments above it. `writer` is the only capability that appends to the segment `won` names; any refusal
    /// here drops it, which zeroizes its keys.
    pub(super) async fn open(
        &self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, looked: Looked, grant: SeatGrant,
    ) -> Result<(Arc<Seat>, Opened)> {
        let Looked { database, way, head: previous, parked } = looked;
        opens_on(&won.value, writer.as_ref())?;
        rtdb_log::checked_head(&log, &previous)?;
        let won = match previous {
            Head::Sealed { .. } => {
                let root = parked.ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::OPEN, "The root of a parked head was not read back"))?;
                continues_parked(&won.value, &root)?;
                Won { log, writer, version: won.version, root, tail: Vec::new() }
            }
            Head::Open { .. } => {
                self.failed_over(db, log, writer, won, Some(&way)).await?
            }
            Head::Ended { .. } => return Err(Anomaly::from_code(rtdb_cell_registers::errors::OPEN, "An ended head has no writer to open")),
        };
        self.open_won(db, database, won, grant).await
    }

    /// [`Won::failover_by`]. Tells an operator of each one that a damaged root object stops: no retry ends that by itself.
    async fn failed_over(
        &self, db: Db, log: DatabaseLog, writer: Box<dyn LogWriter>, won: Versioned<Head>, way: Option<&Way>,
    ) -> Result<Won> {
        let opener = self.databases.opener();
        let buffers = opener.buffers();
        let opened = Won::failover_by(log, writer, buffers.object_store().as_ref(), won, way).await;
        opened.inspect_err(|refused| self.report_damaged_root(db, refused))
    }

    fn report_damaged_root(&self, db: Db, refused: &Anomaly) {
        if refused.code != rtdb_writer::errors::ROOT_DAMAGED { return; }
        self.databases.opener().incidents().record(rtdb_observe::Incident::new(
            rtdb_writer::incidents::ROOT_OBJECT_DAMAGED_TOTAL, refused.code.name, refused.to_string(),
        ).with_database(db.0.to_string()));
    }

    /// Opens a fresh writer of `db` in `database` on `won` under `grant`, answering what it opened on. A roll, a failover or a
    /// move leaves fenced segments below the new one (`won`'s tail): a pending flush cut of another writer's carries
    /// its committed seal, so the new writer covers and drops them as it would its own.
    pub(super) async fn open_won(&self, db: Db, database: WriterHandle, won: Won, grant: SeatGrant) -> Result<(Arc<Seat>, Opened)> {
        // Only the birth record states the feed key. A database without one goes by its own id.
        let named = self.records.named(&self.cell, db).await?;
        let provided = named.map(|named| named.value.feed_key).unwrap_or_default();
        let opened = Opened {
            feed_key: rtdb_domain::feed_key::at_birth(&provided, db.0),
            rolled: seating_step::has_tail(won.tail.len()),
        };
        database.read_fresh(self.fresh.of(db)).await?;
        database.open_writer_with_grant(won, grant).await?;
        let seat = Arc::new(Seat::new(database));
        Ok((seat, opened))
    }

    /// The writer's roll, checked on every writer tick and after an append error. A writer whose segment is
    /// unfenced, due by its lifetime or record count or degraded by a lost member rolls in place. A fenced roll
    /// never rolls in place: the writer is withdrawn once every append in flight returned, its capability
    /// reseals the segment onto fresh members (`Withdrawn::reseal`), and a fresh writer opens on the `Won` it
    /// returns under the same grant and in the same tenure: the register keeps the writer epoch across a self-seal, and
    /// the fresh seat takes it from the head. A lost roll releases the writer and never tries again in place. `reopening` is
    /// called once the roll will tear the writer down, and what it returns goes to the caller with the fresh writer, which
    /// holds it until that writer serves. A refusal that leaves `db` without its writer is told as a refused open,
    /// and the pool opens the next writer.
    pub async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        let rolled = self.roll_held(db, reopening).await;
        self.report_rolled(db, &rolled);
        if seating_step::lost_writer(rolled.is_err(), self.held(db).is_some()) { self.arm_next_writer(db).await; }
        rolled
    }

    /// Arms the due that seats a writer of `db` again, so that the pool tries on, and tells a refusal that lasts, also when
    /// nobody asks for `db`. The due judges the head once more as it fires: it keeps a writer that opened meanwhile, and ends
    /// where none is owed. So a head that cannot be read now arms it too. The roll was refused already, so a due that cannot be
    /// armed is only logged.
    async fn arm_next_writer(&self, db: Db) {
        let owed = self.owed_here(db).await;
        if !seating_step::arms_next(owed.as_ref().ok().copied()) { return; }
        let due = [crate::maintenance::database_dues::DatabaseDue::now(&self.pool, db, DueKind::Awake, self.node.as_str())];
        if let Err(error) = self.registers.arm_database_dues(&self.cell, db, Some(&self.pool), &due).await {
            tracing::warn!(target: "rtdb_multi::cell", %db, code = %error.code.name,
                "A roll lost its writer and the due for the next one is not armed; the next request seats it");
        }
    }

    async fn owed_here(&self, db: Db) -> Result<bool> {
        let Some((_, place)) = self.locate(db).await? else { return Ok(false) };
        let Some(observed) = self.observe(db).await? else { return Ok(false) };
        Ok(owes_writer(&place, &crate::head_evidence::live_standing(&self.log(db), &observed.head).await?))
    }

    async fn roll_held(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        let Some(tenancy) = self.residency.get(db) else { return Ok(Rolled::Kept) };
        let Some(seated) = tenancy.held() else { return Ok(Rolled::Kept) };
        let status = seated.seat.writer().status();
        match decide::reseal(status.needs_reseal, !status.occupancy.holds(seated.writer_epoch())) {
            Reseal::Keep => return Ok(Rolled::Kept),
            Reseal::Drop => {
                self.release(db).await;
                return Ok(Rolled::Released);
            }
            Reseal::Reseal => {}
        }
        let first = lent(roll_run::begin(), Gap { reopening: Some(reopening), held: None });
        let (tenancy, seated) = (&tenancy, &seated);
        let Ok((end, gap)) = drive(first, |(act, mut gap): (_, Gap)| async move {
            let told = self.roll_act(db, tenancy, seated, act, &mut gap).await;
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), gap))
        }).await;
        rolled_to(db, end, gap)
    }

    /// Carries out one act of a roll of the writer that was `held`. The [`roll_run`] says which one is next.
    async fn roll_act(
        &self, db: Db, tenancy: &Tenancy, held: &Seated, act: RollAct, gap: &mut Gap,
    ) -> Result<RollTold> {
        Ok(match act {
            Act::Mark => Told::Marked(self.quarantined_hot(db).await?),
            Act::Roll => return Self::roll_segment(held).await,
            Act::Withdraw => {
                gap.held = gap.reopening.take().map(|reopening| reopening());
                Told::Withdrawn(held.seat.writer().withdraw().await?)
            }
            Act::Release => {
                self.release(db).await;
                Told::Released
            }
            Act::Reseal(withdrawn) => return self.reseal_writer(db, withdrawn).await,
            Act::Reopen(kept) => {
                let head = kept.writer.installed_head().clone();
                Told::Won(self.failed_over(db, kept.log, kept.writer, head, None).await?)
            }
            next => return self.finish_roll(db, tenancy, held, next).await,
        })
    }

    async fn roll_segment(held: &Seated) -> Result<RollTold> {
        let (serving, prior) = (&held.seat, held.tenure);
        Ok(match serving.writer().roll().await {
            Ok(Roll::InPlace(_)) => Told::InPlace,
            Ok(Roll::NotDue | Roll::Resumed(_)) => Told::Idle,
            Ok(Roll::Lost) => Told::Lost,
            Ok(Roll::Fenced) => Told::Fenced,
            // A roll that failed after installing its fresh segment withdrew its writer (the boundary cut is owed): the
            // seat is vacated, so it is released under this turn instead of at the next hygiene. A roll that failed before
            // any fence keeps its writer, which the next tick rolls again.
            Err(error) if serving.writer().status().occupancy.releases(prior.epoch()) => Told::Vacated(error),
            Err(error) => return Err(error),
        })
    }

    async fn reseal_writer(&self, db: Db, withdrawn: Withdrawn) -> Result<RollTold> {
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        Ok(match withdrawn.reseal(store.as_ref()).await {
            Ok(won) => Told::Won(won),
            Err(ResealRefused { anomaly, withdrawn: Some(kept) }) => {
                tracing::warn!(target: "rtdb_multi::cell", %db, code = %anomaly.code.name,
                    "A self-seal was refused before any fence; the writer reopens on its segment");
                Told::Unfenced(kept)
            }
            Err(ResealRefused { anomaly, withdrawn: None }) => {
                self.report_damaged_root(db, &anomaly);
                return Err(anomaly);
            }
        })
    }

    async fn finish_roll(&self, db: Db, tenancy: &Tenancy, held: &Seated, act: RollAct) -> Result<RollTold> {
        let prior = held.tenure;
        Ok(match act {
            Act::Open(won) => {
                let database = self.databases.writer_database(DatabaseId::from(db.0)).await?;
                let (seat, opened) = self.open_won(db, database, won, held.grant).await?;
                let writer = match seat.writer().status().role {
                    Role::Writer(WriterEpoch(epoch)) => Some(epoch),
                    _ => None,
                };
                let continues = writer.is_some_and(|epoch| tenure::continues(prior.epoch(), epoch, self.scoped(db)));
                let opening = wake_w50_step::opening(prior.epoch(), writer, continues);
                Self::opened_roll(seat, opened, opening)
            }
            Act::Confirm(fresh) => self.confirm_roll(db, held, fresh).await,
            Act::Install(seated) => {
                self.residency.tenancy(db).swap_state(TenancyState::Held(seated));
                Told::Installed
            }
            Act::Close(fresh) => {
                self.close(tenancy, &fresh.seat).await;
                Told::Closed
            }
            Act::Mark | Act::Roll | Act::Withdraw | Act::Release | Act::Reseal(_) | Act::Reopen(_) =>
                unreachable!("handled by roll_act"),
        })
    }

    fn opened_roll(seat: Arc<Seat>, opened: Opened, opening: Opening) -> RollTold {
        match opening {
            Opening::Opened(epoch) => Told::Opened(Reopened { seat, opened, epoch }),
            Opening::Strayed(epoch) => Told::Strayed(Reopened { seat, opened, epoch }),
        }
    }

    async fn confirm_roll(&self, db: Db, held: &Seated, fresh: Reopened) -> RollTold {
        let prior = held.tenure;
        let confirmed = self.reobserve(db, &fresh.seat, fresh.epoch).await.and_then(|(_, found)| {
            prior.reseated(fresh.epoch, self.scoped(db), found)
                .ok_or_else(|| head_moved(db, "the writer changed while opening"))
        });
        match confirmed {
            Ok(tenure) => Told::Confirmed(Seated {
                tenure, grant: held.grant, seat: fresh.seat, opened: fresh.opened, kind: held.kind,
            }),
            Err(error) => Told::Refused(fresh, error),
        }
    }

    fn scoped(&self, db: Db) -> bool { self.log(db).scoped_heads().is_some() }

    /// Re-opens the head after replay, immediately before the seat is installed: its version, and the evidence
    /// that it finds the writer `serving` opened at `epoch` serving. A wake compares the version to its seal's, whose standing it judged.
    /// A fenced roll only renews the active segment, so a mark written meanwhile refuses it here.
    async fn reobserve(&self, db: Db, serving: &Seat, epoch: u64) -> Result<(HeadVersion, Option<Serving>)> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let found = Serving::read(occupancy(serving).epoch(), self.names_active(&observed, serving, epoch));
        if found.is_some() {
            crate::head_evidence::live_standing(&self.log(db), &observed.head).await?.require_unquarantined(db)?;
        }
        Ok((observed.head.version, found))
    }
}

/// Whether this node owes the database a writer: its `Open` head names this node, and it is to be served. A parked, moved or
/// ended one, one of another node's writer, and one that is suspended or quarantined get none.
fn owes_writer(place: &Place, standing: &Standing) -> bool {
    let (serving, quarantined) = match standing {
        Standing::Live { service, quarantine, .. } => (matches!(service, Service::Serving { .. }), quarantine.is_some()),
        Standing::Ended(_) => (false, false),
    };
    seating_step::owes_seat(matches!(place, Place::Here), serving, quarantined)
}

/// Why a seat of `db` that was asked for by `order` holds no writer.
fn unseated(db: Db, order: Order, why: Unseated<Anomaly>) -> Anomaly {
    match why {
        Unseated::Failed(error) => error, Unseated::Busy => log_error(Cause::Busy),
        Unseated::Ended => ended(db), Unseated::NotHeld => not_held(db),
        Unseated::Restood => head_moved(db, "the standing this seat was decided on changed"),
        Unseated::Moved(found) => head_moved(db, format!("expected version {}, found {found}", order.expected)),
        Unseated::OtherResume => head_moved(db, "the recorded Resume epoch differs from its selection"),
        Unseated::Outside(epoch) => sealed_outside(db, order, epoch),
        Unseated::Unsettled => Anomaly::from_code(rtdb_cell_registers::errors::SEAT, format!("A step of {db}'s seat answered another one")),
    }
}

/// The refusal of a seat whose seal landed at `epoch`, which `order` does not admit.
fn sealed_outside(db: Db, order: Order, epoch: u64) -> Anomaly {
    match seating_step::outside_of(order.resuming) {
        Outside::OtherSelection => head_moved(db, "the sealed Resume epoch differs from its selection"),
        Outside::Retired => Anomaly::from_code(rtdb_cell_registers::errors::SEAT_EPOCH, format!(
            "{db}: the seat landed at writer epoch {epoch}, below the retired floor's successor {}", order.floor)),
    }
}

/// Refuses a `writer` that does not write the segment that the head `won` names.
fn opens_on(won: &Head, writer: &dyn LogWriter) -> Result<()> {
    let refused = |said: &'static str| Err(Anomaly::from_code(rtdb_cell_registers::errors::OPEN, said));
    match seating_step::gate_of(won.segment().map(|segment| segment.id == writer.segment().id)) {
        Gate::Opens => Ok(()),
        Gate::NoSegment => refused("A writer opens only on a Hot head"),
        Gate::OtherSegment => refused("The seal's writer does not write the segment its head names"),
    }
}

/// Refuses a woken head `won` whose segment does not continue the end and the chain of the `parked` one.
fn continues_parked(won: &Head, parked: &RootImage) -> Result<()> {
    let logkeeper_proto::SealedCut { through: end, chain, opaque_root_digest: root } = parked.cut();
    let link = won.segment().map_or(Link::Segment, |segment| match &segment.genesis.predecessor {
        Predecessor::Empty { opaque_root_digest } if *opaque_root_digest == root => Link::Start,
        Predecessor::Checkpoint(checkpoint) => Link::At { through: checkpoint.through.0, same_chain: checkpoint.chain == chain },
        Predecessor::Empty { .. } | Predecessor::Segment { .. } => Link::Segment,
    });
    if seating_step::continues_end(link, end.0) { return Ok(()); }
    Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The woken segment does not continue the parked head's end and chain"))
}

/// What a roll of `db` came to. A fresh writer goes to the caller with what `gap` holds for its sessions.
fn rolled_to(db: Db, end: std::result::Result<End, Unfinished<Anomaly>>, gap: Gap) -> Result<Rolled> {
    match end {
        Ok(End::Kept) => Ok(Rolled::Kept),
        Ok(End::InPlace) => Ok(Rolled::InPlace),
        Ok(End::Released) => Ok(Rolled::Released),
        Ok(End::Reseated) => Ok(Rolled::Reseated(gap.held.unwrap_or_else(|| Box::new(())))),
        Err(Unfinished::Failed(error)) => Err(error),
        Err(Unfinished::Unsettled) =>
            Err(Anomaly::from_code(rtdb_cell_registers::errors::SEAT, format!("A step of {db}'s roll answered another one"))),
    }
}

/// Carries out one act of a takeover seal.
async fn hot_act(seal: &HotSeal<'_>, act: hot_run::Act) -> Result<hot_run::Told<Sealed, Versioned<Head>, Cause, Anomaly>> {
    use hot_run::Told;
    let HotSeal { db, log, over, decided, continues } = *seal;
    let expected = HeadVersion(over.version());
    Ok(match act {
        hot_run::Act::Send => {
            let result = if over.pinned() {
                log.seal_hot_at(expected).await
            } else {
                rtdb_log::seat::Seat::seal_hot(log, decided, continues).await?
            };
            match result {
                Ok(sealed) => Told::Won(sealed),
                Err(WriteFailure::Definite(refusal)) => {
                    crate::lifecycle::report_contradicted_fence(db, &decided.value, &refusal);
                    Told::Refused(refusal)
                }
                Err(WriteFailure::Unknown(unknown)) => {
                    tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause,
                        "A hot seal's outcome was unknown, and the head is read for it");
                    Told::Unknown
                }
            }
        }
        hot_run::Act::Look => {
            let observed = log.observe_head().await.map_err(log_error)?;
            rtdb_log::checked_head(log, &observed.head.value)?;
            let next = Next::Open { checkpoint: None, last_allowed: None };
            let says = crate::lifecycle::pool_heads::settlement(next.settle_unknown(expected, &observed.head, observed.last_seal));
            Told::Seen { says, head: observed.into_head() }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::maintenance::due_store::DueStore;
    use uuid::Uuid;
    use crate::{residency::Residency, test_support::hosted_cell::HostedCell};
    use super::super::movement::tests::TestDatabases;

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
            Place::Parked { version: HeadVersion(5) },
        ] {
            assert!(!owes_writer(&place, &serving), "{place:?}");
        }
    }

    /// No writer opens over a lost entry. A parked head stays parked, where a Suspend and a Drop need no writer, and an Open head
    /// keeps its epoch. A Drop of the Open head installs one empty segment and no writer.
    #[tokio::test]
    async fn a_wake_over_a_lost_erase_entry_is_refused_before_it_moves_the_head() {
        for hot in [false, true] {
            let cell = HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10))).with_scoped_heads();
            let db = Db(Uuid::from_u128(0x70a));
            cell.create(db.0).await;
            if hot { drop(cell.writer(db.0, 1).await); }
            cell.lose_erase_entry(db.0, 5).await;
            let log = cell.logs().observer(db.0);
            let before = log.observe_head().await.unwrap();
            let standing = crate::head_evidence::live_standing(&log, &before.head).await.unwrap();
            let seats = Seats::new(SeatsParts {
                cell: Cell::new("cell"),
                pool: Pool::new("pool"),
                node: NodeId::new("node-2"),
                me: [2; 32],
                own: cell.logs().observer_pool(),
                databases: Arc::new(TestDatabases::of(&cell)),
                registers: DueStore::in_memory(),
                residency: Arc::new(Residency::new(8, 4)),
            });
            let permit = match &before.head.value {
                Head::Open { writer, .. } => Permit::Absent { version: before.head.version.0, writer: *writer },
                _ => Permit::Own,
            };
            let refused = seats.seat(db, before.head.version.0, permit, 0, &standing, &mut KeptLook::default()).await.err().expect("no writer opens");
            assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER);
            assert_eq!(log.observe_head().await.unwrap().head, before.head, "the head is untouched");
            assert!(seats.held(db).is_none());
            if !hot { continue; }

            let stale = seats.seal_unopened(db, before.head.version.0 - 1, permit, &standing).await.err().expect("another head");
            assert_eq!(stale.code, rtdb_log::errors::HEAD_MOVED);
            let epoch = tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if let Ok(epoch) = seats.seal_unopened(db, before.head.version.0, permit, &standing).await { return epoch; }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }).await.expect("the seal lands once the absent writer is silent");
            let after = log.observe_head().await.unwrap();
            assert_eq!((after.writer_epoch.0, after.last_seal.0, after.head.version.0), (epoch, epoch, epoch));
            assert!(epoch > before.writer_epoch.0);
            assert_eq!(crate::head_evidence::live_standing(&log, &after.head).await.unwrap(), standing);
            assert!(seats.held(db).is_none(), "nothing can append to the empty segment");
        }
    }
}
