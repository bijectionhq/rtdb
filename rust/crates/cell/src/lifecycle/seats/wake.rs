//! Seats a writer or rolls its segment.

use super::*;

impl Seats {
    /// Seals `db`'s head at `expected_version` to `Hot{me}` and opens its writer under the grant `next_standing`
    /// admits ([`seat_kind`], [`seat_grant`]), then commits `next_standing` in the annex of the head it sealed. A
    /// writer already held here answers the committed head while that head names its tenure: a wake keeps it. One whose
    /// tenure ended is released, and the seat seals onward from the head. The seat refuses an epoch below
    /// `writer_epoch`, the successor of every retired epoch: such a writer would serve nothing.
    pub async fn seat(&self, db: Db, expected_version: u64, writer_epoch: u64, next_standing: &Standing) -> Result<SealOutcome> {
        self.seat_from(db, SeatPredecessor::Wake(HeadVersion(expected_version)), writer_epoch, next_standing).await
    }

    pub(in crate::lifecycle) async fn seat_handoff(&self, db: Db, handed: Handed, next_standing: &Standing) -> Result<SealOutcome> {
        self.seat_from(db, SeatPredecessor::Handoff(handed), standing_floor(next_standing), next_standing).await
    }

    async fn seat_from(
        &self, db: Db, predecessor: SeatPredecessor, writer_epoch: u64, next_standing: &Standing,
    ) -> Result<SealOutcome> {
        let expected = predecessor.version();
        let kind = seat_kind(next_standing);
        let grant = seat_grant(next_standing, kind)?;
        if let Some(held) = self.residency.get(db).and_then(|tenancy| tenancy.held()) {
            let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
            let status = held.seat.writer().status();
            if status.occupancy.holds(held.writer_epoch)
                && self.in_tenure(&observed, &held.seat, held.writer_epoch)
            {
                let version = observed.head.version.0;
                if matches!(next_standing, Standing::Live { service: Service::Resuming { .. }, .. })
                    && (held.kind != kind || held.grant != grant
                        || version != expected.0 || observed.writer_epoch < writer_epoch)
                {
                    return Err(log_error(Refusal::Busy));
                }
                return Ok(SealOutcome::Sealed {
                    version, lsn: observed.head.value.recorded().0, writer_epoch: observed.writer_epoch,
                });
            }
            // Storage withdrew it on its own (an adapter handoff whose successor never sealed), or the head left its
            // tenure (parked, taken by another node, or won again by this one): seal onward from the head.
            self.release(db).await;
        }
        let current = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        self.log(db).require_not_moving(&current.head).await.map_err(log_error)?;
        let current_standing = Standing::read_live(&self.log(db), &current.head).await?;
        let is_resume = matches!(next_standing, Standing::Live { service: Service::Resuming { .. }, .. });
        if is_resume {
            if current_standing != *next_standing { return Err(head_moved(db, "the selected Resume changed")); }
        } else {
            current_standing.require_not_resuming()?;
        }
        if current.head.version != expected {
            return Err(head_moved(db, format!("expected version {}, found {}", expected.0, current.head.version.0)));
        }
        if let SeatPredecessor::Handoff(handed) = predecessor
            && !decide::handed_off(&current.head, expected, handed.last_writer)
        {
            return Err(head_moved(db, "the handed-off writer changed"));
        }
        if let Place::Ended { .. } = decide::place(&current.head, self.me, &self.pool) {
            return Err(ended(db));
        }
        let log = self.log(db);
        // The log checks a `Cold` head's checkpoint against the root bytes it names before it seals `Hot` over
        // it, and the parking node, which alone cached them, may be gone.
        if let Head::Cold(..) = &current.head.value {
            self.databases.opener().parent_roots().remember(log.db.clone(), &current.head.value, self.own.verifier.as_ref());
        }
        let loss_predecessor = match &current.head.value {
            Head::Cold(image) => loss_predecessor(image)?,
            _ => None,
        };
        let sealed = if is_resume {
            use rtdb_log::database_scope::ResumeSeat;
            match log.resume_seat_at(&current).await.map_err(write_error)? {
                ResumeSeat::Installed { head, writer } => Sealed::Hot { head, writer },
                ResumeSeat::Replayed(head) if head.version.0 == writer_epoch => {
                    return Ok(SealOutcome::Sealed {
                        version: head.version.0, lsn: head.value.recorded().0, writer_epoch,
                    });
                }
                ResumeSeat::Replayed(_) => return Err(head_moved(db, "the recorded Resume epoch differs from its selection")),
            }
        } else {
            match self.seal_hot(db, predecessor, loss_predecessor).await? {
                Ok(sealed) => sealed,
                Err(refusal) => return Err(super::seat_refused_with_rate(db, refusal, log.clock_bounds().max_rate_ppm)),
            }
        };
        let Sealed::Hot { head: won, writer } = sealed else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::SEAT, "A seat installed a head that is not Hot"));
        };
        // A wake, a failover and a handoff each begin a tenure, whose epoch is the version of its seal.
        let seated_epoch = won.version.0;
        if is_resume && seated_epoch != writer_epoch { return Err(head_moved(db, "the sealed Resume epoch differs from its selection")); }
        if seated_epoch < writer_epoch {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::SEAT_EPOCH, format!("{db}: the seat landed at writer epoch {seated_epoch}, below the retired floor's successor {writer_epoch}")));
        }
        let seated_head = won.clone();
        let (serving, opened) = self.open(db, log.clone(), won, writer, current.head.value, grant).await?;
        if let Some(report) = serving.writer().take_equivocation().await? {
            let _ = serving.shutdown().await;
            return Ok(SealOutcome::Equivocated(report));
        }
        let Role::Writer(WriterEpoch(opened_epoch)) = serving.writer().status().role else {
            let _ = serving.shutdown().await;
            return Err(not_held(db));
        };
        if opened_epoch != seated_epoch {
            let _ = serving.shutdown().await;
            return Err(head_moved(db, format!("the opened writer epoch {opened_epoch} differs from the sealed epoch {seated_epoch}")));
        }
        let committed: Result<SealOutcome> = async {
            let head = if Standing::read_live(&log, &seated_head).await? == *next_standing {
                seated_head
            } else {
                log.compare_control_annex(seated_head, next_standing.encode()?).await.map_err(write_error)?
            };
            confirm_opened(db, &log, &serving, opened_epoch, Some(head.version)).await?;
            Ok(SealOutcome::Sealed {
                version: head.version.0, lsn: head.value.recorded().0, writer_epoch: opened_epoch,
            })
        }.await;
        let outcome = match committed {
            Ok(outcome) => outcome,
            Err(error) => {
                let _ = serving.shutdown().await;
                return Err(error);
            }
        };
        self.residency.tenancy(db).swap_state(TenancyState::Held(Seated {
            writer_epoch: opened_epoch, grant, seat: serving, opened, kind,
        }));
        Ok(outcome)
    }

    /// The `Hot` seal of `db` from `expected`. A seal Logkeeper could not settle is never answered as a refusal
    /// (API-v1 §5.3): the head is read again and settled by Logkeeper's one judgment (`Next::settle_unknown`, SPEC
    /// §9.4). A head still at `expected`, or a read below it (`Stale`, which decides nothing), is sealed again, and so
    /// is one only annex writes moved when the sender is a wake, whose seal re-prepares over them. A `Hot` that landed
    /// returned no writer: like any other move (`Moved`, `Superseded`) it answers `HeadMoved`, and the next wake seals
    /// onward from the observed version, fencing that orphan segment. A handoff seal is exact at the handed-off
    /// version, so an annex write there answers `HeadMoved` too.
    ///
    /// No selection identifies a `Hot`, and one that landed gives this node nothing, so a definite refusal of a resend
    /// after an unknown send is the caller's answer as it is (Logkeeper `SealSends` is not needed here): a delayed
    /// original that lands later is an orphan the next seal fences, never a writer this node believes it holds.
    pub(super) async fn seal_hot(
        &self, db: Db, predecessor: SeatPredecessor, loss_predecessor: Option<DatabaseId>,
    ) -> Result<std::result::Result<Sealed, Refusal>> {
        let log = self.log(db);
        let expected = predecessor.version();
        let next = Next::Hot { checkpoint: None, last_allowed: None };
        for _ in 0..SEAL_ATTEMPTS {
            let result = match predecessor {
                SeatPredecessor::Wake(_) => rtdb_log::seat::Seat::seal_hot(&log, expected, loss_predecessor).await?,
                SeatPredecessor::Handoff(_) => log.seal_hot_at(expected).await,
            };
            match result {
                Ok(sealed) => return Ok(Ok(sealed)),
                Err(WriteError::Definite(refusal)) => return Ok(Err(refusal)),
                Err(WriteError::Unknown(unknown)) => {
                    let observed = log.observe_head().await.map_err(log_error)?;
                    rtdb_log::checked_head(&log, &observed.head.value)?;
                    // No selection identifies a lost `Hot`: its segment is unknown, and a landed one holds no writer
                    // here, so `Landed` and `Moved` answer alike.
                    match (next.settle_unknown(expected, &observed.head, observed.last_seal), predecessor) {
                        (SealSettlement::Resend | SealSettlement::Stale, _)
                        | (SealSettlement::Reprepare, SeatPredecessor::Wake(_)) => {
                            tracing::debug!(target: "rtdb_multi::cell", %db, cause = ?unknown.cause,
                                "A hot seal's outcome was unknown and no seal moved the head; sealing again");
                        }
                        (
                            SealSettlement::Reprepare | SealSettlement::Landed | SealSettlement::Moved
                            | SealSettlement::Superseded,
                            _,
                        ) => {
                            return Ok(Err(Refusal::HeadMoved { current: Box::new(observed.head) }));
                        }
                    }
                }
            }
        }
        Err(crate::lifecycle::pool_heads::seal_unsettled(db))
    }

    /// Opens a writer on the `Hot` head `won` this node's seal installed. A wake opens from the `Cold` head it
    /// sealed, with no tail; a failover or planned move opens from the newest root object, with the fenced
    /// segments above it. `writer` is the only capability that appends to the segment `won` names; any refusal
    /// here drops it, which zeroizes its keys.
    pub(super) async fn open(
        &self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, previous: Head, grant: SeatGrant,
    ) -> Result<(Arc<Seat>, Opened)> {
        let Some(segment) = won.value.segment() else {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::OPEN, "A writer opens only on a Hot head"));
        };
        if segment.id != writer.segment().id {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::OPEN, "The seal's writer does not write the segment its head names"));
        }
        rtdb_log::checked_head(&log, &previous)?;
        // The woken segment continues the parked end and chain.
        if let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, .. }) = &previous
            && !match &segment.genesis.predecessor {
                Predecessor::Empty => through.0 == 0,
                Predecessor::Checkpoint(checkpoint) => checkpoint.through == *through && checkpoint.chain == *chain,
                Predecessor::Root { through: from, chain: continued, .. } => from == through && continued == chain,
                Predecessor::Segment { .. } => false,
            }
        {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH, "The woken segment does not continue the parked head's end and chain"));
        }
        let won = match previous {
            cold @ Head::Cold(..) => Won {
                log, writer, version: won.version,
                root: RootImage::of_cold_head(&cold).ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::OPEN, "A Cold head names no root"))?,
                tail: Vec::new(),
            },
            Head::Hot { .. } => {
                let buffers = self.databases.opener().buffers();
                Won::failover(log, writer, buffers.object_store().as_ref(), won).await?
            }
            Head::End { .. } => return Err(Anomaly::from_code(rtdb_cell_records::errors::OPEN, "An ended head has no writer to open")),
        };
        self.open_won(db, won, grant).await
    }

    /// Opens a fresh writer of `db` on `won` under `grant`, answering what it opened on. A roll, a failover or a
    /// move leaves fenced segments below the new one (`won`'s tail): a pending flush cut of another writer's carries
    /// its committed seal, so the new writer covers and drops them as it would its own.
    pub(super) async fn open_won(&self, db: Db, won: Won, grant: SeatGrant) -> Result<(Arc<Seat>, Opened)> {
        let opened = Opened {
            feed_key: won.segment().genesis.feed_key.as_bytes().to_vec(),
            rolled: !won.tail.is_empty(),
        };
        let database = self.databases.writer_database(DatabaseId::from(db.0)).await?;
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
    /// holds it until that writer serves.
    pub async fn roll(&self, db: Db, reopening: Reopening) -> Result<Rolled> {
        let Some(tenancy) = self.residency.get(db) else { return Ok(Rolled::Kept) };
        let Some(Seated { writer_epoch: prior_epoch, grant, seat: serving, kind, .. }) = tenancy.held() else { return Ok(Rolled::Kept) };
        let status = serving.writer().status();
        match decide::reseal(status.needs_reseal, !status.occupancy.holds(prior_epoch)) {
            Reseal::Keep => return Ok(Rolled::Kept),
            Reseal::Drop => {
                self.release(db).await;
                return Ok(Rolled::Released);
            }
            Reseal::Reseal => {}
        }
        let rolled = match serving.writer().roll().await {
            Ok(rolled) => rolled,
            Err(error) => {
                // A roll that failed after installing its fresh segment withdrew its writer (the boundary cut is
                // owed): the seat is vacated, so release it under this turn instead of leaving it to the next hygiene.
                // A roll that failed before any fence keeps its writer, which the next tick rolls again.
                if serving.writer().status().occupancy.releases(prior_epoch) {
                    self.release(db).await;
                }
                return Err(error);
            }
        };
        match rolled {
            Roll::InPlace(_) => return Ok(Rolled::InPlace),
            Roll::NotDue | Roll::Resumed(_) => return Ok(Rolled::Kept),
            Roll::Lost => {
                self.release(db).await;
                return Ok(Rolled::Released);
            }
            Roll::Fenced => {}
        }
        let reopen = reopening();
        let withdrawn = serving.writer().withdraw().await;
        self.release(db).await;
        // No capability to reseal with (an adapter handoff took it, or an earlier withdrawal): the head stays
        // `Hot{me}` with no writer here, which the next wake seals onward.
        let Some(withdrawn) = withdrawn? else { return Ok(Rolled::Released) };
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        let won = match withdrawn.reseal(store.as_ref()).await {
            Ok(won) => won,
            Err(ResealRefused { anomaly, withdrawn: Some(kept) }) => {
                tracing::warn!(target: "rtdb_multi::cell", %db, code = %anomaly.code.name,
                    "A self-seal was refused before any fence; the writer reopens on its segment");
                let head = kept.writer.installed_head().clone();
                Won::failover(kept.log, kept.writer, store.as_ref(), head).await?
            }
            Err(ResealRefused { anomaly, withdrawn: None }) => return Err(anomaly),
        };
        let (serving, opened) = self.open_won(db, won, grant).await?;
        let Role::Writer(WriterEpoch(writer_epoch)) = serving.writer().status().role else {
            // The replay withdrew the writer (an equivocated segment): the next wake seals onward and records it.
            let _ = serving.shutdown().await;
            return Ok(Rolled::Released);
        };
        if self.log(db).scoped_heads.is_some() && writer_epoch != prior_epoch {
            // A self-seal under scoped heads keeps its tenure's writer epoch; never seat a mismatched epoch.
            let _ = serving.shutdown().await;
            return Ok(Rolled::Released);
        }
        if let Err(error) = confirm_opened(db, &self.log(db), &serving, writer_epoch, None).await {
            let _ = serving.shutdown().await;
            return Err(error);
        }
        self.residency.tenancy(db).swap_state(TenancyState::Held(Seated {
            writer_epoch, grant, seat: serving, opened, kind,
        }));
        Ok(Rolled::Reseated(reopen))
    }
}

/// Re-open the head after replay and any annex write, immediately before installing the seat.
/// A wake reports a specific standing revision. A fenced roll only renews the active segment.
async fn confirm_opened(
    db: Db, log: &DatabaseLog, serving: &Seat, epoch: u64, standing: Option<HeadVersion>,
) -> Result<()> {
    let observed = log.observe_head().await.map_err(log_error)?;
    rtdb_log::checked_head(log, &observed.head.value)?;
    if standing.is_some_and(|version| version != observed.head.version)
        || !serving.writer().status().occupancy.holds(epoch)
        || !serving.writer().matches_observed_head(&observed, epoch)
    {
        return Err(head_moved(db, "the writer or standing changed while opening"));
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn opening_cannot_install_a_writer_displaced_twice_at_the_same_position() {
    use logkeeper_contract::SealEnvelope;
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = Db(DatabaseId::from_log_number(19).uuid());
    cell.create(db.0).await;
    let seat = Seat::new(cell.writer(db.0, 1).await);
    let Role::Writer(WriterEpoch(epoch)) = seat.writer().status().role else { panic!("expected writer") };
    let log = cell.logs().observer(db.0);
    let first = log.observe_head().await.unwrap().head;
    confirm_opened(db, &log, &seat, epoch, Some(first.version)).await.unwrap();
    let mut version = first.version;
    for node in [2, 1] {
        let next = cell.logs().database_log(Arc::new(cell.logs().handle(node)), db.0);
        let Sealed::Hot { head, .. } = next.heads.seal(SealEnvelope::new(
            &next.db, version, Next::Hot { checkpoint: None, last_allowed: None },
        )).await.unwrap() else { panic!("expected hot successor") };
        assert_eq!(head.value.recorded(), first.value.recorded());
        version = head.version;
        assert!(confirm_opened(db, &log, &seat, epoch, Some(first.version)).await.is_err());
        assert!(confirm_opened(db, &log, &seat, epoch, None).await.is_err());
    }
}
