//! Ends a declared-lost head and constructs its successor root.

use std::convert::Infallible;

use super::lose_run::{self, Act, Told, Unfinished};
use super::point_run::{self, Below, Found, Point};
use super::*;
use rtdb_effects::plan::drive;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod loss_step;

use loss_step::SealRefusal;

/// The case for the End of a lost head, judged over the one read of it in `current`.
struct LossCase {
    current: HeadObservation,
    /// The hot segment that the loss gives up.
    genesis: logkeeper_contract::SegmentGenesis,
    /// The end of the durable point that survives.
    through: Lsn,
    /// The last masking record that the log is known to hold at its end.
    last_masking: Lsn,
    continued: Continued,
    survivor: rtdb_log::lost_end::Survivor,
    /// The version of `survivor`. The successor goes on from its birth root, so its versions are counted from there.
    start_version: Version,
    /// What the members of the segment before the lost one proved to be gone of it.
    given_up: Option<rtdb_log::lost_end::GivenUp>,
}

/// The End that this node sealed over the head in `current`.
struct SealedLoss {
    head: Versioned<Head>,
    current: HeadObservation,
    genesis: logkeeper_contract::SegmentGenesis,
    given_up: Option<rtdb_log::lost_end::GivenUp>,
}

/// Refuses while the store holds a root at `end`, the end of a segment that a loss would give up. A root object at or below
/// `end` that does not open refuses too: once an older version of the object is put back, it can hold those records.
async fn refuse_stored_end(store: &rtdb_unit_store::unit_store::UnitStore, db: Db, end: Lsn) -> Result<()> {
    let stored = rtdb_fold_persisted::durable_roots::newest_replay_base(store, db.0, Some(end)).await?.undamaged()?;
    if stored.is_some_and(|image| image.through >= end) {
        return Err(Anomaly::from_code(rtdb_writer::errors::LOSS_BOUNDARY_PENDING, format!(
            "{db}: the object store holds a root at {}, the end of the segment before the lost one, so its records are not lost. \
             Nothing was declared; retry", end.0,
        )));
    }
    Ok(())
}

fn hot_genesis(head: &Head) -> Option<&logkeeper_contract::SegmentGenesis> {
    match head {
        Head::Open { genesis, .. } => Some(genesis),
        Head::Sealed { .. } | Head::Ended { .. } => None,
    }
}

/// Why the search below the `hot` segment found no point that a loss can continue.
fn point_refused(
    db: Db, hot: Option<&logkeeper_contract::SegmentGenesis>, unfinished: point_run::Unfinished<RootImage, Checkpoint, Anomaly>,
) -> Anomaly {
    match unfinished {
        point_run::Unfinished::Short { durable, older } => {
            let base = loss_step::frontier(older.map(|end| end.genesis().base.0), hot.map(|genesis| genesis.base.0));
            decide::loss_uncovered(&db.to_string(), db, durable.through, Lsn(base))
        }
        point_run::Unfinished::Unsettled => crate::lifecycle::pool_heads::seal_unsettled(db),
        point_run::Unfinished::Failed(error) => error,
    }
}

/// What the refused seal of a loss tells its caller.
fn loss_refused(db: Db, refusal: Refusal) -> Anomaly {
    match loss_step::seal_refusal(matches!(refusal, Refusal::NotLost), matches!(refusal, Refusal::UnprovenLoss)) {
        // A quorum answered the fence: nothing was lost, and nothing was written. The segment is fenced, and the
        // next wake fails it over as a takeover does.
        SealRefusal::NothingLost => decide::not_lost(&db.to_string(), db),
        // `admit_loss` judged the names over this same head version, so only an answer from a named keeper is left.
        SealRefusal::Contradicted => decide::loss_contradicted(&db.to_string(), db),
        SealRefusal::Other => log_error(refusal),
    }
}

impl Seats {
    /// The head of `db` at `version`, when `evidence` shows its hot segment lost ([`decide::loss`]).
    pub(in crate::lifecycle) async fn admit_loss(
        &self, db: Db, version: u64, successor: Db, evidence: &decide::LossEvidence,
    ) -> Result<HeadObservation> {
        decide::check_loss_evidence(evidence)?;
        let current = self.observe(db).await?.ok_or_else(no_head)?;
        let name = db.to_string();
        let replication = self.log(db).verifier.now().replication();
        match decide::loss(&name, db, &current.head, successor, evidence, replication) {
            Loss::Declare { .. } => {}
            Loss::Declared => return Err(head_moved(db, "reopen the selected loss envelope")),
            Loss::SealedOnward => return Err(decide::not_lost(&name, db)),
            Loss::Refused(refused) => return Err(refused),
        }
        if !loss_step::holds_version(current.head.version.0, version) {
            return Err(head_moved(db, format!("expected version {version}, found {}", current.head.version.0)));
        }
        Ok(current)
    }

    /// Declares `db`'s `Open` head at `version` lost to `successor` (already born from `db`'s newest durable
    /// root): `Ended{Lost{successor}}` sealed without a quorum fence, over the operator's `evidence`. Logkeeper
    /// waits out the lost writer's head lease before the End. A head sealed onward by a quorum lost nothing and refuses
    /// [`rtdb_cell_registers::errors::LOSS_REFUTED`]; a retry that finds the loss sealed to `successor` answers it.
    pub(in crate::lifecycle) async fn declare_lost(&self, db: Db, version: u64, order: Box<crate::lifecycle::acts::LossOrder>) -> Result<SealOutcome> {
        let order = &*order;
        let port = |act| async move {
            Ok::<_, Infallible>(self.lose_act(db, order, act).await.unwrap_or_else(Told::Failed))
        };
        let Ok(end) = drive(lose_run::begin(version), port).await;
        end.map_err(|unfinished| match unfinished {
            Unfinished::Unsettled => crate::lifecycle::pool_heads::seal_unsettled(db),
            Unfinished::Failed(error) => error,
        })
    }

    /// The case for the End of `order` over the head at `version`, and whether it also gives up records of the segment before
    /// the lost one.
    async fn judge_loss(&self, db: Db, version: u64, order: &crate::lifecycle::acts::LossOrder) -> Result<(LossCase, bool)> {
        let successor = order.successor;
        let current = self.admit_loss(db, version, successor, &order.evidence).await?;
        rtdb_log::head_annex::HeadAnnex::decode(&current.head.annex).ok_or_else(|| log_error(Refusal::Corrupted))?;
        let (durable, given_up) = self.loss_durable(db, &current).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::LOSS_DURABLE, format!("{db} has a loss successor but no durable point")))?;
        let gives_up = given_up.is_some();
        let end = given_up.as_ref().map(|end| end.through);
        let given_up = given_up
            .map(|end| rtdb_log::proven_root::RootedCheckpoint::rootless(end).ok_or_else(|| log_error(Refusal::InvalidBasis)))
            .transpose()?;
        // The successor was born from its own read of the durable point. An End over another point would leave a
        // successor whose first seat always refuses, so nothing is declared. Its head and its root are read back here: the
        // End names a successor that stands, whatever stopped an earlier call between its birth and this one.
        let born = self.observe(successor).await?.ok_or_else(no_head)?;
        let roots = self.databases.opener().parent_roots();
        let birth = match &born.head.value {
            Head::Sealed { .. } => roots.image_of_head(&self.log(successor).db, &born.head).await?,
            Head::Open { .. } | Head::Ended { .. } => None,
        };
        let proven = decide::ProvenPoint::read(roots.as_ref(), &durable.basis).await?;
        let named = rtdb_log::succession::Successor { pool: self.own.scope.pool.clone(), db: successor.0 };
        let continued = birth.and_then(|birth| {
            let continued = Continued::of(db, named, proven, given_up, &birth.basis)?;
            Some((continued, rtdb_log::lost_end::Survivor::of(&birth.basis)?, birth))
        });
        let Some((continued, survivor, birth)) = continued else {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::LOSS_DURABLE, format!(
                "{db}'s durable point is not the one its loss successor {successor} was born from; nothing was declared, \
                 declare the loss again under a new retry key",
            )));
        };
        let start_version = birth.decode()?.version_line()?.version(birth.through)?;
        // Nobody can tell whether the records that are given up below the lost segment masked any.
        let last_masking = end.unwrap_or(durable.last_masking);
        let Head::Open { genesis, .. } = &current.head.value else {
            return Err(head_moved(db, "a declared loss needs the hot segment it gives up"));
        };
        let genesis = genesis.clone();
        Ok((LossCase { current, genesis, through: durable.through, last_masking, continued, survivor, start_version, given_up: None }, gives_up))
    }

    /// Carries out one act of the seal of `order`. An error says nothing of whether a write landed.
    async fn lose_act(
        &self, db: Db, order: &crate::lifecycle::acts::LossOrder, act: Act<Box<LossCase>, Box<SealedLoss>>,
    ) -> Result<Told<Box<LossCase>, Box<SealedLoss>, SealOutcome, Anomaly>> {
        Ok(match act {
            Act::Judge { over } => {
                let (case, gives_up) = self.judge_loss(db, over, order).await?;
                Told::Judged { case: Box::new(case), gives_up }
            }
            // The loss vacates this pool's route while the lost segment, and what the durable point does not cover, stay on
            // this pool's keepers under live keys. The hold comes first, so the pool cannot retire in between. A refused
            // loss leaves a hold that ends once the database has left or ended here.
            Act::Hold => {
                self.records.hold_pool_segments(&self.pool, db).await?;
                Told::Held
            }
            // A member can have come back since the birth, so all of them are asked again, right before the seal.
            // The seal waits out the lost writer's lease, so the head register asks them once more right before its write.
            Act::Account { mut case, .. } => {
                let given_up = self.give_up_replaced(db, &case.current, &case.genesis, case.through, &order.evidence).await?;
                case.given_up = Some(given_up);
                Told::Accounted(case)
            }
            Act::Seal { over, case } => self.seal_loss(db, order, over, *case).await?,
            Act::Release => {
                self.release(db).await;
                Told::Released
            }
            // The End carries Logkeeper's certificate of the fence round: it must be of the segment and the head
            // version admitted here, under the operator's names (X-4 only for those names).
            Act::Certify(ended) => self.certify_loss(db, order, *ended)?,
            Act::Arm => {
                self.arm_lost_collection(db).await?;
                Told::Armed
            }
        })
    }

    async fn seal_loss(
        &self, db: Db, order: &crate::lifecycle::acts::LossOrder, over: u64, case: LossCase,
    ) -> Result<Told<Box<LossCase>, Box<SealedLoss>, SealOutcome, Anomaly>> {
        let LossCase { current, genesis, last_masking, continued, survivor, start_version, given_up, .. } = case;
        let segment = rtdb_log::lost_end::LostSegment::of(&genesis);
        let ending = decide::lost(&order.evidence, continued);
        let envelope = crate::lifecycle::pool_heads::encode_terminal(&crate::lifecycle::pool_heads::PreparedTerminal::Loss {
            predecessor: over,
            database: db,
            cut: ParkedCut {
                head_version: over,
                head_position: current.head.value.recorded().0,
                time_micros: current.cut.time_micros,
                frame_digest: current.cut.frame_digest,
            },
            order: Box::new(order.clone()),
            segment,
            start_version,
            survivor,
            given_up: given_up.clone(),
        })?;
        let sealed = crate::lifecycle::pool_heads::seal_end(&self.log(db), db, current.head.version, ending, last_masking, envelope, None).await?;
        Ok(match sealed {
            Ok(head) => Told::Landed(Box::new(SealedLoss { head, current, genesis, given_up })),
            Err(refusal) => Told::Refused(loss_refused(db, refusal)),
        })
    }

    fn certify_loss(
        &self, db: Db, order: &crate::lifecycle::acts::LossOrder, ended: SealedLoss,
    ) -> Result<Told<Box<LossCase>, Box<SealedLoss>, SealOutcome, Anomaly>> {
        let SealedLoss { head, current, genesis, given_up } = ended;
        decide::certified_loss(
            &db.to_string(), db, &head.value, &genesis, current.head.version, &order.evidence,
            self.log(db).verifier.as_ref(),
        )?;
        if let Some(given_up) = &given_up {
            tracing::warn!(target: "rtdb_multi::cell", %db, ?given_up,
                "A declared loss gave up acknowledged records of the segment before the lost one");
        }
        Ok(Told::Certified(SealOutcome::Sealed {
            version: head.version.0, lsn: head.value.recorded().0, writer_epoch: current.writer_epoch.0,
        }))
    }

    /// What a declared loss of `db` over the `observed` head continues: `db`'s durable point ([`Self::durable`]),
    /// judged by [`point_run`] against the hot segment before any successor root or seal. When the point ends
    /// below that segment's frontier and the segment continues one a quorum sealed, its writer died before it
    /// published its boundary root. The point is then recovered from sealed evidence alone
    /// ([`Self::recover_boundary`]) and read again, so the loss discards only the hot segment's records. When the
    /// segment continues a parked root instead, the park and the wake both stopped before they registered it: the
    /// checkpoint the genesis names is the evidence that the head published it, and it is registered from that.
    ///
    /// The sealed segment can be lost too. When its keepers gave the recovery nothing, the point stays below the frontier,
    /// and the answer holds the end that the hot genesis records for that segment. The point must then cover everything below
    /// that segment, or the loss is refused: nobody asks the keepers of an older one. That proves no loss yet: the caller must
    /// pass [`Self::give_up_replaced`] before it acts on it. The End is then sealed there, without a root. The recovery runs
    /// first each time, so a member that answers with the records keeps them, whatever the operator named. Every other
    /// failure of the recovery is the answer: nothing changed, and the operator repeats the call.
    async fn loss_durable(
        &self, db: Db, observed: &HeadObservation,
    ) -> Result<Option<(RootImage, Option<Checkpoint>)>> {
        let hot = hot_genesis(&observed.head.value);
        let below = match hot.map(|genesis| (genesis, &genesis.predecessor)) {
            Some((genesis, Predecessor::Segment { .. })) => Below::Sealed(genesis.replaced_end()),
            Some((_, Predecessor::Checkpoint(_))) => Below::Parked,
            Some((_, Predecessor::Empty { .. })) | None => Below::Nothing,
        };
        let port = |act| async move {
            Ok::<_, Infallible>(self.point_act(db, observed, hot, act).await.unwrap_or_else(point_run::Told::Failed))
        };
        let Ok(end) = drive(point_run::begin(below), port).await;
        match end {
            Ok(None) => Ok(None),
            Ok(Some(Found::Whole(durable))) => Ok(Some((durable, None))),
            Ok(Some(Found::GivenUp { durable, end })) => Ok(Some((durable, Some(end)))),
            Err(unfinished) => Err(point_refused(db, hot, unfinished)),
        }
    }

    /// Carries out one act of the search for the point below the `hot` segment.
    async fn point_act(
        &self, db: Db, observed: &HeadObservation, hot: Option<&logkeeper_contract::SegmentGenesis>, act: point_run::Act,
    ) -> Result<point_run::Told<RootImage, Anomaly>> {
        Ok(match act {
            point_run::Act::Read => {
                let older = hot.and_then(|genesis| genesis.replaced_end()).map(|end| end.genesis().base);
                point_run::Told::Point(self.durable(db).await?.map(|durable| {
                    let point = decide::point_of(&durable.basis);
                    Point {
                        reaches: decide::loss_covers(&point, hot.map(|genesis| genesis.base)),
                        reaches_older: decide::loss_covers(&point, older),
                        durable,
                    }
                }))
            }
            point_run::Act::Recover => match self.recover_boundary(db, observed).await {
                Ok(()) => point_run::Told::Recovered,
                Err(error) if decide::keepers_gave_nothing(&error) => point_run::Told::GaveNothing(error),
                Err(error) => return Err(error),
            },
            point_run::Act::Register => {
                let Some(Predecessor::Checkpoint(parked)) = hot.map(|genesis| &genesis.predecessor) else {
                    return Err(head_moved(db, "the hot segment continues no parked root"));
                };
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::register_woken_root(
                    buffers.object_store().as_ref(), db.0, observed.authority(), parked,
                ).await?;
                point_run::Told::Registered
            }
        })
    }

    /// Proves that nothing holds the records of the segment before the lost one above `surviving`, or refuses. The head, the
    /// object store and the key home must answer first, so an outage of one of them never reads as a loss. The store must
    /// hold no root at the segment's end, not even one that nobody published. Then every member is asked
    /// ([`rtdb_log::DatabaseLog::account_replaced`]).
    async fn give_up_replaced(
        &self, db: Db, observed: &HeadObservation, hot: &logkeeper_contract::SegmentGenesis, surviving: Lsn, evidence: &decide::LossEvidence,
    ) -> Result<rtdb_log::lost_end::GivenUp> {
        if !evidence.names_members_of(&hot.predecessor) { return Err(decide::replaced_misnamed(db, &hot.predecessor)); }
        let log = self.log(db);
        let (Predecessor::Segment { header, .. }, Some(end)) = (&hot.predecessor, hot.replaced_end()) else {
            return Err(head_moved(db, "only a segment that replaced another one can give that one up"));
        };
        let current = self.observe(db).await?.ok_or_else(no_head)?;
        if current.head.version != observed.head.version {
            return Err(head_moved(db, "the head moved while the loss was judged"));
        }
        if let rtdb_log::SegmentKeyState::Inaccessible(refusal) = log.segment_key_state(&log_address::database(&header.log_ref)?, header.id()).await {
            return Err(log_error(refusal));
        }
        let buffers = self.databases.opener().buffers();
        refuse_stored_end(buffers.object_store().as_ref(), db, end.through).await?;
        let from = loss_step::first_given_up(surviving.0).map(Lsn).ok_or_else(|| log_error(Refusal::Exhausted))?;
        log.account_replaced(hot, from, evidence).await?.map_err(|waits| decide::replaced_stands(db, &waits))
    }

    /// Writerless recovery (Logkeeper SPEC §4 WB1–WB4): derives and publishes `db`'s boundary checkpoint at the end of
    /// the sealed segment the `observed` hot segment continues, from that segment's live keepers and the fence the hot
    /// genesis carries, with no writer of the hot segment. The successor's birth runs it, before the End of the loss. Refused
    /// with no root object written when the evidence is ambiguous or the sealed keepers do not answer.
    async fn recover_boundary(&self, db: Db, observed: &HeadObservation) -> Result<()> {
        let checkpoint = self.databases.opener()
            .writerless_boundary(self.log(db), observed).await?;
        tracing::warn!(target: "rtdb_multi::cell", %db, through = checkpoint.through.0,
            "A declared loss recovered the lost database's boundary checkpoint from its sealed predecessor, with no writer");
        Ok(())
    }

    /// The deadline roots of a successor born on the birth root of a `lost` that never published one of its own. A
    /// regional replacement began with the deadlines its image carried, so its successor takes them on. One created empty
    /// had none. The child of a fork is born on that fork's basis and takes them there.
    pub(super) async fn unflushed_loss_deadlines(
        &self, lost: Db, successor: Db, root: &Bytes,
    ) -> Result<rtdb_history::row_deadline::RowDeadlineRoots> {
        use rtdb_history::row_deadline::RowDeadlineRoots;

        let ColdRoot::Imported(imported) = ColdRoot::decode(root)? else { return Ok(RowDeadlineRoots::default()) };
        let storage = self.databases.opener();
        let Some(deadlines) = storage.row_deadline_store() else { return Ok(RowDeadlineRoots::default()) };
        let log = self.log(lost);
        let observed = log.head().await.map_err(log_error)?;
        let slots = log.lost_deadline_slots(&observed, None).await.map_err(log_error)?;
        let inherited = rtdb_row_deadline_store::RowDeadlineIndex::new(deadlines, &storage.settings().memory, log.db.cell.as_str(), lost)
            // It never registered a root, so nothing was ever trimmed.
            .inherited(RowDeadlineRoots { slots, fired: None }, imported.birth_version(), imported.birth_version()).await?;
        crate::lifecycle::birth_deadlines::stage_imported(storage, self.cell.as_str(), successor, &imported, root, &inherited).await
    }

    /// The cut that `successor` shares with the lost database that it continues. The version is the one its lineage register
    /// was given before its birth root, and the time is that of the root. Neither is written again while the successor
    /// exists, so every call that finishes the loss reads the same cut. Its head would not do: the first writer, a restore
    /// or a move replaces that. `None` for a database that continues none, or whose disposal deleted the two.
    pub(in crate::lifecycle) async fn surviving_cut(&self, successor: Db) -> Result<Option<rtdb_cell_registers::records::SurvivingCut>> {
        use rtdb_cell_registers::records::SurvivingCut;
        use rtdb_lineage::lineage::{Birth, lineage};

        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        let born_of = lineage(store.as_ref(), successor.0).await?.born_of;
        let Some(parent) = born_of.filter(|parent| parent.birth == Birth::DeclaredLoss) else { return Ok(None) };
        if parent.source_through == 0 { return Ok(Some(SurvivingCut::at(0, None))); }
        let Some(birth) = rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), successor.0).await? else { return Ok(None) };
        let time_micros = rtdb_fold_persisted::durable_roots::cold_root_time(&birth.root)?;
        Ok(Some(SurvivingCut::at(parent.source_through, time_micros)))
    }

    /// The declared-loss successor inherits the lost database's newest durable checkpoint or its birth root, which
    /// reaches every position a quorum sealed, recovered without a writer when none published it, unless `evidence` gives
    /// the segment before the lost one up too ([`Self::loss_durable`]). The hot segment above that cut can be unavailable.
    ///
    /// The successor is born before the loss is sealed. So a database that has ended already was dropped, sealed or lost to
    /// another order meanwhile, and nothing continues it from here.
    pub(super) async fn loss_successor_root(
        &self, lost: Db, successor: Db, evidence: &decide::LossEvidence, custody_edep: Option<u64>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<RootImage> {
        let observed = self.observe(lost).await?.ok_or_else(no_head)?;
        if matches!(&observed.head.value, Head::Ended { .. }) {
            return Err(Anomaly::gone(format!("{lost} has ended")));
        }
        let (durable, given_up) = self.loss_durable(lost, &observed).await?
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::LOSS_DURABLE_PENDING, format!("{lost} has no durable point a successor can continue; retry")))?;
        if let (Some(_), Head::Open { genesis, .. }) = (&given_up, &observed.head.value) {
            self.give_up_replaced(lost, &observed, genesis, durable.through, evidence).await?;
        }
        let lost_log = self.own.database(lost.0);
        let witnessed = rtdb_log::KeeperTime::new(&lost_log).witness().await?;
        let cold = match durable.basis.own_checkpoint() {
            Some(checkpoint) => {
                self.databases.reader_database(DatabaseId::from(lost.0)).await?.fork_lost(&lost_log, checkpoint, successor.0, witnessed.upper(), custody_edep, terms).await?
            }
            None => {
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::put_unflushed_loss_successor(buffers.object_store().as_ref(), lost.0, successor.0, witnessed, custody_edep).await?
            }
        };
        // A birth root carries the lost database's own terms, which its birth record gives as well.
        let root = cold.decode()?;
        if !loss_step::terms_stand(root.terms().map(|told| told == terms)) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::STATEMENT_UNRECORDED, format!("{lost}: its birth root and its birth record state differently")));
        }
        Ok(cold)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// Nobody published the object at the end of the replaced segment, and it does not open. The birth root below it is no sign
    /// that nothing is stored.
    #[tokio::test]
    async fn a_damaged_root_at_the_end_of_a_replaced_segment_is_no_loss() {
        use rtdb_fold_persisted::{durable_roots::{ColdImage, put_birth_root, root_key}, meta::DEFAULT_HISTORY_WINDOW};

        let db = Db(uuid::Uuid::from_u128(1));
        let store = rtdb_unit_store::memory::writer();
        let terms = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
        put_birth_root(store.as_ref(), db.0, &ColdImage::empty(DEFAULT_HISTORY_WINDOW, terms).unwrap(), None).await.unwrap();
        refuse_stored_end(store.as_ref(), db, Lsn(7)).await.unwrap();

        let damaged = root_key(db.0, Lsn(7), 1, [8; 32], b"whole").unwrap();
        store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
        let refused = refuse_stored_end(store.as_ref(), db, Lsn(7)).await.unwrap_err();
        assert_ne!(refused.code, rtdb_writer::errors::LOSS_BOUNDARY_PENDING, "the object does not open: {refused}");
        refuse_stored_end(store.as_ref(), db, Lsn(6)).await.unwrap();
    }

    /// Commits one row, which no root covers.
    pub(in crate::lifecycle::seats) async fn acknowledge(writer: &rtdb_writer::WriterHandle) {
        use rtdb_tx::transact::{Cell as Written, Effects, GuardedWrite, Row, RowEffect, Window};
        use {rtdb_value::{id::{EntityId, TableRef}, value::Value}, rtdb_domain::retry_identity::RetryIdentity};

        writer.transact(GuardedWrite {
            key: RetryIdentity::perpetual([1; 16]).unwrap(),
            require: vec![], window: Window::default(), requires: vec![], guards: vec![],
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(1), valid: None,
                    cells: [("note".into(), Written::Value(Value::Utf8("acknowledged".into())))].into(),
                }],
                if_absent: false,
            }]),
            otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None,
            client_admission_tag: None, write_admission: None, anchor: Default::default(),
        }.into()).await.unwrap();
    }

    /// Puts an empty segment over the Open head of `db` that no writer opens.
    async fn replace_unopened(seats: &Seats, log: &DatabaseLog, db: Db) -> HeadObservation {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let hot = log.observe_head().await.unwrap();
                let Head::Open { writer, .. } = &hot.head.value else { panic!("the head is Hot") };
                let permit = Permit::Absent { version: hot.head.version.0, writer: *writer };
                let standing = Standing::read_live(log, &hot.head).await.unwrap();
                if seats.seal_unopened(db, hot.head.version.0, permit, &standing).await.is_ok() {
                    return log.observe_head().await.unwrap();
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("the seal lands once the writer is silent")
    }

    /// The first segment holds a commit, the second is empty, and the third is the Open one. Every keeper lost its store, and only
    /// the members of the second would be asked.
    #[tokio::test]
    async fn a_loss_is_refused_while_no_root_covers_the_segment_below_the_replaced_one() {
        use crate::test_support::hosted_cell::HostedCell;
        use super::super::movement::tests::TestDatabases;

        let cell = HostedCell::new(Arc::new(|| Timestamp(10))).with_scoped_heads();
        let db = Db(uuid::Uuid::from_u128(0x70b));
        cell.create(db.0).await;
        let writer = cell.writer(db.0, 1).await;
        acknowledge(&writer).await;
        drop(writer);
        let log = cell.logs().observer(db.0);
        let seats = Seats::new(SeatsParts {
            cell: Cell::new("cell"), pool: Pool::new("pool"), node: NodeId::new("node-2"), me: [2; 32],
            own: cell.logs().observer_pool(), databases: Arc::new(TestDatabases::of(&cell)),
            registers: DueStore::in_memory(), residency: Arc::new(Residency::new(8, 4)),
        });
        replace_unopened(&seats, &log, db).await;
        let hot = replace_unopened(&seats, &log, db).await;
        let Head::Open { genesis, .. } = &hot.head.value else { panic!("the head is Hot") };
        let replaced = genesis.replaced_end().expect("the hot segment replaced another");
        assert!(replaced.genesis().base > Lsn(1), "the oldest segment holds the commit");
        let durable = seats.durable(db).await.unwrap().expect("the birth root");
        assert!(!decide::point_of(&durable.basis).covers(replaced.genesis().base), "no root holds the commit");
        cell.logs().replace_keepers(1);

        let refused = seats.loss_durable(db, &hot).await.err().expect("nobody asked about the oldest segment");
        assert_eq!(refused.code, rtdb_cell_registers::errors::LOSS_UNCOVERED, "{refused}");
        assert_eq!(log.observe_head().await.unwrap().head, hot.head, "nothing was declared");
    }
}
