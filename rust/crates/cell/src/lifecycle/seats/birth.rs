//! Seals the initial cold head and records its birth.

use std::convert::Infallible;

use rtdb_effects::plan::drive;
use rtdb_history::succession::Succession;

use super::*;
use crate::lifecycle::OwnWrite;

#[path = "birth_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_step;
use birth_step::{BirthKind, Descent};

/// One attempt of [`Seats::birth`].
#[derive(Clone, Copy)]
struct Bearing<'a> {
    db: Db,
    plan: &'a crate::lifecycle::acts::BirthPlan,
    terms: rtdb_history::lineage::BirthTerms,
    admission: crate::lifecycle::acts::BirthAdmission,
    succession: Option<Succession>,
}

/// The fork edge of an attempt. A database that starts empty has none.
type Edge = Option<super::fork::ArmedForkEdge>;
type BearAct = bear_run::Act<Edge, (Bytes, RootBasis)>;
type BearTold = bear_run::Told<Edge, (Bytes, RootBasis), HeadObservation, Anomaly>;

/// What the birth of `plan` starts from.
fn kind_of(plan: &crate::lifecycle::acts::BirthPlan) -> BirthKind {
    use crate::lifecycle::acts::BirthPlan;
    match plan {
        BirthPlan::Created { .. } => BirthKind::Created,
        BirthPlan::Forked { .. } => BirthKind::Forked,
        BirthPlan::LossSuccessor { .. } => BirthKind::LossSuccessor,
    }
}

/// How the lineage says that a database came from its parent.
fn descent_of(birth: &rtdb_lineage::lineage::Birth) -> Descent {
    use rtdb_lineage::lineage::Birth;
    match birth {
        Birth::Fork { .. } => Descent::Fork,
        Birth::BitemporalFork { .. } => Descent::BitemporalFork,
        Birth::DeclaredLoss => Descent::DeclaredLoss,
    }
}

/// What an act behind the open edge told: `said` of its answer, or why it goes no further.
fn told<T>(edge: Edge, answer: Result<T>, said: impl FnOnce(Edge, T) -> BearTold) -> BearTold {
    match answer {
        Ok(answer) => said(edge, answer),
        Err(why) => bear_run::Told::Refused { edge, why },
    }
}

/// What a caller hears of an attempt that bore nothing.
pub(super) fn bore_nothing(db: Db, why: bear_run::Unborn<Anomaly>) -> Anomaly {
    match why {
        bear_run::Unborn::Failed(error) => error,
        bear_run::Unborn::Odd => Anomaly::from_code(
            rtdb_cell_records::errors::ACT_ANSWER, format!("{db}: an act of the birth was answered as another one"),
        ),
    }
}

impl Seats {
    pub(super) async fn birth_origin(&self, db: Db) -> Result<Option<rtdb_log::scoped_head::BirthOrigin>> {
        use rtdb_log::scoped_head::BirthOrigin;
        use rtdb_lineage::lineage::lineage;

        let buffers = self.databases.opener().buffers();
        let manifest = lineage(buffers.object_store().as_ref(), db.0).await?;
        if let Some(parent) = manifest.born_of {
            let lost = birth_step::succeeds_loss(descent_of(&parent.birth));
            return Ok(Some(if lost { BirthOrigin::DeclaredLoss(parent.database) } else { BirthOrigin::Fork(parent.database) }));
        }
        // A regional replacement's source was never born in this storage domain, so no manifest names it: its imported
        // birth root does.
        Ok(self.imported_birth(db.0).await?.map(|imported| BirthOrigin::DeclaredLoss(imported.predecessor())))
    }

    /// `db`'s imported birth root, when it was born a regional replacement or an in-Cell successor of one.
    pub(super) async fn imported_birth(&self, db: uuid::Uuid) -> Result<Option<rtdb_fold_persisted::durable_roots::ImportedRoot>> {
        let store = self.databases.opener().store();
        let Some(birth) = rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), db).await? else { return Ok(None) };
        Ok(match birth.decode()? {
            ColdRoot::Imported(imported) => Some(imported),
            _ => None,
        })
    }

    /// Rejects an id whose disposal was ever admitted, or an existing birth root, during a fresh claim.
    pub async fn require_unused_media(&self, db: Db) -> Result<()> {
        let name = db.to_string();
        let storage = self.databases.opener();
        if storage.disposal_admitted(db.0).await? {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{name} is disposed")));
        }
        if storage.newest_root(db.0).await?.is_some() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, format!("{name} has a birth root")));
        }
        Ok(())
    }

    /// Publishes a cold head create-only, whose birth signs `terms`, and settles a replay against the occupying head.
    pub async fn birth(
        &self, db: Db, plan: &crate::lifecycle::acts::BirthPlan, terms: rtdb_history::lineage::BirthTerms,
        admission: crate::lifecycle::acts::BirthAdmission,
    ) -> Result<crate::lifecycle::acts::Born> {
        use crate::lifecycle::acts::{BirthAdmission, BirthPlan};
        if let BirthPlan::Created { founder, .. } = plan {
            founder.require_birth(&self.cell, db, &self.pool)?;
        }
        if admission == BirthAdmission::Fresh {
            self.require_unused_media(db).await?;
        } else if self.databases.opener().disposal_admitted(db.0).await? {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{db} is disposed")));
        }
        let succession = plan.succession();
        let bearing = Bearing { db, plan, terms, admission, succession };
        let port = |act| async move {
            Ok::<_, Infallible>(self.bear_act(bearing, act).await.unwrap_or_else(bear_run::Told::Failed))
        };
        let Ok(end) = drive(bear_run::begin(false), port).await;
        let born = end.map_err(|why| bore_nothing(db, why))?;
        let born = self.born(db, born, succession).await?;
        if !birth_step::records_loss_cut(kind_of(plan)) { return Ok(born); }
        let surviving = self.surviving_cut(db).await?;
        Ok(crate::lifecycle::acts::Born { loss_cut: Some(rtdb_cell_records::records::LossRecord::decided(db, surviving)), ..born })
    }

    /// Carries out one act of [`Self::birth`]. An error says that a head can stand, and the edge stays with its timer.
    async fn bear_act(&self, bearing: Bearing<'_>, act: BearAct) -> Result<BearTold> {
        use bear_run::{Act, Told};
        Ok(match act {
            Act::Open => Told::Opened(self.open_edge(bearing).await?),
            Act::Write(edge) => told(edge, self.write_birth(bearing).await, Told::Written),
            Act::Found(edge, image) => told(edge, self.found_birth(bearing, image).await?, Told::Founded),
            Act::Settle(edge) => {
                if let Some(edge) = &edge { self.settle_fork_edge(edge, birth_step::collects_parent(kind_of(bearing.plan))).await; }
                Told::Settled
            }
            Act::GiveUp(edge) => {
                if let Some(edge) = &edge { self.abort_fork_edge(edge).await; }
                Told::GivenUp
            }
            // The caller has the record and the timer of this birth. The write of the image judges its parent.
            Act::Arm | Act::AskPool | Act::Judge(_) | Act::Record(_) => Told::Odd,
        })
    }

    /// Opens the edge on the parent that the birth of `bearing` names.
    async fn open_edge(&self, Bearing { db, plan, .. }: Bearing<'_>) -> Result<Edge> {
        use crate::lifecycle::acts::BirthPlan;
        Ok(match plan {
            BirthPlan::Created { .. } => None,
            BirthPlan::Forked { parent, .. } => Some(self.arm_fork_edge(parent.db(), db, false).await?),
            BirthPlan::LossSuccessor { lost, .. } => Some(self.arm_fork_edge(lost.db(), db, true).await?),
        })
    }

    /// Writes the birth image of `bearing`.
    async fn write_birth(&self, bearing: Bearing<'_>) -> Result<(Bytes, RootBasis)> {
        use crate::lifecycle::acts::BirthPlan;
        let Bearing { db, plan, terms, .. } = bearing;
        match plan {
            BirthPlan::Created { window, census, lineage_policy, custody_edep, .. } => {
                let cold = RootImage::empty_birth(*window, census.clone(), *lineage_policy, terms)?.with_birth_custody_edep(*custody_edep)?;
                // Before the head: a failover finds the birth window only in this object.
                let buffers = self.databases.opener().buffers();
                rtdb_fold_persisted::durable_roots::put_birth_root(buffers.object_store().as_ref(), db.0, &cold, None).await?;
                Ok((cold.root, RootBasis::Empty))
            }
            BirthPlan::Forked { parent, cut_position, filter, window, custody_edep, kept_by } => {
                self.fork_root(parent.db(), db, *cut_position, filter.as_ref(), *window, *custody_edep, terms, *kept_by).await
            }
            BirthPlan::LossSuccessor { lost, evidence, custody_edep, .. } =>
                self.loss_successor_root(lost.db(), db, evidence, *custody_edep, terms).await,
        }
    }

    /// Creates the cold head over the birth image. A replay finds the head that stands. The inner error says that this
    /// attempt bears nothing, and the outer one that the head was not read.
    async fn found_birth(&self, bearing: Bearing<'_>, (root, basis): (Bytes, RootBasis)) -> Result<Result<HeadObservation>> {
        let Bearing { db, succession, .. } = bearing;
        let log = self.log(db);
        let created = async {
            match basis {
                RootBasis::Empty => {
                    let deadlines = self.empty_birth_deadlines(bearing, root.clone()).await?;
                    Ok(log.create_with_deadlines(root, unpublished(&log, deadlines)?).ours().await)
                }
                basis => {
                    // A database created empty has no basis to be a fork of.
                    let succession = succession.ok_or_else(|| log_error(Refusal::Corrupted))?;
                    let registered = self.registered_fork_image(db, &root, &basis).await?;
                    let folded = self.fold_fork_birth(&registered).await?;
                    self.arm_filtered_birth_erasures(&registered, &folded).await?;
                    rtdb_cell_records::fences::FenceEnrollments::new(self.registers.directory().shared().objects().clone(), self.cell.clone())
                        .enroll_birth(DatabaseId::from_uuid(db.0), folded.fence_floors()).await?;
                    let deadlines = self.birth_deadline_roots(&registered, &folded, succession).await?;
                    let image = registered.image();
                    Ok(log.adopt_fork_with_deadlines(image.root.clone(), image.basis.clone(), unpublished(&log, deadlines)?).ours().await)
                }
            }
        }.await;
        self.founded(bearing, created).await
    }

    /// The deadlines of a birth over no files. The successor of a loss takes those that its lost database had not flushed.
    async fn empty_birth_deadlines(
        &self, Bearing { db, plan, .. }: Bearing<'_>, root: Bytes,
    ) -> Result<rtdb_log::deadline::RowDeadlineRoots> {
        use crate::lifecycle::acts::BirthPlan;
        Ok(match plan {
            BirthPlan::LossSuccessor { lost, .. } => self.unflushed_loss_deadlines(lost.db(), db, &root).await?,
            BirthPlan::Created { .. } | BirthPlan::Forked { .. } => rtdb_log::deadline::RowDeadlineRoots::default(),
        })
    }

    /// The head that stands once the log answered `created`. The errors are those of [`Self::found_birth`].
    async fn founded<T>(
        &self, Bearing { db, admission, .. }: Bearing<'_>, created: Result<std::result::Result<T, WriteError>>,
    ) -> Result<Result<HeadObservation>> {
        use crate::lifecycle::acts::BirthAdmission;
        Ok(match created {
            Err(why) => Err(why),
            Ok(Ok(_)) => Ok(self.observe(db).await?.ok_or_else(|| log_error(Refusal::Corrupted))?),
            Ok(Err(WriteError::Definite(Refusal::Exists))) => {
                let existing = self.observe(db).await?.ok_or_else(|| log_error(Refusal::Corrupted))?;
                if admission == BirthAdmission::Fresh || matches!(existing.head.value, Head::End { .. }) {
                    Err(decide::claim_refused(&db.to_string(), db, &existing.head.value))
                } else {
                    // The record of the id and the birth root were compared before, so the head is this order's own.
                    crate::lifecycle::may_stand();
                    Ok(existing)
                }
            }
            Ok(Err(error)) => Err(write_error(error)),
        })
    }

    /// Arms a durable `DueKind::Unbound` timer before a birth begins, with a keeper-witnessed expiry deadline so an
    /// abandoned admitted birth (whether or not its head was created) is fenced unborn or dropped and disposed.
    pub(crate) async fn arm_unbound_birth(&self, db: Db) -> Result<rtdb_cell_due::due_queue::ArmedTimer> {
        const UNBOUND_BIRTH_BOUND: std::time::Duration = super::BIRTH_BOUND;

        let hi = self.fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.hi_micros();
        let expires_at = birth_step::expires_at(hi, birth_step::bound_micros(UNBOUND_BIRTH_BOUND.as_micros()));
        let wall = birth_step::since_epoch(self.databases.opener().settings().wall.now().as_millis());
        let at = super::fork::cleanup_at(wall, hi, UNBOUND_BIRTH_BOUND);
        self.registers.timers().arm_unbound(&self.pool, at, db, self.node.as_str(), &expires_at.to_string()).await
    }

    pub(crate) async fn clear_unbound_birth(&self, armed: &rtdb_cell_due::due_queue::ArmedTimer) -> Result<()> {
        let _ = self.registers.timers().clear_armed(armed).await;
        Ok(())
    }

    /// Arms `DueKind::Dispose` for a database whose head slot is durably fenced `RetiredUnborn`, so storage disposal
    /// sweeps its birth object, unlinks its lineage entry, and releases its parent's birth reference. An attempt that still
    /// runs learns of the fence only at its head, after it wrote its birth root, and the disposal clears its timer. So
    /// `DueKind::LateBirth` is armed first, which no disposal clears.
    pub(crate) async fn arm_unborn_disposal(&self, db: Db) -> Result<()> {
        arm_late_birth(&self.registers, &self.own, self.databases.opener(), &self.pool, self.node.as_str(), db).await?;
        self.arm_disposal(db).await
    }

    /// Asks for a collection pass over the lost `db` at once. The pass frees the fence slot of its family, and until then its
    /// successor may be refused every write. A loss derives no due of its own, so nothing else asks that early.
    pub(crate) async fn arm_lost_collection(&self, db: Db) -> Result<()> {
        let marker = DueMarker::of_db(self.pool.clone(), 0, DueKind::Collect, db);
        self.registers.timers().arm(&marker, self.node.as_str()).await
    }

    pub(in crate::lifecycle) async fn arm_disposal(&self, db: Db) -> Result<()> {
        let marker = DueMarker::of_db(self.pool.clone(), 0, DueKind::Dispose, db);
        self.registers.timers().arm(&marker, self.node.as_str()).await
    }

    /// Whether an attempt to bear `db` left anything in storage. A birth root that does not open counts.
    pub(crate) async fn birth_began(&self, db: Db) -> Result<bool> {
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        Ok(rtdb_lineage::lineage::lineage(store.as_ref(), db.0).await? != rtdb_lineage::lineage::Lineage::default()
            || rtdb_lineage::lineage_secrets::has_birth(store.as_ref(), db.0).await?
            || rtdb_fold_persisted::durable_roots::open_birth(store.as_ref(), db.0).await?.is_some())
    }

    /// The database that the signed birth of `db` was forked from, `Some(None)` when it is no fork, and `None` without a
    /// signed birth.
    pub(crate) async fn signed_source(&self, db: Db) -> Result<Option<Option<Db>>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        let log = self.log(db);
        let Some(birth) = log.birth_evidence(&observed.head.value).await? else { return Ok(None) };
        Ok(Some(birth.forked(log.facts())?.and_then(|forked| forked.point()).map(|point| Db(point.cut.basis.database.uuid()))))
    }

    /// The lost database whose declared loss the signed birth of `db` succeeds.
    pub(crate) async fn signed_predecessor(&self, db: Db) -> Result<Option<Db>> {
        use rtdb_history::lineage::ForkOrigin;

        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        let log = self.log(db);
        let Some(birth) = log.birth_evidence(&observed.head.value).await? else { return Ok(None) };
        Ok(birth.forked(log.facts())?.and_then(|forked| match forked.origin() {
            ForkOrigin::SucceedsLoss { lost, .. } => Some(Db(lost.uuid())),
            ForkOrigin::Branch { .. } => None,
        }))
    }

    /// The declared-loss predecessor recorded in `db`'s lineage manifest, if any.
    pub(crate) async fn loss_predecessor(&self, db: Db) -> Result<Option<Db>> {
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        let manifest = rtdb_lineage::lineage::lineage(store.as_ref(), db.0).await?;
        Ok(manifest.born_of
            .filter(|parent| birth_step::succeeds_loss(descent_of(&parent.birth)))
            .map(|parent| Db(parent.database)))
    }

    pub async fn birth_evidence(&self, db: Db) -> Result<Option<Vec<u8>>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        self.log(db).birth_evidence(&observed.head.value).await?.map(|birth| birth.encode()).transpose()
    }

    /// The confirmed birth of `db`, which goes on by `succession`. A database created empty goes on from nothing.
    pub(super) async fn born(
        &self, db: Db, observed: HeadObservation, succession: Option<Succession>,
    ) -> Result<crate::lifecycle::acts::Born> {
        let log = self.log(db);
        if let Some(succession) = succession {
            crate::lifecycle::birth_deadlines::arm(
                &self.registers, self.databases.as_ref(), &log, &observed.head, succession, self.node.as_str(),
            ).await?;
        }
        let birth = log.birth_evidence(&observed.head.value).await?;
        let birth_bytes = birth.as_ref().map(|birth| birth.encode()).transpose()?.unwrap_or_default();
        Ok(crate::lifecycle::acts::Born {
            version: observed.head.version.0,
            lsn: observed.head.value.recorded().0,
            writer_epoch: observed.writer_epoch.0,
            birth_bytes, loss_cut: None,
        })
    }

    /// Writes `child`'s birth root object. A retry that finds the object a fork of `parent` published answers it.
    pub(super) async fn publish_birth_root(
        &self, parent: Db, child: Db, cold: RootImage, staging: WritingForkStaging,
    ) -> Result<(Bytes, RootBasis)> {
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let store = buffers.object_store();
        let witnessed = rtdb_log::KeeperTime::new(&self.own.database(parent.0))
            .witness().await?;
        staging.ensure_open_for(child.0).await?;
        let objects = store.with_fork_staging(staging);
        match rtdb_fold_persisted::durable_roots::put_birth_root(&objects, child.0, &cold, Some(witnessed)).await {
            Ok(()) => Ok((cold.root, cold.basis)),
            Err(error) => {
                let Some(published) = rtdb_fold_persisted::durable_roots::born_object(store.as_ref(), child.0).await? else {
                    return Err(error);
                };
                match published.decode()? {
                    ColdRoot::Fork(fork) if fork.parent == parent.0 => {
                        if let RootBasis::Fork { parent, .. } = &published.basis
                            && let Some(image) = fork.checkpoint_image(parent)?
                        {
                            storage.parent_roots().remember_object(parent.db.clone(), &image);
                        }
                        Ok((published.root, published.basis))
                    }
                    _ => Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth")),
                }
            }
        }
    }
}

/// What the annex of a new head carries: its deadline roots, and the mark that nobody was told of the birth yet. A log
/// without the registers of a cell writes no annex at a birth. Its heads are born published, so no timer ends them.
pub(super) fn unpublished(
    log: &rtdb_log::DatabaseLog, row_deadlines: rtdb_log::deadline::RowDeadlineRoots,
) -> Result<rtdb_log::scoped_head::BirthAnnex> {
    if log.scoped_heads().is_none() { return Ok(row_deadlines.into()); }
    let standing = rtdb_cell_records::standing::Standing::at_birth().encode()?;
    Ok(rtdb_log::scoped_head::BirthAnnex { row_deadlines, standing })
}

/// Arms the timer that takes back what an attempt to bear `db` writes after the disposal of `db` ([`DueKind::LateBirth`]). It
/// fires [`BIRTH_BOUND`] from now, and each call arms its own.
pub(crate) async fn arm_late_birth(
    registers: &DueStore, log: &PoolLog, opener: &rtdb_writer::DatabaseOpener, pool: &Pool, node: &str, db: Db,
) -> Result<()> {
    let hi = fork_time(log, rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.hi_micros();
    let expires_at = birth_step::expires_at(hi, birth_step::bound_micros(BIRTH_BOUND.as_micros()));
    let attempt = crate::fresh_uuid(opener.store().keys().entropy().as_ref())?;
    let wall = birth_step::since_epoch(opener.settings().wall.now().as_millis());
    let mut marker = DueMarker::of_db(
        pool.clone(), super::fork::cleanup_at(wall, hi, BIRTH_BOUND), DueKind::LateBirth, db,
    );
    marker.id = format!("{db}.{}", attempt.simple());
    registers.timers().arm_named(&marker, node, Some(&format!("{attempt}:{expires_at}"))).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_due::due_store::DueStore;
    use rtdb_history::lineage::{BirthStatement, LineagePolicy};
    use crate::{
        lifecycle::{
            acts::{BirthAdmission, BirthPlan, founder_control, test_birth_access},
            seats::movement::tests::TestDatabases,
        },
        residency::Residency,
        test_support::hosted_cell::HostedCell,
    };

    /// The store alone tells no other birth from damage: it answers for the bytes of the root. So an act compares the birth
    /// record before it comes here, and the double of its tests answers as this store does.
    #[tokio::test]
    async fn the_store_refuses_the_root_of_another_creator_or_class_as_a_conflict_of_bytes() {
        let hosted = HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10))).with_scoped_heads();
        let (cell, pool, db) = (Cell::new("cell"), Pool::new("pool"), Db(uuid::Uuid::from_u128(77)));
        let registers = DueStore::in_memory();
        let records = registers.control_records();
        records.create_founder_authority(
            &cell, db, &pool, rtdb_tx::founder_authority::StaleWorkBound::Undeclared, &founder_control().await,
        ).await.unwrap();
        let seats = Seats::new(SeatsParts {
            cell: cell.clone(), pool: pool.clone(), node: NodeId::new("node-2"), me: [2; 32],
            own: hosted.logs().observer_pool(), databases: Arc::new(TestDatabases::of(&hosted)),
            registers, residency: Arc::new(Residency::new(8, 4)),
        });
        let birth = async |lineage_policy, creator, admission| {
            let founder = records.open_founder_birth(&cell, db, &pool).await.unwrap();
            let plan = BirthPlan::Created {
                founder, custody_edep: None, window: Duration::from_secs(3600), lineage_policy,
                census: rtdb_value::census::CensusRegister::ungrouped(),
            };
            let access = test_birth_access(&cell, creator);
            let terms = BirthStatement::new([0x5a; 32]).unwrap().over(access.audience(), rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
            seats.birth(db, &plan, terms, admission).await
        };
        birth(LineagePolicy::Mutable, "alice", BirthAdmission::Fresh).await.unwrap();
        let born = seats.observe(db).await.unwrap().unwrap().into_head();
        birth(LineagePolicy::Mutable, "alice", BirthAdmission::Replay).await.unwrap();
        for (lineage_policy, creator) in [(LineagePolicy::Mutable, "bob"), (LineagePolicy::Immutable, "alice")] {
            let refused = birth(lineage_policy, creator, BirthAdmission::Replay).await.err().expect("another birth");
            assert_eq!(refused.code, rtdb_blob::error::IMMUTABLE_OBJECT_CONFLICT);
        }
        assert_eq!(seats.observe(db).await.unwrap().unwrap().head, born, "the first birth stands");
    }
}
