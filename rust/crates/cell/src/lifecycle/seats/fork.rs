//! Two-phase fork preparation on the node's [`Seats`]: verifies signed parent cut evidence and cut time,
//! arms fork expiry and edge collection, stages uploads under a fork-staging attempt, and adopts the child's
//! `Cold{ForkRoot}` head without binding a pool name yet (`Attach` binds it).

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use logkeeper_contract::{CheckpointEvidence, FeedKey, Head, Lsn, Refusal, RootBasis, Versioned, WriteError};
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::durable_roots::{ColdImage as RootImage, ColdRoot};
use rtdb_fold_persisted::durable_roots::retained::RegisteredForkBirth;
use rtdb_effects::plan::{drive, lent};
use rtdb_history::fork_scope::ForkScopeFilter;
use rtdb_history::lineage::ForkPurpose;
use rtdb_history::succession::{Owed, Succession};
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_log::writer_seal::WriterSeal;
use rtdb_log::{DatabaseLog, log_error, write_error};
use rtdb_value::coord::TerminalCut;
use rtdb_store::fork_upload::staging::{ForkStaging, PendingForkStaging, WritingForkStaging};
use rtdb_store::register::Db;
use rtdb_value::coord::{Cut, DatabaseId, TimedCut, Version};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::{WriterHandle, runtime::{ForkImageRequest, ForkRequest, RuntimeBundle}};

use super::fork_admission::{ForkShape, ParentAnswer, ParentHead, fork_shape, parent_answer};
use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fork_w34_step;
use crate::lifecycle::OwnWrite;
use crate::decide::{self, Place};
use rtdb_cell_due::due_queue::{DueKind, DueMarker};
use crate::lifecycle::acts::{Born, PreparedFork};
use rtdb_cell_records::standing::Standing;
use rtdb_cell_records::records::{AdmittedRestore, ParkedSeal, TerminalSealEvidenceRecord};

/// How long a birth's edge on the parent may stay open before its due item or collection closes it, when the node
/// that opened it did not. Bound is measured in keeper time (`expires_at = keeper_upper + FORK_EDGE_BOUND`), never
/// local host wall clock alone, and each edge carries its attempt token so a stale closer never removes a newer
/// attempt's live edge.
const FORK_EDGE_BOUND: Duration = super::BIRTH_BOUND;

/// Durable ownership handle for one fork-edge birth attempt armed on `parent`.
pub(super) struct ArmedForkEdge {
    pub(super) parent: Db,
    pub(super) child: Db,
    pub(super) attempt: uuid::Uuid,
    /// Its id names the attempt, so nobody else arms it.
    pub(super) marker: DueMarker,
}

/// A two-phase fork whose parent admitted it once.
struct Preparing<'a> {
    child: Db,
    fork: &'a PreparedFork,
    selection: Option<&'a (ForkScopeFilter, u64, i64)>,
    feed_key: FeedKey,
    version: Version,
    parent_log: &'a DatabaseLog,
    /// The head that the fork is taken from where no writer goes on: the parent moves or ended.
    fixed_parent: Option<&'a rtdb_log::scoped_head::HeadObservation>,
}

fn evidence_mismatch() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::FORK_EVIDENCE, "The evidence does not anchor the parent's exact cut")
}

fn conflict() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation")
}

/// Refuses a fork that names itself as its parent, and a continuation that takes a filter.
fn require_fork_shape(child: Db, fork: &PreparedFork) -> Result<()> {
    let parent = fork.parent;
    let refused = |message| Err(Anomaly::from_code(rtdb_cell_records::errors::FORK, message));
    match fork_shape(parent == child, fork.purpose == ForkPurpose::Continue, fork.filter.is_some()) {
        ForkShape::Admitted => {}
        ForkShape::OwnParent => return refused("A fork requires a distinct child database"),
        ForkShape::FilteredContinuation => return refused("A fork that continues its parent takes no filter"),
    }
    Ok(())
}

/// The filter of a prepared fork with its exact cut, once the filter is admitted.
fn admitted_selection(fork: &PreparedFork) -> Result<Option<(ForkScopeFilter, u64, i64)>> {
    fork.filter.as_ref().map(|filter| {
        rtdb_history::fork_scope::admit_fork_filter(filter)?;
        let time_micros = fork.cut.time_micros.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time")
        })?;
        Ok::<_, Anomaly>((filter.clone(), fork.cut.position, time_micros))
    }).transpose()
}

/// Prepares the staging row of `attempt` once `due`, the timer that removes it, stands. A caller that leaves in between leaves
/// a timer that finds nothing, and never a row that nothing removes.
pub(super) async fn behind_its_timer(
    timers: &rtdb_cell_due::due_queue::DueRegisters<'_>, due: &DueMarker, node: &NodeId, stages: &ForkStaging,
    attempt: uuid::Uuid, keeper_deadline: rtdb_store::register::Millis,
) -> Result<PendingForkStaging> {
    timers.arm_named(due, node.as_str(), Some(&attempt.simple().to_string())).await?;
    stages.prepare(attempt, keeper_deadline).await
}

impl Seats {
    async fn check_moving_fork_parent(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, version: Version,
        fence: crate::lifecycle::move_fence::MoveFence,
    ) -> Result<bool> {
        let runtime = self.open_fork_runtime(log, observed).await?;
        let applied = runtime.read.applied_frontier().await?;
        let frontier = fork_step::move_fence_cut_frontier(applied.version.0, applied.inherited_birth_version.map(|v| v.0));
        if !fork_step::move_fence_cut_admitted(version.0, frontier) {
            return Err(rtdb_log::moving(fence.id()?));
        }
        fence.standing.require_unquarantined(fence.database)?;
        fence.standing.writer_admission().require_unsuspended(&log.db)?;
        Ok(true)
    }

    /// Whether the parent moves. A suspended parent is refused, except to the restore that this suspension admitted: it
    /// keeps the head it is about to undo. A cut that a restore took back is refused.
    ///
    /// Each fork asks this once its edge is open. An erase pass reads the edges before it takes unit postings, so a fork whose
    /// edge it does not see finds every restore from before that erase here (`posting_wait.rs` in `rtdb-erasure`).
    pub(super) async fn require_fork_parent(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, version: Version,
        kept_by: Option<AdmittedRestore>,
    ) -> Result<bool> {
        if let Some(mark) = observed.undone_restore(&log.db, version)? {
            return Err(Anomaly::cut_undone(log.database().into_bytes(), mark.at, mark.position, mark.cap_time_micros()));
        }
        if matches!(&observed.head.value, Head::End { .. }) { return Ok(false); }
        if let Some((fence, _)) = crate::lifecycle::move_fence::MoveFence::open(log, observed).await? {
            return self.check_moving_fork_parent(log, observed, version, fence).await;
        }
        let standing = Standing::read_live(log, &observed.head).await?;
        standing.require_unquarantined(Db(log.database()))?;
        let keeps = kept_by.is_some_and(|restore| restore.ends_suspension() && restore.database() == log.database().as_u128());
        if !keeps {
            standing.writer_admission().require_unsuspended(&log.db)?;
        }
        Ok(false)
    }

    /// The committed head of `parent`, freshly read, and whether the parent moves, where this node may fork it at `version`.
    async fn forkable_parent(
        &self, parent: Db, log: &DatabaseLog, version: Version,
    ) -> Result<(rtdb_log::scoped_head::HeadObservation, bool)> {
        let observed = self.observe(parent).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::UNKNOWN_DATABASE, format!("{parent} does not exist"))
        })?;
        let moving = self.require_fork_parent(log, &observed, version, None).await?;
        let head = match decide::place(&observed.head, self.me, &self.pool) {
            Place::Ended { .. } => ParentHead::Ended {
                moving, keeps_cut: !moving && self.retained_terminal_cut(log, parent, &observed.head, version).await?,
            },
            Place::Writer(_) => ParentHead::WriterElsewhere,
            Place::Here | Place::Parked { .. } => ParentHead::Reachable,
        };
        match parent_answer(head) {
            ParentAnswer::Forkable => Ok((observed, moving)),
            ParentAnswer::Ended => Err(Anomaly::gone(format!("{parent} has ended"))),
            ParentAnswer::AskWriter => Err(Anomaly::from_code(
                rtdb_database::errors::DATABASE_NOT_HELD, format!("{parent}: another node writes it; its writer prepares its fork"),
            )),
        }
    }

    /// The databases born of `db`, and the attempts to bear one, as its lineage register tells them.
    pub async fn recorded_forks(&self, db: Db) -> Result<rtdb_lineage::lineage::RecordedForks> {
        let buffers = self.databases.opener().buffers();
        rtdb_lineage::lineage::recorded_forks(buffers.object_store().as_ref(), db.0).await
    }

    /// Whether the lineage registers tell of a fork of `parent` as `child`, whichever pool holds it.
    pub async fn names_fork(&self, parent: Db, child: Db) -> Result<bool> {
        let buffers = self.databases.opener().buffers();
        rtdb_lineage::lineage::names_fork(buffers.object_store().as_ref(), parent.0, child.0).await
    }

    /// Prepares a two-phase fork (`PrepareFork` / `PrepareFilteredFork`): checks an existing child birth
    /// idempotently, verifies signed parent cut evidence and exact cut time (including a retained terminal
    /// parent cut), arms the fork expiry and edge markers, stages the birth root under a fork-staging
    /// attempt, and adopts the child's `Cold{ForkRoot}` head. No pool name is bound yet.
    pub async fn prepare_fork(
        &self, child: Db, fork: &PreparedFork, record: futures::future::BoxFuture<'_, Result<()>>,
    ) -> Result<Born> {
        let parent = fork.parent;
        require_fork_shape(child, fork)?;
        let feed_key = FeedKey::new(rtdb_log::feed_key::at_birth(&fork.feed_key, child.0))
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::FORK, "The fork feed key is invalid"))?;
        let version = Version(fork.cut.position);
        let seal = &fork.evidence;
        let selection = admitted_selection(fork)?;

        if let Some((root, basis)) = self.prepared_fork_image(child, fork, selection.as_ref()).await? {
            self.verify_fork_log_cut(parent, fork.cut, seal).await?;
            record.await?;
            let adopted = self.adopt_fork_head(child, fork, selection.as_ref(), root, basis, feed_key).await?;
            self.close_replayed_edge(parent, child).await;
            return self.born(child, adopted, Some(Succession::from(fork.purpose))).await;
        }

        let parent_log = self.log(parent);
        let (observed, moving) = self.forkable_parent(parent, &parent_log, version).await?;
        let fixed_parent = fork_step::fork_parent_uses_fixed_head(moving, matches!(&observed.head.value, Head::End { .. })).then_some(&observed);
        self.verify_fork_log_cut_at(parent, &observed, fork.cut, seal).await?;

        let preparing = &Preparing {
            child, fork, selection: selection.as_ref(), feed_key, version, parent_log: &parent_log, fixed_parent,
        };
        let port = |(act, mut record): (_, Option<_>)| async move {
            let told = self.prepare_act(preparing, act, &mut record).await;
            Ok::<_, Infallible>((told.unwrap_or_else(bear_run::Told::Failed), record))
        };
        let Ok((end, _)) = drive(lent(bear_run::begin(true), Some(record)), port).await;
        let adopted = end.map_err(|why| super::birth::bore_nothing(child, why))?;
        self.born(child, adopted, Some(Succession::from(fork.purpose))).await
    }

    /// Closes the edge of a fork that a retry found born. Its timer closes one that stays open.
    async fn close_replayed_edge(&self, parent: Db, child: Db) {
        if !self.databases.collection().close_fork_edge(self.databases.opener(), &self.log(parent), child.0).await.unwrap_or(false) {
            tracing::warn!(%child, "A settled fork's edge stays open until its timer");
        }
    }

    /// Carries out one act of a preparation in the order of [`bear_run`]. `record` writes the child's birth record.
    async fn prepare_act(
        &self, preparing: &Preparing<'_>, act: bear_run::Act<ArmedForkEdge, (Bytes, RootBasis)>,
        record: &mut Option<futures::future::BoxFuture<'_, Result<()>>>,
    ) -> Result<bear_run::Told<ArmedForkEdge, (Bytes, RootBasis), rtdb_log::scoped_head::HeadObservation, Anomaly>> {
        use bear_run::{Act, Told};
        let Preparing { child, fork, .. } = *preparing;
        Ok(match act {
            // The timer of a refused preparation ends by itself.
            Act::Arm => {
                let expiry = DueMarker::of_db(self.pool.clone(), fork.expires_at, DueKind::Fork, child);
                self.registers.timers().arm_named(&expiry, self.node.as_str(), None).await?;
                Told::Armed
            }
            Act::AskPool => {
                self.records.require_open_route_pool(&self.cell, &self.pool).await?;
                Told::PoolOpen
            }
            behind => self.prepare_behind_edge(preparing, behind, record).await?,
        })
    }

    /// Opens the edge of a preparation, and judges its parent and takes its id behind that.
    async fn prepare_behind_edge(
        &self, preparing: &Preparing<'_>, act: bear_run::Act<ArmedForkEdge, (Bytes, RootBasis)>,
        record: &mut Option<futures::future::BoxFuture<'_, Result<()>>>,
    ) -> Result<bear_run::Told<ArmedForkEdge, (Bytes, RootBasis), rtdb_log::scoped_head::HeadObservation, Anomaly>> {
        use bear_run::{Act, Told};
        let Preparing { child, fork, version, parent_log, .. } = *preparing;
        let parent = fork.parent;
        Ok(match act {
            Act::Open => Told::Opened(self.arm_fork_edge(parent, child, false).await?),
            Act::Judge(edge) => match self.forkable_parent(parent, parent_log, version).await {
                Ok(_) => Told::Admitted(edge),
                Err(why) => Told::Refused { edge, why },
            },
            Act::Record(edge) => match record.take() {
                None => Told::Odd,
                Some(record) => match record.await {
                    Ok(()) => Told::Recorded(edge),
                    Err(why) => Told::Refused { edge, why },
                },
            },
            birth => self.prepare_birth(preparing, birth).await,
        })
    }

    /// Writes the image of a preparation whose id is taken, creates its head, and closes the edge behind either outcome.
    async fn prepare_birth(
        &self, preparing: &Preparing<'_>, act: bear_run::Act<ArmedForkEdge, (Bytes, RootBasis)>,
    ) -> bear_run::Told<ArmedForkEdge, (Bytes, RootBasis), rtdb_log::scoped_head::HeadObservation, Anomaly> {
        use bear_run::{Act, Told};
        let Preparing { child, fork, selection, .. } = *preparing;
        match act {
            Act::Write(edge) => match self.stage_fork(preparing).await {
                Ok(image) => Told::Written(edge, image),
                Err(why) => Told::Refused { edge, why },
            },
            Act::Found(edge, (root, basis)) => {
                match self.adopt_fork_head(child, fork, selection, root, basis, preparing.feed_key.clone()).await {
                    Ok(adopted) => Told::Founded(edge, adopted),
                    Err(why) => Told::Refused { edge, why },
                }
            }
            Act::Settle(edge) => {
                self.settle_fork_edge(&edge, true).await;
                Told::Settled
            }
            Act::GiveUp(edge) => {
                self.abort_fork_edge(&edge).await;
                Told::GivenUp
            }
            Act::Arm | Act::AskPool | Act::Open | Act::Judge(_) | Act::Record(_) => Told::Odd,
        }
    }

    /// Writes the birth image of a prepared fork under a staging attempt of its own.
    async fn stage_fork(&self, preparing: &Preparing<'_>) -> Result<(Bytes, RootBasis)> {
        let Preparing { child, fork, selection, fixed_parent, .. } = *preparing;
        let parent = fork.parent;
        let from = fork.cut.time_micros.map_or(ForkFrom::Position(fork.cut.position), |time_micros| {
            ForkFrom::Exact { position: fork.cut.position, time: Timestamp(time_micros) }
        });
        let filter_arg = selection.map(|(filter, position, time_micros)| {
            (
                filter.clone(),
                TimedCut { basis: Cut::new(*parent.0.as_bytes(), *position), system_time: Timestamp(*time_micros) },
            )
        });
        self.write_fork_staging(child, |staging| async move {
            let cold = self.ordinary_fork_image(parent, child, from, fork.window, filter_arg, staging.clone(), fixed_parent, fork.terms()).await
                .inspect_err(|refused| self.report_refused_fork(parent, refused))?;
            self.publish_staged_fork_birth(parent, child, cold.with_birth_custody_edep(fork.custody_edep)?, selection, staging, fork.terms()).await
        }).await
    }

    /// Whether `db`'s lineage register spent its id or refused its birth for good.
    pub async fn lineage_spent(&self, db: Db) -> Result<bool> {
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        Ok(rtdb_lineage::lineage::lineage(store.as_ref(), db.0).await?.birth_refused())
    }

    /// Whether `parent` opens no fork edge any more and `child` has no birth image. A child with one is linked, and a
    /// retry adopts it whatever became of the parent ([`Self::prepared_fork_image`]).
    pub async fn forks_no_more(&self, parent: Db, child: Db) -> Result<bool> {
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        if !rtdb_lineage::lineage::lineage(store.as_ref(), parent.0).await?.opens_no_edge() { return Ok(false); }
        // An object that landed after the birth was refused is no image that a retry adopts.
        Ok(rtdb_lineage::lineage::lineage(store.as_ref(), child.0).await?.birth_refused()
            || rtdb_fold_persisted::durable_roots::birth_object(store.as_ref(), child.0).await?.is_none())
    }

    /// Arms the attempt-scoped due item that closes `child`'s edge on `parent` once keeper time passes its deadline,
    /// and immediately opens the [`EdgeOwner::BirthAttempt`] edge on `parent`'s lineage manifest.
    /// No crash or stall past the bound can leave an unowned edge: the due item never deletes itself before keeper time
    /// passes `expires_at`, only closes its own `attempt`, and parent collection settles any expired `BirthAttempt`
    /// edge even if a delayed open lands after the due item fired. `loss` is whether `child` succeeds `parent` after a
    /// declared loss, whose retry bears the same id at any later time.
    pub(super) async fn arm_fork_edge(&self, parent: Db, child: Db, loss: bool) -> Result<ArmedForkEdge> {
        let witness = self.fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?;
        let (lo, hi) = (witness.lo_micros(), witness.hi_micros());
        let bound_micros = i64::try_from(FORK_EDGE_BOUND.as_micros()).unwrap_or(i64::MAX);
        let expires_at = fork_step::fork_edge_expires_at(hi, bound_micros);
        let entropy = self.databases.opener().store().keys().entropy().as_ref();
        let attempt = crate::fresh_uuid(entropy)?;
        let wall = fork_step::non_negative_wall_ms(self.databases.opener().settings().wall.now().as_millis());
        let mut marker = DueMarker::of_db(
            self.pool.clone(),
            cleanup_at(wall, hi, FORK_EDGE_BOUND),
            DueKind::ForkEdge,
            child,
        );
        marker.id = format!("{child}.{}", attempt.simple());
        let payload = format!("{parent}:{attempt}:{expires_at}");
        self.registers.timers().arm_named(&marker, self.node.as_str(), Some(&payload)).await?;
        let buffers = self.databases.opener().buffers();
        let store = buffers.object_store();
        if loss {
            rtdb_lineage::lineage::open_loss_edge(store.as_ref(), parent.0, child.0, lo, attempt, expires_at).await?;
        } else {
            rtdb_lineage::lineage::open_birth_edge(store.as_ref(), parent.0, child.0, lo, attempt, expires_at, None).await?;
        }
        Ok(ArmedForkEdge { parent, child, attempt, marker })
    }

    /// Closes the edge of a child that has its head, whose birth reference holds the catalog from then on. The due item
    /// closes it when this does not. `collect` runs the parent's collection pass after it, which a database whose declared
    /// loss is not yet sealed leaves to its release.
    pub(super) async fn settle_fork_edge(&self, edge: &ArmedForkEdge, collect: bool) {
        let opener = self.databases.opener();
        let closed = if collect {
            self.databases.collection().close_fork_edge(opener, &self.log(edge.parent), edge.child.0).await
        } else {
            rtdb_lineage::lineage::close_edge(opener.buffers().object_store().as_ref(), edge.parent.0, edge.child.0).await
        };
        match closed {
            Ok(true) => { let _ = self.registers.timers().clear(&edge.marker).await; }
            Ok(false) => tracing::warn!(child = %edge.child, "The edge of an unsettled birth stays open until its timer"),
            Err(error) => tracing::warn!(child = %edge.child, code = %error.code.name, "A settled birth's edge stays open until its timer"),
        }
    }

    /// Gives up `edge`'s own birth attempt after a failed preparation before head creation, leaving any newer retry's edge
    /// intact. The edge closes, and its timer is cleared, only where the birth is settled already. The failure settles
    /// nothing: the put of the birth object may still land, and until then this edge alone keeps the files it names. A retry
    /// takes the edge over. Without one the timer refuses the birth for good and then closes the edge.
    pub(super) async fn abort_fork_edge(&self, edge: &ArmedForkEdge) {
        let opener = self.databases.opener();
        match rtdb_lineage::lineage::close_birth_edge(
            opener.buffers().object_store().as_ref(),
            edge.parent.0,
            edge.child.0,
            edge.attempt,
            None,
        ).await {
            Ok(rtdb_lineage::lineage::AttemptEdge::Unsettled) => {
                tracing::info!(child = %edge.child, "The edge of an attempt that gave up stays open until its birth is settled");
            }
            Ok(_) => { let _ = self.registers.timers().clear(&edge.marker).await; }
            Err(error) => tracing::warn!(child = %edge.child, code = %error.code.name, "An aborted birth's edge stays open until its timer"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn ordinary_fork_image(
        &self, parent: Db, child: Db, from: ForkFrom, window: Option<Duration>, selection: Option<(ForkScopeFilter, TimedCut)>,
        staging: WritingForkStaging, fixed_parent: Option<&rtdb_log::scoped_head::HeadObservation>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<RootImage> {
        if let Some(observed) = fixed_parent {
            let log = self.log(parent);
            let runtime = self.open_fork_runtime(&log, observed).await?;
            let witnessed = rtdb_log::KeeperTime::new(&log).witness().await?;
            return runtime.lifecycle.fork_image(ForkImageRequest::Cold {
                child: child.0, from, window, selection, staging,
                birth_time: witnessed.upper(), witnessed_floor: Some(witnessed.lower()), terms,
            }).await;
        }
        let opener = self.databases.opener();
        match self.held(parent) {
            Some(serving) => {
                let runtime = serving.runtime().await?;
                runtime.lifecycle.fork_image(ForkImageRequest::Ordinary {
                    child: child.0, from, window, selection, staging: Some(staging), terms,
                }).await
            }
            None => {
                let database = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
                let witnessed = rtdb_log::KeeperTime::new(&self.own.database(parent.0)).witness().await?;
                database.load_newest_root().await?;
                let runtime = opener.runtime(Arc::new(database)).await?;
                runtime.lifecycle.fork_image(ForkImageRequest::Cold {
                    child: child.0, from, window, selection, staging,
                    birth_time: witnessed.upper(), witnessed_floor: Some(witnessed.lower()), terms,
                }).await
            }
        }
    }

    async fn require_fork_disposition_open(&self, child: Db) -> Result<()> {
        use rtdb_cell_records::records::ForkDisposition;
        let closed = self.records.fork_disposition(&self.pool, child).await?.is_some_and(|row| matches!(
            row.value, ForkDisposition::Ended { .. } | ForkDisposition::Expired | ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. }
        ));
        let tag = if closed { fork_step::ForkDispositionTag::Closed } else { fork_step::ForkDispositionTag::Open };
        if fork_step::adopt_disposition_closed(tag) {
            return Err(Anomaly::gone("The fork reservation is closed"));
        }
        Ok(())
    }

    async fn adopt_fork_head(
        &self, child: Db, fork: &PreparedFork, selection: Option<&(ForkScopeFilter, u64, i64)>,
        root: Bytes, basis: RootBasis, feed_key: FeedKey,
    ) -> Result<rtdb_log::scoped_head::HeadObservation> {
        // A replay may discover immutable bytes left by a different staging attempt.
        // Admission belongs to this reservation. A concurrent retirement still competes
        // in the same create-only Logkeeper head slot.
        self.require_fork_disposition_open(child).await?;
        let registered = self.registered_fork_image(child, &root, &basis).await?;
        let log = self.log(child);
        let folded = self.fold_fork_birth(&registered).await?;
        self.arm_filtered_birth_erasures(&registered, &folded).await?;
        let roots = self.birth_deadline_roots(&registered, &folded, Succession::from(fork.purpose)).await?;
        let image = registered.image();
        let occupied = match log.adopt_fork_with_feed_key(image.root.clone(), image.basis.clone(), super::birth::unpublished(&log, roots)?, feed_key).ours().await {
            Ok(_) => false,
            Err(WriteError::Definite(Refusal::Exists)) => true,
            Err(error) => return Err(write_error(error)),
        };
        let observed = self.standing_child_head(child).await?;
        if occupied && !(self.matches_existing_fork(fork.parent, child, fork.cut, selection, fork.terms(), &observed.head.value).await?
            && self.born_for(child, &observed, fork.purpose).await?)
        {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"));
        }
        if occupied { crate::lifecycle::may_stand(); }
        Ok(observed)
    }

    /// The head that stands for `child` after an adoption. An ended one refuses the claim.
    async fn standing_child_head(&self, child: Db) -> Result<rtdb_log::scoped_head::HeadObservation> {
        let observed = self.observe(child).await?.ok_or_else(|| log_error(Refusal::Corrupted))?;
        if fork_step::adopted_head_is_ended(matches!(observed.head.value, Head::End { .. })) {
            return Err(decide::claim_refused(&child.to_string(), child, &observed.head.value));
        }
        Ok(observed)
    }

    fn prepared_fork_matches_cold(fork: &PreparedFork, cold: &RootImage) -> Result<bool> {
        use rtdb_fold_persisted::durable_roots::ForkCut;
        let ColdRoot::Fork(image) = cold.decode()? else { return Ok(false) };
        let (cut_kind, exact_pos, exact_time) = match image.cut {
            ForkCut::Head => (fork_step::ForkCutTag::Head, 0, 0),
            ForkCut::Exact { position, time, .. } => (fork_step::ForkCutTag::Exact, position, time.0),
            ForkCut::DeclaredLoss { .. } => (fork_step::ForkCutTag::DeclaredLoss, 0, 0),
        };
        let cut_matches = fork_step::prepared_fork_cut_matches(
            cut_kind, image.at, exact_pos, exact_time, fork.cut.position, fork.cut.time_micros,
        );
        Ok(fork_step::prepared_fork_image_matches(
            image.parent == fork.parent.0,
            fork_w29_step::window_is_kept(fork.window.map(|asked| image.window == asked)),
            image.custody_edep == fork.custody_edep,
            image.terms == fork.terms(),
            image.filtered.is_none(),
            cut_matches,
            matches!(&cold.basis, RootBasis::Fork { .. }),
        ))
    }

    /// The staged birth records the exact admitted parent cut and the immutable child image.
    /// A replay of that image submits the same create-only head even while the parent is suspended.
    async fn prepared_fork_image(
        &self, child: Db, fork: &PreparedFork, selection: Option<&(ForkScopeFilter, u64, i64)>,
    ) -> Result<Option<(Bytes, RootBasis)>> {
        if let Some((filter, position, time_micros)) = selection {
            return self.prepared_filtered_fork(fork.parent, child, filter, *position, *time_micros, fork.terms()).await;
        }
        let buffers = self.databases.opener().buffers();
        let Some(cold) = rtdb_fold_persisted::durable_roots::born_object(buffers.object_store().as_ref(), child.0).await? else {
            return Ok(None);
        };
        if Self::prepared_fork_matches_cold(fork, &cold)? {
            return Ok(Some((cold.root, cold.basis)));
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"))
    }

    pub(super) async fn registered_fork_image(&self, child: Db, root: &[u8], basis: &RootBasis) -> Result<RegisteredForkBirth> {
        let buffers = self.databases.opener().buffers();
        RegisteredForkBirth::require_image(buffers.object_store().as_ref(), child.0, root, basis).await
    }

    pub(super) async fn fold_fork_birth(
        &self, registered: &RegisteredForkBirth,
    ) -> Result<Arc<rtdb_fold_persisted::history::DbHead>> {
        self.databases.opener().reader_state(registered.database()).await?.folded_fork_birth(registered).await
            .inspect_err(|refused| self.report_refused_fork(Db(registered.fork().parent), refused))
    }

    /// Arms the lineage chain's erase jobs over a filtered birth's own files before any head names it: an erase
    /// acknowledged after the files were written and before their birth object was listed found no such child. A birth
    /// with no files of its own is reached through its parent's.
    pub(super) async fn arm_filtered_birth_erasures(
        &self, registered: &RegisteredForkBirth, folded: &rtdb_fold_persisted::history::DbHead,
    ) -> Result<()> {
        if registered.fork().filtered.is_none() { return Ok(()); }
        self.databases.opener().arm_birth_erasures(registered.database(), registered.fork().parent, folded.descent()).await
    }

    /// The deadline roots a fork is born with: every duty live at the cut for a child that takes them over, none for one whose
    /// parent keeps them.
    pub(super) async fn birth_deadline_roots(
        &self, registered: &RegisteredForkBirth, folded: &rtdb_fold_persisted::history::DbHead, succession: Succession,
    ) -> Result<rtdb_log::deadline::RowDeadlineRoots> {
        use rtdb_row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::RowDeadlineRoots;

        let storage = self.databases.opener();
        let Some(deadlines) = storage.row_deadline_store() else { return Ok(RowDeadlineRoots::default()); };
        let child = Db(registered.database());
        let position = folded.inherited_birth_version().ok_or_else(|| {
            Anomaly::from_code(rtdb_writer::errors::FORK_PARENT, "The fork birth has no inherited version for its deadlines")
        })?;
        let target = RowDeadlineIndex::new(deadlines, &storage.settings().memory, self.cell.as_str(), child);
        if !succession.takes_over(Owed::RowDeadlines) { return target.stage_branch_birth(position).await; }
        self.continued_deadline_roots(registered, position, deadlines).await
    }

    /// The deadline roots of a child that takes over every duty that its parent had at `position`.
    async fn continued_deadline_roots(
        &self, registered: &RegisteredForkBirth, position: Version, deadlines: &rtdb_row_deadlines::DeadlineStore,
    ) -> Result<rtdb_log::deadline::RowDeadlineRoots> {
        use rtdb_fold_persisted::durable_roots::ForkCut;
        use rtdb_row_deadlines::{ChildBirth, RowDeadlineIndex};
        use rtdb_log::deadline::RowDeadlineRoots;

        let storage = self.databases.opener();
        let child = Db(registered.database());
        let fork = registered.fork();
        let memory = &storage.settings().memory;
        let target = RowDeadlineIndex::new(deadlines, memory, self.cell.as_str(), child);
        let (parent, lost) = match fork.cut {
            ForkCut::DeclaredLoss { lost, .. } => (Db(lost), true),
            _ => (Db(fork.parent), false),
        };
        let parent_log = self.log(parent);
        let observed = parent_log.head().await.map_err(log_error)?;
        let slots = if lost {
            // A lost child that never published a root leaves nothing of its own log: its successor inherits its birth.
            let durable = (fork.parent == parent.0).then_some(logkeeper_contract::Lsn(fork.at));
            parent_log.lost_deadline_slots(&observed, durable).await
        } else {
            parent_log.retained_deadline_slots(&observed).await
        }.map_err(log_error)?;
        let armings = storage.reader_state(registered.database()).await?.folded_birth_deadlines(registered).await?;
        // A birth can be prepared long before its head is made, and the parent keeps trimming meanwhile. A loss starts at the
        // newest registered root, which no trim passes, while the floor may stand above it.
        let kept_from = if lost { position } else { Version(RestorableFloor::from_head(&observed).map_err(log_error)?.position) };
        // The parent and the child are of one lineage.
        let keys = storage.lineage_keys(registered.database()).await?;
        let source = RowDeadlineIndex::new(deadlines, memory, self.cell.as_str(), parent).with_lineage(&keys);
        let inherited = source.inherited(RowDeadlineRoots { slots, fired: None }, position, kept_from).await?;
        target.with_lineage(&keys).stage_continued_birth(
            &inherited, armings,
            ChildBirth { child, root: logkeeper_contract::root_digest(&registered.image().root), at: position },
        ).await
    }

    /// Whether the head that already stands for `child` was born for `purpose`. A pool that keeps no deadlines gives a child
    /// none either way.
    async fn born_for(&self, child: Db, observed: &rtdb_log::scoped_head::HeadObservation, purpose: ForkPurpose) -> Result<bool> {
        use rtdb_row_deadlines::RowDeadlineIndex;

        let storage = self.databases.opener();
        let Some(deadlines) = storage.row_deadline_store() else { return Ok(true); };
        let log = self.log(child);
        let roots = log.nameable_row_deadline_roots(&observed.head).await.map_err(log_error)?;
        let Some(roots) = roots.first() else { return Ok(false); };
        let index = RowDeadlineIndex::new(deadlines, &storage.settings().memory, self.cell.as_str(), child);
        Ok(index.birth(*roots).await?.is_some_and(|birth| birth.purpose == purpose))
    }

    async fn matches_published_fork(
        &self,
        log: &DatabaseLog,
        published: rtdb_log::sealed_frame::SealedBirth,
        parent: Db,
        child: Db,
        cut: TerminalCut,
        selection: Option<&(ForkScopeFilter, u64, i64)>,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<bool> {
        let forked = published.forked(log.facts())?;
        let same_terms = forked.is_some_and(|birth| birth.terms() == terms);
        let branch = forked.and_then(rtdb_history::lineage::ForkedBirth::branch);
        let same_birth = branch.is_some_and(|point| fork_step::published_fork_branch_matches(
            same_terms,
            point.cut.basis.database.0 == parent.0.into_bytes(),
            point.cut.basis.version.0 == cut.position,
            point.time_micros() == cut.time_micros,
            point.filter.is_some() == selection.is_some(),
        ));
        if same_birth && let Some((filter, position, time_micros)) = selection {
            return Ok(self.prepared_filtered_fork(parent, child, filter, *position, *time_micros, terms).await?.is_some());
        }
        Ok(same_birth)
    }

    fn matches_cold_fork(
        parent: Db, cut: TerminalCut, terms: rtdb_history::lineage::BirthTerms, head: &Head,
    ) -> Result<Option<bool>> {
        let Some(cold) = RootImage::of_cold_head(head) else { return Ok(None) };
        let ColdRoot::Fork(fork) = cold.decode()? else { return Ok(None) };
        let rtdb_fold_persisted::durable_roots::ForkCut::Exact { position, time, .. } = fork.cut else { return Ok(None) };
        Ok(Some(fork_step::cold_fork_exact_matches(
            fork.parent == parent.0,
            fork.terms == terms,
            position == cut.position,
            Some(time.0) == cut.time_micros,
            fork.filtered.is_none(),
        )))
    }

    async fn matches_existing_fork(
        &self,
        parent: Db,
        child: Db,
        cut: TerminalCut,
        selection: Option<&(ForkScopeFilter, u64, i64)>,
        terms: rtdb_history::lineage::BirthTerms,
        head: &Head,
    ) -> Result<bool> {
        let log = self.log(child);
        let published = match log.scoped_heads() {
            Some(registers) => registers.fork_birth(&log.db).await.map_err(rtdb_log::log_anomaly)?,
            None => None,
        };
        if let Some(published) = published {
            return self.matches_published_fork(&log, published, parent, child, cut, selection, terms).await;
        }
        if let Some((filter, position, time_micros)) = selection {
            return Ok(self.prepared_filtered_fork(parent, child, filter, *position, *time_micros, terms).await?.is_some());
        }
        if let Some(matched) = Self::matches_cold_fork(parent, cut, terms, head)? {
            return Ok(matched);
        }
        let buffers = self.databases.opener().buffers();
        let entry = rtdb_lineage::lineage::child_birth(buffers.object_store().as_ref(), parent.0, child.0).await?;
        let (is_forked, at, as_of) = match entry {
            rtdb_lineage::lineage::ChildBirth::Forked { at, as_of } => (true, at, as_of),
            _ => (false, 0, None),
        };
        Ok(fork_step::lineage_child_birth_matches(
            is_forked, at, cut.position, as_of.is_some(), as_of.is_some_and(|time| Some(time) == cut.time_micros),
        ))
    }

    async fn staged_filter_matches(
        storage: &rtdb_writer::DatabaseOpener,
        child: Db,
        fork: &rtdb_fold_persisted::durable_roots::ForkRoot,
        filter: &ForkScopeFilter,
        position: u64,
        time_micros: i64,
    ) -> Result<(bool, bool)> {
        let meta_ok = fork.filtered.as_ref().is_some_and(|image| {
            fork_w29_step::filter_names_cut(image.owner == child.0, image.position == position, image.time.0 == time_micros)
        });
        let filter_ok = if meta_ok {
            storage.record_keys().open_staged_fork_filter(child.0, fork).await?.as_ref().map(rtdb_history::lineage::ForkBirthProof::filter) == Some(filter)
        } else {
            false
        };
        Ok((meta_ok, filter_ok))
    }

    async fn prepared_filtered_matches_cold(
        storage: &rtdb_writer::DatabaseOpener,
        parent: Db,
        child: Db,
        filter: &ForkScopeFilter,
        position: u64,
        time_micros: i64,
        terms: rtdb_history::lineage::BirthTerms,
        cold: &RootImage,
    ) -> Result<bool> {
        let ColdRoot::Fork(fork) = cold.decode()? else { return Ok(false) };
        let (meta_ok, filter_ok) = Self::staged_filter_matches(storage, child, &fork, filter, position, time_micros).await?;
        if !fork_step::prepared_filtered_image_matches(fork.parent == parent.0, fork.terms == terms, meta_ok, filter_ok) {
            return Ok(false);
        }
        let RootBasis::Fork { parent: basis_parent, .. } = &cold.basis else { return Ok(false) };
        let Some(image) = fork.checkpoint_image(basis_parent)? else { return Ok(false) };
        storage.parent_roots().remember_object(basis_parent.db.clone(), &image);
        Ok(true)
    }

    async fn prepared_filtered_fork(
        &self,
        parent: Db,
        child: Db,
        filter: &ForkScopeFilter,
        position: u64,
        time_micros: i64,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<Option<(Bytes, RootBasis)>> {
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let Some(cold) = rtdb_fold_persisted::durable_roots::born_object(buffers.object_store().as_ref(), child.0).await? else {
            return Ok(None);
        };
        if Self::prepared_filtered_matches_cold(storage, parent, child, filter, position, time_micros, terms, &cold).await? {
            return Ok(Some((cold.root, cold.basis)));
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"))
    }

    async fn publish_staged_fork_birth(
        &self,
        parent: Db,
        child: Db,
        cold: RootImage,
        selection: Option<&(ForkScopeFilter, u64, i64)>,
        staging: WritingForkStaging,
        terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<(Bytes, RootBasis)> {
        let storage = self.databases.opener();
        let witnessed = rtdb_log::KeeperTime::new(&self.own.database(parent.0))
            .witness().await?;
        staging.ensure_open_for(child.0).await?;
        let objects = storage.units().with_fork_staging(staging);
        match rtdb_fold_persisted::durable_roots::put_birth_root(&objects, child.0, &cold, Some(witnessed)).await {
            Ok(()) => Ok((cold.root, cold.basis)),
            Err(error) => {
                if let Some((filter, position, time_micros)) = selection
                    && let Some(point) = self.prepared_filtered_fork(parent, child, filter, *position, *time_micros, terms).await?
                {
                    return Ok(point);
                }
                Err(error)
            }
        }
    }

    pub(crate) async fn verify_fork_log_cut(&self, parent: Db, cut: TerminalCut, seal: &[u8]) -> Result<()> {
        let observed = self.observe(parent).await?.ok_or_else(evidence_mismatch)?;
        self.verify_fork_log_cut_at(parent, &observed, cut, seal).await
    }

    async fn verify_fork_log_cut_at(
        &self, parent: Db, observed: &rtdb_log::scoped_head::HeadObservation, cut: TerminalCut, seal: &[u8],
    ) -> Result<()> {
        let log = self.log(parent);
        let head = &observed.head.value;
        let asked = WriterSeal::decode(seal).ok_or_else(evidence_mismatch)?;
        let runtime = self.open_fork_runtime(&log, observed).await?;
        let at = runtime.lifecycle.fork(ForkRequest::Position {
            log: &log, observed, version: Version(cut.position),
        }).await?;
        let exact = if let Head::End { end, .. } = head {
            if at > *end {
                return Err(Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE, "The fork cut is past the parent's terminal end"));
            }
            self.terminal_fork_seal(parent, &log, observed, at).await?
        } else {
            match self.cut_seal_at_observation(parent, &log, observed, at).await? {
                Some(exact) => exact,
                None => self.kept_fork_seal(parent, at).await?.ok_or_else(evidence_mismatch)?,
            }
        };
        // The keeper-selected history or its retained archive establishes commitment. Its
        // original signed batch can carry the commit frontier from before that batch landed.
        require_sealed_cut(&exact, &asked, at)?;
        let time = self.cut_time_at(parent, observed, Version(cut.position)).await?;
        if !fork_w29_step::cut_time_agrees(time, cut.time_micros) {
            return Err(evidence_mismatch());
        }

        Ok(())
    }

    /// The exact seal of the batch holding `at` that an ended parent left.
    async fn terminal_fork_seal(
        &self, parent: Db, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, at: Lsn,
    ) -> Result<WriterSeal> {
        if let Some(exact) = self.kept_fork_seal(parent, at).await? { return Ok(exact); }
        let head = &observed.head.value;
        // The recorded end carries the seal of the order's cut, which a split parent parked past.
        let evidence = crate::lifecycle::pool_heads::open_sealed_terminal(log, parent, &observed.head).await?;
        match evidence.as_ref().and_then(|evidence| evidence.sealed_batch.as_ref()).and_then(|kept| WriterSeal::decode(&kept.seal))
            .filter(|witness| fork_w29_step::seal_proves_cut(witness.seal.map(|seal| seal.holds(at))))
        {
            Some(witness) => Ok(witness),
            None if at == head.recorded() => self.parked_seal_at(parent, head, at).await?.ok_or_else(evidence_mismatch),
            None => Err(evidence_mismatch()),
        }
    }

    /// Whether the ended parent still retains forks at the selected cut.
    async fn retained_terminal_cut(
        &self,
        log: &DatabaseLog,
        parent: Db,
        head: &logkeeper_contract::Versioned<Head>,
        cut: Version,
    ) -> Result<bool> {
        if head.pool != log.db.pool { return Ok(false); }
        let evidence = crate::lifecycle::pool_heads::open_sealed_terminal(log, parent, head).await?;
        let Some(until) = evidence.and_then(|evidence| evidence.retain_until_micros) else {
            return Ok(false);
        };
        let witness = self.fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?;
        // The terminal retention is a lease the ended parent's forks hold: only the keeper-witnessed lower bound lapses it.
        if rtdb_value::lapse::lapsed(Timestamp(until), Some(witness.safe_lower())) {
            return Ok(false);
        }
        if !rtdb_value::lapse::before(Timestamp(until), witness.safe_upper()) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_RETENTION_OVERLAP, "Keeper time overlaps the parent's terminal retention deadline; retry the fork"));
        }
        let floor = RestorableFloor::from_head(head).map_err(log_error)?;
        if cut < Version(floor.position) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::CUT_RETIRED, "The fork cut is below the sealed parent's restorable floor"));
        }
        Ok(true)
    }

    /// The exact seal of the batch holding `db`'s record `at`: from the keepers first, then from the parked
    /// seal kept for `db`'s committed checkpoint, then from archived fork seals.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn cut_seal_for(&self, db: Db, at: Lsn) -> Result<Option<WriterSeal>> {
        let Some(observed) = self.observe(db).await? else { return Ok(None); };
        self.cut_seal_at_observation(db, &self.log(db), &observed, at).await
    }

    /// The exact seal that the receipt of a terminal End carries, with the frame that states the version of the cut. A split
    /// parent can have parked past its cut. A cut without them is refused here, before the End, because no receipt could prove
    /// it. An empty database has no batch and no seal.
    ///
    /// No frame of this database holds a cut that it inherited. Its first writer signed a birth record above that cut, so a seal
    /// at the head that stands can be answered.
    pub(crate) async fn terminal_cut_seal(&self, db: Db, evidence: &TerminalSealEvidenceRecord) -> Result<Option<KeptSeal>> {
        let cut = evidence.cut_version;
        if cut == Version(0) { return Ok(None); }
        let observed = self.observe(db).await?.ok_or_else(evidence_mismatch)?;
        let log = self.log(db);
        let inherited = match observed.fork_birth(&log.db).map_err(log_error)? {
            Some(birth) => birth.forked(log.facts())?.and_then(|fork| fork.point()).map(|point| point.cut.basis.version()),
            None => None,
        };
        if let Some(through) = inherited.filter(|through| cut <= *through) {
            return Err(rtdb_writer::cut_evidence::inherited_cut(cut.0, through));
        }
        let at = if evidence.is_split() {
            let runtime = self.open_fork_runtime(&log, &observed).await?;
            runtime.lifecycle.fork(ForkRequest::Position { log: &log, observed: &observed, version: cut }).await?
        } else {
            observed.head.value.recorded()
        };
        let frame = self.cut_frame_at_observation(db, &log, &observed, at).await?.ok_or_else(|| Anomaly::from_code(
            rtdb_writer::errors::SEAL_UNAVAILABLE, "The exact seal and frame of the final cut are unavailable; retry the seal",
        ))?;
        if frame.checked_home_version(DatabaseId::from(db.0), at, log.facts())? != cut {
            return Err(head_moved(db, "the terminal seal's final cut changed"));
        }
        KeptSeal::of(&frame).map(Some)
    }

    pub(super) async fn cut_seal_at_observation(
        &self, db: Db, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, at: Lsn,
    ) -> Result<Option<WriterSeal>> {
        if let Some((genesis, seal)) = log.seal_holding_from(observed, at).await.map_err(log_error)?.into_option_or_loss()? {
            return Ok(Some(WriterSeal { genesis, seal: Some(seal) }));
        }
        if let Some(seal) = self.parked_seal_at(db, &observed.head.value, at).await? {
            return Ok(Some(seal));
        }
        self.kept_fork_seal(db, at).await
    }

    pub(super) async fn cut_time_at(
        &self, db: Db, observed: &rtdb_log::scoped_head::HeadObservation, version: Version,
    ) -> Result<Option<i64>> {
        if fork_w29_step::cut_is_empty(version.0) { return Ok(None); }
        let log = self.log(db);
        let reader = self.open_fork_reader(&log, observed).await?;
        Ok(reader.restore_cap_time(version).await?.map(|time| time.0))
    }

    async fn kept_fork_seal(&self, db: Db, at: Lsn) -> Result<Option<WriterSeal>> {
        Ok(self.archived_cut(db, at).await?.map(|frame| frame.witness))
    }

    async fn archived_cut(&self, db: Db, at: Lsn) -> Result<Option<SealedFrame>> {
        let storage = self.databases.opener();
        rtdb_fold_persisted::history::evidence::archived_frame(
            storage.buffers().object_store().as_ref(), storage.domain_name(), db.0, at, self.log(db).verifier.now().replication(),
        ).await
    }

    /// The frame at `db`'s record `at` under the exact seal of its batch, from the keepers or from the archive. The archive holds
    /// each frame before its segment is dropped.
    pub(super) async fn cut_frame_at_observation(
        &self, db: Db, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation, at: Lsn,
    ) -> Result<Option<SealedFrame>> {
        match rtdb_fold_persisted::history::evidence::live_frame(log, observed, at).await? {
            Some(frame) => Ok(Some(frame)),
            None => self.archived_cut(db, at).await,
        }
    }

    /// The exact seal of the batch holding `at` that `head`, parked or ended, still carries.
    pub(crate) async fn parked_seal_at(&self, db: Db, head: &Head, at: Lsn) -> Result<Option<WriterSeal>> {
        let Some(checkpoint) = head.checkpoint() else { return Ok(None) };
        let CheckpointEvidence::Committed { batch_seal, .. } = &checkpoint.evidence else { return Ok(None) };
        if let Some(ParkedSeal::Exact { sealed, .. }) = self.records.parked_seal(&self.cell, db).await? {
            let kept = WriterSeal::decode(&sealed)
                .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::PARKED_SEAL, "A kept parked seal does not decode"))?;
            if kept.opens_checkpoint(checkpoint, at) {
                return Ok(Some(kept));
            }
        }
        if !batch_seal.holds(at) {
            return Ok(None);
        }
        let Some(segment) = self.log(db).checkpoint_genesis(checkpoint, at).await.map_err(log_error)?.into_option_or_loss()? else {
            return Ok(None);
        };
        let witness = WriterSeal { genesis: segment.genesis, seal: Some(*batch_seal) };
        if !witness.opens_checkpoint(checkpoint, at) { return Err(evidence_mismatch()); }
        Ok(Some(witness))
    }

    async fn open_fork_runtime(
        &self, log: &rtdb_log::DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation,
    ) -> Result<RuntimeBundle> {
        let reader = self.open_fork_reader(log, observed).await?;
        self.databases.opener().runtime(Arc::new(reader)).await
    }

    pub(super) async fn open_fork_reader(
        &self, log: &DatabaseLog, observed: &rtdb_log::scoped_head::HeadObservation,
    ) -> Result<WriterHandle> {
        let storage = self.databases.opener();
        let (is_end, end_has_root) = match &observed.head.value {
            Head::End { root, .. } => (true, root.is_some()),
            Head::Hot { .. } | Head::Cold(_) => (false, false),
        };
        match fork_step::fork_reader_mode(is_end, end_has_root) {
            fork_step::ForkReaderMode::SealedEnd => storage.sealed_reader_at_head(log.clone(), observed.head.clone()).await,
            fork_step::ForkReaderMode::EndedMember => storage.ended_member_reader(log.clone(), observed.head.clone()).await,
            fork_step::ForkReaderMode::ActiveOrCold => storage.reader_at_head(
                log.clone(), observed.head.clone(), storage.buffers().object_store().as_ref(),
            ).await,
        }
    }
}

impl Seats {
    /// Checks the occupied child's signed birth or registered birth image against the discard request.
    pub async fn verify_discard_birth(&self, child: Db, target: &ForkDiscardTarget) -> Result<VerifiedDiscardBirth> {
        let log = self.log(child);
        let expected_key = rtdb_log::feed_key::at_birth(&target.feed_key, child.0);
        let feed_key = logkeeper_contract::FeedKey::new(expected_key).ok_or_else(conflict)?;
        let observed = self.observe(child).await?.ok_or_else(conflict)?;
        let birth = if log.scoped_heads().is_some() {
            observed.fork_birth(&log.db).map_err(log_error)?
        } else {
            log.fork_birth_evidence(&observed.head.value).await?
        };
        let requested = Version(target.cut.position);
        if let Some(birth) = birth {
            let point = birth.branch(log.facts())?.ok_or_else(conflict)?;
            if !fork_w29_step::signed_birth_matches(
                birth.witness.genesis.db.same_database(&log.db),
                birth.witness.genesis.feed_key == feed_key,
                point.cut.basis.database.0 == target.parent.0.into_bytes(),
                point.cut.basis.version() == requested,
                point.time_micros() == target.cut.time_micros,
            )
                || point.filter.is_some() != target.filtered
            {
                return Err(conflict());
            }
            return Ok(VerifiedDiscardBirth::Sealed(birth.encode()?));
        }
        self.unsigned_discard_birth(child, target, requested, &observed.head.value, &feed_key).await
    }

    /// The registered birth image of a child whose head carries no signed birth.
    async fn registered_birth(&self, child: Db) -> Result<RegisteredForkBirth> {
        let buffers = self.databases.opener().buffers();
        RegisteredForkBirth::current(buffers.object_store().as_ref(), child.0).await?.ok_or_else(conflict)
    }

    /// The basis on which `head` stands over the birth image. None where it stands over another root.
    fn birth_basis<'a>(head: &'a Head, image: &RootImage, feed_key: &FeedKey) -> Option<&'a RootBasis> {
        let basis = match head {
            Head::Cold(cold) if cold.root == image.root => &cold.basis,
            Head::Hot { genesis, .. } if genesis.feed_key == *feed_key => return Self::hot_birth_basis(&genesis.predecessor, image),
            Head::End { root, end, basis, .. } if fork_w34_step::ended_over_image(
                *end == image.through, root.as_ref().map(|root| root == &image.root),
            ) => basis,
            _ => return None,
        };
        Some(basis)
    }

    fn hot_birth_basis<'a>(predecessor: &'a Predecessor, image: &RootImage) -> Option<&'a RootBasis> {
        let basis = match predecessor {
            Predecessor::Root { basis, digest, through, .. }
                if *through == image.through && *digest == logkeeper_contract::root_digest(&image.root) => basis,
            _ => return None,
        };
        Some(basis)
    }

    /// Refuses a registered birth on another basis, of another parent, of a declared loss, or with another selection.
    fn require_ordered_birth(child: Db, target: &ForkDiscardTarget, registered: &RegisteredForkBirth, basis: &RootBasis) -> Result<()> {
        use rtdb_fold_persisted::durable_roots::ForkCut;
        let (image, fork) = (registered.image(), registered.fork());
        if basis != &image.basis || fork.parent != target.parent.0 || matches!(fork.cut, ForkCut::DeclaredLoss { .. }) {
            return Err(conflict());
        }
        let exact = match fork.cut {
            ForkCut::Exact { time, .. } => Some(time.0),
            _ => None,
        };
        let time_micros = fork_w29_step::discard_cut_time(
            fork.filtered_child(fork.parent, child.0).map(|filtered| filtered.time.0), exact, fork.as_of().map(|time| time.0),
        );
        // The selection itself is not compared or opened: an erase can have destroyed it.
        if time_micros != target.cut.time_micros || fork.filtered.is_some() != target.filtered {
            return Err(conflict());
        }
        Ok(())
    }

    /// Checks the registered birth image of a child without a signed birth, and gives the cut of its root.
    async fn unsigned_discard_birth(
        &self, child: Db, target: &ForkDiscardTarget, requested: Version, head: &Head, feed_key: &FeedKey,
    ) -> Result<VerifiedDiscardBirth> {
        let registered = self.registered_birth(child).await?;
        let image = registered.image();
        let basis = Self::birth_basis(head, image, feed_key).ok_or_else(conflict)?;
        Self::require_ordered_birth(child, target, &registered, basis)?;
        let folded = self.fold_fork_birth(&registered).await?;
        if folded.inherited_birth_version() != Some(requested) {
            return Err(conflict());
        }
        Ok(VerifiedDiscardBirth::Unsealed { root_lsn: rtdb_value::coord::Lsn(image.through.0) })
    }

    #[allow(clippy::too_many_arguments)]
    async fn stage_fork_root_image(
        &self, parent: Db, child: Db, cut_position: u64, window: Option<Duration>,
        selection: Option<(ForkScopeFilter, TimedCut)>, fixed_parent: Option<&rtdb_log::scoped_head::HeadObservation>,
        custody_edep: Option<u64>, terms: rtdb_history::lineage::BirthTerms,
    ) -> Result<(Bytes, RootBasis)> {
        let from = ForkFrom::Position(cut_position);
        self.write_fork_staging(child, |staging| async move {
            let cold = self.ordinary_fork_image(parent, child, from, window, selection, staging.clone(), fixed_parent, terms).await
                .inspect_err(|refused| self.report_refused_fork(parent, refused))?;
            self.publish_birth_root(parent, child, cold.with_birth_custody_edep(custody_edep)?, staging).await
        }).await
    }

    /// The root `child` is born on as a fork of `parent` at `cut_position`, optionally filtered: from the parent's
    /// writer when it is seated here (it rolls in place inside the fork when it must), else from its newest
    /// root. Every staged upload runs under a fork-staging attempt whose collection is armed before any write.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn fork_root(
        &self, parent: Db, child: Db, cut_position: u64, filter: Option<&ForkScopeFilter>, window: Option<Duration>,
        custody_edep: Option<u64>, terms: rtdb_history::lineage::BirthTerms, kept_by: Option<AdmittedRestore>,
    ) -> Result<(Bytes, RootBasis)> {
        let observed = self.observe(parent).await?.ok_or_else(no_head)?;
        let log = self.log(parent);
        let moving = self.require_fork_parent(&log, &observed, Version(cut_position), kept_by).await?;
        // The edge is open, so a list of the parent's forks that does not name this one saw an ended parent before this read
        // (`RTDB.Cell.ForkList`). Only a sealed cut that is still retained is forked after the end.
        let ended = !moving && matches!(&observed.head.value, Head::End { .. });
        if ended && !self.retained_terminal_cut(&log, parent, &observed.head, Version(cut_position)).await? {
            return Err(Anomaly::gone(format!("{parent} has ended")));
        }
        let fixed_parent = fork_step::fork_parent_uses_fixed_head(moving, ended).then_some(&observed);
        let selection = self.timed_selection(parent, cut_position, filter, fixed_parent).await?;
        self.stage_fork_root_image(parent, child, cut_position, window, selection, fixed_parent, custody_edep, terms).await
    }

    /// The admitted filter of a fork with its cut, timed by the head that is fixed or by the writer.
    async fn timed_selection(
        &self, parent: Db, cut_position: u64, filter: Option<&ForkScopeFilter>, fixed_parent: Option<&rtdb_log::scoped_head::HeadObservation>,
    ) -> Result<Option<(ForkScopeFilter, TimedCut)>> {
        let selection = match filter {
            Some(filter) => {
                rtdb_history::fork_scope::admit_fork_filter(filter)?;
                let time_micros = match fixed_parent {
                    Some(observed) => self.cut_time_at(parent, observed, Version(cut_position)).await?,
                    None => self.cut_time(parent, Version(cut_position)).await?,
                }.ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"))?;
                let cut = TimedCut { basis: Cut::new(*parent.0.as_bytes(), cut_position), system_time: Timestamp(time_micros) };
                Some((filter.clone(), cut))
            }
            None => None,
        };
        Ok(selection)
    }

    async fn prepare_staging_attempt(
        &self, child: Db,
    ) -> Result<(ForkStaging, PendingForkStaging, DueMarker, String)> {
        let entropy = self.databases.opener().store().keys().entropy().as_ref();
        let attempt = crate::fresh_uuid(entropy)?;
        let token = attempt.simple().to_string();
        let stages = self.databases.collection().fork_staging(child)?;
        let hi = self.fork_time(rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?.hi_micros();
        let keeper_deadline = fork_w29_step::staging_deadline_ms(hi.div_euclid(1_000), rtdb_cell_records::timing::millis(STAGING_BOUND));
        let wall = fork_step::non_negative_wall_ms(self.databases.opener().settings().wall.now().as_millis());
        let mut due = DueMarker::of_db(self.pool.clone(), cleanup_at(wall, hi, STAGING_BOUND), DueKind::ForkStaging, child);
        due.id = format!("{child}.{token}");
        let preparing = behind_its_timer(&self.registers.timers(), &due, &self.node, &stages, attempt, keeper_deadline).await?;
        Ok((stages, preparing, due, token))
    }

    /// Runs `write` under a fresh fork-staging attempt of `child`. The preparer publishes its own cleanup (the
    /// pool-level collection item) before admitting any storage write, with a keeper-witnessed expiry deadline (never
    /// host wall clock), then checks both disposition and storage disposal after publishing `Writing`.
    /// Register cleanup can forget an attached disposition but cannot reopen disposed storage. If `write` fails, the
    /// staging attempt closes immediately (`abort`) so collection drains without waiting for expiry.
    pub(super) async fn write_fork_staging<T, F: Future<Output = Result<T>>>(
        &self, child: Db, write: impl FnOnce(WritingForkStaging) -> F,
    ) -> Result<T> {
        let (stages, preparing, due, token) = self.prepare_staging_attempt(child).await?;
        // A timer that fired between the two found no row and can be gone. An arm that meets its claim outlives it.
        self.registers.timers().arm_named(&due, self.node.as_str(), Some(&token)).await?;
        let writing = stages.start(preparing).await?;
        let admission = async {
            if self.records.fork_disposition(&self.pool, child).await?.is_some() {
                return Err(Anomaly::gone("The fork reservation has a disposition"));
            }
            let records = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.databases.opener().store().as_ref());
            if records.fork_staging_closed(child.0).await? {
                return Err(Anomaly::gone("The fork child is retiring"));
            }
            Ok(())
        }.await;
        if let Err(error) = admission {
            writing.finish().await?;
            return Err(error);
        }
        match write(writing.clone()).await {
            Ok(staged) => {
                writing.finish().await?;
                Ok(staged)
            }
            Err(error) => {
                let _ = writing.abort().await;
                Err(error)
            }
        }
    }

    /// The signed birth `child`'s head carries, once it has one.
    pub async fn fork_birth(&self, child: Db) -> Result<Option<Vec<u8>>> {
        let Some(observed) = self.observe(child).await? else { return Ok(None) };
        self.log(child).fork_birth_evidence(&observed.head.value).await?.map(|birth| birth.encode()).transpose()
    }

    /// The keepers' X-7 witnessed true-time interval (`earliest_end_us`, `latest_begin_us`) paired
    /// with exact `policy_floor` and fleet `effective_bounds`, checked against this cell under
    /// cluster consistency and the pool's clock bounds: fork expiry and cell-level idle
    /// reclamation rely on it without needing any held database.
    pub async fn fork_time(&self, minimum: rtdb_cell_records::timing::ValidatedClockBounds) -> Result<rtdb_cell_records::timing::ForkTimeWitness> {
        fork_time(&self.own, minimum).await
    }
}

/// Whether the parent's own seal of the batch holding `at` is the one that the order carries, and both verify.
fn require_sealed_cut(exact: &WriterSeal, asked: &WriterSeal, at: Lsn) -> Result<()> {
    let genesis = &exact.genesis;
    if genesis != &asked.genesis
        || !matches!((exact.seal, asked.seal), (Some(exact), Some(asked))
            if exact.holds(at) && exact.reseals(&asked) && VerifiedSeal::verify(genesis, &asked).is_ok()
                && (exact == asked || VerifiedSeal::verify(genesis, &exact).is_ok()))
    {
        return Err(evidence_mismatch());
    }
    Ok(())
}

/// When a timer fires that takes back what an attempt left `bound` after the keepers' `hi_micros`. A wall clock that runs ahead
/// is held to the keepers' upper end, so it cannot put the timer off for as long as it is wrong. The timer that fires early
/// finds that its deadline has not passed for the keepers' lower end, and waits again.
pub(super) fn cleanup_at(wall_ms: i64, hi_micros: i64, bound: Duration) -> rtdb_store::register::Millis {
    fork_step::cleanup_deadline_ms(wall_ms, hi_micros.div_euclid(1_000), rtdb_cell_records::timing::millis(bound))
}

/// The time of `pool`'s keepers, which every pool-level timer of a birth is armed and fired by.
pub async fn fork_time(
    pool: &rtdb_log::PoolLog, minimum: rtdb_cell_records::timing::ValidatedClockBounds,
) -> Result<rtdb_cell_records::timing::ForkTimeWitness> {
    let witnessed = rtdb_log::KeeperTime::new(&pool.database(uuid::Uuid::nil()))
        .witness_scope_for_policy(minimum.into_inner())
        .await
        .map_err(|error| {
            Anomaly::from_code(
                rtdb_cell_records::errors::WITNESS_UNCHECKED,
                format!("The keepers' time witness for fork expiry does not check ({error}); retry"),
            )
        })?;
    rtdb_cell_records::timing::ForkTimeWitness::from_witnessed(witnessed)
}
