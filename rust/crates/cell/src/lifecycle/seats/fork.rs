//! Two-phase fork preparation on the node's [`Seats`]: verifies signed parent cut evidence and cut time,
//! arms fork expiry and edge collection, stages uploads under a fork-staging attempt, and adopts the child's
//! `Cold{ForkRoot}` head without binding a pool name yet (`Attach` binds it).

use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use logkeeper_contract::{CheckpointEvidence, Head, Lsn, Refusal, RootBasis, WriteError};
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::durable_roots::{ColdImage as RootImage, ColdRoot};
use rtdb_fold_persisted::durable_roots::retained::{RegisteredForkBirth, RegisteredRetainedRoot};
use rtdb_history::fork_filter::ForkFilter;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_log::writer_seal::WriterSeal;
use rtdb_log::{log_error, write_error};
use rtdb_value::coord::TerminalCut;
use rtdb_log::terminal_register::TerminalRecord;
use rtdb_store::fork_upload::staging::WritingForkStaging;
use rtdb_store::register::Db;
use rtdb_value::coord::{Cut, DatabaseId, TimedCut, Version};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::timestamp::Timestamp;

use super::Seats;
use crate::decide::{self, Place};
use crate::due_queue::{DueKind, DueMarker};
use crate::lifecycle::acts::{Born, ForkParentEvidence, PreparedFork};
use crate::records::ParkedSeal;

/// How long a fork edge stays open before its due item closes it if the preparer crashes after adopting.
const FORK_EDGE_BOUND: Duration = Duration::from_secs(300);

fn evidence_mismatch() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_EVIDENCE, "The evidence does not anchor the parent's exact cut")
}

/// Admits the carried parent certificate (SHARD decision 1): the shard runtime opens it, refusing malformed content typed, and
/// this checks it certifies the parent's exact cut in the expected incarnation.
fn require_incarnation(
    certificate: Option<&rtdb_history::evidence::PlacedEvidence>, cut: Version,
    incarnation: Option<rtdb_value::coord::Lsn>,
) -> Result<()> {
    match (certificate, incarnation) {
        (None, None) => Ok(()),
        (Some(evidence), Some(expected)) => {
            if rtdb_shard::certified_cut(evidence)? == (cut, expected) {
                Ok(())
            } else {
                Err(evidence_mismatch())
            }
        }
        _ => Err(evidence_mismatch()),
    }
}

fn unreadable_stream() -> Anomaly {
    Anomaly::from_code(crate::errors::STREAM_COORDINATES, "The parent's stream map is unreadable; retry")
}

impl Seats {
    pub(super) async fn parent_certificate(
        &self, parent: Db, cut: Version,
    ) -> Result<Option<rtdb_history::evidence::PlacedEvidence>> {
        use rtdb_shard::WriterShards as _;

        if let Some(serving) = self.held(parent)
            && let Some(reads) = serving.writer().shard_reads().await?
        {
            let from = reads.placement.mark_fold_state().placed_from();
            if from == 0 || cut.0 < from { return Ok(None); }
            rtdb_shard::CertifiedRounds::new().mark_for(&reads, cut, None).await?;
            let reads = serving.writer().shard_reads().await?.ok_or_else(|| {
                Anomaly::from_code(rtdb_shard::CERTIFICATE_REQUIRED, "The fork's placed parent is no longer seated")
                    .with_context("cut", cut.0.into())
            })?;
            let selection = rtdb_history::certificate::Selection { tables: Vec::new(), windows: vec![rtdb_value::cell::CellRange::ALL] };
            let incarnation = reads.placement.mark_fold_state().incarnation().marker_position();
            return reads.authenticated_evidence(parent.0, cut, &selection, &rtdb_history::certificate::ReadKind::Coverage, None, incarnation)
                .await.map(Some);
        }
        let reader = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
        reader.load_newest_root().await?;
        let head = reader.applied_head().await?;
        let placement = head.meta.shard_placement();
        let from = placement.mark_fold_state().placed_from();
        if from == 0 || cut.0 < from { return Ok(None); }
        let logs = reader.certificate_logs().await?;
        rtdb_shard::authenticate_retained_evidence(logs.as_ref(), parent.0, placement, cut).await
    }

    /// Prepares a two-phase fork (`PrepareFork` / `PrepareFilteredFork`): checks an existing child birth
    /// idempotently, verifies signed parent cut evidence and exact cut time (including a retained terminal
    /// parent cut), arms the fork expiry and edge markers, stages the birth root under a fork-staging
    /// attempt, and adopts the child's `Cold{ForkRoot}` head. No pool name is bound yet.
    pub async fn prepare_fork(&self, child: Db, fork: &PreparedFork) -> Result<Born> {
        let parent = fork.parent;
        if parent == child {
            return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
        }
        let version = Version(fork.cut.position);
        let certified = match &fork.evidence {
            ForkParentEvidence::LogSeal(_) => None,
            ForkParentEvidence::Certified(proof) => {
                if proof.basis() != Cut::new(*parent.0.as_bytes(), version.0) || fork.cut.time_micros.is_none() {
                    return Err(evidence_mismatch());
                }
                Some(proof)
            }
        };
        let incarnation = certified.map(|proof| rtdb_shard::certified_cut(proof.certificate()).map(|(_, incarnation)| incarnation))
            .transpose()?;
        let selection = fork
            .filter
            .as_ref()
            .map(|filter| {
                rtdb_history::fork_filter::admit_fork_filter(filter)?;
                let time_micros = fork.cut.time_micros.ok_or_else(|| {
                    Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time")
                })?;
                Ok::<_, Anomaly>((filter.clone(), fork.cut.position, time_micros))
            })
            .transpose()?;

        if let Some(existing) = self.observe(child).await? {
            if matches!(existing.head.value, Head::End { .. }) {
                return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{child} ended; no database is born under it again")));
            }
            if self.matches_existing_fork(parent, child, fork.cut, selection.as_ref(), &existing.head.value).await? {
                match &fork.evidence {
                    ForkParentEvidence::LogSeal(seal) => self.verify_fork_log_cut(parent, fork.cut, seal).await?,
                    ForkParentEvidence::Certified(_) => {
                        let held = existing.parent_certificate().map_err(log_error)?;
                        require_incarnation(held.as_ref(), version, incarnation)?;
                    }
                }
                return self.born(child, existing).await;
            }
            return Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"));
        }

        let parent_log = self.log(parent);
        let observed = self.observe(parent).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNKNOWN_DATABASE, format!("{parent} does not exist"))
        })?;
        let current = observed.head.clone();
        let place = decide::place(&current, self.me, &self.pool);
        match &place {
            Place::Ended { .. } => {
                if !self.retained_terminal_cut(parent, &current, version).await? {
                    return Err(Anomaly::gone(format!("{parent} has ended")));
                }
            }
            Place::Writer(_) => {
                return Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{parent}: another node writes it; its writer prepares its fork")));
            }
            Place::Here | Place::Parked { .. } => {}
        }
        if let Some(mark) = observed.undone_restore(&parent_log.db, rtdb_value::coord::Version(fork.cut.position))? {
            let cap_time = (mark.position > 0 && mark.cap != Timestamp::MIN).then_some(mark.cap.0);
            return Err(Anomaly::cut_undone(*parent.0.as_bytes(), mark.at, mark.position, cap_time));
        }

        if let ForkParentEvidence::LogSeal(seal) = &fork.evidence {
            self.verify_fork_log_cut_at(parent, &observed, fork.cut, seal).await?;
        }

        if certified.is_none()
            && let Some((filter, position, time_micros)) = &selection
            && let Some((root, basis)) = self.prepared_filtered_fork(parent, child, filter, *position, *time_micros).await?
        {
            self.adopt_fork_head(parent, child, version, root, basis, incarnation).await?;
            if let Err(error) = self.databases.collection().close_fork_edge(self.databases.opener(), &self.log(parent), child.0).await {
                tracing::warn!(target: "rtdb_multi::cell", %child, code = %error.code.name, "A settled fork's edge stays open until its timer");
            }
            let adopted = self.observe(child).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
            if matches!(adopted.head.value, Head::End { .. }) {
                return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{child} ended")));
            }
            return self.born(child, adopted).await;
        }

        let expiry = DueMarker::of_db(self.pool.clone(), fork.expires_at, DueKind::Fork, child);
        self.registers.timers().arm_named(&expiry, self.node.as_str(), None).await?;
        let wall = self.databases.opener().settings().wall.now().as_millis().max(0);
        let edge = DueMarker::of_db(
            self.pool.clone(),
            wall.saturating_add(crate::lifecycle::millis(FORK_EDGE_BOUND)),
            DueKind::ForkEdge,
            child,
        );
        self.registers.timers().arm_named(&edge, self.node.as_str(), Some(&parent.to_string())).await?;

        let from = fork.cut.time_micros.map_or(ForkFrom::Position(fork.cut.position), |time_micros| {
            ForkFrom::Exact { position: fork.cut.position, time: Timestamp(time_micros) }
        });
        let filter_arg = selection.as_ref().map(|(filter, position, time_micros)| {
            (
                filter.clone(),
                TimedCut { basis: Cut::new(*parent.0.as_bytes(), *position), system_time: Timestamp(*time_micros) },
            )
        });
        let (root, basis) = self
            .write_fork_staging(child, |staging| async move {
                let cold = if let Some(proof) = certified {
                    let time = Timestamp(fork.cut.time_micros.ok_or_else(evidence_mismatch)?);
                    let serving = self.held(parent);
                    let reader;
                    let writer = if let Some(serving) = &serving {
                        serving.writer()
                    } else {
                        reader = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
                        reader.load_newest_root().await?;
                        &reader
                    };
                    writer.certified_fork_image(child.0, proof.clone(), time, fork.window, fork.filter.clone(), staging.clone()).await?
                } else {
                    match self.held(parent) {
                        Some(serving) => {
                            serving
                                .writer()
                                .fork_image(child.0, from, Some(fork.window), fork.window, filter_arg, Some(staging.clone()))
                                .await?
                        }
                        None => {
                            let database = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
                            let birth_time = rtdb_log::KeeperTime::new(&self.own.database(parent.0))
                                .witness()
                                .await?
                                .upper();
                            let origin = database.cold_fork_point(child.0, from).await?.with_birth_time(birth_time);
                            match &filter_arg {
                                Some((filter, cut)) => {
                                    database
                                        .filtered_birth(child.0, &origin, fork.window, filter, *cut, Some(staging.clone()))
                                        .await?
                                }
                                None => database.shared_birth(child.0, &origin, fork.window, Some(staging.clone())).await?,
                            }
                        }
                    }
                };
                self.publish_staged_fork_birth(parent, child, cold.with_birth_custody_edep(fork.custody_edep)?, selection.as_ref(), Some(staging)).await
            })
            .await?;

        self.adopt_fork_head(parent, child, version, root, basis, incarnation).await?;
        if self.databases.collection().close_fork_edge(self.databases.opener(), &self.log(parent), child.0).await.is_ok() {
            let _ = self.registers.timers().clear(&edge).await;
        }
        let adopted = self.observe(child).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if matches!(adopted.head.value, Head::End { .. }) {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{child} ended")));
        }
        self.born(child, adopted).await
    }

    async fn adopt_fork_head(
        &self, parent: Db, child: Db, cut: Version, root: Bytes, basis: RootBasis,
        incarnation: Option<rtdb_value::coord::Lsn>,
    ) -> Result<()> {
        let registered = self.registered_fork_image(child, &root, &basis).await?;
        self.check_registered_fork_floor(parent, &registered, cut).await?;
        let log = self.log(child);
        let folded = self.fold_fork_birth(&registered).await?;
        let roots = self.fork_reaction_roots(&registered, &folded, None).await?;
        let certificate = self.parent_certificate(parent, cut).await?;
        require_incarnation(certificate.as_ref(), cut, incarnation)?;
        let image = registered.image();
        match log.adopt_fork_with_evidence(image.root.clone(), image.basis.clone(), roots, certificate.as_ref()).await {
            Ok(_) => Ok(()),
            Err(error @ WriteError::Unknown(_)) => {
                self.observe(child).await?.ok_or_else(|| write_error(error))?;
                Ok(())
            }
            Err(error @ WriteError::Definite(Refusal::Exists)) => {
                let existing = self.observe(child).await?;
                if existing.as_ref().is_some_and(|obs| {
                    matches!(&obs.head.value, Head::Cold(image) if image.root == root && image.basis == basis)
                }) {
                    Ok(())
                } else {
                    Err(write_error(error))
                }
            }
            Err(error) => Err(write_error(error)),
        }
    }

    /// Check the Keeper floor again before a staged fork can acquire its own head.
    /// This observation is after lineage registration and bounds any raise racing the registration.
    pub(super) async fn check_registered_fork_floor(
        &self, parent: Db, registered: &RegisteredForkBirth, cut: Version,
    ) -> Result<()> {
        let log = self.log(parent);
        let observed = self.observe(parent).await?.ok_or_else(evidence_mismatch)?;
        if observed.placement_mark().is_none() {
            return Ok(());
        }
        let fork = registered.fork();
        let store = self.databases.opener().buffers();
        let store = store.object_store();
        let source = RegisteredRetainedRoot::require(store.as_ref(), parent.0, Lsn(fork.at), fork.root).await?;
        let parent_floor = RestorableFloor::from_head(&observed.head).map_err(log_error)?;
        source.check_fork_floor(store.as_ref(), cut, Version(parent_floor.position)).await
    }

    pub(super) async fn registered_fork_image(&self, child: Db, root: &[u8], basis: &RootBasis) -> Result<RegisteredForkBirth> {
        let buffers = self.databases.opener().buffers();
        RegisteredForkBirth::require_image(buffers.object_store().as_ref(), child.0, root, basis).await
    }

    pub(super) async fn fold_fork_birth(
        &self, registered: &RegisteredForkBirth,
    ) -> Result<Arc<rtdb_fold_persisted::history::DbHead>> {
        self.databases.opener().reader_state(registered.database()).await?.folded_fork_birth(registered).await
    }

    /// `successor` is what `D′`'s composition answered (SHARD-v2 R60 P1 §4, `u = C`): the cut and every owner's root at it, `None`
    /// for every other birth.
    pub(super) async fn fork_reaction_roots(
        &self, registered: &RegisteredForkBirth, folded: &rtdb_fold_persisted::history::DbHead,
        successor: Option<&rtdb_writer::plane::SuccessorSources>,
    ) -> Result<rtdb_log::deadline::RowDeadlineRoots> {
        use rtdb_fold_persisted::{durable_roots::ForkCut, row_deadlines::RowDeadlineIndex};
        use rtdb_log::deadline::RowDeadlineRoots;
        use rtdb_store::register::Pool;

        let storage = self.databases.opener();
        let Some(objects) = storage.row_deadline_store() else { return Ok(RowDeadlineRoots::default()); };
        let child = Db(registered.database());
        let fork = registered.fork();
        let root = registered.image().root.as_ref();
        // SHARD-v2 R60 P1 §4, seam D: a child born from a parent whose owners other than home held cells at u composes its deadline
        // state from every listing. N = 1, and a parent home held whole at u, take the parent's log alone, as today.
        if let Some(sources) = self.birth_deadline_sources(child, fork, successor).await? {
            // RE5(b): a fork child born on a composed catalog holds every listing's files by reference; they are re-purged before
            // its head is adopted, so it serves nothing a K11 rewrite after a listing's root would have removed.
            if matches!(fork.cut, ForkCut::Exact { .. }) && fork.shared.as_ref().is_some_and(|shared| shared.owner == child.0) {
                self.repurge_composed_birth(child, fork, &sources).await?;
            }
            return self.compose_birth_deadlines(child, root, &sources).await;
        }
        let parent = Db(match fork.cut {
            ForkCut::DeclaredLoss { lost } => lost,
            _ => fork.parent,
        });
        let position = folded.inherited_birth_version().ok_or_else(|| {
            Anomaly::from_code(rtdb_writer::errors::FORK_PARENT, "The fork birth has no inherited version for its reactions")
        })?;
        let parent_log = self.log(parent);
        let observed = parent_log.head().await.map_err(log_error)?;
        let Some(slots) = parent_log.retained_deadline_slots(&observed).await.map_err(log_error)? else {
            return Ok(RowDeadlineRoots::default());
        };
        let filter = storage.record_keys().open_staged_fork_filter(child.0, fork).await?;
        if filter.is_none() && fork.filtered_child(fork.parent, child.0).is_some() {
            return Err(rtdb_log::seal_pack::malformed());
        }
        let memory = &storage.settings().memory;
        let parent_pool = Pool::new(parent_log.db.pool.name.as_str());
        let source = RowDeadlineIndex::new(objects, memory, &parent_pool, parent);
        let target = RowDeadlineIndex::new(objects, memory, &self.pool, child);
        target.stage_fork_reactions(
            &source, RowDeadlineRoots { slots: Some(slots), fired: None },
            position, logkeeper_contract::root_digest(root), filter.as_ref().map(|opening| &opening.filter),
        ).await
    }

    /// What a birth at N > 1 reads its child's deadline state from (SHARD-v2 R60 P1 §4, seam D), `None` where the parent's map shows
    /// no shard other than home holding a cell at the birth's `u`:
    ///
    /// - a fork child composed at `u = w` (a capped shared or filtered birth at an exact cut, `w` the placement version folded
    ///   in the root of roots it pins): the parent home's head, from its writer here or loaded from its newest root,
    ///   with every listed owner root ([`rtdb_shard::BirthDeadlineSources::of_fork`]); an owner that had not adopted at `u` refuses
    ///   retryably;
    /// - D′, the successor of a lost home, at `u = C`, the position its root is born at: the lost home's durable head and the owners'
    ///   roots it lists, each in the database that held the owner's stream at `C` ([`rtdb_shard::BirthDeadlineSources::of_successor`]);
    ///   an owner that had not adopted by `C` gives its cells' slots to its giver. A root of an owner short of `C` refuses
    ///   `rtdb.shard/fork-unflushed`, retryably: the D′ procedure flushes its survivors to `C` and passes its own listings to
    ///   [`Seats::compose_birth_deadlines`].
    async fn birth_deadline_sources(
        &self, child: Db, fork: &rtdb_fold_persisted::durable_roots::ForkRoot, successor: Option<&rtdb_writer::plane::SuccessorSources>,
    ) -> Result<Option<rtdb_shard::BirthDeadlineSources>> {
        use rtdb_fold_persisted::durable_roots::ForkCut;
        match fork.cut {
            ForkCut::Exact { position, time, .. }
                if fork.shared.as_ref().is_some_and(|shared| shared.owner == child.0) || fork.filtered_child(fork.parent, child.0).is_some() =>
            {
                let parent = Db(fork.parent);
                let home = match self.held(parent) {
                    Some(serving) => serving.writer().applied_head().await?,
                    None => {
                        let reader = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
                        reader.load_newest_root().await?;
                        reader.applied_head().await?
                    }
                };
                if home.meta.shard_placement().is_absent() {
                    return Ok(None);
                }
                let cut = TimedCut { basis: Cut::new(*fork.parent.as_bytes(), position), system_time: time };
                let buffers = self.databases.opener().buffers();
                let retained = RegisteredRetainedRoot::require(
                    buffers.object_store().as_ref(), fork.parent, Lsn(fork.at), fork.root,
                ).await?;
                let placement = rtdb_shard::BirthPlacementVersion::from_root(home.catalog(), retained).await?;
                rtdb_shard::BirthDeadlineSources::of_fork(home, fork.parent, placement, cut).await
            }
            ForkCut::DeclaredLoss { lost } => {
                let reader = self.databases.reader_database(DatabaseId::from(lost)).await?;
                reader.load_newest_root().await?;
                let home = reader.applied_head().await?;
                if home.meta.shard_placement().is_absent() {
                    return Ok(None);
                }
                // u = C, the cut D′'s composition fixed (its birth cap and the first mark of its restore chain), never `fork.at`, the
                // lost checkpoint's log position; and every owner's root at C as the composition flushed or listed it. A placed
                // lost home's successor is composed in the same birth that reads this, so its sources are always at hand here.
                let sources = successor.ok_or_else(|| Anomaly::from_code(crate::errors::LOSS_DURABLE_PENDING,
                    "A lost home of shards' successor composes its deadline state from its composition's listings; declare the loss again"))?;
                rtdb_shard::BirthDeadlineSources::of_successor(home, lost, sources.cut, &sources.owners).await
            }
            _ => Ok(None),
        }
    }

    /// RE5(b) of a fork child born on a catalog composed from every listing of its parent at `u` (SHARD-v2 R60 RE5(b), P1 §4): before
    /// the child's head is adopted, K11 is re-run over its inherited files for every closed unit whose purge frontier in the child's
    /// root is absent or below the newest K11 completion at a listing's database, the same re-purge a loss successor runs
    /// (`WriterReclaim::repurge_inherited`). The child's root holds the lowest purge frontier of every listing for each unit
    /// (`birth_head`), so a file two listings share is judged at the lower. Each listing's database is a predecessor in turn: the
    /// parent's home database and every owner database its map names, current or retired, since a composed file may lie in any
    /// of them; the root's objects are named by the parent's lineage keys, and every erase that reaches it is in the parent's
    /// chain. The child is born at N = 1, where RE5(a) is not adopted, so its rewrite awaits no root of its own. Idempotent;
    /// while it fails the child is not adopted, and a retry runs it again.
    async fn repurge_composed_birth(
        &self, child: Db, fork: &rtdb_fold_persisted::durable_roots::ForkRoot, sources: &rtdb_shard::BirthDeadlineSources,
    ) -> Result<()> {
        use rtdb_writer::reclaim::{InheritedRoot, WriterReclaim};

        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let ancestors: Vec<uuid::Uuid> = sources.home.meta.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = rtdb_maintenance::jobs::lineage_chain(buffers.object_store().as_ref(), fork.parent, ancestors).await?;
        let time = rtdb_log::KeeperTime::new(&self.log(child));
        let owners = rtdb_shard::birth_owner_databases(sources.home.meta.shard_placement());
        for predecessor in std::iter::once(fork.parent).chain(owners) {
            let inherited = InheritedRoot {
                predecessor, successor: child.0, root: fork.catalog_root(), root_lsn: rtdb_value::coord::Lsn(fork.at), keys: fork.parent, chain: chain.clone(), placed: false,
            };
            storage.repurge_inherited(&time, &inherited).await?;
        }
        Ok(())
    }

    /// The deadline roots of `child`, born from the root `root` at N > 1 (SHARD-v2 R60 P1 §4, seam D), from `sources`: one root every
    /// listing folds into, exact at the birth's cut.
    ///
    /// - Ordinary rows: each row's folded deadlines at the cut are read from the catalog listing whose share holds its cell at `u`
    ///   (home's image, at `Cell::Home` too, or an owner's root), never from a giver's stale copy; then every holder listing's slots
    ///   of the cells it held at `u`, from its database's deadline index, are rewound to exactly the cut by the restore rules
    ///   (`stage_fork_row_deadlines_into`, marker the root's position), so each row's slots come from exactly one listing.
    /// - Reaction custody: each holder listing's reaction state at its newest checkpoint at or below the cut, every slot of a member
    ///   place it held a cell of at `u` (`stage_fork_reactions_into`): a slot several custodians held is joined by the handoff's
    ///   rule, enrollments by id; then one reaction cut at the cut (`finish_fork_reactions`).
    ///
    /// A filtered birth takes only the rows and places its filter selects. Idempotent: the same root and sources give the same roots.
    pub(crate) async fn compose_birth_deadlines(
        &self, child: Db, root: &[u8], sources: &rtdb_shard::BirthDeadlineSources,
    ) -> Result<rtdb_log::deadline::RowDeadlineRoots> {
        use rtdb_fold_persisted::row_deadlines::{RowDeadlineIndex, RowSelector};
        use rtdb_history::row_deadline::RowAddress;
        use rtdb_log::deadline::RowDeadlineRoots;

        let storage = self.databases.opener();
        let Some(objects) = storage.row_deadline_store() else { return Ok(RowDeadlineRoots::default()); };
        let ColdRoot::Fork(fork) = ColdRoot::decode(root)? else { return Ok(RowDeadlineRoots::default()); };
        let opening = storage.record_keys().open_staged_fork_filter(child.0, &fork).await?;
        if opening.is_none() && fork.filtered_child(fork.parent, child.0).is_some() {
            return Err(rtdb_log::seal_pack::malformed());
        }
        let filter = opening.as_ref().map(|opening| &opening.filter);
        let selected = |row: &RowAddress| filter.is_none_or(|filter| filter.contains(&row.table, &row.row_key));
        let memory = &storage.settings().memory;
        let buffers = storage.buffers();
        let cut = sources.cut;
        let position = cut.basis.version();
        let cell_of = sources.cell_of();

        let mut folded = std::collections::BTreeMap::new();
        for (head, share, home) in sources.folds() {
            let share = RowSelector::Cells { ranges: &share, home, cell_of: &*cell_of };
            let listed = rtdb_fold_persisted::persisted::folded_row_deadlines(head, &buffers, memory, cut).await?;
            folded.extend(listed.into_iter().filter(|(row, _)| share.selects(row) && selected(row)));
        }

        let witnessed_upper = rtdb_log::KeeperTime::new(&self.log(child)).witness().await?.upper();
        let target = RowDeadlineIndex::new(objects, memory, &self.pool, child);
        let birth = logkeeper_contract::root_digest(root);
        let mut acc = RowDeadlineRoots::default();
        for listing in &sources.deadlines.listings {
            let (pool, roots) = self.listing_roots(listing.database).await?;
            let source = RowDeadlineIndex::new(objects, memory, &pool, Db(listing.database));
            let cells = RowSelector::Cells { ranges: &listing.share, home: listing.home, cell_of: &*cell_of };
            let rows = |row: &RowAddress| cells.selects(row) && selected(row);
            acc = target.stage_fork_row_deadlines_into(
                acc, &source, roots, folded.clone(), cut, fork.at, witnessed_upper, &RowSelector::Rows(&rows),
            ).await?;
            let holds = |row: &RowAddress| sources.deadlines.holds_reaction(listing.shard, &sources.locator, row);
            // Custody a `Place` carried into this holder after its newest reaction checkpoint at or below the cut is in no checkpoint
            // of it: each such `Place`'s giver still holds it in its own checkpoint at the `Place`, read again here as a restore carries
            // it again, and joined with the holder's own by the handoff's rule (R60 P1 §4, R73). A holder with no deadline root at all
            // is carried too.
            let checkpoint = match roots.slots {
                Some(_) => source.reaction_cut(roots, position).await?.map(|(at, _)| at),
                None => None,
            };
            for carry in sources.recarries(listing.shard, checkpoint)? {
                let (giver_pool, giver_roots) = self.listing_roots(carry.giver).await?;
                let giver = RowDeadlineIndex::new(objects, memory, &giver_pool, Db(carry.giver));
                acc = target.stage_fork_reactions_into(acc, &giver, giver_roots, carry.at, birth, filter, &RowSelector::Rows(&holds)).await?;
            }
            if roots.slots.is_none() {
                continue;
            }
            acc = target.stage_fork_reactions_into(acc, &source, roots, position, birth, filter, &RowSelector::Rows(&holds)).await?;
        }
        target.finish_fork_reactions(acc, position).await
    }

    /// The deadline roots of the database `database` as its log holds them now, and the pool they lie in.
    async fn listing_roots(&self, database: uuid::Uuid) -> Result<(rtdb_store::register::Pool, rtdb_log::deadline::RowDeadlineRoots)> {
        let log = self.log(Db(database));
        let observed = log.head().await.map_err(log_error)?;
        let roots = rtdb_log::deadline::RowDeadlineRoots { slots: log.retained_deadline_slots(&observed).await.map_err(log_error)?, fired: None };
        Ok((rtdb_store::register::Pool::new(log.db.pool.name.as_str()), roots))
    }

    async fn matches_existing_fork(
        &self,
        parent: Db,
        child: Db,
        cut: TerminalCut,
        selection: Option<&(ForkFilter, u64, i64)>,
        head: &Head,
    ) -> Result<bool> {
        let log = self.log(child);
        let published = match log.scoped_heads.as_ref() {
            Some(registers) => registers.fork_birth(&log.db).await.map_err(rtdb_log::log_anomaly)?,
            None => None,
        };
        if let Some(published) = published {
            let same_cut = published.branch().is_some_and(|point| {
                point.cut.basis.database.0 == parent.0.into_bytes()
                    && point.cut.basis.version.0 == cut.position
                    && point.time_micros() == cut.time_micros
                    && point.filter.is_some() == selection.is_some()
            });
            if same_cut
                && let Some((filter, position, time_micros)) = selection
            {
                return Ok(self.prepared_filtered_fork(parent, child, filter, *position, *time_micros).await?.is_some());
            }
            return Ok(same_cut);
        }
        if let Some((filter, position, time_micros)) = selection {
            return Ok(self.prepared_filtered_fork(parent, child, filter, *position, *time_micros).await?.is_some());
        }
        if let Some(cold) = RootImage::of_cold_head(head)
            && let ColdRoot::Fork(fork) = cold.decode()?
            && let rtdb_fold_persisted::durable_roots::ForkCut::Exact { position, time, .. } = fork.cut
        {
            return Ok(
                fork.parent == parent.0
                    && position == cut.position
                    && Some(time.0) == cut.time_micros
                    && fork.filtered.is_none(),
            );
        }
        let buffers = self.databases.opener().buffers();
        Ok(matches!(
            rtdb_unit_store::crypt::lineage::child_birth(buffers.object_store().as_ref(), parent.0, child.0).await?,
            rtdb_unit_store::crypt::lineage::ChildBirth::Forked { at, as_of }
                if at == cut.position && as_of.is_none_or(|time| Some(time) == cut.time_micros)
        ))
    }

    async fn prepared_filtered_fork(
        &self,
        parent: Db,
        child: Db,
        filter: &ForkFilter,
        position: u64,
        time_micros: i64,
    ) -> Result<Option<(Bytes, RootBasis)>> {
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let Some(cold) = rtdb_fold_persisted::durable_roots::birth_object(buffers.object_store().as_ref(), child.0).await? else {
            return Ok(None);
        };
        if let ColdRoot::Fork(fork) = cold.decode()?
            && fork.parent == parent.0
            && fork.filtered.as_ref().is_some_and(|image| {
                image.owner == child.0 && image.position == position && image.time.0 == time_micros
            })
            && storage.record_keys().open_staged_fork_filter(child.0, &fork).await?.as_ref().map(|opening| &opening.filter) == Some(filter)
            && let RootBasis::Fork { parent: basis_parent, .. } = &cold.basis
            && let Some(image) = fork.checkpoint_image(basis_parent)?
        {
            storage.parent_roots().remember_object(basis_parent.db.clone(), &image);
            return Ok(Some((cold.root, cold.basis)));
        }
        Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"))
    }

    async fn publish_staged_fork_birth(
        &self,
        parent: Db,
        child: Db,
        cold: RootImage,
        selection: Option<&(ForkFilter, u64, i64)>,
        staging: Option<WritingForkStaging>,
    ) -> Result<(Bytes, RootBasis)> {
        use rtdb_fold_persisted::durable_roots::BirthEvidence;

        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let objects: Arc<UnitStore> = match staging {
            Some(staging) => Arc::new(storage.units().with_fork_staging(staging)),
            None => Arc::clone(buffers.object_store()),
        };
        let witnessed = rtdb_log::KeeperTime::new(&self.own.database(parent.0))
            .witness().await?;
        match rtdb_fold_persisted::durable_roots::put_birth_root(objects.as_ref(), child.0, &cold, Some(BirthEvidence::Witnessed(witnessed))).await {
            Ok(()) => Ok((cold.root, cold.basis)),
            Err(error) => {
                if let Some((filter, position, time_micros)) = selection
                    && let Some(point) = self.prepared_filtered_fork(parent, child, filter, *position, *time_micros).await?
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
        let placed_from = observed.placement_mark().map(|mark| rtdb_shard::mark_placed_from(&mark, log.db.db.0.to_be_bytes())).transpose()?;
        if placed_from.is_some_and(|first| first <= Version(cut.position)) {
            return Err(evidence_mismatch());
        }
        let asked = WriterSeal::decode(seal).ok_or_else(evidence_mismatch)?;
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let catalog = match head {
            Head::End { root: Some(_), .. } => storage.sealed_reader_at_head(log.clone(), observed.head.clone()).await?,
            Head::End { root: None, .. } => storage.ended_member_reader(log.clone(), observed.head.clone()).await?,
            Head::Hot { .. } | Head::Cold(_) => storage.reader_at_head(
                log.clone(), observed.head.clone(), buffers.object_store().as_ref(), None,
            ).await?,
        };
        let version = Version(cut.position);
        let at = if rtdb_shard::catalog_admits_placement(&catalog.applied_head().await?.meta) {
            let archive = rtdb_unit_store::seal_archive::Archive::new(
                buffers.object_store().as_ref(), storage.domain_name(), parent.0,
            );
            rtdb_shard::placed_fork_cut_lsn(&log, observed, version, &archive).await?
        } else {
            self.parent_cut_lsn(parent, head, version).await?
        };
        let exact = if let Head::End { end, .. } = head {
            if at > *end {
                return Err(Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE, "The fork cut is past the parent's terminal end"));
            }
            match self.kept_fork_seal(parent, at).await? {
                Some(exact) => exact,
                None if at == head.recorded() => {
                    self.parked_seal_at(parent, head, at).await?.ok_or_else(evidence_mismatch)?
                }
                None => return Err(evidence_mismatch()),
            }
        } else {
            match self.cut_seal_for(parent, at).await? {
                Some(exact) => exact,
                None => self.kept_fork_seal(parent, at).await?.ok_or_else(evidence_mismatch)?,
            }
        };
        let header = exact.genesis.header();
        if exact.genesis != asked.genesis
            || !matches!((exact.seal, asked.seal), (Some(exact), Some(asked))
                if exact.holds(at)
                    && asked.verifies_batch(&header)
                    && asked.commit >= asked.last
                    && exact.reseals(&asked))
        {
            return Err(evidence_mismatch());
        }
        let time = self.cut_time(parent, Version(cut.position)).await?;
        if time != cut.time_micros {
            return Err(evidence_mismatch());
        }

        Ok(())
    }

    /// Whether an ended parent head is still retained for forks at `cut`.
    async fn retained_terminal_cut(
        &self,
        parent: Db,
        head: &logkeeper_contract::Versioned<Head>,
        cut: Version,
    ) -> Result<bool> {
        let Head::End { .. } = &head.value else { return Ok(false) };
        let terminals = self.registers.shared().terminals();
        let Some(record) = terminals.terminal(&self.cell, parent).await?.map(|record| record.value) else {
            return Ok(false);
        };
        if record.pool != self.pool {
            return Ok(false);
        }
        if matches!(&record.record, TerminalRecord::Deciding(decision)
            if decision.retain_for > 0 && decision.matches_head(&head.value))
        {
            return Err(Anomaly::from_code(crate::errors::TERMINAL_UNDECIDED, "The parent's terminal retention is still settling; retry the fork"));
        }
        let Some(until) = record
            .retain_until
            .filter(|_| record.record.replay().is_some_and(|decision| decision.matches_head(&head.value)))
        else {
            return Ok(false);
        };
        let (lower, upper) = self.fork_time().await?;
        if lower >= until.0 {
            return Ok(false);
        }
        if upper >= until.0 {
            return Err(Anomaly::from_code(crate::errors::TERMINAL_RETENTION_OVERLAP, "Keeper time overlaps the parent's terminal retention deadline; retry the fork"));
        }
        let floor = RestorableFloor::from_head(head).map_err(log_error)?;
        if cut < Version(floor.position) {
            return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The fork cut is below the sealed parent's restorable floor"));
        }
        Ok(true)
    }

    /// The exact seal of the batch holding `db`'s record `at`: from the keepers first, then from the parked
    /// seal kept for `db`'s committed checkpoint, then from archived fork seals.
    pub async fn cut_seal_for(&self, db: Db, at: Lsn) -> Result<Option<WriterSeal>> {
        if let Some((genesis, seal)) = self.log(db).seal_holding(at).await.map_err(log_error)? {
            return Ok(Some(WriterSeal { genesis, seal: Some(seal) }));
        }
        let Some(observed) = self.observe(db).await? else { return Ok(None) };
        if let Some(seal) = self.parked_seal_at(db, &observed.head.value, at).await? {
            return Ok(Some(seal));
        }
        self.kept_fork_seal(db, at).await
    }

    async fn kept_fork_seal(&self, db: Db, at: Lsn) -> Result<Option<WriterSeal>> {
        let storage = self.databases.opener();
        let kept = rtdb_writer::read_kept_cut(storage.buffers().object_store().as_ref(), storage.domain_name(), db.0, at).await?;
        Ok(kept.map(|frame| frame.witness))
    }

    /// The exact seal of the batch holding `at` that `head`, parked or ended, still carries.
    pub(crate) async fn parked_seal_at(&self, db: Db, head: &Head, at: Lsn) -> Result<Option<WriterSeal>> {
        let Some(checkpoint) = head.checkpoint() else { return Ok(None) };
        let CheckpointEvidence::Committed { genesis: header, batch_seal } = &checkpoint.evidence else { return Ok(None) };
        if let Some(ParkedSeal::Exact { sealed, .. }) = self.records.parked_seal(&self.cell, db).await? {
            let kept = WriterSeal::decode(&sealed)
                .ok_or_else(|| Anomaly::from_code(crate::errors::PARKED_SEAL, "A kept parked seal does not decode"))?;
            if kept.seal.is_some_and(|seal| seal.holds(at) && seal.last == checkpoint.through && seal.chain == checkpoint.chain) {
                return Ok(Some(kept));
            }
        }
        if !batch_seal.holds(at) {
            return Ok(None);
        }
        match self.log(db).segments.genesis(header.id(), &header.members).await {
            Ok(segment) => Ok(Some(WriterSeal { genesis: segment.genesis, seal: Some(*batch_seal) })),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
            Err(refusal) => Err(log_error(refusal)),
        }
    }

    /// The record `db`'s cut at `version` ends at, through the stream map `head` shows.
    async fn parent_cut_lsn(&self, db: Db, head: &Head, version: Version) -> Result<Lsn> {
        self.stream_of(db, head).await?.own_lsn(version)
    }

    async fn stream_of(&self, db: Db, head: &Head) -> Result<FrameCoordinates> {
        let root = match head {
            Head::Cold(image) => Some(&image.root),
            Head::End { root, .. } => root.as_ref(),
            Head::Hot { .. } => None,
        };
        if let Some(root) = root {
            return match ColdRoot::decode(root)? {
                ColdRoot::Root(root) => FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier)
                    .map_err(|_| unreadable_stream()),
                ColdRoot::Fork(_) | ColdRoot::Empty { .. } => Ok(FrameCoordinates::default()),
            };
        }
        let Some(segment) = head.segment() else { return Ok(FrameCoordinates::default()) };
        let log = self.log(db);
        let newest = log.segments.query(&segment).await.map_err(log_error)?.commit;
        if newest < segment.genesis.base {
            return Ok(FrameCoordinates::default());
        }
        let page = log.segments.read(&segment, newest, 1).await.map_err(log_error)?;
        let (_, record) = page.records.first().filter(|(at, _)| *at == newest).ok_or_else(unreadable_stream)?;
        let batch = log.segments.plain_batch(&segment, newest).await.map_err(log_error)?;
        let proof = rtdb_log::segment_log::commitment::verify_opening(&segment, newest, record, &batch)?;
        let header = &proof.opening().header;
        if header.requires_extension() {
            return Err(Anomaly::from_code(rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED,
                "The aligned fork path cannot open an extension frame"));
        }
        header.coordinates()?.require_aligned()
    }
}
