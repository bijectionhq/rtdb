//! Two-phase fork preparation on the node's [`Seats`]: verifies signed parent cut evidence and cut time,
//! arms fork expiry and edge collection, stages uploads under a fork-staging attempt, and adopts the child's
//! `Cold{ForkRoot}` head without binding a pool name yet (`Attach` binds it).

use rtdb_unit_store::unit_store::UnitStore;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use logkeeper_contract::{CheckpointEvidence, Head, Lsn, Refusal, RootBasis, WriteError};
use rtdb_fold_persisted::persisted::history::ForkFrom;
use rtdb_fold_persisted::placed_roots::{ColdImage as RootImage, ColdRoot};
use rtdb_history::fork_filter::ForkFilter;
use rtdb_log::frame_header::FrameCoordinates;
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
use crate::lifecycle::acts::{Born, PreparedFork};
use crate::records::ParkedSeal;

/// How long a fork edge stays open before its due item closes it if the preparer crashes after adopting.
const FORK_EDGE_BOUND: Duration = Duration::from_secs(300);

fn evidence_mismatch() -> Anomaly {
    Anomaly::from_code(crate::errors::FORK_EVIDENCE, "The evidence does not anchor the parent's exact cut")
}

fn unreadable_stream() -> Anomaly {
    Anomaly::from_code(crate::errors::STREAM_COORDINATES, "The parent's stream map is unreadable; retry")
}

impl Seats {
    /// Prepares a two-phase fork (`PrepareFork` / `PrepareFilteredFork`): checks an existing child birth
    /// idempotently, verifies signed parent cut evidence and exact cut time (including a retained terminal
    /// parent cut), arms the fork expiry and edge markers, stages the birth root under a fork-staging
    /// attempt, and adopts the child's `Cold{ForkRoot}` head. No pool name is bound yet.
    pub async fn prepare_fork(&self, child: Db, fork: &PreparedFork) -> Result<Born> {
        let parent = fork.parent;
        if parent == child {
            return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
        }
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
                return self.born(child, existing).await;
            }
            return Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"));
        }

        if let Some((filter, position, time_micros)) = &selection
            && let Some((root, basis)) = self.prepared_filtered_fork(parent, child, filter, *position, *time_micros).await?
        {
            self.adopt_fork_head(child, root, basis).await?;
            if let Err(error) = self.databases.collection().close_fork_edge(self.databases.opener(), &self.log(parent), child.0).await {
                tracing::warn!(target: "rtdb_multi::cell", %child, code = %error.code.name, "A settled fork's edge stays open until its timer");
            }
            let adopted = self.observe(child).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
            if matches!(adopted.head.value, Head::End { .. }) {
                return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{child} ended")));
            }
            return self.born(child, adopted).await;
        }

        let parent_log = self.log(parent);
        let observed = self.observe(parent).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNKNOWN_DATABASE, format!("{parent} does not exist"))
        })?;
        let current = observed.head.clone();
        let place = decide::place(&current, self.me);
        match &place {
            Place::Ended { .. } => {
                if !self.retained_terminal_cut(parent, &current, fork.cut).await? {
                    return Err(Anomaly::gone(format!("{parent} has ended")));
                }
            }
            Place::Writer(_) => {
                return Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{parent}: another node writes it; its writer prepares its fork")));
            }
            Place::Here | Place::Parked { .. } => {}
        }
        if let Some(mark) = observed.undone_restore(&parent_log.db, fork.cut.position).map_err(log_error)? {
            let cap_time = (mark.position > 0 && mark.cap != Timestamp::MIN).then_some(mark.cap.0);
            return Err(Anomaly::cut_undone(*parent.0.as_bytes(), mark.at, mark.position, cap_time));
        }

        let asked = WriterSeal::decode(&fork.evidence).ok_or_else(evidence_mismatch)?;
        let at = self.parent_cut_lsn(parent, &current.value, fork.cut.position).await?;
        let exact = if matches!(place, Place::Ended { .. }) {
            match self.kept_fork_seal(parent, at).await? {
                Some(exact) => exact,
                None if at == current.value.recorded() => {
                    self.parked_seal_at(parent, &current.value, at).await?.ok_or_else(evidence_mismatch)?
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
                    && exact.reseals(&asked))
        {
            return Err(evidence_mismatch());
        }
        let time = self.cut_time(parent, fork.cut.position).await?;
        if time != fork.cut.time_micros {
            return Err(evidence_mismatch());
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
                let cold = match self.held(parent) {
                    Some(serving) => {
                        serving
                            .writer()
                            .fork_image(child.0, from, Some(fork.window), fork.window, filter_arg, Some(staging.clone()))
                            .await?
                    }
                    None => {
                        let database = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
                        let birth_time = rtdb_log::KeeperTime::new(&self.own.database(parent.0))
                            .witness(rtdb_log::time::fresh_nonce())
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
                };
                self.publish_staged_fork_birth(parent, child, cold, selection.as_ref(), Some(staging)).await
            })
            .await?;

        self.adopt_fork_head(child, root, basis).await?;
        if self.databases.collection().close_fork_edge(self.databases.opener(), &self.log(parent), child.0).await.is_ok() {
            let _ = self.registers.timers().clear(&edge).await;
        }
        let adopted = self.observe(child).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if matches!(adopted.head.value, Head::End { .. }) {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{child} ended")));
        }
        self.born(child, adopted).await
    }

    async fn adopt_fork_head(&self, child: Db, root: Bytes, basis: RootBasis) -> Result<()> {
        let log = self.log(child);
        let roots = self.fork_reaction_roots(child, &root).await?;
        match log.adopt_fork_with_deadlines(root.clone(), basis.clone(), roots).await {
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

    pub(super) async fn fork_reaction_roots(&self, child: Db, root: &[u8]) -> Result<rtdb_log::deadline::RowDeadlineRoots> {
        use rtdb_fold_persisted::{placed_roots::ForkCut, row_deadlines::RowDeadlineIndex};
        use rtdb_log::deadline::RowDeadlineRoots;
        use rtdb_store::register::Pool;

        let storage = self.databases.opener();
        let Some(objects) = storage.row_deadline_store() else { return Ok(RowDeadlineRoots::default()); };
        let ColdRoot::Fork(fork) = ColdRoot::decode(root)? else { return Ok(RowDeadlineRoots::default()); };
        let (parent, position) = match fork.cut {
            ForkCut::DeclaredLoss { lost } => (Db(lost), fork.at),
            ForkCut::Exact { position, .. } => (Db(fork.parent), position),
            ForkCut::Head | ForkCut::AsOf(_) => (Db(fork.parent), fork.at),
        };
        let position = Version(fork.filtered_child(fork.parent, child.0).map_or(position, |image| image.position));
        let parent_log = self.log(parent);
        let observed = parent_log.head().await.map_err(log_error)?;
        let Some(slots) = parent_log.retained_deadline_slots(&observed).await.map_err(log_error)? else {
            return Ok(RowDeadlineRoots::default());
        };
        let filter = storage.record_keys().open_staged_fork_filter(child.0, &fork).await?;
        if filter.is_none() && fork.filtered_child(fork.parent, child.0).is_some() {
            return Err(rtdb_log::seal_pack::malformed());
        }
        let memory = &storage.settings().memory;
        let parent_pool = Pool::new(parent_log.db.pool.as_str());
        let source = RowDeadlineIndex::new(objects, memory, &parent_pool, parent);
        let target = RowDeadlineIndex::new(objects, memory, &self.pool, child);
        target.stage_fork_reactions(
            &source, RowDeadlineRoots { slots: Some(slots), fired: None },
            position, logkeeper_contract::root_digest(root), filter.as_ref().map(|opening| &opening.filter),
        ).await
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
            && let rtdb_fold_persisted::placed_roots::ForkCut::Exact { position, time, .. } = fork.cut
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
        let Some(cold) = rtdb_fold_persisted::placed_roots::birth_object(buffers.object_store().as_ref(), child.0).await? else {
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
        let storage = self.databases.opener();
        let buffers = storage.buffers();
        let objects: Arc<UnitStore> = match staging {
            Some(staging) => Arc::new(storage.units().with_fork_staging(staging)),
            None => Arc::clone(buffers.object_store()),
        };
        match rtdb_fold_persisted::placed_roots::put_birth_root(objects.as_ref(), child.0, &cold).await {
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

    /// Whether an ended parent head is still retained for forks at `cut`.
    async fn retained_terminal_cut(
        &self,
        parent: Db,
        head: &logkeeper_contract::Versioned<Head>,
        cut: TerminalCut,
    ) -> Result<bool> {
        let Head::End { end, .. } = &head.value else { return Ok(false) };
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
        let at = self.parent_cut_lsn(parent, &head.value, cut.position).await?;
        let floor = RestorableFloor::from_head(head).map_err(log_error)?;
        if at.0 < floor.position {
            return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The fork cut is below the sealed parent's restorable floor"));
        }
        if at > *end {
            return Err(Anomaly::from_code(rtdb_writer::errors::CUT_UNSEALABLE, "The fork cut is past the parent's terminal end"));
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

    /// The record `db`'s cut at version `position` ends at, through the stream map `head` shows.
    pub(crate) async fn parent_cut_lsn(&self, db: Db, head: &Head, position: u64) -> Result<Lsn> {
        self.stream_of(db, head).await?.own_lsn(Version(position))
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
        proof.opening.header.coordinates().require_aligned()
    }
}
