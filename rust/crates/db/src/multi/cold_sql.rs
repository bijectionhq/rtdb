use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::journal::Record;
use rtdb_index::{Snapshot, branches::{BranchCut, BranchEffect, BranchIndex}};
use rtdb_storage::{IoClass, IoRegion, ObjectStore, cache::BufferPool};
use rtdb_stream_journal::{Epoch, JournalError, Lsn};
use rtdb_tx::transact::TransactionRecord;
use rtdb_types::{Anomaly, AnomalyKind, EntityId, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp, rtdb_v1::{At, Layer, MAIN_BRANCH}};

use super::{Lease, MultiDatabase, hold::Holds, journal_error, next, no_writer, pipeline::{Append, AttemptError, Authority}, sql_checkpoint::{SqlRunSource, SqlRunView}};
use crate::{journal::{Entry, Stream, retained_charge}, replay::{Committed, ReplayBase, ReplayError, sql_checkpoint_base}};

pub(super) struct ColdWriter {
    pub lease: Lease,
    prefix: SqlPrefix,
    renewals: Option<Vec<ColdAppend>>,
}

struct SqlPrefix {
    base: ReplayBase,
    floor: Lsn,
    head: Lsn,
    epoch: Epoch,
    lease: Option<Lease>,
    released: Option<Epoch>,
    generation: u64,
    retained_bytes: u64,
    holds: Holds,
    runs: SqlRunView,
    suffix: BranchIndex,
    changed: BTreeMap<TableRef, BTreeSet<EntityId>>,
    _charges: Vec<Arc<MemoryReservation>>,
}

struct ColdAppend {
    at: Lsn,
    entry: Entry,
    charge: u64,
    digest: [u8; 32],
}

#[derive(Clone)]
pub(super) struct ColdRecovery {
    stream: Stream,
    store: Arc<dyn ObjectStore>,
    base: ReplayBase,
    pub epoch: Epoch,
    through: Lsn,
    floor: Lsn,
    generation: u64,
}

impl ColdRecovery {
    pub async fn replay(&self) -> std::result::Result<Committed, ReplayError> {
        IoRegion::in_class(IoClass::Replay,
            Committed::read_through(&self.stream, self.store.as_ref(), self.through, None)).await
    }
}

impl MultiDatabase {
    async fn sql_prefix(&self, end: Lsn, memory: &Arc<MemoryBudget>) -> Result<Option<SqlPrefix>> {
        let (base, first) = match sql_checkpoint_base(&self.stream, end).await {
            Ok(Some(base)) => base,
            Ok(None) => return Ok(None),
            Err(error) if fallback(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let run_source = SqlRunSource::new(base.checkpoint.clone(), Arc::clone(&self.store), Arc::clone(&self.stream.kms));
        let mut runs = match run_source.open_retained(memory).await {
            Ok(Some(runs)) => runs,
            Ok(None) => return Ok(None),
            Err(error) if fallback(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let floor = first.floor;
        let mut prefix = SqlPrefix {
            base: base.clone(),
            floor, head: Lsn(floor.0 - 1), epoch: Epoch(base.checkpoint.manifest.epoch),
            lease: Some(Lease { epoch: Epoch(base.checkpoint.manifest.epoch), until: runs.lease_until }),
            generation: base.checkpoint.key_generation, released: None, retained_bytes: 0,
            holds: std::mem::take(&mut runs.journal_holds),
            suffix: runs.catalog.clone(), runs, changed: BTreeMap::new(), _charges: Vec::new(),
        };
        let mut announced = false;
        let mut page = first;
        while prefix.head < end {
            if page.floor != floor { return Ok(None); }
            for (at, bytes) in page.records.iter().take_while(|(at, _)| *at <= end) {
                if *at != next(prefix.head)? { return Err(invalid("The received journal page has a gap")); }
                let entry = match self.stream.decode_unproven(*at, bytes).await {
                    Ok(entry) => entry,
                    Err(error) if fallback(&error) => return Ok(None),
                    Err(error) => return Err(error),
                };
                if entry.generation != prefix.generation { return Ok(None); }
                if entry.epoch < prefix.epoch || prefix.released == Some(entry.epoch) {
                    return Err(invalid("The retained SQL prefix violates its epoch or generation"));
                }
                if *at == base.announced {
                    if !matches!(&entry.record, Record::Checkpoint(checkpoint) if *checkpoint == base.checkpoint) {
                        return Err(invalid("The retained SQL checkpoint announcement changed"));
                    }
                    announced = true;
                } else if !prefix.apply(&entry, *at, bytes.len(), memory)? {
                    return Ok(None);
                }
                prefix.epoch = entry.epoch;
                prefix.head = *at;
                prefix.retained_bytes = prefix.retained_bytes.saturating_add(retained_charge(bytes.len(), false));
            }
            if prefix.head == end { break; }
            let at = next(prefix.head)?;
            if page.records.last().is_none_or(|(last, _)| *last < prefix.head) { return Err(invalid("The journal page did not reach its declared head")); }
            page = match self.stream.read(at).await {
                Ok(page) if !page.records.is_empty() => page,
                Err(JournalError::Trimmed { .. }) => return Ok(None),
                Ok(_) => return Err(invalid("The journal page did not reach its declared head")),
                Err(error) => return Err(journal_error(error)),
            };
        }
        if !announced { return Err(invalid("The retained SQL checkpoint lies beyond the captured prefix")); }
        Ok(Some(prefix))
    }

    pub(super) async fn try_activate_cold_sql(&mut self, selected: bool, assignment_known: bool) -> Result<Option<super::Role>> {
        if let Some(lease) = self.cold_sql.as_ref().map(|cold| cold.lease) {
            return self.tick_cold_writer(lease, selected, assignment_known).await.map(Some);
        }
        if !selected || self.writer.is_some() || self.committed.is_some() || self.regressed.is_some() { return Ok(None); }
        let Some(memory) = self.sql_checkpoint_memory.as_ref().map(Arc::clone) else { return Ok(None); };
        let head = self.stream.head().await?;
        let Some(prefix) = self.sql_prefix(head, &memory).await? else { return Ok(None); };
        if prefix.lease.is_some_and(|lease| !self.observed_deadline(lease.until)) { return Ok(Some(super::Role::Follower)); }
        self.confirm_clock().await?;
        let Some(attempt) = self.writer_attempt(prefix.epoch)? else { return Ok(Some(super::Role::Follower)); };
        let Some((lease, end)) = self.seal_attempt(attempt).await? else { return Ok(Some(super::Role::Follower)); };
        if end < head { return Err(self.fail_regressed(crate::journal::journal_head_regressed(end, head))); }
        let mut prefix = if head == end { prefix } else {
            let Some(prefix) = self.sql_prefix(end, &memory).await? else { return Ok(None); };
            prefix
        };
        if prefix.lease.is_some_and(|previous| !self.observed_deadline(previous.until)) || !self.before(lease.until) {
            return Ok(Some(super::Role::Follower));
        }
        let renewal = self.append_cold_record(&prefix, lease, Record::Lease { until: lease.until }, false).await?;
        self.last_allocated = lease.epoch;
        self.candidate = None;
        prefix.epoch = lease.epoch;
        prefix.lease = Some(lease);
        prefix.head = renewal.at;
        prefix.retained_bytes = prefix.retained_bytes.saturating_add(renewal.charge);
        self.cold_sql = Some(ColdWriter { lease, prefix, renewals: None });
        self.applied.send_replace(renewal.at.0);
        Ok(Some(super::Role::Writer(lease.epoch)))
    }

    async fn renew_cold_writer(&mut self, lease: Lease) -> Result<super::Role> {
        self.confirm_cold_sql().await?.ok_or_else(no_writer)?;
        if self.upper().saturating_add(self.options.lease_micros / 2) < lease.until {
            return Ok(super::Role::Writer(lease.epoch));
        }
        self.confirm_clock_to_renew().await?;
        let until = self.lease_end();
        if until > lease.until {
            let cold = self.cold_sql.as_ref().expect("confirmed cold writer");
            let renewal = match self.append_cold_record(&cold.prefix, lease, Record::Lease { until }, true).await {
                Ok(acknowledged) => acknowledged,
                Err(error) => {
                    self.withdraw_writer();
                    return Err(error);
                }
            };
            let cold = self.cold_sql.as_mut().expect("active cold writer");
            cold.lease.until = until;
            cold.prefix.head = renewal.at;
            cold.prefix.retained_bytes = cold.prefix.retained_bytes.saturating_add(renewal.charge);
            self.applied.send_replace(renewal.at.0);
            if let Some(renewals) = &mut cold.renewals {
                tracing::debug!(target: "rtdb_db::cold_sql", epoch = lease.epoch.0, through = renewal.at.0,
                    "Renewed the writer lease while recovering the transaction fold");
                renewals.push(renewal);
            }
        }
        Ok(super::Role::Writer(lease.epoch))
    }

    async fn append_cold_record(&self, prefix: &SqlPrefix, lease: Lease, record: Record, established: bool) -> Result<ColdAppend> {
        let at = next(prefix.head)?;
        let authority = Authority::cold(self, lease, at, at.0 - prefix.floor.0, prefix.retained_bytes, established);
        let entry = Entry { epoch: lease.epoch, generation: prefix.generation, record };
        let write = Append { at, entry, admit_before: None };
        let append = authority.append(std::slice::from_ref(&write), 0).await;
        let result = append.map_err(|error| match error {
            AttemptError::Local(error) => error,
            AttemptError::Journal(error) => journal_error(error),
        })?;
        if let Some(permit) = result.permit { permit.check()?; }
        if !self.before(lease.until) { return Err(no_writer()); }
        Ok(ColdAppend { at, entry: write.entry, charge: result.value.retained_charge(), digest: result.value.tail })
    }

    pub(super) async fn release_cold_writer(&mut self, lease: Lease) -> Result<()> {
        self.confirm_cold_sql().await?.ok_or_else(no_writer)?;
        let cold = self.cold_sql.as_ref().expect("confirmed cold writer");
        let result = self.append_cold_record(&cold.prefix, lease, Record::WriterRelease { lease_until: lease.until }, true).await;
        self.withdraw_writer();
        let release = result?;
        self.applied.send_replace(release.at.0);
        self.release_finished_proposer(lease.epoch, release.at).await;
        Ok(())
    }

    pub(super) async fn release_cold_holding(
        &mut self, lease: Lease, hold: [u8; 16],
    ) -> Result<super::ReleasedHolding> {
        if hold == [0; 16] || self.stream.activation_scope.is_none() || self.stream.history.is_none() {
            return Err(super::handoff::invalid());
        }
        if let Some(previous) = self.previous_holding_release(hold).await? {
            self.release_cold_writer(lease).await?;
            return Ok(previous);
        }
        self.confirm_cold_sql().await?.ok_or_else(no_writer)?;
        let cold = self.cold_sql.as_ref().expect("confirmed cold writer");
        let through = next(cold.prefix.head)?;
        let written = self.append_cold_record(&cold.prefix, lease,
            Record::HoldingRelease { hold, lease_until: lease.until }, true).await;
        self.withdraw_writer();
        let recovered = self.read_released_holding_at(hold, through).await;
        let release = match written {
            Ok(_) => recovered?,
            Err(error) => recovered.map_err(|_| error)?,
        };
        let release = super::handoff::exact_release(release, lease.epoch, through)?;
        self.applied.send_replace(through.0);
        self.release_finished_proposer(lease.epoch, through).await;
        Ok(release)
    }

    pub(super) fn capture_cold_recovery(&mut self, checkpoint_limit: Option<u64>) -> Option<ColdRecovery> {
        let cold = self.cold_sql.as_mut()?;
        if checkpoint_limit.is_some_and(|limit| !cold.checkpoint_due(limit, self.stream.stream_quota_bytes)) {
            return None;
        }
        cold.renewals = Some(Vec::new());
        Some(ColdRecovery {
            stream: self.stream.clone(), store: Arc::clone(&self.store),
            base: cold.prefix.base.clone(), epoch: cold.lease.epoch,
            through: cold.prefix.head, floor: cold.prefix.floor, generation: cold.prefix.generation,
        })
    }

    pub(super) async fn tick_during_cold_recovery(
        &mut self, epoch: Epoch, assignment: &dyn crate::placement::WriterAssignment,
    ) -> Result<super::Role> {
        let lease = self.cold_sql.as_ref().filter(|cold| cold.lease.epoch == epoch).map(|cold| cold.lease)
            .ok_or_else(no_writer)?;
        let selected = assignment.preferred(self.options.database) == Some(self.options.node);
        self.tick_cold_writer(lease, selected, assignment.is_known()).await
    }

    async fn tick_cold_writer(&mut self, lease: Lease, selected: bool, assignment_known: bool) -> Result<super::Role> {
        if !self.before(lease.until) {
            self.withdraw_writer();
            return Ok(super::Role::Follower);
        }
        if !selected && assignment_known {
            self.release_cold_writer(lease).await?;
            return Ok(super::Role::Follower);
        }
        self.renew_cold_writer(lease).await
    }

    pub(super) fn cancel_cold_recovery(&mut self, epoch: Epoch) {
        if let Some(cold) = self.cold_sql.as_mut().filter(|cold| cold.lease.epoch == epoch) {
            cold.renewals = None;
        }
    }

    pub(super) async fn install_cold_recovery(
        &mut self, recovery: &ColdRecovery, result: std::result::Result<Committed, ReplayError>,
    ) -> Result<()> {
        let cold = self.cold_sql.as_ref().ok_or_else(no_writer)?;
        if cold.lease.epoch != recovery.epoch || cold.prefix.generation != recovery.generation
            || cold.prefix.base.announced != recovery.base.announced
            || cold.prefix.base.checkpoint != recovery.base.checkpoint
        {
            return Err(no_writer());
        }
        let mut state = match result {
            Ok(state) => state,
            Err(ReplayError::Failed { error, .. }) => return Err(error),
            Err(ReplayError::Regressed(error)) => return Err(self.fail_regressed(error)),
        };
        if state.head != recovery.through || state.epoch != recovery.epoch || state.generation != recovery.generation
            || state.journal_floor != recovery.floor || state.retired.is_some()
            || state.base.as_ref().is_none_or(|base| base.announced != recovery.base.announced
                || base.checkpoint != recovery.base.checkpoint)
        {
            return Err(invalid("The recovered prefix differs from the captured SQL checkpoint"));
        }
        let head = self.confirm_cold_sql().await?.ok_or_else(no_writer)?;
        let cold = self.cold_sql.as_mut().expect("confirmed cold writer");
        let lease = cold.lease;
        for renewal in cold.renewals.take().ok_or_else(no_writer)? {
            state.apply(renewal.at, renewal.entry, renewal.charge)?;
            state.read_back(renewal.digest);
        }
        if state.head != head || state.lease != Some((lease.epoch, lease.until))
            || state.retained_bytes() != Some(cold.prefix.retained_bytes)
        {
            return Err(invalid("The recovered prefix does not cover the current writer"));
        }
        self.require_authority(lease)?;
        self.install_committed(state);
        self.cold_sql = None;
        self.open_writer(lease)
    }

    pub(super) async fn confirm_cold_sql(&mut self) -> Result<Option<Lsn>> {
        let Some(cold) = &self.cold_sql else { return Ok(None); };
        let lease = cold.lease;
        if !self.before(lease.until) { return Err(no_writer()); }
        match self.stream.confirm_writer_head(lease.epoch).await {
            Ok(head) if head == cold.prefix.head && self.before(lease.until) => Ok(Some(head)),
            Ok(head) if head < cold.prefix.head => Err(self.fail_regressed(crate::journal::journal_head_regressed(head, cold.prefix.head))),
            Err(JournalError::Fenced { current }) => {
                self.note_competing_seal(current);
                self.withdraw_writer();
                Err(no_writer())
            }
            Ok(_) => { self.withdraw_writer(); Err(no_writer()) }
            Err(error) => Err(journal_error(error)),
        }
    }

    pub async fn cold_sql_snapshot(&mut self, at: At, now: Timestamp, memory: &Arc<MemoryBudget>)
        -> Result<Option<(Snapshot, Arc<BufferPool>, BranchCut, u64)>> {
        if self.confirm_cold_sql().await?.is_none() { return Ok(None); }
        let cold = self.cold_sql.as_ref().expect("confirmed cold writer");
        let prefix = &cold.prefix;
        let head = prefix.suffix.head();
        let at = match at {
            At::Latest | At::Linearizable => At::Latest,
            At::AsOf(time) if time >= head.system_time => At::Latest,
            At::AtLeast(basis) if basis.incarnation() == self.incarnation() && basis <= head.basis => At::Latest,
            At::Exactly(basis) if basis == head.basis => At::Latest,
            _ => return Ok(None),
        };
        let view = prefix.suffix.view(MAIN_BRANCH, at, Layer::Merged, now)?;
        let suffix = rtdb_query::branch_sql_suffix(&view, memory, prefix.runs.catalog.head().basis, &prefix.changed)?;
        Ok(Some((suffix.with_primary_base(&prefix.runs.base), Arc::clone(&prefix.runs.storage), head, prefix.generation)))
    }

    pub(super) async fn hydrate_cold_checkpoint_if_due(&mut self, limit: u64) -> Result<()> {
        if self.cold_sql.as_ref().is_some_and(|cold| cold.checkpoint_due(limit, self.stream.stream_quota_bytes)) {
            self.hydrate_cold_sql().await?;
        }
        Ok(())
    }
}

impl ColdWriter {
    pub fn hold(&self, id: [u8; 16]) -> Option<rtdb_format::journal::Hold> { self.prefix.holds.get(id) }
    pub fn is_recovering(&self) -> bool { self.renewals.is_some() }
    pub fn acknowledged(&self) -> Lsn { self.prefix.head }
    pub fn floor(&self) -> Lsn { self.prefix.floor }
    pub fn generation(&self) -> u64 { self.prefix.generation }
    pub fn checkpoint_due(&self, limit: u64, quota: Option<u64>) -> bool {
        self.prefix.head.0.saturating_add(1).saturating_sub(self.prefix.floor.0) >= limit
            || quota.is_some_and(|quota| self.prefix.retained_bytes >= quota.div_ceil(2))
    }
}

impl SqlPrefix {
    fn apply(&mut self, entry: &Entry, at: Lsn, bytes: usize, memory: &Arc<MemoryBudget>) -> Result<bool> {
        match &entry.record {
            Record::Lease { until } => {
                if self.lease.is_some_and(|lease| lease.epoch == entry.epoch && lease.until >= *until) {
                    return Err(invalid("The writer lease regressed"));
                }
                self.lease = Some(Lease { epoch: entry.epoch, until: *until });
            }
            Record::WriterRelease { lease_until } | Record::HoldingRelease { lease_until, .. } => {
                if self.lease.is_none_or(|lease| lease.epoch != entry.epoch || lease.until != *lease_until) {
                    return Err(invalid("A writer release must close its own lease"));
                }
                if let Record::HoldingRelease { hold, .. } = &entry.record {
                    self.holds.hold(rtdb_format::journal::Hold { id: *hold, from: at.0, until: None }, at.0)?;
                }
                self.lease = None;
                self.released = Some(entry.epoch);
            }
            Record::Hold(hold) => self.holds.hold(*hold, at.0)?,
            Record::Unhold { id } => self.holds.unhold(*id)?,
            Record::Tx { payload, objects } if objects.is_empty() => {
                if self.lease.is_none_or(|lease| lease.epoch != entry.epoch) { return Ok(false); }
                let Some(charge) = memory.try_reserve(bytes.saturating_mul(8).saturating_add(4096)) else { return Ok(false); };
                let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)? else { return Ok(false); };
                let Some(cut) = tx.immediate_clear_cut() else { return Ok(false); };
                if cut.basis.position() != at.0 { return Err(invalid("The SQL suffix transaction cut differs from the journal")); }
                self.suffix.advance(cut)?;
                for effect in tx.effects() {
                    let BranchEffect::Write { branch, table, event } = effect else { return Ok(false); };
                    if branch != MAIN_BRANCH || self.suffix.definition(table, cut.basis).is_none_or(|definition| definition.dropped)
                        || event.image.as_ref().is_some_and(|image| image.custody_group.is_some() || image.custody_payload.is_some())
                    {
                        return Ok(false);
                    }
                    self.changed.entry(table.clone()).or_default().insert(event.id.clone());
                    self.suffix.apply(effect.clone())?;
                }
                if !self.suffix.can_overlay_sql_checkpoint(self.runs.catalog.head().basis) { return Ok(false); }
                self._charges.push(charge);
            }
            _ => return Ok(false),
        }
        Ok(true)
    }
}

fn invalid(message: &str) -> Anomaly { Anomaly::fault("rtdb/sql-checkpoint-prefix", message.to_owned()) }

fn fallback(error: &Anomaly) -> bool {
    error.is(AnomalyKind::ResourceExhausted) || error.is(AnomalyKind::MissingObject)
        || matches!(error.code.as_str(), "rtdb/erased-under-view" | "rtdb.storage/closed")
}
