use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_format::journal::Record;
use rtdb_index::{Snapshot, branches::{BranchCut, BranchEffect, BranchIndex}};
use rtdb_storage::cache::BufferPool;
use rtdb_stream_journal::{Epoch, JournalError, Lsn};
use rtdb_tx::transact::TransactionRecord;
use rtdb_types::{Anomaly, AnomalyKind, EntityId, MemoryBudget, MemoryReservation, Result, TableRef, Timestamp, rtdb_v1::{At, Layer, MAIN_BRANCH}};

use super::{Lease, MultiDatabase, hold::Holds, journal_error, next, no_writer, pipeline::{Append, AttemptError, Authority}, sql_checkpoint::{SqlRunSource, SqlRunView}};
use crate::{journal::{Entry, retained_charge}, replay::sql_checkpoint_base};

pub(super) struct ColdWriter {
    pub lease: Lease,
    prefix: SqlPrefix,
}

struct SqlPrefix {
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

impl MultiDatabase {
    async fn sql_prefix(&self, end: Lsn, memory: &Arc<MemoryBudget>) -> Result<Option<SqlPrefix>> {
        let (base, first) = match sql_checkpoint_base(&self.stream, end).await {
            Ok(Some(base)) => base,
            Ok(None) => return Ok(None),
            Err(error) if fallback(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let run_source = SqlRunSource::new(base.checkpoint.clone(), Arc::clone(&self.store), Arc::clone(&self.stream.kms));
        let runs = match run_source.open_retained(memory).await {
            Ok(Some(runs)) => runs,
            Ok(None) => return Ok(None),
            Err(error) if fallback(&error) => return Ok(None),
            Err(error) => return Err(error),
        };
        let floor = first.floor;
        let mut prefix = SqlPrefix {
            floor, head: Lsn(floor.0 - 1), epoch: Epoch(base.checkpoint.manifest.epoch),
            lease: Some(Lease { epoch: Epoch(base.checkpoint.manifest.epoch), until: runs.lease_until }),
            generation: base.checkpoint.key_generation, released: None, retained_bytes: 0,
            holds: Holds::default(),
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

    pub(super) async fn try_activate_cold_sql(&mut self, selected: bool) -> Result<Option<super::Role>> {
        if let Some(lease) = self.cold_sql.as_ref().map(|cold| cold.lease) {
            if selected && self.before(lease.until) {
                self.confirm_cold_sql().await?;
                if self.upper().saturating_add(self.options.lease_micros / 2) >= lease.until {
                    let until = self.lease_end();
                    if until > lease.until {
                        let cold = self.cold_sql.as_ref().expect("confirmed cold writer");
                        let (head, charge) = match self.append_cold_lease(&cold.prefix, lease, until, true).await {
                            Ok(acknowledged) => acknowledged,
                            Err(error) => {
                                self.withdraw_writer();
                                return Err(error);
                            }
                        };
                        let cold = self.cold_sql.as_mut().expect("active cold writer");
                        cold.lease.until = until;
                        cold.prefix.head = head;
                        cold.prefix.retained_bytes = cold.prefix.retained_bytes.saturating_add(charge);
                        self.applied.send_replace(head.0);
                    }
                }
                return Ok(Some(super::Role::Writer(lease.epoch)));
            }
            self.refresh().await?;
            return Ok(None);
        }
        if !selected || self.writer.is_some() || self.committed.is_some() || self.regressed.is_some() { return Ok(None); }
        let Some(memory) = self.sql_checkpoint_memory.as_ref().map(Arc::clone) else { return Ok(None); };
        let head = self.stream.head().await?;
        let Some(prefix) = self.sql_prefix(head, &memory).await? else { return Ok(None); };
        if prefix.lease.is_some_and(|lease| !self.observed_deadline(lease.until)) { return Ok(Some(super::Role::Follower)); }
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
        let (head, charge) = self.append_cold_lease(&prefix, lease, lease.until, false).await?;
        self.last_allocated = lease.epoch;
        self.candidate = None;
        prefix.epoch = lease.epoch;
        prefix.lease = Some(lease);
        prefix.head = head;
        prefix.retained_bytes = prefix.retained_bytes.saturating_add(charge);
        self.cold_sql = Some(ColdWriter { lease, prefix });
        self.applied.send_replace(head.0);
        Ok(Some(super::Role::Writer(lease.epoch)))
    }

    async fn append_cold_lease(&self, prefix: &SqlPrefix, lease: Lease, until: i64, established: bool) -> Result<(Lsn, u64)> {
        let at = next(prefix.head)?;
        let authority = Authority::cold(self, lease, at, at.0 - prefix.floor.0, prefix.retained_bytes, established);
        let entry = Entry { epoch: lease.epoch, generation: prefix.generation, record: Record::Lease { until } };
        let append = authority.append(&[Append { at, entry, admit_before: None }], 0).await;
        let result = append.map_err(|error| match error {
            AttemptError::Local(error) => error,
            AttemptError::Journal(error) => journal_error(error),
        })?;
        if let Some(permit) = result.permit { permit.check()?; }
        if !self.before(lease.until) { return Err(no_writer()); }
        Ok((at, result.value.retained_charge()))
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
