use std::{
    collections::HashSet,
    future::{Future, pending},
    time::Duration,
};

use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use rtdb_lineage::{SignedApplicationCut, validate_deployment_name};
use rtdb_stream_journal::{JournalError, Lsn, StreamId, StreamKey};
use rtdb_types::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    ATTEMPTS, CONTENTION_BACKOFF, ActivationAuthority, Binding, ConnectedShard, HostedDurability, HostedReservation, HostedWakeOrder, State, conflict,
    corrupt, index::{self, Index, Indexed, Key}, journal_error,
    recovery::{HostedRecoverySource, Intent, Operation, PlannedRecovery, Status, planned_recovery_update, recovery_intent_update}, unavailable,
};

const WORK_PER_PASS: usize = 64;
const REFRESH_AFTER: u64 = 32;
const CONCURRENT_WORK: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::multi) struct RecoveryRoute {
    pub source_custody_cell: Uuid,
    pub destination_custody_cell: Uuid,
}

#[derive(Default)]
/// A reaper's position in each activation shard of a work queue.
pub struct HostedRecoveryCursor {
    next_shard: usize,
    positions: Vec<Option<Key>>,
    heads: Vec<Option<Lsn>>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RecoveryPreparation {
    Begin { supersedes: Option<Uuid> },
    Freeze,
    ReserveDelta { watermark: SignedApplicationCut },
    Planned(PlannedRecovery),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct RecoveryWork {
    pub database: String,
    intent: Intent,
    preparation: RecoveryPreparation,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    standby: Option<HostedReservation>,
}

impl RecoveryWork {
    pub(in crate::multi) fn operation(&self) -> Operation {
        self.intent.operation
    }

    pub(in crate::multi) fn delta_watermark(&self) -> Option<SignedApplicationCut> {
        match self.preparation {
            RecoveryPreparation::ReserveDelta { watermark } => Some(watermark),
            _ => None,
        }
    }

    pub(in crate::multi) fn planned(&self) -> Option<(PlannedRecovery, &HostedReservation)> {
        match self.preparation {
            RecoveryPreparation::Planned(plan) => Some((plan, self.standby.as_ref()?)),
            _ => None,
        }
    }

    fn valid_for(&self, route: RecoveryRoute) -> bool {
        validate_deployment_name(&self.database).is_ok()
            && self.intent.destination_cell == Some(route.destination_custody_cell)
            && !self.operation().operation_id.is_nil()
            && !self.operation().predecessor.incarnation.is_nil()
            && self.operation().predecessor.revision != 0
            && match self.preparation {
                RecoveryPreparation::Planned(plan) => plan.valid() && self.standby.is_some(),
                _ => self.standby.is_none(),
            }
    }

    fn key(&self) -> Result<Key> { work_key(self) }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedSourceDrainWork {
    pub database: String,
    pub source: HostedRecoverySource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared_attempt: Option<Uuid>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedMoveWork {
    pub database: String,
    pub deployment_id: Uuid,
    pub org: String,
    pub order: HostedWakeOrder,
    pub capacity: u64,
}

fn work_key<T: Serialize>(work: &T) -> Result<Key> {
    Ok(Sha256::digest(serde_json::to_vec(work).map_err(|_| corrupt())?).into())
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct WorkRecord<T> {
    index: Index,
    work: Option<T>,
}

impl<T: DeserializeOwned> Indexed for WorkRecord<T> {
    fn index(&self) -> &Index { &self.index }
}

pub(in crate::multi) struct RecoveryWorkItem {
    #[cfg(test)]
    key: Key,
    pub work: RecoveryWork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::multi) enum RecoveryWorkStatus {
    Pending,
    Published { binding: Binding },
    Abandoned { candidate: Option<Uuid> },
    Finished,
}

enum WorkDecision {
    Begin { supersedes: Option<Uuid> },
    Plan(PlannedRecovery),
    Continue,
    Published { binding: Binding },
    Retire,
}

impl ActivationAuthority {
    pub(in crate::multi) async fn run_recovery_queue<Task: Future<Output = ()> + Send>(
        &self, route: RecoveryRoute, cancellation: &CancellationToken, run: impl Fn(RecoveryWork) -> Task + Send + Sync,
    ) {
        self.run_queue(
            |index| self.recovery_work_key(route, index),
            |work: &RecoveryWork| work.valid_for(route).then_some(work.database.as_str()),
            run, WORK_PER_PASS, Duration::from_secs(1), cancellation,
        ).await;
    }

    pub async fn run_source_drain_queue<Task: Future<Output = ()> + Send>(
        &self, cancellation: &CancellationToken, run: impl Fn(HostedSourceDrainWork) -> Task + Send + Sync,
    ) -> Result<()> {
        self.access.require_operator()?;
        let Some(cell) = self.serving_cell else { return Ok(()); };
        self.run_queue(
            |index| self.source_drain_key(cell, index),
            |work: &HostedSourceDrainWork| (work.source.serving_cell == cell).then_some(work.database.as_str()),
            run, CONCURRENT_WORK, Duration::from_millis(500), cancellation,
        ).await;
        Ok(())
    }

    async fn run_queue<T, Task>(
        &self, stream_key: impl Fn(usize) -> Result<StreamKey> + Copy + Send + Sync,
        database: impl Fn(&T) -> Option<&str> + Copy + Send + Sync,
        run: impl Fn(T) -> Task + Send + Sync, pending_limit: usize, retry: Duration, cancellation: &CancellationToken,
    ) where
        T: Clone + DeserializeOwned + Serialize + Send,
        Task: Future<Output = ()> + Send,
    {
        let mut cursor = HostedRecoveryCursor::default();
        let mut running = FuturesUnordered::new();
        let mut active: HashSet<String> = HashSet::new();
        let mut wait = false;
        loop {
            if active.len() == pending_limit {
                let Some(Some(database)) = cancellation.run_until_cancelled(running.next()).await else { return; };
                active.remove(&database);
                wait = false;
            }
            let items = {
                let scan = async {
                    if wait { self.wait_for_queue_change(stream_key, &cursor.heads, retry).await; }
                    self.queued_work(&mut cursor, stream_key, database).await
                };
                tokio::pin!(scan);
                loop {
                    tokio::select! {
                        _ = cancellation.cancelled() => return,
                        Some(database) = running.next(), if !active.is_empty() => { active.remove(&database); }
                        items = &mut scan => break items,
                    }
                }
            };
            match items {
                Ok(items) => for (_, work) in items {
                    if active.len() == pending_limit { break; }
                    let Some(name) = database(&work) else { continue; };
                    let name = name.to_owned();
                    if active.insert(name.clone()) {
                        let task = run(work);
                        running.push(async move { task.await; name });
                    }
                },
                Err(error) => tracing::warn!(code = %error.code, "Activation work scan deferred"),
            }
            wait = true;
        }
    }

    async fn wait_for_queue_change(
        &self, stream_key: impl Fn(usize) -> Result<StreamKey> + Copy,
        heads: &[Option<Lsn>], retry: Duration,
    ) {
        let watches = heads.iter().copied().enumerate().filter_map(|(index, head)| head.map(|head| async move {
            let changed = async {
                let key = stream_key(index)?;
                let stream = key.stream_id();
                let journal = &self.shards[index].connect().await?.journal;
                let next = Lsn(head.0.checked_add(1).ok_or_else(corrupt)?);
                let mut read = journal.read(stream, next, 1, retry).await;
                if head == Lsn(0) && matches!(read, Err(JournalError::NotFound)) {
                    if journal.open_keyed(key).await.map_err(journal_error)? != stream { return Err(corrupt()); }
                    read = journal.read(stream, next, 1, retry).await;
                }
                Ok::<_, rtdb_types::Anomaly>(match read {
                    Ok(page) => page.head > head,
                    Err(JournalError::Trimmed { .. }) => true,
                    Err(_) => false,
                })
            }.await;
            if !matches!(changed, Ok(true)) { pending::<()>().await; }
        })).collect::<FuturesUnordered<_>>();
        let mut watches = watches;
        if watches.is_empty() {
            tokio::time::sleep(retry).await;
        } else {
            let _ = tokio::time::timeout(retry, watches.next()).await;
        }
    }

    pub async fn queue_hosted_move(&self, work: &HostedMoveWork) -> Result<()> {
        self.change_hosted_move_work(work, true).await
    }

    pub async fn acknowledge_hosted_move(&self, work: &HostedMoveWork) -> Result<()> {
        self.change_hosted_move_work(work, false).await
    }

    pub async fn hosted_move_work(&self, cursor: &mut HostedRecoveryCursor) -> Result<Vec<HostedMoveWork>> {
        self.access.require_operator()?;
        let Some(cell) = self.serving_cell else { return Ok(Vec::new()); };
        let items = self.queued_work(cursor, |index| self.move_work_key(cell, index), |work: &HostedMoveWork| {
            (work.order.cell == cell).then_some(work.database.as_str())
        }).await?;
        Ok(items.into_iter().map(|(_, work)| work).collect())
    }

    async fn change_hosted_move_work(&self, work: &HostedMoveWork, reserve: bool) -> Result<()> {
        self.access.require_operator()?;
        let order = work.order;
        if self.serving_cell != Some(order.cell) || order.cell.is_nil() || order.cell == order.park.cell
            || order.operation_id.is_nil() || work.deployment_id.is_nil() || work.capacity == 0
        {
            return Err(conflict());
        }
        let index = self.shard_number(&work.database)?;
        self.change_queued_work(index, self.move_work_key(order.cell, index)?, work, reserve).await?;
        Ok(())
    }

    fn move_work_key(&self, cell: Uuid, shard: usize) -> Result<StreamKey> {
        let mut hash = Sha256::new();
        hash.update(b"rtdb.activation.hosted-move/v1\0");
        hash.update(self.identity.as_bytes());
        hash.update(cell.as_bytes());
        self.shards[shard].key(hash.finalize().into())
    }

    pub(super) async fn reserve_hosted_recovery(
        &self, database: &str, state: &State, intent: Intent, preparation: RecoveryPreparation,
    ) -> Result<()> {
        let (Some(source), Some(destination)) = (state.custody_cell(), intent.destination_cell) else {
            return Ok(());
        };
        let route = RecoveryRoute { source_custody_cell: source, destination_custody_cell: destination };
        let standby = match preparation {
            RecoveryPreparation::Planned(_) => state.hosted.as_ref().and_then(|hosted| hosted.reservation.clone()),
            _ => None,
        };
        let work = RecoveryWork { database: database.to_owned(), intent, preparation, standby };
        if !(state.grants_closed || work.planned().is_some()) || !work.valid_for(route) {
            return Err(conflict());
        }
        self.change_recovery_work(route, &work, true).await
    }

    pub(in crate::multi) async fn queue_delta_reservation(
        &self, name: &str, operation: Operation, watermark: SignedApplicationCut,
    ) -> Result<()> {
        self.access.require_operator()?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let pending = state.pending(operation)?;
        let source = state.custody_cell().ok_or_else(conflict)?;
        let destination = pending.intent.destination_cell.ok_or_else(conflict)?;
        if state.grants_closed || !pending.standby_reserved
            || state.prepared_move.as_ref().is_none_or(|prepared| prepared.watermark.cut != watermark)
        {
            return Err(conflict());
        }
        if pending.planned.is_some() { return Ok(()); }
        let route = RecoveryRoute { source_custody_cell: source, destination_custody_cell: destination };
        let work = RecoveryWork {
            database: name.to_owned(), intent: pending.intent, preparation: RecoveryPreparation::ReserveDelta { watermark },
            standby: None,
        };
        self.change_recovery_work(route, &work, true).await
    }

    pub(in crate::multi) async fn hosted_recovery_work(
        &self, route: RecoveryRoute, cursor: &mut HostedRecoveryCursor,
    ) -> Result<Vec<RecoveryWorkItem>> {
        let items = self.queued_work(cursor, |index| self.recovery_work_key(route, index), |work: &RecoveryWork| {
            work.valid_for(route).then_some(work.database.as_str())
        }).await?;
        Ok(items.into_iter().map(|(_key, work)| RecoveryWorkItem {
            #[cfg(test)]
            key: _key,
            work,
        }).collect())
    }

    pub(in crate::multi) async fn queue_recovery_warm(&self, database: &str, operation: Operation) -> Result<()> {
        self.access.require_operator()?;
        let (_, state) = self.read(database).await?;
        let state = state.ok_or_else(unavailable)?;
        let pending = state.pending(operation)?;
        let (Some(source), Some(destination)) = (state.custody_cell(), pending.intent.destination_cell) else {
            return Ok(());
        };
        if state.grants_closed || pending.intent.loss_policy != super::recovery::LossPolicy::Lossless { return Ok(()); }
        let work = RecoveryWork { database: database.to_owned(), intent: pending.intent, preparation: RecoveryPreparation::Freeze, standby: None };
        let shard = self.shard_number(database)?;
        let key = self.recovery_route_key(RecoveryRoute { source_custody_cell: source, destination_custody_cell: destination }, shard, true)?;
        self.change_queued_work(shard, key, &work, true).await.map(drop)
    }

    pub(in crate::multi) async fn hosted_recovery_warm_work(
        &self, route: RecoveryRoute, cursor: &mut HostedRecoveryCursor,
    ) -> Result<Vec<RecoveryWork>> {
        let items = self.queued_work(cursor, |shard| self.recovery_route_key(route, shard, true), |work: &RecoveryWork| {
            work.valid_for(route).then_some(work.database.as_str())
        }).await?;
        let mut pending = Vec::new();
        for (_, work) in items {
            let (_, state) = self.read(&work.database).await?;
            let state = state.ok_or_else(unavailable)?;
            if !state.grants_closed && matches!(work.decision(route, &state)?, WorkDecision::Continue) {
                pending.push(work);
            } else {
                let shard = self.shard_number(&work.database)?;
                let key = self.recovery_route_key(route, shard, true)?;
                self.change_queued_work(shard, key, &work, false).await?;
            }
        }
        Ok(pending)
    }

    pub(in crate::multi) async fn notify_source_drain(&self, route: RecoveryRoute, work: &RecoveryWork) -> Result<()> {
        self.access.require_operator()?;
        let (_, state) = self.read(&work.database).await?;
        let state = state.ok_or_else(unavailable)?;
        if !matches!(work.decision(route, &state)?, WorkDecision::Continue) { return Ok(()); }
        let Some(source) = state.source_needing_drain(work.operation()) else { return Ok(()); };
        self.queue_source_drain(HostedSourceDrainWork { database: work.database.clone(), source, prepared_attempt: None }).await
    }

    pub(super) async fn queue_prepared_source_drain(&self, name: &str, order: Operation, attempt: Uuid) -> Result<()> {
        self.access.require_operator()?;
        let (_, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let Some(source) = state.prepared_source_needing_drain(order, attempt) else { return Ok(()); };
        self.queue_source_drain(HostedSourceDrainWork { database: name.to_owned(), source, prepared_attempt: Some(attempt) }).await
    }

    async fn queue_source_drain(&self, request: HostedSourceDrainWork) -> Result<()> {
        let source = request.source;
        let index = self.shard_number(&request.database)?;
        let changed = self.change_queued_work(index, self.source_drain_key(source.serving_cell, index)?, &request, true).await?;
        if changed {
            tracing::info!(target: "rtdb::recovery", operation_id = %source.order.operation_id,
                serving_cell = %source.serving_cell, "Source drain queued");
        }
        Ok(())
    }

    pub async fn hosted_source_drain_work(&self, cursor: &mut HostedRecoveryCursor) -> Result<Vec<HostedSourceDrainWork>> {
        self.access.require_operator()?;
        let Some(cell) = self.serving_cell else { return Ok(Vec::new()); };
        let items = self.queued_work(cursor, |index| self.source_drain_key(cell, index), |work: &HostedSourceDrainWork| {
            (work.source.serving_cell == cell).then_some(work.database.as_str())
        }).await?;
        Ok(items.into_iter().map(|(_, work)| work).collect())
    }

    pub async fn resolve_source_drain(
        &self, work: &HostedSourceDrainWork, media: HostedDurability,
    ) -> Result<Option<HostedReservation>> {
        self.access.require_operator()?;
        if self.serving_cell != Some(work.source.serving_cell) { return Err(conflict()); }

        let (head, record) = self.read_record(&work.database).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        let stream = self.control_stream(&work.database)?;
        self.control_proof(&work.database, stream, head, &bytes).await?;
        let selected = match work.prepared_attempt {
            Some(attempt) => state.prepared_source_needing_drain(work.source.order, attempt),
            None => state.source_needing_drain(work.source.order),
        };
        if selected != Some(work.source) {
            let index = self.shard_number(&work.database)?;
            self.change_queued_work(index, self.source_drain_key(work.source.serving_cell, index)?, work, false).await?;
            return Ok(None);
        }
        if state.current_durability() != Some(media) { return Err(conflict()); }
        let reservation = state.hosted.and_then(|hosted| hosted.reservation).ok_or_else(corrupt)?;
        Ok(Some(reservation))
    }

    fn source_drain_key(&self, cell: Uuid, shard: usize) -> Result<StreamKey> {
        if cell.is_nil() { return Err(conflict()); }
        let mut hash = Sha256::new();
        hash.update(b"rtdb.activation.source-drain/v1\0");
        hash.update(self.identity.as_bytes());
        hash.update(cell.as_bytes());
        self.shards[shard].key(hash.finalize().into())
    }

    async fn queued_work<T: Clone + DeserializeOwned + Serialize>(
        &self, cursor: &mut HostedRecoveryCursor, stream_key: impl Fn(usize) -> Result<StreamKey>,
        database: impl Fn(&T) -> Option<&str>,
    ) -> Result<Vec<(Key, T)>> {
        stream_key(0)?;
        let count = self.shards.len();
        cursor.positions.resize(count, None);
        cursor.heads.resize(count, None);
        for _ in 0..count {
            let index = cursor.next_shard % count;
            cursor.next_shard = (index + 1) % count;
            let after = cursor.positions[index];
            let items = match self.queued_work_in_shard(stream_key(index)?, index, after, &database).await {
                Ok((head, items)) => {
                    cursor.heads[index] = Some(head);
                    items
                }
                Err(error) => {
                    cursor.heads[index] = None;
                    tracing::warn!(shard = index, code = %error.code, "Activation work queue unavailable");
                    continue;
                }
            };
            if let Some((key, _)) = items.last() {
                cursor.positions[index] = Some(*key);
                return Ok(items);
            }
        }
        Ok(Vec::new())
    }

    async fn queued_work_in_shard<T: Clone + DeserializeOwned + Serialize>(
        &self, key: StreamKey, index: usize, after: Option<Key>, database: impl Fn(&T) -> Option<&str>,
    ) -> Result<(Lsn, Vec<(Key, T)>)> {
        let stream = key.stream_id();
        let shard = self.shards[index].connect().await?;
        let head = queue_head(shard, stream).await?;
        let mut reader = index::Reader::<WorkRecord<T>>::open(shard.journal.as_ref(), stream, head).await?;
        let mut positions = reader.values_after(after, WORK_PER_PASS).await?;
        if let Some(after) = after && positions.len() < WORK_PER_PASS {
            let first = reader.values_after(None, WORK_PER_PASS - positions.len()).await?;
            positions.extend(first.into_iter().take_while(|(key, _)| *key <= after));
        }
        let mut items = Vec::with_capacity(positions.len());
        for (key, position) in positions {
            let work = reader.record(position).await?.0.work.clone().ok_or_else(corrupt)?;
            let name = database(&work).ok_or_else(corrupt)?;
            if self.shard_number(name).ok() != Some(index) || work_key(&work)? != key { return Err(corrupt()); }
            items.push((key, work));
        }
        Ok((head, items))
    }

    #[cfg(test)]
    async fn recovery_work_in_shard(
        &self, route: RecoveryRoute, index: usize, after: Option<Key>,
    ) -> Result<Vec<RecoveryWorkItem>> {
        let (_, items) = self.queued_work_in_shard(self.recovery_work_key(route, index)?, index, after, |work: &RecoveryWork| {
            work.valid_for(route).then_some(work.database.as_str())
        }).await?;
        Ok(items.into_iter().map(|(key, work)| RecoveryWorkItem { key, work }).collect())
    }

    pub(in crate::multi) async fn resolve_hosted_recovery_work(
        &self, route: RecoveryRoute, work: &RecoveryWork,
    ) -> Result<RecoveryWorkStatus> {
        self.access.require_operator()?;
        if !self.has_recovery_work(route, work).await? {
            return Ok(RecoveryWorkStatus::Finished);
        }
        let (head, state) = self.read(&work.database).await?;
        let state = state.ok_or_else(unavailable)?;
        match self.recovery_work_decision(route, work, head, &state).await? {
            WorkDecision::Begin { supersedes } => {
                self.begin_recovery(&work.database, work.intent, supersedes).await?;
                Ok(RecoveryWorkStatus::Pending)
            }
            WorkDecision::Plan(plan) => {
                self.accept_recovery_plan(&work.database, work.intent, plan, true).await?;
                Ok(RecoveryWorkStatus::Pending)
            }
            WorkDecision::Continue => Ok(RecoveryWorkStatus::Pending),
            WorkDecision::Published { binding } => Ok(RecoveryWorkStatus::Published { binding }),
            WorkDecision::Retire => {
                if work.planned().is_some() && self.recovery_was_superseded(&work.database, work.operation(), head).await? {
                    let candidate = self.selected_recovery_target_at(&work.database, work.operation(), work.intent.destination_cell, head)
                        .await?.map(|(_, target)| target.incarnation());
                    return Ok(RecoveryWorkStatus::Abandoned { candidate });
                }
                self.remove_recovery_work(route, work).await?;
                Ok(RecoveryWorkStatus::Finished)
            }
        }
    }

    pub(super) async fn acknowledge_hosted_recovery_work(
        &self, route: RecoveryRoute, work: &RecoveryWork, binding: Binding,
    ) -> Result<()> {
        self.access.require_operator()?;
        let shard = self.shard(&work.database).await?;
        let _acknowledging = shard.recovery_acknowledgements.lock().await;
        if !self.has_recovery_work(route, work).await? {
            return Ok(());
        }
        let (head, state) = self.read(&work.database).await?;
        let state = state.ok_or_else(unavailable)?;
        match self.recovery_work_decision(route, work, head, &state).await? {
            WorkDecision::Published { binding: observed } if observed == binding => (),
            WorkDecision::Retire => (),
            _ => return Err(conflict()),
        }
        self.remove_recovery_work(route, work).await
    }

    async fn has_recovery_work(&self, route: RecoveryRoute, work: &RecoveryWork) -> Result<bool> {
        let index = self.shard_number(&work.database)?;
        let stream = self.recovery_work_key(route, index)?.stream_id();
        let shard = self.shards[index].connect().await?;
        let head = queue_head(shard, stream).await?;
        let mut reader = index::Reader::<WorkRecord<RecoveryWork>>::open(shard.journal.as_ref(), stream, head).await?;
        let Some(position) = reader.get(work.key()?).await? else { return Ok(false); };
        if reader.record(position).await?.0.work.as_ref() != Some(work) { return Err(corrupt()); }
        Ok(true)
    }

    async fn recovery_work_decision(&self, route: RecoveryRoute, work: &RecoveryWork, head: Lsn, state: &State) -> Result<WorkDecision> {
        let decision = work.decision(route, state)?;
        if matches!(decision, WorkDecision::Begin { .. } | WorkDecision::Plan(_))
            && !self.can_begin_recovery(&work.database, state, head, work.intent).await?
        {
            return Ok(WorkDecision::Retire);
        }
        Ok(decision)
    }

    pub(in crate::multi) async fn remove_recovery_work(&self, route: RecoveryRoute, work: &RecoveryWork) -> Result<()> {
        self.change_recovery_work(route, work, false).await
    }

    fn recovery_work_key(&self, route: RecoveryRoute, shard: usize) -> Result<StreamKey> {
        self.recovery_route_key(route, shard, false)
    }

    fn recovery_route_key(&self, route: RecoveryRoute, shard: usize, warming: bool) -> Result<StreamKey> {
        if route.source_custody_cell.is_nil() || route.destination_custody_cell.is_nil() {
            return Err(conflict());
        }
        let mut hash = Sha256::new();
        let domain: &[u8] = if warming { b"rtdb.activation.recovery-warm-route/v1\0" } else { b"rtdb.activation.recovery-route/v1\0" };
        hash.update(domain);
        hash.update(self.identity.as_bytes());
        hash.update(route.source_custody_cell.as_bytes());
        hash.update(route.destination_custody_cell.as_bytes());
        self.shards[shard].key(hash.finalize().into())
    }

    async fn change_recovery_work(
        &self, route: RecoveryRoute, work: &RecoveryWork, reserve: bool,
    ) -> Result<()> {
        self.access.require_operator()?;
        let index = self.shard_number(&work.database)?;
        self.change_queued_work(index, self.recovery_work_key(route, index)?, work, reserve).await?;
        Ok(())
    }

    async fn change_queued_work<T: Clone + DeserializeOwned + Eq + Serialize>(
        &self, index: usize, stream_key: StreamKey, work: &T, reserve: bool,
    ) -> Result<bool> {
        let shard = self.shards[index].connect().await?;
        let stream = shard.journal.open_keyed(stream_key).await.map_err(journal_error)?;
        if stream != stream_key.stream_id() { return Err(corrupt()); }
        let key = work_key(work)?;
        for attempt in 0..ATTEMPTS {
            if attempt != 0 {
                let jitter = (Uuid::new_v4().as_u128() % 4) as u32;
                tokio::time::sleep(CONTENTION_BACKOFF * (attempt as u32 + jitter)).await;
            }
            let head = queue_head(shard, stream).await?;
            let mut reader = index::Reader::<WorkRecord<T>>::open(shard.journal.as_ref(), stream, head).await?;
            let position = reader.get(key).await?;
            if let Some(position) = position && reader.record(position).await?.0.work.as_ref() != Some(work) {
                return Err(corrupt());
            }
            if reserve == position.is_some() { return Ok(false); }

            let discard_through = reader.discard_through();
            let mut records = Vec::with_capacity(2);
            if let Some(oldest) = reader.oldest().filter(|oldest| head.0 - oldest.0 >= REFRESH_AFTER)
                && Some(oldest) != position
            {
                let work = reader.record(oldest).await?.0.work.clone().ok_or_else(corrupt)?;
                let index = reader.relocate(work_key(&work)?, oldest).await?;
                let refreshed = WorkRecord { index, work: Some(work) };
                let bytes = serde_json::to_vec(&refreshed).map(Bytes::from).map_err(|_| corrupt())?;
                reader.stage(refreshed, bytes.clone())?;
                records.push(bytes);
            }
            let changed = if reserve { reader.insert(key).await? } else { reader.remove(key).await? };
            let index = changed.ok_or_else(corrupt)?;
            let record = WorkRecord { index, work: reserve.then(|| work.clone()) };
            records.push(serde_json::to_vec(&record).map(Bytes::from).map_err(|_| corrupt())?);
            if shard.append_control_records(stream, head, records, discard_through).await? {
                return Ok(true);
            }
        }
        Err(unavailable())
    }
}

async fn queue_head(shard: &ConnectedShard, stream: StreamId) -> Result<Lsn> {
    match shard.journal.head(stream).await {
        Ok(head) => Ok(head),
        Err(JournalError::NotFound) => Ok(Lsn(0)),
        Err(error) => Err(journal_error(error)),
    }
}

impl RecoveryWork {
    fn decision(&self, route: RecoveryRoute, state: &State) -> Result<WorkDecision> {
        let operation = self.operation();
        if self.delta_watermark().is_none() && state.publication.as_ref().is_some_and(|publication| {
            publication.operation == operation.operation_id && publication.predecessor == operation.predecessor
        })
            && let Some(Status::Published { intent, binding, .. }) = state.publication_status(operation)?
            && intent == self.intent
            && state.custody_cell() == Some(route.destination_custody_cell)
            && state.retirement.is_none()
        {
            return Ok(if self.delta_watermark().is_some() { WorkDecision::Retire } else { WorkDecision::Published { binding } });
        }
        if state.binding != operation.predecessor || state.custody_cell() != Some(route.source_custody_cell)
            || state.retirement.is_some()
        {
            return Ok(WorkDecision::Retire);
        }
        if let Some((plan, standby)) = self.planned() {
            if state.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()) != Some(standby) {
                return Ok(WorkDecision::Retire);
            }
            if state.recovery.is_some_and(|pending| pending.intent == self.intent && pending.planned == Some(plan)) {
                return Ok(WorkDecision::Continue);
            }
            if planned_recovery_update(state, self.intent, plan).is_ok() {
                return Ok(WorkDecision::Plan(plan));
            }
            return Ok(WorkDecision::Retire);
        }
        if state.recovery.is_some_and(|pending| pending.intent == self.intent) {
            if let Some(watermark) = self.delta_watermark()
                && (state.grants_closed || state.prepared_move.as_ref().is_none_or(|prepared| prepared.watermark.cut != watermark))
            {
                return Ok(WorkDecision::Retire);
            }
            return Ok(WorkDecision::Continue);
        }
        if let RecoveryPreparation::Begin { supersedes } = self.preparation
            && state.grants_closed
            && recovery_intent_update(state, self.intent, supersedes).is_ok()
        {
            return Ok(WorkDecision::Begin { supersedes });
        }
        Ok(WorkDecision::Retire)
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU64, sync::Arc};

    use crate::multi::activation::PreparedDelta;
    use rtdb_stream_journal::{Epoch, Journal, StreamJournal, testing::{Cluster, Options}};

    use super::*;
    use crate::multi::activation::{Access, HostedDurability, HostedPreparation, Shard, recovery::LossPolicy, testing::{Control, OPERATOR}};

    async fn prepare(authority: &mut Arc<ActivationAuthority>, name: &str, cell: Uuid) -> Binding {
        const APPLICATION: &str = "urn:logkeeper:client:recovery-work-application";
        let cluster = Cluster::in_memory(Options::new([APPLICATION])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, APPLICATION).unwrap();
        Arc::get_mut(authority).unwrap().serving_cell = Some(cell);
        authority.prepare_hosted_application(name, Uuid::new_v4(), &journal, HostedDurability::fixture(journal.anchor())).await.unwrap();
        authority.binding(name).await.unwrap()
    }

    fn intent(predecessor: Binding, destination: Uuid) -> Intent {
        Intent {
            operation: Operation { predecessor, operation_id: Uuid::new_v4() },
            destination_cell: Some(destination),
            loss_policy: LossPolicy::AcceptUnknownTail,
        }
    }

    #[tokio::test]
    async fn recovery_work_round_robins_the_deployments_activation_shards() {
        let controls = [Control::start().await, Control::start().await];
        let mut shards = Vec::new();
        for control in &controls {
            let journal = control.journal(OPERATOR);
            let namespace = journal.create(control.namespace()).await.unwrap();
            shards.push(Shard::Connected(ConnectedShard::new(journal, namespace)));
        }
        let mut authority = ActivationAuthority::assemble(shards, Uuid::new_v4(), Access::Operator, None).unwrap();
        let route = RecoveryRoute { source_custody_cell: Uuid::new_v4(), destination_custody_cell: Uuid::new_v4() };
        let mut work = Vec::new();
        for index in 0..2 {
            let name = (0..256).map(|i| format!("shop-{i}"))
                .find(|name| authority.shard_number(name).unwrap() == index).unwrap();
            let binding = prepare(&mut authority, &name, route.source_custody_cell).await;
            let pending = intent(binding, route.destination_custody_cell);
            authority.begin_recovery(&name, pending, None).await.unwrap();
            authority.freeze_recovery(&name, pending.operation).await.unwrap();
            work.push(pending.operation);
        }

        let mut cursor = HostedRecoveryCursor::default();
        for expected in [work[0], work[1], work[0]] {
            let items = authority.hosted_recovery_work(route, &mut cursor).await.unwrap();
            let [item] = items.as_slice() else { panic!("one operation per shard"); };
            assert_eq!(item.work.operation(), expected);
        }
    }

    #[tokio::test]
    async fn recovery_work_resumes_prepared_freeze_and_discards_superseded_route() {
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let route = RecoveryRoute { source_custody_cell: Uuid::new_v4(), destination_custody_cell: Uuid::new_v4() };
        let mut auth = control.authority(identity).await;
        let name = "recovery-target";
        let binding = prepare(&mut auth, name, route.source_custody_cell).await;
        let first = intent(binding, route.destination_custody_cell);
        auth.begin_recovery(name, first, None).await.unwrap();
        assert!(auth.recovery_work_in_shard(route, 0, None).await.unwrap().is_empty());
        let mut prepared = auth.read(name).await.unwrap().1.unwrap();
        prepared.grants_closed = true;
        auth.reserve_hosted_recovery(name, &prepared, first, RecoveryPreparation::Freeze).await.unwrap();
        drop(auth);

        let auth = control.authority(identity).await;
        let item = auth.recovery_work_in_shard(route, 0, None).await.unwrap().pop().unwrap();
        assert_eq!(auth.resolve_hosted_recovery_work(route, &item.work).await.unwrap(), RecoveryWorkStatus::Pending);
        assert!(matches!(auth.recovery_status(name, first.operation).await.unwrap(),
            Status::Pending { grants_closed: false, .. }));
        assert!(auth.acknowledge_hosted_recovery_work(route, &item.work, binding).await.is_err());
        auth.freeze_recovery(name, first.operation).await.unwrap();
        assert_eq!(auth.recovery_work_in_shard(route, 0, Some(item.key)).await.unwrap().len(), 1);

        let redirected = RecoveryRoute { destination_custody_cell: Uuid::new_v4(), ..route };
        let next = intent(binding, redirected.destination_custody_cell);
        auth.begin_recovery(name, next, Some(first.operation.operation_id)).await.unwrap();
        assert_eq!(auth.resolve_hosted_recovery_work(route, &item.work).await.unwrap(), RecoveryWorkStatus::Finished);
        assert!(auth.recovery_work_in_shard(route, 0, None).await.unwrap().is_empty());
        let item = auth.recovery_work_in_shard(redirected, 0, None).await.unwrap().pop().unwrap();
        assert_eq!(item.work.operation(), next.operation);
        assert_eq!(auth.resolve_hosted_recovery_work(redirected, &item.work).await.unwrap(), RecoveryWorkStatus::Pending);
    }

    #[tokio::test]
    async fn recovery_work_resumes_begin_when_grants_were_already_closed() {
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let route = RecoveryRoute { source_custody_cell: Uuid::new_v4(), destination_custody_cell: Uuid::new_v4() };
        let mut auth = control.authority(identity).await;
        let name = "pre-frozen";
        let binding = prepare(&mut auth, name, route.source_custody_cell).await;
        auth.close_grants(name, binding).await.unwrap();
        let pending = intent(binding, route.destination_custody_cell);
        let state = auth.read(name).await.unwrap().1.unwrap();
        let prepared = recovery_intent_update(&state, pending, None).unwrap().unwrap();
        auth.reserve_hosted_recovery(name, &prepared, pending, RecoveryPreparation::Begin { supersedes: None })
            .await.unwrap();
        drop(auth);

        let auth = control.authority(identity).await;
        let item = auth.recovery_work_in_shard(route, 0, None).await.unwrap().pop().unwrap();
        assert_eq!(auth.resolve_hosted_recovery_work(route, &item.work).await.unwrap(), RecoveryWorkStatus::Pending);
        assert!(matches!(auth.recovery_status(name, pending.operation).await.unwrap(),
            Status::Pending { grants_closed: true, .. }));
    }

    #[tokio::test]
    async fn recovery_work_settles_expired_plan_queued_before_activation() {
        const NAME: &str = "expired-plan";
        const APPLICATION: &str = "urn:logkeeper:client:recovery-work-application";
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let route = RecoveryRoute { source_custody_cell: Uuid::new_v4(), destination_custody_cell: Uuid::new_v4() };
        let mut authority = control.authority(identity).await;
        Arc::get_mut(&mut authority).unwrap().serving_cell = Some(route.source_custody_cell);
        authority.ensure_control_stream(NAME).await.unwrap();
        let cluster = Cluster::in_memory(Options::new([APPLICATION])).await.unwrap();
        let journal = StreamJournal::for_cluster(&cluster, APPLICATION).unwrap();
        let reservation = HostedReservation { installation: Uuid::new_v4(), org: "shop".into(), attempt: NonZeroU64::MIN };
        let prepared = authority.prepare_reserved_hosted_application(NAME, &journal,
            HostedDurability::fixture(journal.anchor()), reservation.clone()).await.unwrap();
        let HostedPreparation::NeedsCommissioning(genesis) = prepared else { panic!("expected a new incarnation"); };
        let stream = journal.create(genesis).await.unwrap();
        let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
        journal.seal(stream, Epoch(1)).await.unwrap();
        journal.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"origin")]).await.unwrap();
        authority.commission_bound_application(NAME, binding, &journal).await.unwrap();

        let intent = Intent { loss_policy: LossPolicy::Lossless, ..intent(binding, route.destination_custody_cell) };
        let plan = PlannedRecovery { expires_at_micros: 1, budget: PreparedDelta { records: 1, bytes: 1024, objects: 0 } };
        assert_eq!(authority.plan_recovery(NAME, intent, plan).await.unwrap_err().code, "rtdb/recovery-plan-expired");
        let work = RecoveryWork { database: NAME.into(), intent, preparation: RecoveryPreparation::Planned(plan), standby: Some(reservation) };
        authority.change_recovery_work(route, &work, true).await.unwrap();
        drop(authority);

        let authority = control.authority(identity).await;
        assert_eq!(authority.resolve_hosted_recovery_work(route, &work).await.unwrap(), RecoveryWorkStatus::Pending);
        assert!(matches!(authority.recovery_status(NAME, intent.operation).await.unwrap(),
            Status::Pending { planned: Some(existing), grants_closed: false, .. } if existing == plan));
        authority.cancel_recovery(NAME, intent.operation).await.unwrap();
        assert_eq!(authority.resolve_hosted_recovery_work(route, &work).await.unwrap(), RecoveryWorkStatus::Abandoned { candidate: None });
        authority.remove_recovery_work(route, &work).await.unwrap();
        assert_eq!(authority.resolve_hosted_recovery_work(route, &work).await.unwrap(), RecoveryWorkStatus::Finished);
        assert_eq!(authority.binding(NAME).await.unwrap(), binding);
    }

    #[tokio::test]
    async fn recovery_work_commits_one_operation_and_reclaims_drained_history() {
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let mut auth = control.authority(identity).await;
        let route = RecoveryRoute { source_custody_cell: Uuid::new_v4(), destination_custody_cell: Uuid::new_v4() };
        for name in ["first", "second", "third"] {
            let binding = prepare(&mut auth, name, route.source_custody_cell).await;
            let pending = intent(binding, route.destination_custody_cell);
            auth.begin_recovery(name, pending, None).await.unwrap();
            auth.freeze_recovery(name, pending.operation).await.unwrap();
        }
        drop(auth);
        let auth = control.authority(identity).await;
        let shard = auth.shard("first").await.unwrap();
        let stream = auth.recovery_work_key(route, 0).unwrap().stream_id();
        let page = shard.journal.read(stream, Lsn(1), 8, std::time::Duration::ZERO).await.unwrap();
        assert_eq!(page.floor, Lsn(1));
        assert_eq!(page.head, Lsn(3));
        for ((_, bytes), name) in page.records.iter().zip(["first", "second", "third"]) {
            let record: WorkRecord<RecoveryWork> = serde_json::from_slice(bytes).unwrap();
            assert_eq!(record.work.unwrap().database, name);
        }

        let items = auth.recovery_work_in_shard(route, 0, None).await.unwrap();
        assert_eq!(items.len(), 3);
        let wrapped = auth.recovery_work_in_shard(route, 0, Some(items[0].key)).await.unwrap();
        assert_eq!(wrapped.iter().map(|item| item.key).collect::<Vec<_>>(), [items[1].key, items[2].key, items[0].key]);
        for item in &items {
            auth.remove_recovery_work(route, &item.work).await.unwrap();
            assert!(!auth.has_recovery_work(route, &item.work).await.unwrap());
        }
        assert!(auth.recovery_work_in_shard(route, 0, None).await.unwrap().is_empty());

        auth.change_recovery_work(route, &items[0].work, true).await.unwrap();
        let page = shard.journal.read(stream, Lsn(6), 8, std::time::Duration::ZERO).await.unwrap();
        assert_eq!((page.floor, page.head), (Lsn(6), Lsn(7)));
        assert_eq!(auth.recovery_work_in_shard(route, 0, None).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn recovery_work_reclaims_history_behind_stuck_operations() {
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let auth = control.authority(identity).await;
        let route = RecoveryRoute { source_custody_cell: Uuid::new_v4(), destination_custody_cell: Uuid::new_v4() };
        let predecessor = Binding { incarnation: Uuid::new_v4(), revision: 1 };
        let work = |database: &str| RecoveryWork {
            database: database.to_owned(),
            intent: intent(predecessor, route.destination_custody_cell),
            preparation: RecoveryPreparation::Freeze,
            standby: None,
        };
        let stuck = [work("stuck-1"), work("stuck-2")];
        for item in &stuck {
            auth.change_recovery_work(route, item, true).await.unwrap();
        }
        for _ in 0..REFRESH_AFTER {
            let item = work("churn");
            auth.change_recovery_work(route, &item, true).await.unwrap();
            auth.remove_recovery_work(route, &item).await.unwrap();
        }
        drop(auth);

        let auth = control.authority(identity).await;
        let shard = auth.shard("churn").await.unwrap();
        let stream = auth.recovery_work_key(route, 0).unwrap().stream_id();
        let head = shard.journal.head(stream).await.unwrap();
        let page = shard.journal.read(stream, head, 1, std::time::Duration::ZERO).await.unwrap();
        assert!(page.floor.0 > REFRESH_AFTER);
        assert!(head.0 - page.floor.0 <= REFRESH_AFTER + 6);
        for item in &stuck {
            assert!(auth.has_recovery_work(route, item).await.unwrap());
        }
        let pending = auth.recovery_work_in_shard(route, 0, None).await.unwrap();
        assert_eq!(pending.len(), stuck.len());
        assert!(pending.iter().all(|item| stuck.contains(&item.work)));
    }
}
