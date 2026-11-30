use bytes::Bytes;
use rtdb_lineage::validate_deployment_name;
use rtdb_stream_journal::{JournalError, Lsn, StreamId};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    ATTEMPTS, CONTENTION_BACKOFF, ActivationAuthority, Binding, BindingKey, ConnectedShard, State, conflict, control,
    corrupt, journal_error, recovery::{Intent, Operation, Status, recovery_intent_update}, unavailable,
};

const WORK_PER_PASS: usize = 64;
const MAX_SNAPSHOT_BYTES: usize = 1 << 20;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::multi) struct RecoveryRoute {
    pub source: Uuid,
    pub destination: Uuid,
}

#[derive(Default)]
/// A reaper's position in each activation shard's route queue.
pub struct HostedRecoveryCursor {
    next_shard: usize,
    positions: Vec<u64>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) enum RecoveryPreparation {
    Begin { supersedes: Option<Uuid> },
    Freeze,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct RecoveryWork {
    pub database: String,
    intent: Intent,
    preparation: RecoveryPreparation,
}

impl RecoveryWork {
    pub(in crate::multi) fn operation(&self) -> Operation {
        self.intent.operation
    }

    fn valid_for(&self, route: RecoveryRoute) -> bool {
        validate_deployment_name(&self.database).is_ok()
            && self.intent.destination_cell == Some(route.destination)
            && !self.operation().operation_id.is_nil()
            && !self.operation().predecessor.incarnation.is_nil()
            && self.operation().predecessor.revision != 0
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct RecoveryWorkItem {
    pub sequence: u64,
    pub work: RecoveryWork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::multi) enum RecoveryWorkStatus {
    Pending,
    Published { binding: Binding },
    Finished,
}

enum WorkDecision {
    Begin { supersedes: Option<Uuid> },
    Continue,
    Published { binding: Binding },
    Retire,
}

impl ActivationAuthority {
    pub(super) async fn reserve_hosted_recovery(
        &self, database: &str, state: &State, intent: Intent, preparation: RecoveryPreparation,
    ) -> Result<()> {
        let (Some(source), Some(destination)) = (state.destination_cell(), intent.destination_cell) else {
            return Ok(());
        };
        let route = RecoveryRoute { source, destination };
        let work = RecoveryWork { database: database.to_owned(), intent, preparation };
        if !state.grants_closed || !work.valid_for(route) {
            return Err(conflict());
        }
        self.change_recovery_work(database, route, |sequence, items| {
            if items.iter().any(|item| item.work == work) {
                return false;
            }
            items.push(RecoveryWorkItem { sequence, work: work.clone() });
            true
        }).await
    }

    pub(in crate::multi) async fn hosted_recovery_work(
        &self, route: RecoveryRoute, cursor: &mut HostedRecoveryCursor,
    ) -> Result<Vec<RecoveryWorkItem>> {
        self.recovery_work_key(route)?;
        let count = self.shards.len();
        cursor.positions.resize(count, 0);
        for _ in 0..count {
            let index = cursor.next_shard % count;
            cursor.next_shard = (index + 1) % count;
            let after = cursor.positions[index];
            let items = match self.recovery_work_in_shard(route, index, after).await {
                Ok(items) => items,
                Err(error) => {
                    tracing::warn!(shard = index, code = %error.code, "Activation recovery queue unavailable");
                    continue;
                }
            };
            if let Some(last) = items.last() {
                cursor.positions[index] = last.sequence;
                return Ok(items);
            }
        }
        Ok(Vec::new())
    }

    async fn recovery_work_in_shard(
        &self, route: RecoveryRoute, index: usize, after: u64,
    ) -> Result<Vec<RecoveryWorkItem>> {
        let shard = self.shards[index].connect(self.access).await?;
        let key = self.recovery_work_key(route)?;
        let Some(stream) = shard.root.lookup(&key).await? else { return Ok(Vec::new()); };
        let (_, items) = self.read_recovery_work(route, index, shard, stream).await?;
        let start = items.partition_point(|item| item.sequence <= after);
        Ok(items[start..].iter().chain(&items[..start]).take(WORK_PER_PASS).cloned().collect())
    }

    pub(super) async fn resolve_hosted_recovery_work(
        &self, route: RecoveryRoute, work: &RecoveryWork,
    ) -> Result<RecoveryWorkStatus> {
        self.access.require_operator()?;
        if !self.has_recovery_work(route, work).await? {
            return Ok(RecoveryWorkStatus::Finished);
        }
        let (_, state) = self.read(&work.database).await?;
        let state = state.ok_or_else(unavailable)?;
        match work.decision(route, &state)? {
            WorkDecision::Begin { supersedes } => {
                self.begin_recovery(&work.database, work.intent, supersedes).await?;
                Ok(RecoveryWorkStatus::Pending)
            }
            WorkDecision::Continue => Ok(RecoveryWorkStatus::Pending),
            WorkDecision::Published { binding } => Ok(RecoveryWorkStatus::Published { binding }),
            WorkDecision::Retire => {
                self.remove_recovery_work(route, work).await?;
                Ok(RecoveryWorkStatus::Finished)
            }
        }
    }

    pub(super) async fn acknowledge_hosted_recovery_work(
        &self, route: RecoveryRoute, work: &RecoveryWork, binding: Binding,
    ) -> Result<()> {
        self.access.require_operator()?;
        if !self.has_recovery_work(route, work).await? {
            return Ok(());
        }
        let (_, state) = self.read(&work.database).await?;
        let state = state.ok_or_else(unavailable)?;
        match work.decision(route, &state)? {
            WorkDecision::Published { binding: observed } if observed == binding => (),
            WorkDecision::Retire => (),
            _ => return Err(conflict()),
        }
        self.remove_recovery_work(route, work).await
    }

    async fn has_recovery_work(&self, route: RecoveryRoute, work: &RecoveryWork) -> Result<bool> {
        let index = self.shard_number(&work.database)?;
        let shard = self.shards[index].connect(self.access).await?;
        let key = self.recovery_work_key(route)?;
        let Some(stream) = shard.root.lookup(&key).await? else { return Ok(false); };
        let (_, items) = self.read_recovery_work(route, index, shard, stream).await?;
        Ok(items.iter().any(|item| &item.work == work))
    }

    async fn remove_recovery_work(&self, route: RecoveryRoute, work: &RecoveryWork) -> Result<()> {
        self.change_recovery_work(&work.database, route, |_, items| {
            let count = items.len();
            items.retain(|item| &item.work != work);
            items.len() != count
        }).await
    }

    fn recovery_work_key(&self, route: RecoveryRoute) -> Result<BindingKey> {
        if route.source.is_nil() || route.destination.is_nil() {
            return Err(conflict());
        }
        Ok(BindingKey::HostedRecovery {
            authority: self.identity, source: route.source, destination: route.destination,
        })
    }

    async fn read_recovery_work(
        &self, route: RecoveryRoute, index: usize, shard: &ConnectedShard, stream: StreamId,
    ) -> Result<(Lsn, Vec<RecoveryWorkItem>)> {
        for _ in 0..ATTEMPTS {
            let head = match shard.journal.head(stream).await {
                Ok(head) => head,
                Err(JournalError::NotFound) => Lsn(0),
                Err(error) => return Err(journal_error(error)),
            };
            if head == Lsn(0) {
                return Ok((head, Vec::new()));
            }
            let page = match control::read_through(shard.journal.as_ref(), stream, head, 1, head, ATTEMPTS).await {
                Ok(page) => page,
                Err(JournalError::Trimmed { .. }) => continue,
                Err(error) => return Err(journal_error(error)),
            };
            let [(at, bytes)] = page.records.as_slice() else { return Err(corrupt()); };
            if *at != head || bytes.len() > MAX_SNAPSHOT_BYTES {
                return Err(corrupt());
            }
            let items: Vec<RecoveryWorkItem> = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
            if items.iter().any(|item| item.sequence == 0 || item.sequence > head.0 || !item.work.valid_for(route)
                || self.shard_number(&item.work.database).ok() != Some(index))
                || !items.windows(2).all(|pair| pair[0].sequence < pair[1].sequence)
            {
                return Err(corrupt());
            }
            return Ok((head, items));
        }
        Err(unavailable())
    }

    async fn change_recovery_work(
        &self, name: &str, route: RecoveryRoute, mut change: impl FnMut(u64, &mut Vec<RecoveryWorkItem>) -> bool,
    ) -> Result<()> {
        self.access.require_operator()?;
        let index = self.shard_number(name)?;
        let shard = self.shards[index].connect(self.access).await?;
        let stream = shard.root.bind(self.recovery_work_key(route)?).await?;
        for attempt in 0..ATTEMPTS {
            if attempt != 0 {
                let jitter = (Uuid::new_v4().as_u128() % 4) as u32;
                tokio::time::sleep(CONTENTION_BACKOFF * (attempt as u32 + jitter)).await;
            }
            let (head, mut items) = self.read_recovery_work(route, index, shard, stream).await?;
            let sequence = head.0.checked_add(1).ok_or_else(unavailable)?;
            if !change(sequence, &mut items) {
                return Ok(());
            }
            let bytes = serde_json::to_vec(&items).map(Bytes::from).map_err(|_| corrupt())?;
            if bytes.len() > MAX_SNAPSHOT_BYTES {
                return Err(Anomaly::new(
                    AnomalyCategory::Busy, "rtdb/hosted-recovery-capacity",
                    "The hosted recovery route has too much pending work",
                ));
            }
            let discard_through = head.0.checked_sub(1).filter(|through| *through != 0).map(Lsn);
            if shard.append_control_record(stream, head, bytes, discard_through).await? {
                return Ok(());
            }
        }
        Err(unavailable())
    }
}

impl RecoveryWork {
    fn decision(&self, route: RecoveryRoute, state: &State) -> Result<WorkDecision> {
        let operation = self.operation();
        if state.publication.as_ref().is_some_and(|publication| {
            publication.operation == operation.operation_id && publication.predecessor == operation.predecessor
        })
            && let Some(Status::Published { intent, binding, .. }) = state.publication_status(operation)?
            && intent == self.intent
            && state.destination_cell() == Some(route.destination)
            && state.retirement.is_none()
        {
            return Ok(WorkDecision::Published { binding });
        }
        if state.binding != operation.predecessor || state.destination_cell() != Some(route.source)
            || state.retirement.is_some()
        {
            return Ok(WorkDecision::Retire);
        }
        if state.recovery.is_some_and(|pending| pending.intent == self.intent) {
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
    use std::sync::Arc;

    use rtdb_stream_journal::{StreamJournal, testing::{Cluster, Options}};

    use super::*;
    use crate::multi::activation::{Access, HostedDurability, RootStream, Shard, recovery::LossPolicy, testing::{Control, OPERATOR}};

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
            let genesis = control.root();
            let root = RootStream::connect(journal.clone(), genesis.stream_id(), genesis).await.unwrap();
            shards.push(Shard::Connected(ConnectedShard::new(journal, root)));
        }
        let mut authority = ActivationAuthority::assemble(shards, Uuid::new_v4(), Access::Operator, None).unwrap();
        let route = RecoveryRoute { source: Uuid::new_v4(), destination: Uuid::new_v4() };
        let mut work = Vec::new();
        for index in 0..2 {
            let name = (0..256).map(|i| format!("shop-{i}"))
                .find(|name| authority.shard_number(name).unwrap() == index).unwrap();
            let binding = prepare(&mut authority, &name, route.source).await;
            let pending = intent(binding, route.destination);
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
        let route = RecoveryRoute { source: Uuid::new_v4(), destination: Uuid::new_v4() };
        let mut auth = control.authority(identity).await;
        let name = "recovery-target";
        let binding = prepare(&mut auth, name, route.source).await;
        let first = intent(binding, route.destination);
        auth.begin_recovery(name, first, None).await.unwrap();
        assert!(auth.recovery_work_in_shard(route, 0, 0).await.unwrap().is_empty());
        let mut prepared = auth.read(name).await.unwrap().1.unwrap();
        prepared.grants_closed = true;
        auth.reserve_hosted_recovery(name, &prepared, first, RecoveryPreparation::Freeze).await.unwrap();
        drop(auth);

        let auth = control.authority(identity).await;
        let item = auth.recovery_work_in_shard(route, 0, 0).await.unwrap().pop().unwrap();
        assert_eq!(auth.resolve_hosted_recovery_work(route, &item.work).await.unwrap(), RecoveryWorkStatus::Pending);
        assert!(matches!(auth.recovery_status(name, first.operation).await.unwrap(),
            Status::Pending { grants_closed: false, .. }));
        assert!(auth.acknowledge_hosted_recovery_work(route, &item.work, binding).await.is_err());
        auth.freeze_recovery(name, first.operation).await.unwrap();
        assert_eq!(auth.recovery_work_in_shard(route, 0, item.sequence).await.unwrap().len(), 1);

        let redirected = RecoveryRoute { destination: Uuid::new_v4(), ..route };
        let next = intent(binding, redirected.destination);
        auth.begin_recovery(name, next, Some(first.operation.operation_id)).await.unwrap();
        assert_eq!(auth.resolve_hosted_recovery_work(route, &item.work).await.unwrap(), RecoveryWorkStatus::Finished);
        assert!(auth.recovery_work_in_shard(route, 0, 0).await.unwrap().is_empty());
        let item = auth.recovery_work_in_shard(redirected, 0, 0).await.unwrap().pop().unwrap();
        assert_eq!(item.work.operation(), next.operation);
        assert_eq!(auth.resolve_hosted_recovery_work(redirected, &item.work).await.unwrap(), RecoveryWorkStatus::Pending);
    }

    #[tokio::test]
    async fn recovery_work_resumes_begin_when_grants_were_already_closed() {
        let control = Control::start().await;
        let identity = Uuid::new_v4();
        let route = RecoveryRoute { source: Uuid::new_v4(), destination: Uuid::new_v4() };
        let mut auth = control.authority(identity).await;
        let name = "pre-frozen";
        let binding = prepare(&mut auth, name, route.source).await;
        auth.close_grants(name, binding).await.unwrap();
        let pending = intent(binding, route.destination);
        let state = auth.read(name).await.unwrap().1.unwrap();
        let prepared = recovery_intent_update(&state, pending, None).unwrap().unwrap();
        auth.reserve_hosted_recovery(name, &prepared, pending, RecoveryPreparation::Begin { supersedes: None })
            .await.unwrap();
        drop(auth);

        let auth = control.authority(identity).await;
        let item = auth.recovery_work_in_shard(route, 0, 0).await.unwrap().pop().unwrap();
        assert_eq!(auth.resolve_hosted_recovery_work(route, &item.work).await.unwrap(), RecoveryWorkStatus::Pending);
        assert!(matches!(auth.recovery_status(name, pending.operation).await.unwrap(),
            Status::Pending { grants_closed: true, .. }));
    }

    #[tokio::test]
    async fn recovery_work_reclaims_old_snapshots_before_the_next_append() {
        let control = Control::start().await;
        let mut auth = control.authority(Uuid::new_v4()).await;
        let route = RecoveryRoute { source: Uuid::new_v4(), destination: Uuid::new_v4() };
        for name in ["first", "second", "third"] {
            let binding = prepare(&mut auth, name, route.source).await;
            let pending = intent(binding, route.destination);
            auth.begin_recovery(name, pending, None).await.unwrap();
            auth.freeze_recovery(name, pending.operation).await.unwrap();
        }
        let shard = auth.shard("first").await.unwrap();
        let stream = shard.root.lookup(&auth.recovery_work_key(route).unwrap()).await.unwrap().unwrap();
        let page = shard.journal.read(stream, Lsn(2), 8, std::time::Duration::ZERO).await.unwrap();
        assert_eq!(page.floor, Lsn(2));
        assert_eq!(page.head, Lsn(3));
        assert_eq!(auth.recovery_work_in_shard(route, 0, 0).await.unwrap().len(), 3);
    }
}
