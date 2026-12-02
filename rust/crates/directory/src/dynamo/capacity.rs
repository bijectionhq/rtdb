use std::collections::{BTreeMap, BTreeSet};

use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{AttributeValue, ConditionCheck, Delete, Put, TransactWriteItem};
use rtdb_types::{Anomaly, Result};

use super::{
    DynamoDirectory, ID, Item, NAME, NEW_ITEM, RECORD, VERSION, blob, build_fault, decode_deployment,
    get_item, number, number_attribute, sdk_anomaly, string_attribute,
};
use crate::{
    CAPACITY_KEY, CapacityChange, DeploymentRecord, Directory, MemberId, MemberRecord,
    PlacementAdmission, PlacementCapacityState, Version, WARM_PLACEMENT_PREFIX, WarmPlacement,
    WarmPlacementPage, now_ms, placement_capacity,
};

mod sharded;

pub(super) const WARM_PLACEMENT_INDEX: &str = "warm-placements";
pub(super) const WARM_WORKER: &str = "warm_worker";
pub(super) const WARM_DEPLOYMENT: &str = "warm_deployment";
pub(super) const CAPACITY_REVISION: &str = "capacity_revision";
pub(super) const PROTECTED_PLACEMENT: &str = "protected_placement";

fn warm_placement_key(member: &MemberId, deployment: &str) -> String {
    format!("{WARM_PLACEMENT_PREFIX}{}/{deployment}", member.0)
}

fn capacity_item(item_version: Version, state: &PlacementCapacityState) -> Result<Item> {
    let mut item = Item::from([
        (NAME.to_owned(), AttributeValue::S(CAPACITY_KEY.to_owned())),
        (VERSION.to_owned(), number(item_version)),
        (CAPACITY_REVISION.to_owned(), number(state.revision)),
        (RECORD.to_owned(), blob(state)?),
    ]);
    if state.default_demand.is_some() || state.migration_demand.is_some() {
        item.insert(PROTECTED_PLACEMENT.to_owned(), AttributeValue::Bool(true));
    }
    Ok(item)
}

fn decode_capacity(item: &Item) -> Result<(Version, PlacementCapacityState)> {
    let item_version = number_attribute(item, VERSION)?;
    let revision = number_attribute(item, CAPACITY_REVISION)?;
    let state: PlacementCapacityState = serde_json::from_str(string_attribute(item, RECORD)?)
        .map_err(|error| Anomaly::fault("rtdb.directory/capacity-record", error.to_string()))?;
    if state.revision != revision || state.sharded.as_ref().is_some_and(|routes| !routes.is_empty()
        || state.migration_demand.is_some() || state.default_demand.is_none() || !state.workers.is_empty()
        || !state.routes.is_empty() || !state.draining.is_empty() || state.pending.is_some() || !state.funding.is_empty())
    {
        return Err(Anomaly::fault("rtdb.directory/capacity-record", "Invalid placement capacity state"));
    }
    Ok((item_version, state))
}

impl DynamoDirectory {
    pub(super) async fn load_capacity(&self) -> Result<(Option<Version>, PlacementCapacityState)> {
        if let Some(&(version, revision, demand)) = self.sharded_capacity.get() {
            return Ok((Some(version), PlacementCapacityState {
                revision, default_demand: Some(demand), sharded: Some(BTreeMap::new()), ..PlacementCapacityState::default()
            }));
        }
        match self.get(&self.tables.deployment_names, NAME, CAPACITY_KEY).await? {
            Some(item) => {
                let (version, state) = decode_capacity(&item)?;
                if let Some(demand) = state.default_demand.filter(|_| state.sharded.is_some()) {
                    let _ = self.sharded_capacity.set((version, state.revision, demand));
                }
                Ok((Some(version), state))
            }
            None => Ok((None, PlacementCapacityState::default())),
        }
    }

    pub(super) fn check_unprotected_capacity(&self) -> Result<TransactWriteItem> {
        let check = ConditionCheck::builder()
            .table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(CAPACITY_KEY.to_owned()))
            .condition_expression("attribute_not_exists(#protected)")
            .expression_attribute_names("#protected", PROTECTED_PLACEMENT)
            .build().map_err(build_fault)?;
        Ok(TransactWriteItem::builder().condition_check(check).build())
    }

    pub(super) fn check_capacity_item_version(&self, expected: Version) -> Result<TransactWriteItem> {
        let check = ConditionCheck::builder()
            .table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(CAPACITY_KEY.to_owned()))
            .condition_expression("#v = :expected")
            .expression_attribute_names("#v", VERSION)
            .expression_attribute_values(":expected", number(expected))
            .build().map_err(build_fault)?;
        Ok(TransactWriteItem::builder().condition_check(check).build())
    }

    pub(super) async fn check_capacity_claim(
        &self, current: &DeploymentRecord, next: &DeploymentRecord, revision: u64,
    ) -> Result<Vec<TransactWriteItem>> {
        let (item_version, capacity) = self.load_capacity().await?;
        if capacity.sharded.is_some() {
            return self.check_sharded_capacity_claim(current, next, revision, capacity.default_demand).await;
        }
        if capacity.migration_demand.is_some() || capacity.revision != revision {
            return Err(placement_capacity::contended());
        }
        let item_version = item_version.ok_or_else(placement_capacity::contended)?;
        let Some(holder_id) = next.holder.as_ref() else {
            return Err(placement_capacity::contended());
        };
        let primary = capacity.routes.get(&current.id)
            .filter(|pair| pair.incarnation == current.slot_generation && &pair.primary != holder_id)
            .map(|pair| &pair.primary);
        let participants = claim_participants(current, holder_id, primary);
        let mut members = BTreeMap::new();
        for id in &participants {
            if let Some(member) = self.member(id).await? { members.insert((*id).clone(), member); }
        }
        let now = now_ms();
        let valid = capacity.admission(current, holder_id, &members, now)
            .is_some_and(|admission| admission.revision == revision)
            && crate::claim(current, holder_id, &members, now).is_some_and(|mut claimed| {
                claimed.storage_namespaces = members.get(holder_id).and_then(|member| member.storage_namespaces);
                claimed == *next
            });
        if !valid {
            return Err(placement_capacity::contended());
        }
        let mut checks = vec![self.check_capacity_item_version(item_version)?];
        for id in participants {
            let check = ConditionCheck::builder()
                .table_name(&self.tables.members)
                .key(ID, AttributeValue::S(id.0.clone()));
            let check = match members.get(id).map(|member| member.version) {
                Some(version) => check.condition_expression("#v = :expected")
                    .expression_attribute_names("#v", VERSION)
                    .expression_attribute_values(":expected", number(version)),
                None => check.condition_expression(NEW_ITEM).expression_attribute_names("#id", ID),
            }.build().map_err(build_fault)?;
            checks.push(TransactWriteItem::builder().condition_check(check).build());
        }
        Ok(checks)
    }

    pub(super) async fn warm_placements_page(&self, member: &MemberId, after: Option<&str>) -> Result<WarmPlacementPage> {
        const PAGE_SIZE: usize = 8;
        let query = self.client.query()
            .table_name(&self.tables.deployment_names)
            .index_name(WARM_PLACEMENT_INDEX)
            .expression_attribute_names("#worker", WARM_WORKER)
            .expression_attribute_values(":worker", AttributeValue::S(member.0.clone()))
            .limit((PAGE_SIZE + 1) as i32);
        let query = match after {
            Some(after) => query
                .key_condition_expression("#worker = :worker AND #deployment > :after")
                .expression_attribute_names("#deployment", WARM_DEPLOYMENT)
                .expression_attribute_values(":after", AttributeValue::S(after.to_owned())),
            None => query.key_condition_expression("#worker = :worker"),
        };
        let output = query.send().await.map_err(|error| sdk_anomaly("Query", error))?;
        let mut ids: Vec<String> = output.items.unwrap_or_default().iter()
            .map(|item| string_attribute(item, WARM_DEPLOYMENT).map(str::to_owned))
            .collect::<Result<_>>()?;
        let has_more = ids.len() > PAGE_SIZE;
        ids.truncate(PAGE_SIZE);
        let mut page = WarmPlacementPage {
            placements: Vec::new(),
            after: has_more.then(|| ids.last().cloned()).flatten(),
        };
        if ids.is_empty() { return Ok(page); }

        let ((_, capacity), worker) = tokio::try_join!(self.load_capacity(), self.member(member))?;
        let Some(worker) = worker else { return Ok(page); };
        let mut reads = tokio::task::JoinSet::new();
        for id in ids.clone() {
            let (client, table) = (self.client.clone(), self.tables.deployments.clone());
            reads.spawn(async move {
                Ok::<_, Anomaly>((id.clone(), get_item(&client, &table, ID, &id).await?.as_ref().map(decode_deployment).transpose()?))
            });
        }
        let mut records = BTreeMap::<String, DeploymentRecord>::new();
        while let Some(read) = reads.join_next().await {
            let (id, record) = read.map_err(|error| Anomaly::fault("rtdb.directory/task", error.to_string()))??;
            if let Some(record) = record { records.insert(id, record); }
        }
        let mut members = BTreeMap::from([(worker.id.clone(), worker)]);
        let holder_ids: BTreeSet<MemberId> = records.values()
            .filter_map(|record| record.holder.clone())
            .filter(|holder| !members.contains_key(holder))
            .collect();
        let mut holder_reads = tokio::task::JoinSet::new();
        for holder_id in holder_ids {
            let (client, table) = (self.client.clone(), self.tables.members.clone());
            holder_reads.spawn(async move {
                get_item(&client, &table, ID, holder_id.as_str()).await?.as_ref().map(super::decode_member).transpose()
            });
        }
        while let Some(read) = holder_reads.join_next().await {
            let holder = read.map_err(|error| Anomaly::fault("rtdb.directory/task", error.to_string()))??;
            if let Some(holder) = holder { members.insert(holder.id.clone(), holder); }
        }
        let now = now_ms();
        for id in ids {
            let Some(record) = records.remove(&id) else { continue; };
            let demand = if capacity.sharded.is_some() {
                self.sharded_warm_demand(&record, member, &members, capacity.default_demand, now).await?
            } else {
                capacity.warm_demand(&record, member, &members, now)
            };
            if let Some(demand) = demand {
                page.placements.push(WarmPlacement { record, demand });
            }
        }
        Ok(page)
    }

    pub(super) async fn capacity_admission_for(
        &self, deployment: &str, incarnation: u64, member: &MemberId,
    ) -> Result<Option<PlacementAdmission>> {
        let ((_, capacity), record, worker) = tokio::try_join!(
            self.load_capacity(), self.deployment(deployment), self.member(member),
        )?;
        let Some(record) = record.filter(|record| record.slot_generation == incarnation) else { return Ok(None); };
        let Some(worker) = worker else { return Ok(None); };
        if capacity.migration_demand.is_some() { return Ok(None); }
        if capacity.sharded.is_some() {
            return self.sharded_capacity_admission(&record, member, capacity.default_demand).await;
        }
        let mut members = BTreeMap::from([(worker.id.clone(), worker)]);
        if let Some(primary) = capacity.routes.get(deployment)
            .filter(|pair| pair.incarnation == incarnation && &pair.primary != member)
            .map(|pair| pair.primary.clone())
            && let Some(primary) = self.member(&primary).await?
        {
            members.insert(primary.id.clone(), primary);
        }
        Ok(capacity.admission(&record, member, &members, now_ms()))
    }

    pub(super) async fn committed_placement_for(&self, deployment: &str, incarnation: u64) -> Result<Option<crate::CommittedPlacement>> {
        let ((_, capacity), record) = tokio::try_join!(self.load_capacity(), self.deployment(deployment))?;
        if capacity.migration_demand.is_some() || !record.is_some_and(|record| record.slot_generation == incarnation) {
            return Ok(None);
        }
        if capacity.sharded.is_some() {
            self.sharded_committed_placement(deployment, incarnation).await
        } else {
            Ok(capacity.committed_placement(deployment, incarnation))
        }
    }

    pub(super) async fn apply_capacity_change(&self, change: CapacityChange) -> Result<bool> {
        let retry_cas = matches!(change, CapacityChange::Initialize { .. } | CapacityChange::Enroll { .. }
            | CapacityChange::Drain { .. } | CapacityChange::ForgetWorker { .. });
        for attempt in 0u64..16 {
            match self.try_apply_capacity_change(change.clone()).await {
                Ok(applied) => return Ok(applied),
                Err(CapacityAttemptError::Contended { transaction_conflict }) if (retry_cas || transaction_conflict) && attempt + 1 < 16 => {
                    tokio::time::sleep(std::time::Duration::from_millis(5 * (attempt + 1).min(5))).await;
                }
                Err(CapacityAttemptError::Contended { .. }) => return Err(placement_capacity::contended()),
                Err(CapacityAttemptError::Other(error)) => return Err(error),
            }
        }
        Err(placement_capacity::contended())
    }

    async fn try_apply_capacity_change(&self, change: CapacityChange) -> std::result::Result<bool, CapacityAttemptError> {
        let (item_version, mut state) = self.load_capacity().await.map_err(CapacityAttemptError::Other)?;
        if let CapacityChange::Initialize { demand } = change {
            if state.sharded.is_some() && state.default_demand == Some(demand) { return Ok(false); }
            if !demand.is_positive() || state.default_demand.is_some_and(|existing| existing != demand)
                || state.migration_demand.is_some_and(|existing| existing != demand)
            {
                return Err(CapacityAttemptError::Other(placement_capacity::invalid("Protected placement requires one positive default demand")));
            }
            let frozen_version = if let Some(version) = item_version.filter(|_| state.migration_demand.is_some()) {
                version
            } else {
                state.migration_demand = Some(demand);
                state.revision = state.revision.checked_add(1).ok_or_else(|| CapacityAttemptError::Other(placement_capacity::contended()))?;
                let (version, put) = self.replace_capacity_config(item_version, &state).map_err(CapacityAttemptError::Other)?;
                self.write_capacity(vec![put]).await?;
                version
            };
            return self.finish_capacity_migration(frozen_version, state, demand).await;
        }
        if state.migration_demand.is_some() {
            return Err(CapacityAttemptError::Contended { transaction_conflict: false });
        }
        if state.sharded.is_some() {
            return match &change {
                CapacityChange::Propose { deployment, .. } | CapacityChange::Forget { deployment, .. }
                | CapacityChange::SettleRoute { deployment, .. } | CapacityChange::Pin { deployment, .. } =>
                    self.try_sharded_route_change(deployment.clone(), change, state.default_demand).await,
                CapacityChange::Enroll { member, .. } | CapacityChange::Drain { member }
                | CapacityChange::ForgetWorker { member } => self.try_sharded_worker_change(member.clone(), change).await,
                _ => Err(CapacityAttemptError::Other(placement_capacity::contended())),
            };
        }
        let change = change.for_route(state.pending.as_ref()).map_err(CapacityAttemptError::Other)?;
        let mut records = BTreeMap::<String, Box<DeploymentRecord>>::new();
        let mut members = BTreeMap::<MemberId, MemberRecord>::new();
        let mut checks = Vec::<TransactWriteItem>::new();

        let deployment_id = match &change {
            CapacityChange::Propose { deployment, .. } | CapacityChange::Forget { deployment, .. } => Some(deployment.clone()),
            CapacityChange::Confirm { .. } | CapacityChange::Discard { .. } => state.pending.as_ref().map(|pending| pending.deployment.clone()),
            _ => None,
        };
        match &change {
            CapacityChange::Initialize { .. } => unreachable!("initialized before legacy capacity changes"),
            CapacityChange::Enroll { member, .. } | CapacityChange::ForgetWorker { member } => {
                if let Some(found) = self.member(member).await.map_err(CapacityAttemptError::Other)? {
                    let check = ConditionCheck::builder()
                        .table_name(&self.tables.members)
                        .key(ID, AttributeValue::S(found.id.0.clone()))
                        .condition_expression("#v = :expected")
                        .expression_attribute_names("#v", VERSION)
                        .expression_attribute_values(":expected", number(found.version))
                        .build().map_err(build_fault).map_err(CapacityAttemptError::Other)?;
                    checks.push(TransactWriteItem::builder().condition_check(check).build());
                    members.insert(found.id.clone(), found);
                }
            }
            CapacityChange::Drain { .. } => {}
            CapacityChange::SettleRoute { .. } => unreachable!("translated for this route"),
            CapacityChange::Pin { .. } => return Err(CapacityAttemptError::Other(placement_capacity::contended())),
            CapacityChange::Propose { deployment, pair, .. } => {
                let (record, all_members) = tokio::try_join!(self.deployment(deployment), self.members())
                    .map_err(CapacityAttemptError::Other)?;
                if let Some(record) = record {
                    let check = ConditionCheck::builder()
                        .table_name(&self.tables.deployments)
                        .key(ID, AttributeValue::S(record.id.clone()))
                        .condition_expression("#v = :expected")
                        .expression_attribute_names("#v", VERSION)
                        .expression_attribute_values(":expected", number(record.version))
                        .build().map_err(build_fault).map_err(CapacityAttemptError::Other)?;
                    checks.push(TransactWriteItem::builder().condition_check(check).build());
                    records.insert(record.id.clone(), Box::new(record));
                }
                for member in all_members { members.insert(member.id.clone(), member); }
                for target in [&pair.primary, &pair.backup] {
                    if let Some(member) = members.get(target) {
                        let check = ConditionCheck::builder()
                            .table_name(&self.tables.members)
                            .key(ID, AttributeValue::S(member.id.0.clone()))
                            .condition_expression("#v = :expected")
                            .expression_attribute_names("#v", VERSION)
                            .expression_attribute_values(":expected", number(member.version))
                            .build().map_err(build_fault).map_err(CapacityAttemptError::Other)?;
                        checks.push(TransactWriteItem::builder().condition_check(check).build());
                    }
                }
            }
            CapacityChange::Confirm { .. } | CapacityChange::Discard { .. } => {
                if let Some(pending) = &state.pending {
                    let (record, primary) = tokio::try_join!(
                        self.deployment(&pending.deployment),
                        self.member(&pending.next.primary),
                    ).map_err(CapacityAttemptError::Other)?;
                    if let Some(record) = record {
                        let check = ConditionCheck::builder()
                            .table_name(&self.tables.deployments)
                            .key(ID, AttributeValue::S(record.id.clone()))
                            .condition_expression("#v = :expected")
                            .expression_attribute_names("#v", VERSION)
                            .expression_attribute_values(":expected", number(record.version))
                            .build().map_err(build_fault).map_err(CapacityAttemptError::Other)?;
                        checks.push(TransactWriteItem::builder().condition_check(check).build());
                        records.insert(record.id.clone(), Box::new(record));
                    }
                    if let Some(primary) = primary {
                        let check = ConditionCheck::builder()
                            .table_name(&self.tables.members)
                            .key(ID, AttributeValue::S(primary.id.0.clone()))
                            .condition_expression("#v = :expected")
                            .expression_attribute_names("#v", VERSION)
                            .expression_attribute_values(":expected", number(primary.version))
                            .build().map_err(build_fault).map_err(CapacityAttemptError::Other)?;
                        checks.push(TransactWriteItem::builder().condition_check(check).build());
                        members.insert(primary.id.clone(), primary);
                    }
                }
            }
            CapacityChange::Forget { deployment, .. } => {
                if let Some(record) = self.deployment(deployment).await.map_err(CapacityAttemptError::Other)? {
                    let check = ConditionCheck::builder()
                        .table_name(&self.tables.deployments)
                        .key(ID, AttributeValue::S(record.id.clone()))
                        .condition_expression("#v = :expected")
                        .expression_attribute_names("#v", VERSION)
                        .expression_attribute_values(":expected", number(record.version))
                        .build().map_err(build_fault).map_err(CapacityAttemptError::Other)?;
                    checks.push(TransactWriteItem::builder().condition_check(check).build());
                    records.insert(record.id.clone(), Box::new(record));
                } else {
                    let check = ConditionCheck::builder()
                        .table_name(&self.tables.deployments)
                        .key(ID, AttributeValue::S(deployment.clone()))
                        .condition_expression(NEW_ITEM)
                        .expression_attribute_names("#id", ID)
                        .build().map_err(build_fault).map_err(CapacityAttemptError::Other)?;
                    checks.push(TransactWriteItem::builder().condition_check(check).build());
                }
            }
        }

        let previous_warm = deployment_id.as_deref().map(|id| state.warm_targets(id));
        if !state.apply(change, &records, &members, now_ms()).map_err(CapacityAttemptError::Other)? { return Ok(false); }
        let (_, put) = self.replace_capacity_config(item_version, &state).map_err(CapacityAttemptError::Other)?;
        let mut items = vec![put];
        items.extend(checks);
        if let Some((deployment, previous)) = deployment_id.as_deref().zip(previous_warm) {
            let next = state.warm_targets(deployment);
            items.extend(self.warm_index_changes(deployment, &previous, &next).map_err(CapacityAttemptError::Other)?);
        }
        self.write_capacity(items).await
    }

    fn replace_capacity_config(&self, item_version: Option<Version>, state: &PlacementCapacityState) -> Result<(Version, TransactWriteItem)> {
        let next_item_version = item_version.unwrap_or_default().checked_add(1).ok_or_else(placement_capacity::contended)?;
        let put = Put::builder()
            .table_name(&self.tables.deployment_names)
            .set_item(Some(capacity_item(next_item_version, state)?));
        let put = match item_version {
            Some(expected) => put.condition_expression("#v = :expected")
                .expression_attribute_names("#v", VERSION)
                .expression_attribute_values(":expected", number(expected)),
            None => put.condition_expression("attribute_not_exists(#name)")
                .expression_attribute_names("#name", NAME),
        }.build().map_err(build_fault)?;
        Ok((next_item_version, TransactWriteItem::builder().put(put).build()))
    }

    pub(super) async fn warm_candidates_for(&self, deployment: &str, incarnation: u64) -> Result<Vec<MemberId>> {
        let (_, capacity) = self.load_capacity().await?;
        if capacity.sharded.is_some() { return self.sharded_warm_candidates(deployment, incarnation).await; }
        Ok(capacity.warm_candidates(deployment, incarnation))
    }

    fn warm_index_changes(&self, deployment: &str, previous: &BTreeSet<MemberId>, next: &BTreeSet<MemberId>) -> Result<Vec<TransactWriteItem>> {
        let mut items = Vec::new();
        for member in next.difference(previous) {
            let item = Item::from([
                (NAME.to_owned(), AttributeValue::S(warm_placement_key(member, deployment))),
                (WARM_WORKER.to_owned(), AttributeValue::S(member.0.clone())),
                (WARM_DEPLOYMENT.to_owned(), AttributeValue::S(deployment.to_owned())),
            ]);
            let put = Put::builder().table_name(&self.tables.deployment_names).set_item(Some(item)).build().map_err(build_fault)?;
            items.push(TransactWriteItem::builder().put(put).build());
        }
        for member in previous.difference(next) {
            let delete = Delete::builder().table_name(&self.tables.deployment_names)
                .key(NAME, AttributeValue::S(warm_placement_key(member, deployment))).build().map_err(build_fault)?;
            items.push(TransactWriteItem::builder().delete(delete).build());
        }
        Ok(items)
    }

    async fn write_capacity(&self, items: Vec<TransactWriteItem>) -> std::result::Result<bool, CapacityAttemptError> {
        match self.client.transact_write_items().set_transact_items(Some(items)).send().await {
            Ok(_) => Ok(true),
            Err(error) => match error.as_service_error() {
                Some(TransactWriteItemsError::TransactionCanceledException(cancelled))
                    if cancelled.cancellation_reasons().iter().any(|reason| {
                        matches!(reason.code(), Some("ConditionalCheckFailed" | "TransactionConflict"))
                    }) =>
                {
                    let transaction_conflict = cancelled.cancellation_reasons().iter()
                        .all(|reason| matches!(reason.code(), None | Some("None" | "TransactionConflict")));
                    Err(CapacityAttemptError::Contended { transaction_conflict })
                }
                _ => Err(CapacityAttemptError::Other(sdk_anomaly("TransactWriteItems", error))),
            },
        }
    }
}

fn claim_participants<'a>(
    current: &'a DeploymentRecord, claimant: &'a MemberId, primary: Option<&'a MemberId>,
) -> BTreeSet<&'a MemberId> {
    std::iter::once(claimant).chain(primary).chain(current.holder.iter())
        .chain(current.placement_move.iter().map(|plan| &plan.target)).collect()
}

enum CapacityAttemptError {
    Contended { transaction_conflict: bool },
    Other(Anomaly),
}
