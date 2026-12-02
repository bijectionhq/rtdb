use std::collections::{BTreeMap, BTreeSet};

use aws_sdk_dynamodb::types::{AttributeValue, ConditionCheck, Delete, KeysAndAttributes, Put, TransactWriteItem};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{CapacityAttemptError, claim_participants, super::{DynamoDirectory, ID, Item, NAME, RECORD, VERSION, blob, build_fault, number, number_attribute, sdk_anomaly, slots, string_attribute}};
use crate::{CAPACITY_ROUTE_PREFIX, CAPACITY_SIGNAL_SHARDS, CAPACITY_WORKER_PREFIX, CapacityChange, DeploymentRecord, Directory, MemberId, MemberRecord,
    MemberState, PlacementAdmission, PlacementCapacityState, PlacementResources, Version, now_ms,
    placement_capacity::{FundingPin, PlacementRoute, RouteProgress, WorkerDemand, contended}};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct WorkerAccount {
    zone: String,
    capacity: PlacementResources,
    draining: bool,
    reservations: u64,
    demand: WorkerDemand,
}

impl WorkerAccount {
    fn new(zone: String, capacity: PlacementResources) -> Self {
        Self { zone, capacity, draining: false, reservations: 0, demand: WorkerDemand::default() }
    }

    fn replace_reservation(&mut self, previous: Option<&WorkerDemand>, next: Option<&WorkerDemand>) -> Result<()> {
        let empty = WorkerDemand::default();
        let demand = self.demand.replace(previous.unwrap_or(&empty), next.unwrap_or(&empty)).ok_or_else(contended)?;
        if !demand.peak_demand(&self.zone).is_some_and(|peak| peak.fits(self.capacity)) {
            return Err(contended());
        }
        self.reservations = self.reservations.checked_sub(u64::from(previous.is_some()))
            .and_then(|remaining| remaining.checked_add(u64::from(next.is_some()))).ok_or_else(contended)?;
        self.demand = demand;
        Ok(())
    }
}

struct CapacityRows {
    accounts: BTreeMap<MemberId, (Version, WorkerAccount)>,
    members: BTreeMap<MemberId, MemberRecord>,
}

impl CapacityRows {
    fn view(&self, deployment: &str, route: &PlacementRoute, default: Option<PlacementResources>) -> PlacementCapacityState {
        let workers = self.accounts.iter().map(|(id, (_, account))| (id.clone(), account.capacity)).collect();
        let draining = self.accounts.iter().filter(|(_, (_, account))| account.draining).map(|(id, _)| id.clone()).collect();
        route.capacity_view(deployment, default, workers, draining)
    }
}

const SIGNAL_PREFIX: &str = "~cell-slot-capacity-signal/";

fn route_key(deployment: &str) -> String { format!("{CAPACITY_ROUTE_PREFIX}{deployment}") }

fn worker_key(member: &MemberId) -> String { format!("{CAPACITY_WORKER_PREFIX}{}", member.as_str()) }

fn decode_row<T: DeserializeOwned>(item: &Item) -> Result<(Version, T)> {
    let version = number_attribute(item, VERSION)?;
    let record = serde_json::from_str(string_attribute(item, RECORD)?)
        .map_err(|error| Anomaly::fault("rtdb.directory/capacity-record", error.to_string()))?;
    Ok((version, record))
}

fn check_row(table: &str, key: &str, value: &str, version: Option<Version>) -> Result<TransactWriteItem> {
    let check = ConditionCheck::builder().table_name(table).key(key, AttributeValue::S(value.to_owned()));
    let check = match version {
        Some(version) => check.condition_expression("#v = :expected").expression_attribute_names("#v", VERSION)
            .expression_attribute_values(":expected", number(version)),
        None => check.condition_expression("attribute_not_exists(#key)").expression_attribute_names("#key", key),
    }.build().map_err(build_fault)?;
    Ok(TransactWriteItem::builder().condition_check(check).build())
}

impl DynamoDirectory {
    pub(in crate::dynamo) async fn read_capacity_signals(&self) -> Result<[u64; CAPACITY_SIGNAL_SHARDS]> {
        let keys = (0..CAPACITY_SIGNAL_SHARDS).map(|shard| Item::from([(NAME.to_owned(), AttributeValue::S(format!("{SIGNAL_PREFIX}{shard}")))])).collect();
        let keys = KeysAndAttributes::builder().set_keys(Some(keys)).consistent_read(true).build().map_err(build_fault)?;
        let table = &self.tables.deployment_names;
        let reply = self.client.batch_get_item().request_items(table, keys).send().await.map_err(|error| sdk_anomaly("BatchGetItem", error))?;
        if reply.unprocessed_keys().is_some_and(|unprocessed| !unprocessed.is_empty()) { return Err(contended()); }
        let mut signals = [0; CAPACITY_SIGNAL_SHARDS];
        for item in reply.responses().and_then(|tables| tables.get(table)).into_iter().flatten() {
            let shard = string_attribute(item, NAME)?.strip_prefix(SIGNAL_PREFIX).and_then(|value| value.parse::<usize>().ok())
                .and_then(|shard| signals.get_mut(shard)).ok_or_else(contended)?;
            *shard = number_attribute(item, VERSION)?;
        }
        Ok(signals)
    }

    async fn signal_capacity_change(&self, key: &str) {
        let shard = usize::from(slots::home(key)) % CAPACITY_SIGNAL_SHARDS;
        let update = self.client.update_item().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(format!("{SIGNAL_PREFIX}{shard}")))
            .update_expression("ADD #v :next").expression_attribute_names("#v", VERSION)
            .expression_attribute_values(":next", number(1));
        let _ = tokio::time::timeout(std::time::Duration::from_millis(100), update.send()).await;
    }

    async fn capacity_row<T: DeserializeOwned>(&self, key: &str) -> Result<Option<(Version, T)>> {
        self.get(&self.tables.deployment_names, NAME, key).await?.as_ref().map(decode_row).transpose()
    }

    fn put_capacity_row(&self, key: String, previous: Option<Version>, record: &impl Serialize) -> Result<TransactWriteItem> {
        let version = previous.unwrap_or_default().checked_add(1).ok_or_else(contended)?;
        let item = Item::from([
            (NAME.to_owned(), AttributeValue::S(key)),
            (VERSION.to_owned(), number(version)),
            (RECORD.to_owned(), blob(record)?),
        ]);
        let put = Put::builder().table_name(&self.tables.deployment_names).set_item(Some(item));
        let put = match previous {
            Some(version) => put.condition_expression("#v = :expected").expression_attribute_names("#v", VERSION)
                .expression_attribute_values(":expected", number(version)),
            None => put.condition_expression("attribute_not_exists(#key)").expression_attribute_names("#key", NAME),
        }.build().map_err(build_fault)?;
        Ok(TransactWriteItem::builder().put(put).build())
    }

    async fn point_placement_route(&self, deployment: &str) -> Result<Option<(Version, PlacementRoute)>> {
        self.capacity_row(&route_key(deployment)).await
    }

    async fn point_capacity_worker(&self, member: &MemberId) -> Result<Option<(Version, WorkerAccount)>> {
        self.capacity_row(&worker_key(member)).await
    }

    async fn placement_rows(&self, ids: BTreeSet<MemberId>) -> Result<CapacityRows> {
        let mut rows = CapacityRows { accounts: BTreeMap::new(), members: BTreeMap::new() };
        for id in ids {
            let (account, member) = tokio::try_join!(self.point_capacity_worker(&id), self.member(&id))?;
            if account.as_ref().zip(member.as_ref()).is_some_and(|((_, account), member)| account.zone != member.availability_zone) {
                return Err(contended());
            }
            if let Some(account) = account { rows.accounts.insert(id.clone(), account); }
            if let Some(member) = member { rows.members.insert(id, member); }
        }
        Ok(rows)
    }

    pub(in crate::dynamo) async fn sharded_placement_snapshot(&self, mut state: PlacementCapacityState) -> Result<PlacementCapacityState> {
        let routes = state.sharded.as_mut().ok_or_else(contended)?;
        for item in self.scan(&self.tables.deployment_names).await? {
            let key = string_attribute(&item, NAME)?;
            if let Some(deployment) = key.strip_prefix(CAPACITY_ROUTE_PREFIX) {
                let (_, route): (_, PlacementRoute) = decode_row(&item)?;
                if let Some(stable) = route.stable { state.routes.insert(deployment.to_owned(), stable); }
                if let Some(funding) = route.funding { state.funding.insert(deployment.to_owned(), FundingPin::Legacy(funding.commitment())); }
                routes.insert(deployment.to_owned(), RouteProgress { revision: route.revision, pending: route.pending });
            } else if let Some(member) = key.strip_prefix(CAPACITY_WORKER_PREFIX) {
                let member = MemberId(member.to_owned());
                let (_, account): (_, WorkerAccount) = decode_row(&item)?;
                state.workers.insert(member.clone(), account.capacity);
                if account.draining { state.draining.insert(member); }
            }
        }
        Ok(state)
    }

    pub(super) async fn finish_capacity_migration(
        &self, frozen_version: Version, mut legacy: PlacementCapacityState, demand: PlacementResources,
    ) -> std::result::Result<bool, CapacityAttemptError> {
        let members = self.members().await.map_err(CapacityAttemptError::Other)?
            .into_iter().map(|member| (member.id.clone(), member)).collect::<BTreeMap<_, _>>();
        if legacy.default_demand.is_none() {
            let now = now_ms();
            let already_open = self.deployments().await.map_err(CapacityAttemptError::Other)?.into_iter().any(|record| {
                record.holder.as_ref().and_then(|id| members.get(id)).is_some_and(|member| record.may_hold_on(member, now))
            });
            if already_open {
                legacy.migration_demand = None;
                let (_, put) = self.replace_capacity_config(Some(frozen_version), &legacy).map_err(CapacityAttemptError::Other)?;
                self.write_capacity(vec![put]).await?;
                return Err(CapacityAttemptError::Other(crate::placement_capacity::invalid("Initialize protected placement before opening any writers")));
            }
        }
        let (routes, accounts) = migrated_rows(&legacy, &members).map_err(CapacityAttemptError::Other)?;
        self.seed_capacity_rows(frozen_version, accounts.into_iter().map(|(id, account)| (worker_key(&id), account)).collect()).await?;
        self.seed_capacity_rows(frozen_version, routes.into_iter().map(|(id, route)| (route_key(&id), route)).collect()).await?;
        let configured = PlacementCapacityState {
            revision: legacy.revision,
            default_demand: Some(demand),
            sharded: Some(BTreeMap::new()),
            ..PlacementCapacityState::default()
        };
        let (_, put) = self.replace_capacity_config(Some(frozen_version), &configured).map_err(CapacityAttemptError::Other)?;
        self.write_capacity(vec![put]).await
    }

    async fn seed_capacity_rows<T: DeserializeOwned + Serialize + PartialEq>(
        &self, frozen_version: Version, rows: Vec<(String, T)>,
    ) -> std::result::Result<(), CapacityAttemptError> {
        for batch in rows.chunks(24) {
            let mut items = vec![self.check_capacity_item_version(frozen_version).map_err(CapacityAttemptError::Other)?];
            for (key, expected) in batch {
                if let Some((_, existing)) = self.capacity_row::<T>(key).await.map_err(CapacityAttemptError::Other)? {
                    if &existing != expected { return Err(CapacityAttemptError::Contended { transaction_conflict: false }); }
                } else {
                    items.push(self.put_capacity_row(key.clone(), None, expected).map_err(CapacityAttemptError::Other)?);
                }
            }
            if items.len() > 1 { self.write_capacity(items).await?; }
        }
        Ok(())
    }

    pub(super) async fn check_sharded_capacity_claim(
        &self, current: &DeploymentRecord, next: &DeploymentRecord, revision: u64, default: Option<PlacementResources>,
    ) -> Result<Vec<TransactWriteItem>> {
        let (version, route) = self.point_placement_route(&current.id).await?.ok_or_else(contended)?;
        if route.revision != revision { return Err(contended()); }
        let holder = next.holder.as_ref().ok_or_else(contended)?;
        let primary = route.stable.as_ref().filter(|pair| pair.incarnation == current.slot_generation && &pair.primary != holder)
            .map(|pair| &pair.primary);
        let participants = claim_participants(current, holder, primary);
        let rows = self.placement_rows(participants.iter().map(|&id| id.clone()).collect()).await?;
        let state = rows.view(&current.id, &route, default);
        let now = now_ms();
        if state.admission(current, holder, &rows.members, now).is_none()
            || crate::claim(current, holder, &rows.members, now).is_none_or(|mut claim| {
                claim.storage_namespaces = rows.members.get(holder).and_then(|member| member.storage_namespaces);
                claim != *next
            })
        { return Err(contended()); }
        let mut checks = vec![check_row(&self.tables.deployment_names, NAME, &route_key(&current.id), Some(version))?];
        let (worker_version, _) = rows.accounts.get(holder).ok_or_else(contended)?;
        checks.push(check_row(&self.tables.deployment_names, NAME, &worker_key(holder), Some(*worker_version))?);
        for id in participants {
            checks.push(check_row(&self.tables.members, ID, id.as_str(), rows.members.get(id).map(|member| member.version))?);
        }
        Ok(checks)
    }

    pub(super) async fn sharded_capacity_admission(
        &self, record: &DeploymentRecord, holder: &MemberId, default: Option<PlacementResources>,
    ) -> Result<Option<PlacementAdmission>> {
        let Some((_, route)) = self.point_placement_route(&record.id).await? else { return Ok(None); };
        let primary = route.stable.iter().filter(|pair| &pair.primary != holder).map(|pair| pair.primary.clone());
        let rows = self.placement_rows(std::iter::once(holder.clone()).chain(primary).collect()).await?;
        let state = rows.view(&record.id, &route, default);
        Ok(state.admission(record, holder, &rows.members, now_ms()))
    }

    pub(super) async fn sharded_committed_placement(&self, deployment: &str, incarnation: u64) -> Result<Option<crate::CommittedPlacement>> {
        Ok(self.point_placement_route(deployment).await?.and_then(|(_, route)| {
            if route.pending.is_some() { return None; }
            let pair = route.stable.filter(|pair| pair.incarnation == incarnation)?;
            Some(crate::CommittedPlacement { revision: route.revision, pair, funding: route.funding.as_ref().map(FundingPin::commitment),
                funding_intent: route.funding.as_ref().and_then(FundingPin::intent).map(<[u8]>::to_vec) })
        }))
    }

    pub(super) async fn sharded_warm_demand(
        &self, record: &DeploymentRecord, member: &MemberId, members: &BTreeMap<MemberId, MemberRecord>,
        default: Option<PlacementResources>, now: i64,
    ) -> Result<Option<PlacementResources>> {
        let (route, worker) = tokio::try_join!(self.point_placement_route(&record.id), self.point_capacity_worker(member))?;
        let (Some((_, route)), Some((_, worker))) = (route, worker) else { return Ok(None); };
        if worker.draining || members.get(member).is_none_or(|member| worker.zone != member.availability_zone) { return Ok(None); }
        let view = route.capacity_view(&record.id, default, BTreeMap::from([(member.clone(), worker.capacity)]), BTreeSet::new());
        Ok(view.warm_demand(record, member, members, now))
    }

    pub(in crate::dynamo) async fn sharded_worker_is_draining(&self, member: &MemberId) -> Result<bool> {
        Ok(self.point_capacity_worker(member).await?.is_some_and(|(_, account)| account.draining))
    }

    pub(super) async fn sharded_warm_candidates(&self, deployment: &str, incarnation: u64) -> Result<Vec<MemberId>> {
        let Some((_, route)) = self.point_placement_route(deployment).await? else { return Ok(Vec::new()); };
        let view = route.capacity_view(deployment, None, BTreeMap::new(), BTreeSet::new());
        let mut candidates = Vec::new();
        for id in view.warm_candidates(deployment, incarnation) {
            if self.point_capacity_worker(&id).await?.is_some_and(|(_, account)| !account.draining) {
                candidates.push(id);
            }
        }
        Ok(candidates)
    }

    pub(in crate::dynamo) async fn check_worker_has_no_capacity_reservation(&self, id: &MemberId) -> Result<TransactWriteItem> {
        let account = self.point_capacity_worker(id).await?;
        if account.as_ref().is_some_and(|(_, account)| account.reservations != 0) { return Err(contended()); }
        check_row(&self.tables.deployment_names, NAME, &worker_key(id), account.map(|(version, _)| version))
    }

    pub(super) async fn try_sharded_worker_change(
        &self, id: MemberId, change: CapacityChange,
    ) -> std::result::Result<bool, CapacityAttemptError> {
        let Some(items) = self.plan_sharded_worker_change(&id, change).await.map_err(CapacityAttemptError::Other)? else {
            return Ok(false);
        };
        let changed = self.write_capacity(items).await?;
        if changed { self.signal_capacity_change(id.as_str()).await; }
        Ok(changed)
    }

    async fn plan_sharded_worker_change(&self, id: &MemberId, change: CapacityChange) -> Result<Option<Vec<TransactWriteItem>>> {
        let (observed, member) = tokio::try_join!(self.point_capacity_worker(id), self.member(id))?;
        let key = worker_key(id);
        let worker = match change {
            CapacityChange::Enroll { capacity, .. } => {
                if observed.as_ref().is_some_and(|(_, account)| account.capacity == capacity) { return Ok(None); }
                let enrolling = member.as_ref().filter(|member| {
                    member.may_receive_placements(now_ms()) && member.assigned_writer.is_none()
                        && member.control_address.is_some() && member.storage_namespaces.is_some()
                }).ok_or_else(contended)?;
                if observed.is_some() || !capacity.is_positive() { return Err(contended()); }
                self.put_capacity_row(key, None, &WorkerAccount::new(enrolling.availability_zone.clone(), capacity))?
            }
            CapacityChange::Drain { .. } => {
                let (version, mut account) = observed.ok_or_else(contended)?;
                if account.draining { return Ok(None); }
                account.draining = true;
                self.put_capacity_row(key, Some(version), &account)?
            }
            CapacityChange::ForgetWorker { .. } => {
                let Some((version, account)) = observed else { return Ok(None); };
                if account.reservations != 0 || !member.as_ref().is_some_and(|member| {
                    matches!(member.state, MemberState::Dead | MemberState::Retired)
                }) { return Err(contended()); }
                let delete = Delete::builder().table_name(&self.tables.deployment_names).key(NAME, AttributeValue::S(key))
                    .condition_expression("#v = :expected").expression_attribute_names("#v", VERSION)
                    .expression_attribute_values(":expected", number(version)).build().map_err(build_fault)?;
                TransactWriteItem::builder().delete(delete).build()
            }
            _ => return Err(contended()),
        };
        let member = check_row(&self.tables.members, ID, id.as_str(), member.map(|member| member.version))?;
        Ok(Some(vec![worker, member]))
    }

    pub(super) async fn try_sharded_route_change(
        &self, deployment: String, change: CapacityChange, default: Option<PlacementResources>,
    ) -> std::result::Result<bool, CapacityAttemptError> {
        let Some(items) = self.plan_sharded_route_change(&deployment, change, default).await.map_err(CapacityAttemptError::Other)? else {
            return Ok(false);
        };
        let changed = self.write_capacity(items).await?;
        if changed { self.signal_capacity_change(&deployment).await; }
        Ok(changed)
    }

    async fn plan_sharded_route_change(
        &self, deployment: &str, change: CapacityChange, default: Option<PlacementResources>,
    ) -> Result<Option<Vec<TransactWriteItem>>> {
        let (prior, record) = tokio::try_join!(self.point_placement_route(deployment), self.deployment(deployment))?;
        let (version, previous) = prior.map_or((None, PlacementRoute::default()), |(version, route)| (Some(version), route));
        let proposed = match &change { CapacityChange::Propose { pair, .. } => Some(pair), _ => None };
        let holder = record.as_ref().and_then(|record| record.holder.as_ref());
        let participants = previous.members().chain(holder).chain(proposed.into_iter().flat_map(|pair| [&pair.primary, &pair.backup]))
            .cloned().collect::<BTreeSet<_>>();
        let rows = self.placement_rows(participants.clone()).await?;
        let mut state = rows.view(deployment, &previous, default);
        let previous_warm = state.warm_targets(deployment);
        let records = record.into_iter().map(|record| (record.id.clone(), Box::new(record))).collect();
        if !state.apply(change, &records, &rows.members, now_ms())? { return Ok(None); }
        let next_warm = state.warm_targets(deployment);
        let next = PlacementRoute { revision: state.revision, stable: state.routes.remove(deployment),
            pending: state.pending, funding: state.funding.remove(deployment) };
        let previous_charges = previous.charges(&rows.members)?;
        let next_charges = next.charges(&rows.members)?;
        let mut items = vec![
            self.put_capacity_row(route_key(deployment), version, &next)?,
            check_row(&self.tables.deployments, ID, deployment, records.get(deployment).map(|record| record.version))?,
        ];
        for id in participants {
            let previous_charge = previous_charges.get(&id);
            let next_charge = next_charges.get(&id);
            let member = rows.members.get(&id);
            if previous_charge.is_some() || next_charge.is_some() {
                member.ok_or_else(contended)?;
                let (version, mut account) = rows.accounts.get(&id).cloned().ok_or_else(contended)?;
                if previous_charge == next_charge {
                    items.push(check_row(&self.tables.deployment_names, NAME, &worker_key(&id), Some(version))?);
                } else {
                    account.replace_reservation(previous_charge, next_charge)?;
                    items.push(self.put_capacity_row(worker_key(&id), Some(version), &account)?);
                }
            }
            items.push(check_row(&self.tables.members, ID, id.as_str(), member.map(|member| member.version))?);
        }
        items.extend(self.warm_index_changes(deployment, &previous_warm, &next_warm)?);
        Ok(Some(items))
    }
}

fn migrated_rows(
    legacy: &PlacementCapacityState, members: &BTreeMap<MemberId, MemberRecord>,
) -> Result<(BTreeMap<String, PlacementRoute>, BTreeMap<MemberId, WorkerAccount>)> {
    let mut routes = BTreeMap::new();
    let mut accounts = BTreeMap::new();
    for (id, capacity) in &legacy.workers {
        let zone = members.get(id).ok_or_else(contended)?.availability_zone.clone();
        let mut account = WorkerAccount::new(zone, *capacity);
        account.draining = legacy.draining.contains(id);
        accounts.insert(id.clone(), account);
    }
    for (deployment, stable) in &legacy.routes {
        let pending = legacy.pending.as_ref().filter(|pending| pending.deployment == *deployment).cloned();
        let route = PlacementRoute { revision: legacy.revision, stable: Some(stable.clone()), pending,
            funding: legacy.funding.get(deployment).cloned() };
        for (id, charge) in route.charges(members)? {
            accounts.get_mut(id).ok_or_else(contended)?.replace_reservation(None, Some(&charge))?;
        }
        routes.insert(deployment.clone(), route);
    }
    if legacy.pending.as_ref().is_some_and(|pending| !routes.contains_key(&pending.deployment)) { return Err(contended()); }
    Ok((routes, accounts))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CAPACITY_KEY, MemberPool, MemberRole, PlacementPair, PlacementTransition, StorageNamespaces};
    use uuid::Uuid;

    #[tokio::test]
    async fn capacity_migration_resumes_a_partial_copy_of_a_live_route_and_its_standby() {
        let Some(directory) = super::super::super::tests::local().await else { return };
        let vector = |amount| PlacementResources { memory_bytes: amount, cpu_millis_per_second: amount, replay_bytes: amount };
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let [a, b, c] = ["a", "b", "c"].map(|id| MemberId(id.into()));
        let mut members = BTreeMap::new();
        for id in [&a, &b, &c] {
            let member = directory.register_member(MemberRecord {
                id: id.clone(), role: MemberRole::Node, assigned_writer: None, address: String::new(),
                control_address: Some(format!("worker-{id}")), availability_zone: id.0.clone(),
                engine_version: "test".into(), lease_expires_at_ms: now_ms() + 60_000, state: MemberState::Eligible,
                drain_target_engine: None, pool: MemberPool::General, storage_namespaces: Some(namespaces), version: 0,
            }).await.unwrap();
            members.insert(id.clone(), member);
        }
        let prior_name = "~placement-route/legacy";
        let mut deployment = DeploymentRecord::new(prior_name, "test", now_ms());
        deployment.storage_namespaces = Some(namespaces);
        let deployment = directory.create_deployment(deployment).await.unwrap();
        let stable = PlacementPair { incarnation: deployment.slot_generation, primary: a.clone(), backup: b.clone(), demand: vector(40) };
        let pending = PlacementTransition { deployment: deployment.id.clone(), operation: Uuid::new_v4(), next: PlacementPair {
            primary: c.clone(), demand: vector(60), ..stable.clone()
        }};
        let mut legacy = PlacementCapacityState {
            revision: 15, default_demand: Some(vector(10)), workers: BTreeMap::from([(a.clone(), vector(100)), (b.clone(), vector(100)), (c.clone(), vector(100))]),
            routes: BTreeMap::from([(deployment.id.clone(), stable.clone())]), pending: Some(pending.clone()),
            ..PlacementCapacityState::default()
        };
        let (version, root) = directory.replace_capacity_config(None, &legacy).unwrap();
        directory.write_capacity(vec![root]).await.ok().unwrap();
        let open = crate::claim(&deployment, &a, &members, now_ms()).unwrap();
        let stale_claim = directory.check_capacity_claim(&deployment, &open, legacy.revision).await.unwrap();
        let old_guard = ConditionCheck::builder().table_name(&directory.tables.deployment_names)
            .key(NAME, AttributeValue::S(CAPACITY_KEY.to_owned()))
            .condition_expression("#rev = :revision")
            .expression_attribute_names("#rev", super::super::CAPACITY_REVISION)
            .expression_attribute_values(":revision", number(legacy.revision))
            .build().unwrap();
        legacy.migration_demand = Some(vector(10));
        legacy.revision += 1;
        let (version, root) = directory.replace_capacity_config(Some(version), &legacy).unwrap();
        directory.write_capacity(vec![root]).await.ok().unwrap();
        assert!(directory.check_capacity_claim(&deployment, &open, legacy.revision).await.is_err());
        assert!(directory.write_capacity(stale_claim).await.is_err());
        assert!(directory.write_capacity(vec![TransactWriteItem::builder().condition_check(old_guard).build()]).await.is_err());
        let (_, accounts) = migrated_rows(&legacy, &members).unwrap();
        directory.seed_capacity_rows(version, vec![(worker_key(&b), accounts[&b].clone())]).await.ok().unwrap();
        assert!(directory.change_capacity(CapacityChange::Drain { member: b.clone() }).await.is_err());

        let reopened = DynamoDirectory::new(directory.client.clone(), directory.streams.clone(), directory.tables.clone());
        assert!(reopened.change_capacity(CapacityChange::Initialize { demand: vector(10) }).await.unwrap());
        assert!(!directory.change_capacity(CapacityChange::Initialize { demand: vector(10) }).await.unwrap());
        let state = reopened.capacity_state().await.unwrap();
        assert_eq!(state.route_revision(&deployment.id), legacy.revision);
        assert_eq!(state.routes.get(&deployment.id), Some(&stable));
        assert_eq!(state.pending_for(&deployment.id), Some(&pending));
        assert_eq!(reopened.deployment_by_name(prior_name).await.unwrap().unwrap().id, deployment.id);
        assert_eq!(reopened.warm_candidates(&deployment.id, deployment.slot_generation).await.unwrap(), [b.clone(), c]);
        assert_eq!(reopened.point_capacity_worker(&b).await.unwrap().unwrap().1, accounts[&b]);
        assert_eq!(reopened.sharded_capacity_signal().await.unwrap(), Some([0; CAPACITY_SIGNAL_SHARDS]));
        assert!(!reopened.capacity_worker_is_draining(&b).await.unwrap());
        assert!(reopened.change_capacity(CapacityChange::Drain { member: b.clone() }).await.unwrap());
        assert!(reopened.capacity_worker_is_draining(&b).await.unwrap());
        let changed = directory.sharded_capacity_signal().await.unwrap().unwrap();
        assert_eq!(changed.iter().sum::<u64>(), 1);
        assert!(!reopened.change_capacity(CapacityChange::Drain { member: b }).await.unwrap());
        assert_eq!(directory.sharded_capacity_signal().await.unwrap(), Some(changed));
    }
}
