use std::collections::BTreeMap;
use std::time::Duration;

use rtdb_directory::{
    CapacityChange, DeploymentRecord, Directory, MemberId, MemberRecord, MemberState, PlacementCapacityState,
    PlacementPair, PlacementResources, now_ms,
};
use rtdb_types::Result;
use uuid::Uuid;

use crate::admin::{self, ControllerOptions};
use crate::control::{self, Request, Response};

const MAX_PER_PASS: usize = 8;
const MAX_STEPS_PER_PASS: usize = MAX_PER_PASS * 4;
const MEASUREMENT_TIMEOUT: Duration = Duration::from_millis(300);
const MIN_SCALE_OUT_IMPROVEMENT: f64 = 0.10;

pub(crate) async fn reconcile(directory: &dyn Directory, options: &ControllerOptions) -> Result<()> {
    let max_moves = options.rebalance_moves.clamp(1, MAX_PER_PASS);
    let mut completed_moves = 0usize;
    for _ in 0..MAX_STEPS_PER_PASS {
        let state = directory.capacity_state().await?;
        let Some(default) = state.default_demand else { return Ok(()); };
        let members: BTreeMap<_, _> = directory.members().await?.into_iter().map(|member| (member.id.clone(), member)).collect();
        let now = now_ms();
        if let Some(pending) = &state.pending {
            let record = directory.deployment(&pending.deployment).await?;
            let valid = record.as_ref().is_some_and(|record| record.slot_generation == pending.next.incarnation
                && members.get(&pending.next.primary).is_some_and(|worker| record.may_place_on(worker, now)));
            if !valid {
                directory.change_capacity(CapacityChange::Discard { revision: state.revision }).await?;
                continue;
            }
            let epoch = admin::move_protected(directory, record.as_ref().expect("checked above"),
                &pending.next.primary, pending.operation, &options.control).await?;
            directory.change_capacity(CapacityChange::Confirm { revision: state.revision, epoch }).await?;
            completed_moves += 1;
            continue;
        }

        let deployments: BTreeMap<_, _> = directory.deployments().await?.into_iter().map(|record| (record.id.clone(), record)).collect();
        if let Some(id) = state.routes.iter().find_map(|(id, pair)| {
            deployments.get(id).is_none_or(|record| record.slot_generation != pair.incarnation || record.writer_pool().is_none()).then_some(id)
        }) {
            directory.change_capacity(CapacityChange::Forget { revision: state.revision, deployment: id.clone() }).await?;
            continue;
        }

        if let Some(member) = state.draining.iter().find(|member| {
            members.get(*member).is_some_and(|worker| worker.state == MemberState::Eligible)
                && !state.uses(member) && !deployments.values().any(|record| record.holder.as_ref() == Some(member))
        }) {
            admin::mark_draining(directory, member, None, false).await?;
            continue;
        }

        if completed_moves >= max_moves {
            return Ok(());
        }

        let missing_zone = state.routes.values().flat_map(|pair| [&pair.primary, &pair.backup])
            .filter_map(|id| members.get(id)).any(|worker| {
                !state.workers.keys().filter_map(|id| members.get(id)).any(|live| {
                    worker.availability_zone == live.availability_zone && worker.pool == live.pool && live.may_receive_placements(now)
                })
            });
        if missing_zone { return Ok(()); }

        let mut proposed = None;
        for record in deployments.values().filter(|record| record.writer_pool().is_some() && record.active_move(now).is_none()) {
            let pair = state.routes.get(&record.id);
            let worker_eligible = |id: &MemberId| eligible(&state, &members, record, id, now);
            let needs_assignment = pair.is_none_or(|pair| {
                if !worker_eligible(&pair.primary) || !worker_eligible(&pair.backup)
                    || pair.read_replicas.iter().any(|replica| !worker_eligible(replica))
                {
                    return true;
                }
                if options.extra_warm_replicas == 0 {
                    return !pair.read_replicas.is_empty();
                }
                let Some(primary_member) = members.get(&pair.primary) else { return true; };
                let compatible_extra = state.workers.keys().filter(|id| {
                    *id != &pair.primary && *id != &pair.backup && worker_eligible(id)
                        && members.get(*id).is_some_and(|member| {
                            member.engine_version == primary_member.engine_version
                                && member.storage_namespaces == primary_member.storage_namespaces
                        })
                }).count();
                pair.read_replicas.len() != options.extra_warm_replicas.min(compatible_extra)
            });
            if !needs_assignment { continue; }
            let holder = live_holder(record, &members, now);
            // After a loss, let an already-funded backup take over before rescheduling its route.
            if let Some(pair) = pair && holder.is_none() && record.holder.as_ref() == Some(&pair.primary)
                && !state.draining.contains(&pair.primary) && worker_eligible(&pair.backup)
            {
                continue;
            }
            let demand = default.max(pair.map_or(default, |pair| pair.demand));
            if let Some(pair) = choose(&state, &members, record, demand, now, false, options.extra_warm_replicas) {
                let observed = sample_demand(record, holder, &members, options).await;
                let pair = if observed.fits(demand) { Some(pair) } else {
                    choose(&state, &members, record, demand.max(observed), now, false, options.extra_warm_replicas)
                };
                if let Some(pair) = pair {
                    proposed = Some((record, pair));
                    break;
                }
            }
        }

        if proposed.is_none() && state.draining.iter().all(|member| !state.uses(member))
            && deployments.values().filter(|record| record.writer_pool().is_some()).all(|record| {
                state.routes.get(&record.id).is_some_and(|pair| {
                    record.holder.as_ref().is_none_or(|holder| holder == &pair.primary)
                        && eligible(&state, &members, record, &pair.primary, now)
                        && eligible(&state, &members, record, &pair.backup, now)
                })
            })
        {
            for record in deployments.values().filter(|record| record.holder.is_some() && record.active_move(now).is_none()) {
                let Some(old) = state.routes.get(&record.id) else { continue; };
                if let Some(pair) = choose(&state, &members, record, old.demand, now, true, options.extra_warm_replicas) {
                    let observed = sample_demand(record, record.holder.as_ref(), &members, options).await;
                    let pair = if observed.fits(old.demand) { Some(pair) } else {
                        choose(&state, &members, record, old.demand.max(observed), now, true, options.extra_warm_replicas)
                    };
                    if let Some(pair) = pair {
                        proposed = Some((record, pair));
                        break;
                    }
                }
            }
        }
        let Some((record, pair)) = proposed else { return Ok(()); };
        directory.change_capacity(CapacityChange::Propose {
            revision: state.revision, deployment: record.id.clone(), pair, operation: Uuid::new_v4(),
        }).await?;
    }
    Ok(())
}

fn eligible(state: &PlacementCapacityState, members: &BTreeMap<MemberId, MemberRecord>,
            record: &DeploymentRecord, id: &MemberId, now: i64) -> bool {
    state.workers.contains_key(id) && !state.draining.contains(id) && members.get(id).is_some_and(|worker| {
        record.may_place_on(worker, now)
            && record.storage_namespaces.is_none_or(|namespaces| worker.storage_namespaces == Some(namespaces))
    })
}

fn live_holder<'a>(record: &'a DeploymentRecord, members: &BTreeMap<MemberId, MemberRecord>, now: i64) -> Option<&'a MemberId> {
    record.holder.as_ref().filter(|holder| members.get(*holder).is_some_and(|worker| record.may_hold_on(worker, now)))
}

async fn sample_demand(
    record: &DeploymentRecord, holder: Option<&MemberId>, members: &BTreeMap<MemberId, MemberRecord>, options: &ControllerOptions,
) -> PlacementResources {
    let Some(address) = holder.and_then(|holder| members.get(holder)).and_then(|member| member.control_address.as_ref()) else { return PlacementResources::default(); };
    let request = Request::CapacityDemand { name: record.name.clone(), epoch: record.epoch };
    match control::call(address, &request, MEASUREMENT_TIMEOUT, &options.control).await {
        Ok(Response::CapacityDemand { usage }) => usage,
        _ => PlacementResources::default(),
    }
}

fn choose_read_replicas(
    available: &[&MemberId],
    members: &BTreeMap<MemberId, MemberRecord>,
    warm: &BTreeMap<MemberId, PlacementResources>,
    workers: &BTreeMap<MemberId, PlacementResources>,
    primary: &MemberId,
    backup: &MemberId,
    old: Option<&PlacementPair>,
    extra_warm_replicas: usize,
) -> Vec<MemberId> {
    if extra_warm_replicas == 0 {
        return Vec::new();
    }
    let first = &members[primary];
    let second = &members[backup];
    let mut selected = Vec::new();
    let mut used_zones = std::collections::BTreeSet::from([
        first.availability_zone.as_str(),
        second.availability_zone.as_str(),
    ]);
    let compatible = |id: &MemberId| {
        id != primary && id != backup
            && available.iter().any(|candidate| *candidate == id)
            && members[id].engine_version == first.engine_version
            && members[id].storage_namespaces == first.storage_namespaces
    };
    if let Some(old) = old {
        for replica in &old.read_replicas {
            if selected.len() >= extra_warm_replicas { break; }
            if compatible(replica) && !selected.contains(replica) {
                used_zones.insert(members[replica].availability_zone.as_str());
                selected.push(replica.clone());
            }
        }
    }
    let mut ranked: Vec<&MemberId> = available.to_vec();
    ranked.sort_by(|a, b| {
        let pa = warm.get(*a).copied().unwrap_or_default().pressure(workers[*a]);
        let pb = warm.get(*b).copied().unwrap_or_default().pressure(workers[*b]);
        pa.total_cmp(&pb).then_with(|| a.cmp(b))
    });
    for distinct_zone_only in [true, false] {
        for &candidate in &ranked {
            if selected.len() >= extra_warm_replicas { break; }
            if !compatible(candidate) || selected.contains(candidate) { continue; }
            let zone = members[candidate].availability_zone.as_str();
            if distinct_zone_only && used_zones.contains(zone) { continue; }
            used_zones.insert(zone);
            selected.push(candidate.clone());
        }
    }
    selected
}

fn choose(
    state: &PlacementCapacityState, members: &BTreeMap<MemberId, MemberRecord>, record: &DeploymentRecord,
    demand: PlacementResources, now: i64, spread: bool, extra_warm_replicas: usize,
) -> Option<PlacementPair> {
    let incumbent = live_holder(record, members, now);
    let old = state.routes.get(&record.id);
    let mut normal = BTreeMap::<MemberId, PlacementResources>::new();
    let mut warm = BTreeMap::<MemberId, PlacementResources>::new();
    for (id, pair) in &state.routes {
        let used = normal.entry(pair.primary.clone()).or_default();
        *used = used.add(pair.demand)?;
        if id != &record.id {
            for replica in std::iter::once(&pair.backup).chain(pair.read_replicas.iter()) {
                let replica_used = warm.entry(replica.clone()).or_default();
                *replica_used = replica_used.add(pair.demand)?;
            }
        }
    }
    let pressure = |id: &MemberId, amount: PlacementResources| amount.pressure(state.workers[id]);
    let available: Vec<_> = state.workers.keys().filter(|id| eligible(state, members, record, id, now)).collect();
    let mut best: Option<(bool, f64, f64, PlacementPair)> = None;
    for &primary in &available {
        let moving = incumbent.is_some_and(|holder| holder != primary);
        if moving && !spread && old.is_some_and(|old| {
            incumbent == Some(&old.primary)
                && !state.draining.contains(&old.primary)
                && !state.draining.contains(&old.backup)
                && !eligible(state, members, record, &old.backup, now)
        }) {
            continue;
        }
        if spread {
            let source = &old?.primary;
            if !moving || incumbent != Some(source) { continue; }
            let before = pressure(source, normal.get(source).copied().unwrap_or_default());
            let after = pressure(primary, normal.get(primary).copied().unwrap_or_default().add(demand)?);
            if before - after < MIN_SCALE_OUT_IMPROVEMENT { continue; }
        }
        let used = normal.get(primary).copied().unwrap_or_default();
        let normal_pressure = pressure(primary, if old.is_some_and(|old| &old.primary == primary) { used } else { used.add(demand)? });
        for &backup in &available {
            let first = &members[primary];
            let second = &members[backup];
            if first.availability_zone == second.availability_zone || first.engine_version != second.engine_version
                || first.storage_namespaces != second.storage_namespaces { continue; }
            let read_replicas = choose_read_replicas(
                &available, members, &warm, &state.workers, primary, backup, old, extra_warm_replicas,
            );
            let pair = PlacementPair {
                incarnation: record.slot_generation, primary: primary.clone(), backup: backup.clone(),
                read_replicas, demand,
            };
            if old == Some(&pair) { continue; }
            if !moving && incumbent.is_some() && old.is_some_and(|old| old.demand != demand && &old.primary == primary) {
                continue;
            }
            let Some(recovery_pressure) = state.projected_pressure(members, &record.id, &pair, moving) else { continue; };
            let score = normal_pressure + recovery_pressure;
            let warm_pressure = pressure(backup, warm.get(backup).copied().unwrap_or_default().add(demand)?);
            let better = best.as_ref().is_none_or(|(current_move, current_score, current_warm, _)| {
                moving < *current_move
                    || (moving == *current_move
                        && (score + 1e-9 < *current_score
                            || ((score - *current_score).abs() <= 1e-9 && warm_pressure < *current_warm)))
            });
            if better {
                best = Some((moving, score, warm_pressure, pair));
            }
        }
    }
    best.map(|(_, _, _, pair)| pair)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_directory::{MemberPool, MemberRole, MemberState, StorageNamespaces};

    #[test]
    fn choose_balances_warm_backups_and_read_replicas_across_workers() {
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [7; 32] };
        let capacity = PlacementResources { memory_bytes: 512 << 20, cpu_millis_per_second: 4000, replay_bytes: 128 << 20 };
        let demand = PlacementResources { memory_bytes: 128 << 20, cpu_millis_per_second: 1000, replay_bytes: 32 << 20 };
        let now = rtdb_directory::now_ms();
        let mut members = BTreeMap::new();
        let mut state = PlacementCapacityState::default();
        state.default_demand = Some(demand);
        for (i, zone) in ["a", "b", "c", "d"].into_iter().enumerate() {
            let id = MemberId(format!("w{i}"));
            members.insert(id.clone(), MemberRecord {
                id: id.clone(), role: MemberRole::Node, assigned_writer: None, address: String::new(),
                control_address: Some(format!("127.0.0.1:710{i}")), availability_zone: zone.into(),
                engine_version: "v1".into(), lease_expires_at_ms: now + 60_000, state: MemberState::Eligible,
                drain_target_engine: None, pool: MemberPool::General, storage_namespaces: Some(namespaces), version: 0,
            });
            state.workers.insert(id, capacity);
        }

        let mut backup_counts = BTreeMap::<MemberId, usize>::new();
        let mut primary_counts = BTreeMap::<MemberId, usize>::new();
        for idx in 0..4 {
            let mut record = DeploymentRecord::new(format!("tenant-{idx}"), "acme", now);
            record.storage_namespaces = Some(namespaces);
            let pair = choose(&state, &members, &record, demand, now, false, 0).expect("placement fits");
            *primary_counts.entry(pair.primary.clone()).or_default() += 1;
            *backup_counts.entry(pair.backup.clone()).or_default() += 1;
            state.routes.insert(record.id.clone(), pair);
        }
        assert_eq!(primary_counts.len(), 4);
        assert!(primary_counts.values().all(|&count| count == 1), "primaries not balanced: {primary_counts:?}");
        assert_eq!(backup_counts.len(), 4);
        assert!(backup_counts.values().all(|&count| count == 1), "warm backups not balanced: {backup_counts:?}");
    }
}
