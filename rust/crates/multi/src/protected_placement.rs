use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rtdb_directory::{
    CapacityChange, DeploymentRecord, Directory, MemberId, MemberRecord, MemberState, PlacementCapacityState,
    PlacementPair, PlacementResources, RouteOutcome, now_ms,
};
use rtdb_types::Result;
use uuid::Uuid;

use crate::admin::{self, ControllerOptions};
use crate::control::{self, Request, Response};

const MAX_PER_PASS: usize = 8;
const MAX_STEPS_PER_PASS: usize = MAX_PER_PASS * 4;
const MEASUREMENT_TIMEOUT: Duration = Duration::from_millis(300);
const MIN_SCALE_OUT_IMPROVEMENT: f64 = 0.10;

#[derive(Default)]
pub(crate) struct PlacementCursor {
    pending: Option<String>,
    proposed: Option<String>,
}

pub(crate) async fn reconcile(directory: &dyn Directory, options: &ControllerOptions, cursor: &mut PlacementCursor) -> Result<()> {
    let max_moves = options.rebalance_moves.clamp(1, MAX_PER_PASS);
    let mut completed_moves = 0usize;
    let mut deferred = BTreeSet::new();
    for pass in 0..MAX_STEPS_PER_PASS {
        let state = directory.capacity_state().await?;
        let Some(default) = state.default_demand else { return Ok(()); };
        let members: BTreeMap<_, _> = directory.members().await?.into_iter().map(|member| (member.id.clone(), member)).collect();
        if pass == 0 && let Some(member) = state.workers.keys().find(|member| {
            members.get(*member).is_some_and(|worker| matches!(worker.state, MemberState::Dead | MemberState::Retired))
                && !state.uses(member)
        }) && let Err(error) = directory.change_capacity(CapacityChange::ForgetWorker { member: member.clone() }).await {
            tracing::debug!(%member, refusal = %error.code, "Could not reclaim unused worker capacity");
        }
        let now = now_ms();
        let pending = if completed_moves >= max_moves {
            None
        } else if !state.is_sharded() {
            state.transitions().next()
        } else {
            let remaining = || state.transitions().filter(|pending| !deferred.contains(&pending.deployment));
            remaining().find(|pending| cursor.pending.as_ref().is_none_or(|after| pending.deployment > *after))
                .or_else(|| remaining().next())
        };
        if let Some(pending) = pending {
            let result = async {
                let record = directory.deployment(&pending.deployment).await?;
                let target = record.filter(|record| record.slot_generation == pending.next.incarnation
                    && members.get(&pending.next.primary).is_some_and(|worker| record.may_place_on(worker, now)));
                let outcome = match target {
                    Some(record) => {
                        let epoch = admin::move_protected(directory, &record, &pending.next.primary, pending.operation, &options.control).await?;
                        RouteOutcome::Confirm { epoch }
                    }
                    None => RouteOutcome::Discard,
                };
                directory.change_capacity(state.settle(pending, outcome)).await.map(|changed| {
                    changed && matches!(outcome, RouteOutcome::Confirm { .. })
                })
            }.await;
            if !state.is_sharded() {
                completed_moves += usize::from(result?);
                continue;
            }
            cursor.pending = Some(pending.deployment.clone());
            match result {
                Ok(completed) => { completed_moves += usize::from(completed); continue; }
                Err(error) => {
                    tracing::debug!(deployment = %pending.deployment, refusal = %error.code, "Protected route transition deferred");
                    deferred.insert(pending.deployment.clone());
                    continue;
                }
            }
        }

        let deployments: BTreeMap<_, _> = directory.deployments().await?.into_iter().map(|record| (record.id.clone(), record)).collect();
        if let Some(id) = state.routes.iter().find_map(|(id, pair)| {
            (state.pending_for(id).is_none() && deployments.get(id)
                .is_none_or(|record| record.slot_generation != pair.incarnation || record.writer_pool().is_none())).then_some(id)
        }) {
            directory.change_capacity(CapacityChange::Forget { revision: state.route_revision(id), deployment: id.clone() }).await?;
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
        let after = state.is_sharded().then_some(cursor.proposed.as_deref()).flatten();
        for record in rotated_deployments(&deployments, after).filter(|record| record.writer_pool().is_some()
            && record.active_move(now).is_none() && state.pending_for(&record.id).is_none() && !state.has_application_funding(&record.id))
        {
            let pair = state.routes.get(&record.id);
            let worker_eligible = |id: &MemberId| eligible(&state, &members, record, id, now);
            let needs_assignment = pair.is_none_or(|pair| !worker_eligible(&pair.primary) || !worker_eligible(&pair.backup));
            if !needs_assignment { continue; }
            let holder = live_holder(record, &members, now);
            // After a loss, let an already-funded backup take over before rescheduling its route.
            if let Some(pair) = pair && holder.is_none() && record.holder.as_ref() == Some(&pair.primary)
                && !state.draining.contains(&pair.primary) && worker_eligible(&pair.backup)
            {
                continue;
            }
            let demand = default.max(pair.map_or(default, |pair| pair.demand));
            if let Some(pair) = choose(&state, &members, record, demand, now, false) {
                let observed = sample_demand(record, holder, &members, options).await;
                let pair = if observed.fits(demand) { Some(pair) } else {
                    choose(&state, &members, record, demand.max(observed), now, false)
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
            for record in rotated_deployments(&deployments, after).filter(|record| record.holder.is_some()
                && record.active_move(now).is_none() && state.pending_for(&record.id).is_none())
            {
                let Some(old) = state.routes.get(&record.id) else { continue; };
                if let Some(pair) = choose(&state, &members, record, old.demand, now, true) {
                    let observed = sample_demand(record, record.holder.as_ref(), &members, options).await;
                    let pair = if observed.fits(old.demand) { Some(pair) } else {
                        choose(&state, &members, record, old.demand.max(observed), now, true)
                    };
                    if let Some(pair) = pair {
                        proposed = Some((record, pair));
                        break;
                    }
                }
            }
        }
        let Some((record, pair)) = proposed else { return Ok(()); };
        let result = directory.change_capacity(CapacityChange::Propose {
            revision: state.route_revision(&record.id), deployment: record.id.clone(), pair, operation: Uuid::new_v4(),
        }).await;
        if state.is_sharded() { cursor.proposed = Some(record.id.clone()); }
        result?;
    }
    Ok(())
}

fn rotated_deployments<'a>(
    deployments: &'a BTreeMap<String, DeploymentRecord>, after: Option<&'a str>,
) -> impl Iterator<Item = &'a DeploymentRecord> {
    deployments.values().filter(move |record| after.is_none_or(|after| record.id.as_str() > after))
        .chain(deployments.values().filter(move |record| after.is_some_and(|after| record.id.as_str() <= after)))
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

fn choose(
    state: &PlacementCapacityState, members: &BTreeMap<MemberId, MemberRecord>, record: &DeploymentRecord,
    demand: PlacementResources, now: i64, spread: bool,
) -> Option<PlacementPair> {
    let incumbent = live_holder(record, members, now);
    let old = state.routes.get(&record.id);
    let mut normal = BTreeMap::<MemberId, PlacementResources>::new();
    for pair in state.routes.values() {
        let used = normal.entry(pair.primary.clone()).or_default();
        *used = used.add(pair.demand)?;
    }
    let pressure = |id: &MemberId, amount: PlacementResources| amount.pressure(state.workers[id]);
    let available: Vec<_> = state.workers.keys().filter(|id| eligible(state, members, record, id, now)).collect();
    let mut best: Option<(bool, f64, PlacementPair)> = None;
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
            let pair = PlacementPair { incarnation: record.slot_generation, primary: primary.clone(), backup: backup.clone(), demand };
            if old == Some(&pair) { continue; }
            if !moving && incumbent.is_some() && old.is_some_and(|old| old.demand != demand && &old.primary == primary) {
                continue;
            }
            let Some(recovery_pressure) = state.projected_pressure(members, &record.id, &pair, moving) else { continue; };
            let score = normal_pressure + recovery_pressure;
            if best.as_ref().is_none_or(|(current_move, current_score, _)| (moving, score) < (*current_move, *current_score)) {
                best = Some((moving, score, pair));
            }
        }
    }
    best.map(|(_, _, pair)| pair)
}
