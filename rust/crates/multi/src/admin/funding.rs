use std::num::NonZeroU64;
use std::time::Duration;

use rtdb_directory::{CapacityChange, Directory, MemberRecord};
use rtdb_server::multi::activation::{ActivationAuthority, FundedCandidate, FundedPlacement, FundingPlan};
use rtdb_stream_journal::StreamJournal;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::{application::not_held, control::{self, ControlKey, Request, Response}};

pub async fn commission_application_funding(
    directory: &dyn Directory, authority: &ActivationAuthority, application: &StreamJournal,
    administrator: &StreamJournal, name: &str, control_key: &ControlKey,
) -> Result<FundedPlacement> {
    if application.anchor() != administrator.anchor() || application.funding_authority() == administrator.funding_authority() {
        return Err(not_held());
    }
    let record = super::record(directory, name).await?;
    let installation = record.id.parse().map_err(|_| not_held())?;
    let directory_epoch = NonZeroU64::new(record.epoch).ok_or_else(not_held)?;
    let route = directory.committed_placement(&record.id, record.slot_generation).await?.ok_or_else(not_held)?;
    if record.holder.as_ref() != Some(&route.pair.primary) { return Err(not_held()); }
    let (primary, standby, selected) = tokio::try_join!(
        directory.member(&route.pair.primary), directory.member(&route.pair.backup), authority.serving_application(name, application.anchor()),
    )?;
    let primary = primary.ok_or_else(not_held)?;
    let standby = standby.ok_or_else(not_held)?;
    let selected = selected.ok_or_else(not_held)?;
    if selected.handoff_fence.is_some() || selected.starting.is_some() { return Err(not_held()); }
    let administrator = administrator.funding_authority();
    let signed = authority.planned_funding(name, selected.binding).await?;
    let pinned = route.funding_intent.as_deref().map(serde_json::from_slice::<FundingPlan>).transpose().map_err(|_| not_held())?;
    if signed.zip(pinned).is_some_and(|(first, second)| first != second) { return Err(not_held()); }
    let recovering = pinned.is_some() || signed.is_some() || selected.funded_placement.is_some();
    let pending = signed.or(pinned);
    let placement = match (pending, selected.funded_placement) {
        (Some(plan), active) if plan.administrator == administrator && active.is_none_or(|active| active == plan.placement) => plan.placement,
        (None, Some(placement)) if selected.funding_authority == Some(administrator) => placement,
        (None, None) => {
            let inspect = Request::ApplicationFundingCandidate { name: name.into(), installation, directory_epoch: record.epoch };
            let (first, second) = tokio::try_join!(inspect_candidate(&primary, &inspect, control_key), inspect_candidate(&standby, &inspect, control_key))?;
            let placement = FundedPlacement {
                installation, directory_epoch, slot_generation: NonZeroU64::new(record.slot_generation).ok_or_else(not_held)?,
                route_revision: NonZeroU64::new(route.revision).ok_or_else(not_held)?, serving_epoch: selected.serving_epoch,
                primary: first, standby: second,
                memory_bytes: NonZeroU64::new(route.pair.demand.memory_bytes).ok_or_else(not_held)?,
                cpu_millis_per_second: NonZeroU64::new(route.pair.demand.cpu_millis_per_second).ok_or_else(not_held)?,
                replay_bytes: NonZeroU64::new(route.pair.demand.replay_bytes).ok_or_else(not_held)?,
            };
            placement
        }
        _ => return Err(not_held()),
    };
    if placement.installation != installation || placement.directory_epoch != directory_epoch
        || placement.slot_generation.get() != record.slot_generation
        || route.funding.is_none() && placement.route_revision.get() != route.revision
        || placement.primary.member.to_string() != primary.id.as_str() || placement.standby.member.to_string() != standby.id.as_str()
    {
        return Err(not_held());
    }
    let roster = placement.roster(authority.identity(), name, selected.binding, selected.stream, administrator)?;
    if route.funding.is_none() {
        application.verified_failure_domains(selected.stream).await.map_err(|error| Anomaly::new(
            AnomalyCategory::Unavailable, "rtdb.multi/journal-replicas", format!("The application writer has no verified three-domain ensemble: {error:?}"),
        ))?;
    }
    let plan = FundingPlan { placement, administrator };
    let intent = if route.funding.is_some() { route.funding_intent }
        else { Some(serde_json::to_vec(&plan).map_err(|_| not_held())?) };
    directory.change_capacity(CapacityChange::Pin {
        revision: route.revision, deployment: record.id.clone(), epoch: record.epoch, commitment: roster.funding(), intent,
    }).await?;
    if selected.funded_placement != Some(placement) {
        authority.plan_funded_placement(name, selected.binding, application, plan).await?;
        let order = Request::OrderApplicationFunding { name: name.into(), placement, administrator };
        tokio::time::timeout(super::CONTROL_TIMEOUT, async {
            loop {
                if let Ok(Some(grant)) = application.verified_writer_grant(selected.stream).await {
                    if grant.roster == Some(roster) { return Ok::<(), Anomaly>(()); }
                    if grant.roster.is_some() { return Err(not_held()); }
                }
                let _ = tokio::join!(probe(&primary, &order, control_key), probe(&standby, &order, control_key));
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }).await.map_err(|_| not_held())??;
        authority.commission_funded_placement(name, selected.binding, application, administrator, placement).await?;
    }

    let ready = Request::ApplicationFundingReady { name: name.into(), installation, directory_epoch: record.epoch };
    tokio::time::timeout(super::CONTROL_TIMEOUT, async {
        loop {
            let (first, second) = tokio::join!(probe(&primary, &ready, control_key), probe(&standby, &ready, control_key));
            let first = matches!(first, Ok(Response::Done));
            let second = matches!(second, Ok(Response::Done));
            if first && second { break; }
            if recovering && let Ok(Some(grant)) = application.verified_writer_grant(selected.stream).await
                && grant.roster == Some(roster)
            {
                let active = if first && grant.holder == Some(placement.primary.proposer) { Some(&primary) }
                    else if second && grant.holder == Some(placement.standby.proposer) { Some(&standby) } else { None };
                if let Some(active) = active && let Some(control) = active.control_address.as_deref()
                    && crate::funded_routes::FundedRoutes::verify_endpoint(name, installation, roster.funding(), &active.id, control,
                        Duration::from_secs(1), control_key).await.is_ok()
                {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.map_err(|_| not_held())?;
    Ok(placement)
}

async fn inspect_candidate(worker: &MemberRecord, request: &Request, key: &ControlKey) -> Result<FundedCandidate> {
    match call(worker, request, key).await? {
        Response::ApplicationFundingCandidate { candidate }
            if candidate.member.to_string() == worker.id.as_str()
                && candidate.zone_sha256 == FundedCandidate::zone_binding(&worker.availability_zone) => Ok(candidate),
        _ => Err(not_held()),
    }
}

async fn call(worker: &MemberRecord, request: &Request, key: &ControlKey) -> Result<Response> {
    control::call(worker.control_address.as_deref().ok_or_else(not_held)?, request, super::CONTROL_TIMEOUT, key).await
}

async fn probe(worker: &MemberRecord, request: &Request, key: &ControlKey) -> Result<Response> {
    control::call(worker.control_address.as_deref().ok_or_else(not_held)?, request, Duration::from_secs(1), key).await
}
