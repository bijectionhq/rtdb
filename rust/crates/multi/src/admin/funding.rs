use std::num::NonZeroU64;
use std::time::Duration;

use rtdb_directory::{CapacityChange, Directory, MemberRecord};
use rtdb_server::multi::activation::{ActivationAuthority, FundedCandidate, FundedPlacement};
use rtdb_stream_journal::StreamJournal;
use rtdb_types::Result;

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
    let commit = placement.commitment(authority.identity(), name, selected.binding, selected.stream)?;
    let administrator = administrator.funding_authority();
    placement.roster(authority.identity(), name, selected.binding, selected.stream, administrator)?;
    directory.change_capacity(CapacityChange::Pin {
        revision: route.revision, deployment: record.id.clone(), epoch: record.epoch, commitment: commit,
    }).await?;
    if selected.funded_placement != Some(placement) {
        let order = Request::OrderApplicationFunding { name: name.into(), placement, administrator };
        require_done(call(&primary, &order, control_key).await?)?;
        authority.commission_funded_placement(name, selected.binding, application, administrator, placement).await?;
    }

    let ready = Request::ApplicationFundingReady { name: name.into(), installation, directory_epoch: record.epoch };
    tokio::time::timeout(super::CONTROL_TIMEOUT, async {
        loop {
            let (first, second) = tokio::join!(call(&primary, &ready, control_key), call(&standby, &ready, control_key));
            if matches!(first, Ok(Response::Done)) && matches!(second, Ok(Response::Done)) { break; }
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

fn require_done(response: Response) -> Result<()> {
    if response == Response::Done { Ok(()) } else { Err(not_held()) }
}
