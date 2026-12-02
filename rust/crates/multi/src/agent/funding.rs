use rtdb_directory::{CommittedPlacement, DeploymentRecord};
use rtdb_server::multi::activation::{FundedCandidate, FundedPlacement, FundingPlan};
use rtdb_types::Result;
use uuid::Uuid;

use super::NodeAgent;
use crate::{application::{FundingResidence, not_held}, control::{FundedWriterEndpoint, LocateFundedWriter, Response}};

impl NodeAgent {
    async fn funded_residence(
        &self, name: &str, installation: Uuid, directory_epoch: u64,
    ) -> Result<(DeploymentRecord, CommittedPlacement, FundingResidence)> {
        if !self.options.application_grants || self.lease.lost().is_cancelled() { return Err(not_held()); }
        let record = self.record(name).await?;
        if record.id != installation.to_string() || record.epoch != directory_epoch
            || record.recovery_enrollment_closed || record.active_move(self.lease.now_ms()).is_some()
        {
            return Err(not_held());
        }
        let placement = self.directory.committed_placement(&record.id, record.slot_generation).await?.ok_or_else(not_held)?;
        let me = self.member();
        if record.holder.as_ref() != Some(&placement.pair.primary) { return Err(not_held()); }
        if me != placement.pair.primary && me != placement.pair.backup { return Err(not_held()); }
        let holding = self.holdings.lock().get(name)
            .filter(|holding| holding.id == record.id && holding.epoch == directory_epoch && holding.application.placement_capacity.is_some())
            .and_then(|holding| holding.application.funding_residence());
        let residence = holding.or_else(|| {
            if me != placement.pair.backup { return None; }
            self.warm.as_ref()?.funding_residence(name, installation, directory_epoch)
        }).ok_or_else(not_held)?;
        if residence.serving_epoch != record.regional_placement.map_or(0, |placed| placed.epoch.get())
            || record.serving_residences.as_ref().is_none_or(|entries| !entries.iter().any(|entry| entry.instance == residence.instance))
        {
            return Err(not_held());
        }
        Ok((record, placement, residence))
    }

    async fn funding_candidate(&self, residence: &FundingResidence) -> Result<FundedCandidate> {
        let member = self.lease.record();
        let identity = residence.driver.ordered_writer_identity().await.ok_or_else(not_held)?;
        Ok(FundedCandidate {
            member: member.id.as_str().parse().map_err(|_| not_held())?,
            residence: residence.instance,
            proposer: identity.actor,
            principal: identity.principal,
            zone_sha256: FundedCandidate::zone_binding(&member.availability_zone),
        })
    }

    pub(super) async fn inspect_funding_candidate(&self, name: &str, installation: Uuid, directory_epoch: u64) -> Result<Response> {
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let (_, _, residence) = self.funded_residence(name, installation, directory_epoch).await?;
        Ok(Response::ApplicationFundingCandidate { candidate: self.funding_candidate(&residence).await? })
    }

    pub(super) async fn order_funding_roster(
        &self, name: &str, requested: FundedPlacement, administrator: [u8; 32],
    ) -> Result<Response> {
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let (_, placement, residence) = self.funded_residence(name, requested.installation, requested.directory_epoch.get()).await?;
        if placement.funding.is_none() || placement.pair.incarnation != requested.slot_generation.get()
            || placement.pair.primary.as_str() != requested.primary.member.to_string()
            || placement.pair.backup.as_str() != requested.standby.member.to_string()
            || placement.pair.demand.memory_bytes != requested.memory_bytes.get()
            || placement.pair.demand.cpu_millis_per_second != requested.cpu_millis_per_second.get()
            || placement.pair.demand.replay_bytes != requested.replay_bytes.get()
            || residence.serving_epoch != requested.serving_epoch
            || ![requested.primary, requested.standby].contains(&self.funding_candidate(&residence).await?)
        {
            return Err(not_held());
        }
        self.application.order_application_funding(name, &residence, requested, administrator, placement.funding).await?;
        Ok(Response::Done)
    }

    pub(super) async fn funding_ready(&self, name: &str, installation: Uuid, directory_epoch: u64) -> Result<Response> {
        let turn = self.turn(name);
        let _turn = turn.lock().await;
        let (_, placement, residence) = self.funded_residence(name, installation, directory_epoch).await?;
        if placement.funding.is_none() || residence.driver.application_funding() != placement.funding {
            return Err(not_held());
        }
        Ok(Response::Done)
    }

    pub(super) async fn protects_commissioning_standby(&self, record: &DeploymentRecord, residence: &FundingResidence) -> Result<bool> {
        let Some(route) = self.directory.committed_placement(&record.id, record.slot_generation).await? else { return Ok(false); };
        if route.pair.backup != self.member() { return Ok(false); }
        self.pin_commissioning_residence(record, residence, &route).await
    }

    async fn pin_commissioning_residence(
        &self, record: &DeploymentRecord, residence: &FundingResidence, route: &CommittedPlacement,
    ) -> Result<bool> {
        let Some((commitment, bytes)) = route.funding.zip(route.funding_intent.as_deref()) else { return Ok(false); };
        let plan: FundingPlan = serde_json::from_slice(bytes).map_err(|_| not_held())?;
        let actual = self.funding_candidate(residence).await?;
        let Some(expected) = [plan.placement.primary, plan.placement.standby].into_iter().find(|candidate| {
            candidate.member == actual.member && candidate.residence == actual.residence && candidate.principal == actual.principal
                && candidate.zone_sha256 == actual.zone_sha256
        }) else { return Ok(false); };
        if plan.placement.directory_epoch.get() != record.epoch
            || !self.application.confirms_funding_intent(&record.name, residence, plan, commitment).await?
        {
            return Ok(false);
        }
        residence.driver.pin_commissioning_proposer(expected.proposer).await?;
        Ok(true)
    }

    pub(super) async fn reconcile_funding(&self, record: &DeploymentRecord, residence: FundingResidence) -> Result<bool> {
        let Some(placement) = self.directory.committed_placement(&record.id, record.slot_generation).await? else { return Ok(false); };
        let Some(commitment) = placement.funding else { return Ok(false); };
        self.pin_commissioning_residence(record, &residence, &placement).await?;
        if self.application.serving_funding(&record.name, &residence).await? != commitment {
            return Err(not_held());
        }
        residence.driver.enable_application_funding(commitment).await?;
        Ok(true)
    }

    pub(super) async fn locate_funded_writer(&self, request: &LocateFundedWriter) -> Result<Response> {
        if request.challenge.is_nil() { return Err(not_held()); }
        let (directory_epoch, application) = self.holdings.lock().get(&request.name).filter(|holding| {
            holding.id == request.installation.to_string() && holding.application.driver.application_funding() == Some(request.funding)
        }).map(|holding| (holding.epoch, holding.application.clone())).ok_or_else(not_held)?;
        let _admitted = self.work_permit()?;
        let writer_epoch = application.driver.confirm_application_writer().await?;
        let endpoint = FundedWriterEndpoint { member: self.member(), directory_epoch, writer_epoch,
            pgwire: self.address.clone(), flight: self.flight_endpoint.clone() };
        let proof = self.secret.sign_route(&endpoint.confirmation(request));
        Ok(Response::FundedWriterEndpoint { endpoint, proof })
    }
}
