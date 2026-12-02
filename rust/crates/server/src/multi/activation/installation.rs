use std::num::NonZeroU64;
#[cfg(all(test, unix, feature = "backup-object-holds"))]
use std::sync::Arc;

use rtdb_stream_journal::{Genesis, JournalTrustAnchor, StreamId, StreamJournal, text};
use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(all(test, unix, feature = "backup-object-holds"))]
use super::{Access, JournalFile};
use super::{ActivationAuthority, Binding, HostedDurability, HostedPreparation, HostedRecoveryOrder, ServingApplication, State, configuration, conflict, corrupt, journal_error, unavailable};
use super::recovery::LossPolicy;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HostedInstallation {
    pub(super) deployment: Uuid,
    pub(super) cell: Uuid,
    pub(super) application: Option<HostedApplication>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) reservation: Option<HostedReservation>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct HostedApplication {
    pub(in crate::multi) stream: HostedGenesis,
    pub(in crate::multi) durability: HostedDurability,
}

impl HostedApplication {
    pub(in crate::multi) fn incarnation(&self) -> Uuid {
        self.stream.incarnation()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedReservation {
    pub installation: Uuid,
    pub org: String,
    pub attempt: NonZeroU64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HostedActiveBinding {
    pub binding: Binding,
    pub cell: Uuid,
    pub install_attempt: NonZeroU64,
    pub recovery_operation: Option<Uuid>,
    pub serving_epoch: u64,
    pub serving_operation: Option<Uuid>,
    pub ready_writer_epoch: Option<rtdb_stream_journal::Epoch>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostedRecoveryPlacement {
    pub reservation: HostedReservation,
    pub selection: Option<NonZeroU64>,
    pub standby_reserved: bool,
    pub published: Option<Binding>,
    pub(super) durability: Option<HostedDurability>,
}

impl HostedRecoveryPlacement {
    pub fn require_durability(&self, media: HostedDurability) -> Result<()> {
        if self.durability == Some(media) { Ok(()) } else { Err(conflict()) }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct HostedGenesis {
    pub(in crate::multi) journal: Uuid,
    #[serde(with = "genesis_text")]
    pub(in crate::multi) genesis: Genesis,
}

impl HostedGenesis {
    pub(in crate::multi) fn incarnation(&self) -> Uuid {
        Uuid::from_u128(self.genesis.stream_id().0)
    }

    pub(in crate::multi) fn matches(&self, journal: Uuid, stream: StreamId) -> bool {
        self.journal == journal && self.genesis.stream_id() == stream
    }
}

impl State {
    pub(super) fn initial_application(&self) -> Option<&HostedGenesis> {
        Some(&self.hosted.as_ref()?.application.as_ref()?.stream)
    }

    pub(super) fn initial_durability(&self) -> Option<HostedDurability> {
        if self.binding.revision != 1 { return None; }
        Some(self.hosted.as_ref()?.application.as_ref()?.durability)
    }

    pub(super) fn current_durability(&self) -> Option<HostedDurability> {
        match &self.publication {
            Some(published) => published.recovery.durability,
            None => self.initial_durability(),
        }
    }

    pub(super) fn hosted_reservation(&self, installation: Uuid, org: &str) -> Result<&HostedReservation> {
        self.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref())
            .filter(|reservation| reservation.installation == installation && reservation.org == org)
            .ok_or_else(conflict)
    }

    pub(super) fn valid_hosted_installation(&self) -> bool {
        let Some(hosted) = &self.hosted else { return true };
        if hosted.cell.is_nil() || hosted.deployment.is_nil() {
            return false;
        }
        if hosted.reservation.as_ref().is_some_and(|reservation| {
            hosted.application.is_none()
                || reservation.org.is_empty()
                || reservation.installation != hosted.deployment
        }) {
            return false;
        }
        let Some(application) = &hosted.application else {
            return self.binding == (Binding { incarnation: hosted.deployment, revision: 1 })
                && self.retirement.is_some() && self.floor.is_none();
        };
        let stream = &application.stream;
        application.durability.valid() && !stream.journal.is_nil() && stream.genesis.stream_id().0 != 0
            && (self.binding.revision != 1 || (self.binding.incarnation == stream.incarnation()
                && self.floor.as_ref().is_none_or(|floor| stream.matches(floor.source.journal, floor.source.stream))))
    }

    pub(super) fn commissioned_hosted_application(
        &self, incarnation: Uuid, cell: Uuid, journal: &JournalTrustAnchor,
    ) -> Result<ServingApplication> {
        if self.binding.incarnation != incarnation || self.custody_cell() != Some(cell) {
            return Err(conflict());
        }
        self.selected_application(journal)?.ok_or_else(conflict)
    }
}

impl ActivationAuthority {
    pub async fn plan_funded_placement(
        &self, name: &str, binding: Binding, application: &StreamJournal, plan: super::FundingPlan,
    ) -> Result<()> {
        self.access.require_operator()?;
        self.require_independent_application(name, application.anchor())?;
        if application.funding_authority() == plan.administrator { return Err(conflict()); }
        let selected = self.serving_application(name, application.anchor()).await?.ok_or_else(conflict)?;
        if selected.binding != binding { return Err(conflict()); }
        application.verified_failure_domains(selected.stream).await.map_err(journal_error)?;
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.require(binding)?;
            let selected = state.selected_application(application.anchor())?.ok_or_else(conflict)?;
            if !plan.valid_for(state) || selected.handoff_fence.is_some() || !self.can_commission_funding(state)
                || state.funding_authority.is_some_and(|administrator| administrator != plan.administrator)
                || state.funded_placement.is_some_and(|placement| placement != plan.placement)
                || state.funding_plan.is_some_and(|previous| previous != plan)
            {
                return Err(conflict());
            }
            if state.funded_placement == Some(plan.placement) || state.funding_plan == Some(plan) { return Ok(None); }
            let mut next = state.clone();
            next.funding_plan = Some(plan);
            Ok(Some(next))
        }).await.map(drop)
    }

    pub async fn planned_funding(&self, name: &str, expected: Binding) -> Result<Option<super::FundingPlan>> {
        let (at, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        state.require(expected)?;
        if state.funding_plan.is_some() { self.control_proof(name, self.control_stream(name)?, at, &bytes).await?; }
        Ok(state.funding_plan)
    }

    fn can_commission_funding(&self, state: &State) -> bool {
        !state.grants_closed && state.prepared_move.is_none() && state.recovery.is_none()
            && state.retirement.is_none() && state.prepared_wake.is_none() && !state.placement_is_unassigned()
            && state.serving_cell() == self.serving_cell
            && state.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref()).is_some()
    }

    /// Certifies that the selected application uses a separately authenticated funding authority.
    pub async fn commission_writer_funding(
        &self, name: &str, binding: Binding, application: &StreamJournal, funding_authority: [u8; 32],
    ) -> Result<()> {
        self.certify_writer_funding(name, binding, application, funding_authority, None).await
    }

    pub async fn commission_funded_placement(
        &self, name: &str, binding: Binding, application: &StreamJournal, funding_authority: [u8; 32],
        placement: super::FundedPlacement,
    ) -> Result<()> {
        self.certify_writer_funding(name, binding, application, funding_authority, Some(placement)).await
    }

    async fn certify_writer_funding(
        &self, name: &str, binding: Binding, application: &StreamJournal, funding_authority: [u8; 32],
        placement: Option<super::FundedPlacement>,
    ) -> Result<()> {
        self.access.require_operator()?;
        self.require_independent_application(name, application.anchor())?;
        if funding_authority == application.funding_authority() {
            return Err(conflict());
        }
        let (_, observed) = self.read(name).await?;
        let observed = observed.ok_or_else(unavailable)?;
        observed.require(binding)?;
        let selected = observed.selected_application(application.anchor())?.ok_or_else(conflict)?;
        if let Some(placement) = placement {
            if selected.handoff_fence.is_some() || observed.funded_placement != Some(placement)
                && observed.funding_plan != Some(super::FundingPlan { placement, administrator: funding_authority })
            {
                return Err(conflict());
            }
            application.verified_failure_domains(selected.stream).await.map_err(journal_error)?;
        }
        let expected = placement.map(|placement| placement.roster(self.identity, name, binding, selected.stream, funding_authority)).transpose()?;
        let grant = application.verified_writer_grant(selected.stream).await.map_err(journal_error)?
            .filter(|grant| grant.pause.is_none() && grant.holder.is_some()
                && placement.is_none_or(|placement| observed.funded_placement == Some(placement)
                    || grant.holder == Some(placement.primary.proposer)
                    || observed.funding_plan == Some(super::FundingPlan { administrator: funding_authority, placement })
                        && grant.holder == Some(placement.standby.proposer))
                && grant.roster.is_some_and(|roster| roster.authority() == funding_authority && expected.is_none_or(|expected| expected == roster)))
            .ok_or_else(conflict)?;
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.require(binding)?;
            let selected_now = state.selected_application(application.anchor())?.ok_or_else(conflict)?;
            if selected_now.stream != selected.stream || placement.is_some() && selected_now.handoff_fence.is_some()
                || !self.can_commission_funding(state)
            {
                return Err(conflict());
            }
            if state.funding_authority.is_some_and(|previous| previous != funding_authority)
                || state.funded_placement.zip(placement).is_some_and(|(previous, requested)| previous != requested)
                || state.funding_plan.is_some_and(|plan| plan.administrator != funding_authority
                    || Some(plan.placement) != placement)
            {
                return Err(conflict());
            }
            if state.funding_authority == Some(funding_authority) && placement.is_none_or(|placement| state.funded_placement == Some(placement)) {
                return Ok(None);
            }
            let mut next = state.clone();
            next.funding_authority = Some(funding_authority);
            next.funded_placement = placement.or(state.funded_placement);
            next.funding_plan = None;
            if next.funded_placement.is_some_and(|placement| !placement.valid_for(&next)) { return Err(conflict()); }
            next.funding_order = next.funding_order.max(grant.admission_order);
            Ok(Some(next))
        }).await.map(drop)
    }

    pub fn require_hosted_authority(
        &self, identity: Uuid, connection: [u8; 32], cell: Option<Uuid>,
    ) -> Result<()> {
        if self.identity != identity || self.connection_digest()? != connection
            || self.serving_cell.is_none() || cell.is_some_and(|cell| self.serving_cell != Some(cell))
        {
            return Err(conflict());
        }
        Ok(())
    }

    pub async fn prepare_hosted_application(
        &self, name: &str, deployment: Uuid, application: &StreamJournal, durability: HostedDurability,
    ) -> Result<HostedPreparation> {
        self.prepare_hosted(name, deployment, application, durability, None, None).await
    }

    pub async fn prepare_reserved_hosted_application(
        &self, name: &str, application: &StreamJournal, durability: HostedDurability, reservation: HostedReservation,
    ) -> Result<HostedPreparation> {
        if reservation.org.is_empty() {
            return Err(conflict());
        }
        self.prepare_hosted(name, reservation.installation, application, durability, Some(reservation), None).await
    }

    pub(super) async fn prepare_hosted(
        &self, name: &str, deployment: Uuid, application: &StreamJournal, durability: HostedDurability,
        reservation: Option<HostedReservation>, archive: Option<super::AliasArchivePlan>,
    ) -> Result<HostedPreparation> {
        self.access.require_operator()?;
        let cell = self.serving_cell.ok_or_else(configuration)?;
        if deployment.is_nil() {
            return Err(conflict());
        }
        self.require_independent_application(name, application.anchor())?;
        durability.require_anchor(application.anchor())?;
        let journal = application.anchor().journal().0;
        let prepared = |state: &State| {
            self.require_hosted_installation(state, deployment)?;
            if let Some(archive) = archive {
                if state.alias_archive.is_none_or(|record| record.plan != archive) { return Err(conflict()); }
            } else if state.grants_closed {
                return Err(conflict());
            }
            let candidate = state.hosted.as_ref().filter(|hosted| hosted.reservation == reservation)
                .and_then(|hosted| hosted.application.as_ref())
                .filter(|candidate| candidate.stream.journal == journal && candidate.durability == durability)
                .ok_or_else(conflict)?;
            Ok(if state.floor.is_some() {
                HostedPreparation::Commissioned
            } else {
                HostedPreparation::NeedsCommissioning(candidate.stream.genesis.clone())
            })
        };
        if let (_, Some(state)) = self.read(name).await? {
            return prepared(&state);
        }

        let candidate = HostedGenesis { journal, genesis: application.genesis().await.map_err(journal_error)? };
        self.ensure_control_stream(name).await?;
        let mut initial = State::initial(candidate.incarnation(), Some(HostedInstallation {
            deployment,
            cell,
            application: Some(HostedApplication { stream: candidate, durability }),
            reservation: reservation.clone(),
        }));
        if let Some(plan) = archive {
            initial.alias_archive = Some(super::alias_archive::AliasArchive { plan, published: None });
            initial.grants_closed = true;
        }
        let recorded = self.change(name, |state| match state {
            None => Ok(Some(initial.clone())),
            Some(state) => prepared(state).map(|_| None),
        }).await?;
        prepared(&recorded)
    }

    /// Reads the verified open binding of a regional installation from its control quorum.
    pub async fn active_hosted_binding(&self, name: &str, installation: Uuid, org: &str) -> Result<Option<HostedActiveBinding>> {
        self.verified_hosted_binding(name, installation, Some(org)).await
    }

    /// Resolves an exact deployment for the trusted regional serving endpoint.
    pub async fn resolve_hosted_binding(&self, name: &str, deployment: Uuid) -> Result<Option<HostedActiveBinding>> {
        self.verified_hosted_binding(name, deployment, None).await.map(|binding| {
            binding.filter(|binding| binding.serving_operation.is_none() || binding.ready_writer_epoch.is_some())
        })
    }

    async fn verified_hosted_binding(
        &self, name: &str, deployment: Uuid, org: Option<&str>,
    ) -> Result<Option<HostedActiveBinding>> {
        let (head, record) = self.read_record(name).await?;
        let Some((state, bytes)) = record else { return Ok(None); };
        let reservation = state.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref());
        let Some(reservation) = reservation.filter(|reservation| reservation.installation == deployment
            && org.is_none_or(|org| reservation.org == org))
        else {
            return if org.is_some() { Err(conflict()) } else { Ok(None) };
        };
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        if state.status().grants_closed || state.floor.is_none() && state.signed_installation_anchor().is_none() {
            return Ok(None);
        }
        Ok(Some(HostedActiveBinding {
            binding: state.binding,
            cell: state.serving_cell().ok_or_else(corrupt)?,
            install_attempt: reservation.attempt,
            serving_epoch: state.serving_epoch(),
            serving_operation: state.serving_operation(),
            ready_writer_epoch: state.placement.and_then(super::placement::Placement::first_writer_epoch),
            recovery_operation: state.publication.map(|publication| publication.operation),
        }))
    }

    /// Verifies the recovery operation and its destination selection against the control quorum.
    pub async fn hosted_recovery_placement(
        &self, name: &str, installation: Uuid, org: &str, order: HostedRecoveryOrder,
    ) -> Result<HostedRecoveryPlacement> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        let reservation = state.hosted_reservation(installation, org)?.clone();
        let (published, durability, standby_reserved) = if state.binding == order.predecessor {
            let Some(recovery) = state.recovery else { return Err(unavailable()); };
            if recovery.intent.operation != order || recovery.intent.destination_cell != Some(cell) {
                return Err(conflict());
            }
            if (!state.grants_closed && recovery.intent.loss_policy != LossPolicy::Lossless) || state.retirement.is_some() {
                return Err(unavailable());
            }
            (None, state.recovery_target.as_ref().map(|target| target.durability), recovery.standby_reserved)
        } else {
            let publication = state.publication.as_ref().ok_or_else(conflict)?;
            if publication.operation != order.operation_id || publication.predecessor != order.predecessor
                || publication.destination_cell != Some(cell) || state.grants_closed
            {
                return Err(conflict());
            }
            (Some(state.binding), Some(state.current_durability().ok_or_else(corrupt)?), true)
        };
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        let selection = if let Some(media) = durability {
            let (at, selected) = self.selected_recovery_target_at(name, order, Some(cell), head).await?.ok_or_else(corrupt)?;
            if selected.durability != media { return Err(corrupt()); }
            Some(NonZeroU64::new(at.0).ok_or_else(corrupt)?)
        } else {
            None
        };
        Ok(HostedRecoveryPlacement { reservation, selection, standby_reserved, published, durability })
    }

    pub async fn require_recovery_warm(
        &self, name: &str, reservation: &HostedReservation, order: HostedRecoveryOrder,
        selection: NonZeroU64, candidate: Uuid, media: HostedDurability,
    ) -> Result<()> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        let pending = state.pending(order)?;
        if state.grants_closed || state.retirement.is_some() || !pending.standby_reserved
            || pending.intent.loss_policy != LossPolicy::Lossless || pending.intent.destination_cell != Some(cell)
            || state.hosted_reservation(reservation.installation, &reservation.org)? != reservation
        {
            return Err(conflict());
        }
        self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
        let (at, target) = self.selected_recovery_target_at(name, order, Some(cell), head).await?.ok_or_else(conflict)?;
        if at.0 != selection.get() || target.incarnation() != candidate || target.durability != media {
            return Err(conflict());
        }
        Ok(())
    }

    #[cfg(any(test, feature = "backup-object-holds"))]
    pub async fn prepare_hosted_recovery_placement(
        &self, name: &str, installation: Uuid, org: &str, order: HostedRecoveryOrder,
        journal: &StreamJournal, media: HostedDurability,
    ) -> Result<HostedRecoveryPlacement> {
        self.require_independent_application(name, journal.anchor())?;
        media.require_anchor(journal.anchor())?;
        let mut placement = self.hosted_recovery_placement(name, installation, org, order).await?;
        if placement.durability.is_none() {
            self.prepare_hosted_destination(name, order, journal, media).await?;
            placement = self.hosted_recovery_placement(name, installation, org, order).await?;
        }
        placement.require_durability(media)?;
        Ok(placement)
    }

    pub async fn record_hosted_standby(
        &self, name: &str, order: HostedRecoveryOrder, placement: &HostedRecoveryPlacement, media: HostedDurability,
    ) -> Result<HostedRecoveryPlacement> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        let HostedReservation { installation, org, .. } = &placement.reservation;
        let exact = |current: &HostedRecoveryPlacement| {
            current.require_durability(media)?;
            if current.selection.is_none() || current.selection != placement.selection || current.reservation != placement.reservation {
                return Err(conflict());
            }
            Ok(())
        };
        let current = self.hosted_recovery_placement(name, *installation, org, order).await?;
        exact(&current)?;
        if current.standby_reserved { return Ok(current); }
        let recorded = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let mut pending = state.pending(order)?;
            if pending.intent.destination_cell != Some(cell) || state.retirement.is_some()
                || state.hosted_reservation(*installation, org)? != &placement.reservation
                || state.recovery_target.as_ref().is_none_or(|target| target.durability != media)
            {
                return Err(conflict());
            }
            if pending.standby_reserved { return Ok(None); }
            pending.standby_reserved = true;
            let mut next = state.clone();
            next.recovery = Some(pending);
            Ok(Some(next))
        }).await;
        let confirmed = self.hosted_recovery_placement(name, *installation, org, order).await?;
        exact(&confirmed)?;
        if !confirmed.standby_reserved { recorded?; return Err(conflict()); }
        Ok(confirmed)
    }

    pub async fn abandoned_hosted_recovery_placement(
        &self, name: &str, installation: Uuid, org: &str, order: HostedRecoveryOrder,
    ) -> Result<Option<HostedRecoveryPlacement>> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        let (head, state) = self.read(name).await?;
        let reservation = state.ok_or_else(unavailable)?.hosted_reservation(installation, org)?.clone();
        if !self.recovery_was_superseded(name, order, head).await? { return Err(conflict()); }
        self.selected_recovery_target_at(name, order, Some(cell), head).await?.map(|(at, target)| {
            Ok(HostedRecoveryPlacement {
                reservation, selection: Some(NonZeroU64::new(at.0).ok_or_else(corrupt)?),
                durability: Some(target.durability), standby_reserved: false, published: None,
            })
        }).transpose()
    }

    pub(super) async fn abandoned_candidate(
        &self, name: &str, order: HostedRecoveryOrder, cell: Uuid,
    ) -> Result<Option<Uuid>> {
        let (head, state) = self.read(name).await?;
        if state.ok_or_else(unavailable)?.hosted.is_none()
            || !self.recovery_was_superseded(name, order, head).await?
        {
            return Err(conflict());
        }
        Ok(self.selected_recovery_target_at(name, order, Some(cell), head).await?
            .map(|(_, target)| target.incarnation()))
    }

    pub(super) fn require_hosted_installation(&self, state: &State, deployment: Uuid) -> Result<()> {
        let cell = self.serving_cell.ok_or_else(configuration)?;
        if state.binding.revision != 1 || state.hosted.as_ref().is_none_or(|installation| {
            installation.cell != cell || installation.deployment != deployment
        }) {
            return Err(conflict());
        }
        Ok(())
    }

    pub(super) fn require_independent_application(&self, name: &str, application: &JournalTrustAnchor) -> Result<()> {
        if !self.control_anchor(name).ok_or_else(unavailable)?.independent_of(application) {
            return Err(conflict());
        }
        Ok(())
    }

    pub(in crate::multi) async fn commissioned_hosted_application(
        &self, name: &str, incarnation: Uuid, cell: Uuid, application: &JournalTrustAnchor,
    ) -> Result<ServingApplication> {
        self.require_independent_application(name, application)?;
        let (head, record) = self.read_record(name).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        if state.binding.incarnation == incarnation {
            let selected = state.commissioned_hosted_application(incarnation, cell, application)?;
            if selected.portable_pages {
                self.control_proof(name, self.control_stream(name)?, head, &bytes).await?;
            }
            return Ok(selected);
        }
        self.archived_hosted_application(name, incarnation, cell, application, head).await
    }

    #[cfg(all(test, unix, feature = "backup-object-holds"))]
    pub(in crate::multi) async fn hosted_operator_fixture(
        control: &JournalFile, identity: Uuid, cell: Uuid,
    ) -> Result<Arc<Self>> {
        let mut authority = Self::connect(control, identity, Access::Operator).await?;
        Arc::get_mut(&mut authority).unwrap().serving_cell = Some(cell);
        Ok(authority)
    }

    #[cfg(all(test, unix, feature = "backup-object-holds"))]
    pub(in crate::multi) async fn prepare_hosted_fixture(
        control: &JournalFile, identity: Uuid, name: &str, incarnation: Uuid, cell: Uuid,
        application: &StreamJournal,
    ) -> Result<(Arc<Self>, Genesis)> {
        let authority = Self::hosted_operator_fixture(control, identity, cell).await?;
        let HostedPreparation::NeedsCommissioning(genesis) = authority.prepare_hosted_application(
            name, incarnation, application, HostedDurability::fixture(application.anchor()),
        ).await?
        else { return Err(conflict()); };
        Ok((authority, genesis))
    }
}

mod genesis_text {
    use rtdb_stream_journal::{Genesis, text};
    use serde::{Deserialize, Deserializer, Serializer, de};

    pub(super) fn serialize<S: Serializer>(genesis: &Genesis, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&text::genesis_to_text(genesis))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Genesis, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        text::genesis_from_text(&encoded).ok_or_else(|| de::Error::custom("invalid hosted application genesis"))
    }
}
