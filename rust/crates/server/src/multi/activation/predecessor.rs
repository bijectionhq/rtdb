use rtdb_db::RetirementReadback;
use rtdb_stream_journal::StreamJournal;

use super::*;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HostedPredecessorHandoff {
    pub operation_id: Uuid,
    pub predecessor: Binding,
    pub successor: Binding,
    pub destination_cell: Uuid,
}

impl HostedPredecessorHandoff {
    fn valid(self, source: Uuid) -> bool {
        !self.operation_id.is_nil() && !source.is_nil() && !self.destination_cell.is_nil()
            && source != self.destination_cell && !self.predecessor.incarnation.is_nil()
            && !self.successor.incarnation.is_nil() && self.predecessor.incarnation != self.successor.incarnation
            && self.predecessor.revision != 0 && self.predecessor.revision.checked_add(1) == Some(self.successor.revision)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HostedPredecessorPlacement {
    pub install_attempt: NonZeroU64,
    pub wake: Option<HostedWakeOrder>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorDisposalPlan {
    pub cut: SignedApplicationCut,
    pub generation: u64,
}

impl PredecessorDisposalPlan {
    fn from_readback(readback: RetirementReadback) -> Result<Self> {
        let cut = readback.cut();
        let generation = readback.generation();
        if generation.database.as_u128() != cut.stream.0 {
            return Err(conflict());
        }
        Ok(Self { cut, generation: generation.number })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorRetirement {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_release: Option<[u8; 32]>,
    pub handoff: HostedPredecessorHandoff,
    pub install_attempt: NonZeroU64,
    restored: SignedApplicationCut,
    sealed: bool,
    pub plan: Option<PredecessorDisposalPlan>,
    pub receipt: Option<[u8; 32]>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PredecessorRetirementRecord {
    pub(super) source: Uuid,
    pub(super) retirement: PredecessorRetirement,
}

/// Authority for one exact, independently backed predecessor, reconstructed
/// from the signed publication without opening the historical cell directory.
pub struct PoolPredecessor {
    name: String,
    deployment: Uuid,
    org: String,
    source: Uuid,
    release: [u8; 32],
    retirement: PredecessorRetirement,
}

impl PoolPredecessor {
    pub fn custody_origin(&self) -> Uuid { self.source }
    pub fn retirement(&self) -> PredecessorRetirement { self.retirement }
}

impl PredecessorRetirement {
    fn contains(self, cut: SignedApplicationCut) -> bool {
        cut.valid() && cut.journal == self.restored.journal && cut.stream == self.restored.stream
            && if self.sealed || cut.through == self.restored.through {
                cut == self.restored
            } else {
                cut.through > self.restored.through
            }
    }
}

impl State {
    pub(super) fn valid_predecessor_retirement(&self) -> bool {
        self.predecessor_retirement.is_none_or(|PredecessorRetirementRecord { source, retirement }| {
            self.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref())
                .is_some_and(|reservation| reservation.attempt == retirement.install_attempt)
                && self.custody == Custody::Hosted
                && retirement.handoff.valid(source) && retirement.restored.valid()
                && retirement.pool_release.is_none_or(|release| release != [0; 32] && retirement.sealed)
                && retirement.handoff.predecessor.incarnation.as_u128() == retirement.restored.stream.0
                && retirement.handoff.successor.revision <= self.binding.revision
                && (retirement.handoff.successor.revision < self.binding.revision || retirement.handoff.successor == self.binding)
                && self.custody_cell() != Some(source)
                && self.serving_cell() != Some(source)
                && self.recovery.is_none_or(|pending| pending.intent.destination_cell != Some(source))
                && retirement.plan.is_none_or(|plan| plan.generation > 0 && retirement.contains(plan.cut))
                && retirement.receipt.is_none_or(|digest| digest != [0; 32] && retirement.plan.is_some())
        })
    }
}

impl ActivationAuthority {
    pub async fn recovered_source_placement(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff,
        journal: &JournalTrustAnchor, media: HostedDurability,
    ) -> Result<HostedPredecessorPlacement> {
        let source = self.serving_cell.ok_or_else(configuration)?;
        self.require_independent_application(name, journal)?;
        if !order.valid(source) { return Err(conflict()); }
        let (head, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let install_attempt = state.hosted_reservation(deployment, org)?.attempt;
        let (_, publication, predecessor) = self.verified_handoff(name, order, head).await?;
        if !publication.predecessor_was_sealed() || predecessor.serving_cell() != Some(source)
            || predecessor.current_durability() != Some(media)
        {
            return Err(conflict());
        }
        let selected = predecessor.selected_application(journal)?.ok_or_else(conflict)?;
        require_restored_prefix(selected, publication.signed_segment.source, order.predecessor, journal.journal().0)?;
        let wake = match predecessor.placement {
            Some(placement::Placement::Assigned { wake, .. }) => Some(wake),
            None if predecessor.custody_cell() == Some(source) => None,
            _ => return Err(corrupt()),
        };
        Ok(HostedPredecessorPlacement { install_attempt, wake })
    }

    /// Commits the permanent exclusion of the predecessor's residence from later recovery.
    pub async fn schedule_predecessor_retirement(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, application: &StreamJournal,
    ) -> Result<()> {
        self.access.require_operator()?;
        let source = self.serving_cell.ok_or_else(configuration)?;
        self.require_independent_application(name, application.anchor())?;
        if !order.valid(source) { return Err(conflict()); }
        let (head, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let install_attempt = state.hosted_reservation(deployment, org)?.attempt;
        let observed_binding = state.binding;
        if let Some((_, retirement, _)) = self.indexed_predecessor_retirement(name, source, head).await? {
            if retirement.handoff != order || retirement.pool_release.is_some() || retirement.restored.journal != application.anchor().journal().0 {
                return Err(conflict());
            }
            return Ok(());
        }
        let (at, publication, predecessor) = self.verified_handoff(name, order, head).await?;
        let selected = predecessor.commissioned_hosted_application(order.predecessor.incarnation, source, application.anchor())?;
        let restored = publication.signed_segment.source;
        require_restored_prefix(selected, restored, order.predecessor, application.anchor().journal().0)?;
        let retirement = PredecessorRetirement {
            pool_release: None, handoff: order, install_attempt, restored, sealed: publication.predecessor_was_sealed(), plan: None, receipt: None,
        };
        self.record_predecessor_retirement(name, deployment, org, source, observed_binding, at, retirement).await
    }

    pub async fn prepare_pool_predecessor(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff,
        application: &StreamJournal, media: HostedDurability, release: [u8; 32],
    ) -> Result<PoolPredecessor> {
        self.access.require_operator()?;
        if self.serving_cell.is_some() || release == [0; 32] { return Err(configuration()); }
        self.require_independent_application(name, application.anchor())?;
        media.require_anchor(application.anchor())?;
        let (head, state) = self.read(name).await?;
        let state = state.ok_or_else(unavailable)?;
        let install_attempt = state.hosted_reservation(deployment, org)?.attempt;
        let (at, publication, predecessor) = self.verified_handoff(name, order, head).await?;
        let source = predecessor.custody_cell().ok_or_else(conflict)?;
        if !order.valid(source) || !publication.predecessor_was_sealed() || predecessor.current_durability() != Some(media) {
            return Err(conflict());
        }
        let selected = predecessor.commissioned_hosted_application(order.predecessor.incarnation, source, application.anchor())?;
        let restored = publication.signed_segment.source;
        require_restored_prefix(selected, restored, order.predecessor, application.anchor().journal().0)?;
        let pending = PredecessorRetirement { pool_release: Some(release), handoff: order, install_attempt, restored,
            sealed: true, plan: None, receipt: None };
        self.record_predecessor_retirement(name, deployment, org, source, state.binding, at, pending).await?;
        let retirement = self.read_predecessor_retirement(name, deployment, org, source).await?
            .filter(|retirement| retirement.handoff == order && retirement.pool_release == Some(release)).ok_or_else(conflict)?;
        Ok(PoolPredecessor { name: name.into(), deployment, org: org.into(), source, release, retirement })
    }

    async fn record_predecessor_retirement(
        &self, name: &str, deployment: Uuid, org: &str, source: Uuid, observed_binding: Binding,
        at: Lsn, retirement: PredecessorRetirement,
    ) -> Result<()> {
        let order = retirement.handoff;
        let read = TransitionRead::Predecessor { cell: source, publication: Some(at) };
        self.change_with_preparation(name, read, |state, existing| {
            let state = state.ok_or_else(unavailable)?;
            state.hosted_reservation(deployment, org)?;
            if let Some(existing) = existing {
                return (existing.handoff == order && existing.restored == retirement.restored && existing.pool_release == retirement.pool_release).then_some(None).ok_or_else(conflict);
            }
            if state.binding != observed_binding { return Err(unavailable()); }
            if state.binding.revision < order.successor.revision || state.custody_cell() == Some(source)
                || state.serving_cell() == Some(source)
                || state.recovery.is_some_and(|pending| pending.intent.destination_cell == Some(source))
            {
                return Err(conflict());
            }
            let mut next = state.clone();
            next.predecessor_retirement = Some(PredecessorRetirementRecord { source, retirement });
            Ok(Some(next))
        }, |_| Ok(None)).await.map(drop)
    }

    async fn verified_handoff(
        &self, name: &str, order: HostedPredecessorHandoff, head: Lsn,
    ) -> Result<(Lsn, Publication, State)> {
        let (stream, at, state, bytes) = self.publication_record(name, order.predecessor).await?.ok_or_else(unavailable)?;
        let publication = state.publication.ok_or_else(corrupt)?;
        if at > head || publication.operation != order.operation_id || publication.signed_segment.successor != order.successor
            || publication.destination_cell != Some(order.destination_cell) || !publication.has_hosted_custody()
        {
            return Err(conflict());
        }
        self.control_proof(name, stream, at, &bytes).await?;
        let predecessor_at = Lsn(at.0.checked_sub(1).filter(|position| *position > 0).ok_or_else(corrupt)?);
        let (predecessor, bytes) = self.record_at(name, stream, predecessor_at, head).await?;
        predecessor.require(order.predecessor)?;
        self.control_proof(name, stream, predecessor_at, &bytes).await?;
        Ok((at, publication, predecessor))
    }

    pub async fn predecessor_retirement(&self, name: &str, deployment: Uuid, org: &str, application: &StreamJournal) -> Result<Option<PredecessorRetirement>> {
        let source = self.serving_cell.ok_or_else(configuration)?;
        let retirement = self.read_predecessor_retirement(name, deployment, org, source).await?
            .filter(|retirement| retirement.pool_release.is_none());
        if let Some(retirement) = retirement {
            self.require_independent_application(name, application.anchor())?;
            if retirement.restored.journal != application.anchor().journal().0 { return Err(conflict()); }
        }
        Ok(retirement)
    }

    pub async fn inspect_predecessor_receipt(
        &self, name: &str, deployment: Uuid, org: &str, source: Uuid, order: HostedPredecessorHandoff,
    ) -> Result<Option<[u8; 32]>> {
        if !order.valid(source) { return Err(conflict()); }
        let Some(retirement) = self.read_predecessor_retirement(name, deployment, org, source).await? else { return Ok(None); };
        if retirement.handoff != order { return Err(conflict()); }
        Ok(retirement.receipt)
    }

    async fn read_predecessor_retirement(&self, name: &str, deployment: Uuid, org: &str, source: Uuid) -> Result<Option<PredecessorRetirement>> {
        let (head, state) = self.read(name).await?;
        let Some(state) = state.filter(|state| !state.history.is_empty()) else { return Ok(None); };
        let Some((position, retirement, bytes)) = self.indexed_predecessor_retirement(name, source, head).await? else { return Ok(None); };
        state.hosted_reservation(deployment, org)?;
        self.control_proof(name, self.control_stream(name)?, position, &bytes).await?;
        Ok(Some(retirement))
    }

    pub async fn close_predecessor_stream(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, application: &StreamJournal,
    ) -> Result<SignedApplicationCut> {
        self.access.require_operator()?;
        let retirement = self.predecessor_retirement(name, deployment, org, application).await?.ok_or_else(conflict)?;
        if retirement.handoff != order || retirement.receipt.is_some() { return Err(conflict()); }
        if let Some(plan) = retirement.plan { return Ok(plan.cut); }
        let terminal = self.close_application_stream(application, retirement.restored).await?;
        if !retirement.contains(terminal) { return Err(conflict()); }
        Ok(terminal)
    }

    pub async fn seal_pool_predecessor(&self, source: &PoolPredecessor, application: &StreamJournal) -> Result<SignedApplicationCut> {
        let retirement = source.retirement;
        if retirement.restored.journal != application.anchor().journal().0 || retirement.receipt.is_some() { return Err(conflict()); }
        if let Some(plan) = retirement.plan { return Ok(plan.cut); }
        let cut = self.close_application_stream(application, retirement.restored).await?;
        if !retirement.contains(cut) { return Err(conflict()); }
        Ok(cut)
    }

    pub async fn authorize_predecessor_disposal(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, readback: RetirementReadback,
    ) -> Result<PredecessorDisposalPlan> {
        let plan = PredecessorDisposalPlan::from_readback(readback)?;
        self.store_predecessor_disposal(name, deployment, org, order, plan).await?;
        Ok(plan)
    }

    pub(super) async fn store_predecessor_disposal(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, plan: PredecessorDisposalPlan,
    ) -> Result<()> {
        let source = self.serving_cell.ok_or_else(configuration)?;
        self.update_predecessor_retirement(name, deployment, org, source, None, order, |current| with_plan(current, plan)).await
    }

    pub async fn authorize_pool_predecessor_disposal(&self, source: &PoolPredecessor, readback: RetirementReadback) -> Result<PredecessorDisposalPlan> {
        let plan = PredecessorDisposalPlan::from_readback(readback)?;
        self.store_pool_predecessor_disposal(source, plan).await?;
        Ok(plan)
    }

    pub(super) async fn store_pool_predecessor_disposal(&self, source: &PoolPredecessor, plan: PredecessorDisposalPlan) -> Result<()> {
        self.update_predecessor_retirement(&source.name, source.deployment, &source.org, source.source, Some(source.release),
            source.retirement.handoff, |current| with_plan(current, plan)).await
    }

    pub async fn publish_predecessor_receipt(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, digest: [u8; 32],
    ) -> Result<()> {
        let source = self.serving_cell.ok_or_else(configuration)?;
        self.update_predecessor_retirement(name, deployment, org, source, None, order, |current| with_receipt(current, digest)).await
    }

    pub async fn publish_pool_predecessor_receipt(&self, source: &PoolPredecessor, digest: [u8; 32]) -> Result<()> {
        self.update_predecessor_retirement(&source.name, source.deployment, &source.org, source.source, Some(source.release),
            source.retirement.handoff, |current| with_receipt(current, digest)).await
    }

    async fn update_predecessor_retirement(
        &self, name: &str, deployment: Uuid, org: &str, source: Uuid, release: Option<[u8; 32]>,
        order: HostedPredecessorHandoff, update: impl Fn(PredecessorRetirement) -> Result<PredecessorRetirement>,
    ) -> Result<()> {
        let read = TransitionRead::Predecessor { cell: source, publication: None };
        self.change_with_preparation(name, read, |state, current| {
            let state = state.ok_or_else(unavailable)?;
            state.hosted_reservation(deployment, org)?;
            let current = current.filter(|retirement| retirement.handoff == order && retirement.pool_release == release).ok_or_else(conflict)?;
            let updated = update(current)?;
            if updated == current { return Ok(None); }
            let mut next = state.clone();
            next.predecessor_retirement = Some(PredecessorRetirementRecord { source, retirement: updated });
            Ok(Some(next))
        }, |_| Ok(None)).await.map(drop)
    }
}

fn with_plan(mut current: PredecessorRetirement, plan: PredecessorDisposalPlan) -> Result<PredecessorRetirement> {
    if plan.generation == 0 || !current.contains(plan.cut) || current.plan.is_some_and(|prior| prior != plan) {
        return Err(conflict());
    }
    current.plan = Some(plan);
    Ok(current)
}

fn with_receipt(mut current: PredecessorRetirement, digest: [u8; 32]) -> Result<PredecessorRetirement> {
    if digest == [0; 32] || current.plan.is_none() || current.receipt.is_some_and(|prior| prior != digest) {
        return Err(conflict());
    }
    current.receipt = Some(digest);
    Ok(current)
}

fn require_restored_prefix(selected: ServingApplication, restored: SignedApplicationCut, predecessor: Binding, journal: Uuid) -> Result<()> {
    if selected.binding != predecessor || selected.stream != restored.stream || restored.journal != journal
        || restored.stream.0 != predecessor.incarnation.as_u128() || restored.through < selected.minimum_head
    {
        return Err(conflict());
    }
    Ok(())
}
