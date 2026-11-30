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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorDisposalPlan {
    pub cut: SignedApplicationCut,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorRetirement {
    pub handoff: HostedPredecessorHandoff,
    pub install_attempt: NonZeroU64,
    restored: SignedApplicationCut,
    sealed: bool,
    pub plan: Option<PredecessorDisposalPlan>,
    pub receipt: Option<[u8; 32]>,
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
    pub(super) fn valid_predecessor_retirements(&self) -> bool {
        self.predecessor_retirements.iter().all(|(&cell, retirement)| {
            self.hosted.as_ref().and_then(|hosted| hosted.reservation.as_ref())
                .is_some_and(|reservation| reservation.attempt == retirement.install_attempt)
                && self.custody == Custody::Hosted
                && retirement.handoff.valid(cell) && retirement.restored.valid()
                && retirement.handoff.predecessor.incarnation.as_u128() == retirement.restored.stream.0
                && retirement.handoff.successor.revision <= self.binding.revision
                && (retirement.handoff.successor.revision < self.binding.revision || retirement.handoff.successor == self.binding)
                && self.destination_cell() != Some(cell)
                && self.recovery.is_none_or(|pending| pending.intent.destination_cell != Some(cell))
                && retirement.plan.is_none_or(|plan| plan.generation > 0 && retirement.contains(plan.cut))
                && retirement.receipt.is_none_or(|digest| digest != [0; 32] && retirement.plan.is_some())
        })
    }

    fn require_predecessor_retirement(&self, source: Uuid, order: HostedPredecessorHandoff) -> Result<PredecessorRetirement> {
        self.predecessor_retirements.get(&source).copied().filter(|retirement| retirement.handoff == order).ok_or_else(conflict)
    }
}

impl ActivationAuthority {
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
        if let Some(retirement) = state.predecessor_retirements.get(&source) {
            if retirement.handoff != order || retirement.restored.journal != application.anchor().journal().0 {
                return Err(conflict());
            }
            return Ok(());
        }
        let (stream, at, publication, bytes) = self.publication_record(name, order.predecessor).await?.ok_or_else(unavailable)?;
        let publication = publication.publication.ok_or_else(corrupt)?;
        if at > head || publication.operation != order.operation_id || publication.signed_segment.successor != order.successor
            || publication.destination_cell != Some(order.destination_cell) || !publication.has_hosted_custody()
        {
            return Err(conflict());
        }
        self.control_proof(name, stream, at, &bytes).await?;
        let selected = self.archived_hosted_application(name, order.predecessor.incarnation, source, application.anchor(), head).await?;
        let restored = publication.signed_segment.source;
        if selected.binding != order.predecessor || selected.stream != restored.stream
            || restored.journal != application.anchor().journal().0 || restored.stream.0 != order.predecessor.incarnation.as_u128()
        {
            return Err(conflict());
        }
        let mut end = head.0;
        while end > at.0 {
            let from = end.saturating_sub(SCAN_PAGE - 1).max(at.0 + 1);
            for (_, bytes) in self.records(name, stream, from, end).await? {
                let later: State = serde_json::from_slice(&bytes).map_err(|_| corrupt())?;
                self.validate(name, &later)?;
                if later.destination_cell() == Some(source) { return Err(conflict()); }
            }
            end = from - 1;
        }
        let retirement = PredecessorRetirement {
            handoff: order, install_attempt, restored, sealed: publication.predecessor_was_sealed(), plan: None, receipt: None,
        };
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.hosted_reservation(deployment, org)?;
            if let Some(existing) = state.predecessor_retirements.get(&source) {
                return (existing.handoff == order && existing.restored == restored).then_some(None).ok_or_else(conflict);
            }
            if state.binding != observed_binding { return Err(unavailable()); }
            if state.binding.revision < order.successor.revision || state.destination_cell() == Some(source)
                || state.recovery.is_some_and(|pending| pending.intent.destination_cell == Some(source))
            {
                return Err(conflict());
            }
            let mut next = state.clone();
            next.predecessor_retirements.insert(source, retirement);
            Ok(Some(next))
        }).await.map(drop)
    }

    pub async fn predecessor_retirement(&self, name: &str, deployment: Uuid, org: &str, application: &StreamJournal) -> Result<Option<PredecessorRetirement>> {
        let source = self.serving_cell.ok_or_else(configuration)?;
        let retirement = self.read_predecessor_retirement(name, deployment, org, source).await?;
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
        let (head, record) = self.read_record(name).await?;
        let Some((state, bytes)) = record else { return Ok(None); };
        let Some(retirement) = state.predecessor_retirements.get(&source).copied() else { return Ok(None); };
        state.hosted_reservation(deployment, org)?;
        self.control_proof(name, self.control_stream(name).await?, head, &bytes).await?;
        Ok(Some(retirement))
    }

    pub async fn seal_predecessor_retirement(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, application: &StreamJournal,
    ) -> Result<SignedApplicationCut> {
        self.access.require_operator()?;
        let retirement = self.predecessor_retirement(name, deployment, org, application).await?.ok_or_else(conflict)?;
        if retirement.handoff != order || retirement.receipt.is_some() { return Err(conflict()); }
        if let Some(plan) = retirement.plan { return Ok(plan.cut); }
        let terminal = self.seal_application_prefix(application, retirement.restored.stream, Some(retirement.restored)).await?;
        if !retirement.contains(terminal) { return Err(conflict()); }
        Ok(terminal)
    }

    pub async fn authorize_predecessor_disposal(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, plan: PredecessorDisposalPlan,
    ) -> Result<()> {
        self.update_predecessor_retirement(name, deployment, org, order, |mut current| {
            if plan.generation == 0 || !current.contains(plan.cut) || current.plan.is_some_and(|prior| prior != plan) {
                return Err(conflict());
            }
            current.plan = Some(plan);
            Ok(current)
        }).await
    }

    pub async fn publish_predecessor_receipt(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff, digest: [u8; 32],
    ) -> Result<()> {
        self.update_predecessor_retirement(name, deployment, org, order, |mut current| {
            if digest == [0; 32] || current.plan.is_none() || current.receipt.is_some_and(|prior| prior != digest) {
                return Err(conflict());
            }
            current.receipt = Some(digest);
            Ok(current)
        }).await
    }

    async fn update_predecessor_retirement(
        &self, name: &str, deployment: Uuid, org: &str, order: HostedPredecessorHandoff,
        update: impl Fn(PredecessorRetirement) -> Result<PredecessorRetirement>,
    ) -> Result<()> {
        let source = self.serving_cell.ok_or_else(configuration)?;
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.hosted_reservation(deployment, org)?;
            let current = state.require_predecessor_retirement(source, order)?;
            let updated = update(current)?;
            if updated == current { return Ok(None); }
            let mut next = state.clone();
            next.predecessor_retirements.insert(source, updated);
            Ok(Some(next))
        }).await.map(drop)
    }
}
