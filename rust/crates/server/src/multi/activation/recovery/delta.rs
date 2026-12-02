use std::{num::NonZeroU64, time::Instant};

use rtdb_db::PreparedDelta;
use rtdb_lineage::SignedApplicationCut;
use rtdb_stream_journal::{GrantChange, GrantOutcome, Lsn, StreamJournal, WriterGrant};
use rtdb_types::{Anomaly, AnomalyCategory, PhysicalObjectVersion, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::super::{HostedDurability, HostedSourceDrainWork, journal_error};
use super::{ActivationAuthority, HostedRecoverySource, LossPolicy, Operation, SourceFence, State, clock::GrantExpiry, conflict, unavailable};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct PreparedWatermark {
    pub(in crate::multi) cut: SignedApplicationCut,
    pub(in crate::multi) version: PhysicalObjectVersion,
    pub(in crate::multi) bytes: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PreparedMove {
    pub(in crate::multi) watermark: PreparedWatermark,
    pub(in crate::multi) budget: PreparedDelta,
    pub(in crate::multi) admission: Option<SourceAdmission>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    funding_pause: Option<FundingPause>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct FundingPause {
    attempt: Uuid,
    order: NonZeroU64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    resume_order: Option<NonZeroU64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    cancel: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(in crate::multi) enum SourceAdmission {
    Checking { attempt: Uuid, grant_expiry: Option<GrantExpiry>, is_drained: bool },
    Refreshing,
    Reserved(ReservedDelta),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::multi) struct ReservedDelta {
    pub(in crate::multi) cut: SignedApplicationCut,
    pub(in crate::multi) floor: Lsn,
    pub(in crate::multi) usage: PreparedDelta,
    pub(in crate::multi) archive: PhysicalObjectVersion,
    pub(in crate::multi) archive_bytes: usize,
}

impl PreparedMove {
    pub(in crate::multi) fn admission_paused(&self) -> bool {
        matches!(self.admission, Some(SourceAdmission::Checking { .. } | SourceAdmission::Reserved(_)))
    }

    pub(in crate::multi) fn funding_resume_pending(&self) -> bool {
        self.funding_pause.is_some_and(|pause| pause.resume_order.is_some())
    }

    pub(in crate::multi) fn funding_cancellation_pending(&self) -> bool {
        self.funding_pause.is_some_and(|pause| pause.cancel)
    }

    pub(super) fn has_funding_pause(&self) -> bool { self.funding_pause.is_some() }

    pub(super) fn reserved(&self) -> Option<(SignedApplicationCut, Lsn)> {
        match &self.admission {
            Some(SourceAdmission::Reserved(reserved)) => Some((reserved.cut, reserved.floor)),
            _ => None,
        }
    }
}

impl State {
    fn advance_funding_order(&mut self) -> Result<Option<NonZeroU64>> {
        if self.funding_authority.is_none() {
            return Ok(None);
        }
        let next = self.funding_order.checked_add(1).and_then(NonZeroU64::new).ok_or_else(conflict)?;
        self.funding_order = next.get();
        Ok(Some(next))
    }

    pub(super) fn queue_funded_delta_resume(&self, cancel: bool) -> Result<Option<Self>> {
        let Some(pause) = self.prepared_move.as_ref().and_then(|prepared| prepared.funding_pause) else {
            return Ok(None);
        };
        if self.grants_closed { return Err(conflict()); }
        if pause.resume_order.is_some() && (!cancel || pause.cancel) { return Ok(None); }
        let mut next = self.clone();
        let resume_order = match pause.resume_order {
            Some(order) => order,
            None => next.advance_funding_order()?.ok_or_else(conflict)?,
        };
        let prepared = next.prepared_move.as_mut().ok_or_else(conflict)?;
        prepared.funding_pause = Some(FundingPause { resume_order: Some(resume_order), cancel, ..pause });
        prepared.admission = Some(SourceAdmission::Checking { attempt: pause.attempt, grant_expiry: None, is_drained: false });
        Ok(Some(next))
    }

    fn checking_delta(&self, operation: Operation, attempt: Uuid) -> Result<(Option<GrantExpiry>, bool)> {
        self.pending(operation)?;
        match self.prepared_move.as_ref().and_then(|prepared| prepared.admission.as_ref()) {
            Some(SourceAdmission::Checking { attempt: current, grant_expiry, is_drained }) if *current == attempt =>
                Ok((*grant_expiry, *is_drained)),
            _ => Err(conflict()),
        }
    }

    pub(in crate::multi::activation) fn prepared_source_needing_drain(&self, order: Operation, attempt: Uuid) -> Option<HostedRecoverySource> {
        self.pending(order).ok()?.planned?;
        let (_, is_drained) = self.checking_delta(order, attempt).ok()?;
        if is_drained { return None; }
        self.source_residence(order).ok()
    }

    pub(in crate::multi) fn valid_prepared_move(&self) -> bool {
        let Some(prepared) = &self.prepared_move else { return true; };
        let Some(pending) = self.recovery else { return false; };
        let base = prepared.watermark.cut;
        if pending.intent.loss_policy != LossPolicy::Lossless || !base.valid()
            || !valid_budget(prepared.budget) || prepared.watermark.bytes == 0
            || self.custody_cell().zip(pending.intent.destination_cell).is_none_or(|(source, target)| source == target)
            || prepared.admission.is_some() && !pending.standby_reserved
        {
            return false;
        }
        if prepared.funding_pause.is_some_and(|pause| {
            self.funding_authority.is_none() || pause.attempt.is_nil() || pause.order.get() > self.funding_order
                || pause.resume_order.is_some_and(|order| order <= pause.order || order.get() > self.funding_order)
                || pause.cancel && pause.resume_order.is_none()
                || match &prepared.admission {
                    Some(SourceAdmission::Checking { attempt, .. }) => pause.attempt != *attempt,
                    Some(SourceAdmission::Reserved(_)) => pause.resume_order.is_some(),
                    _ => true,
                }
        }) || self.funding_authority.is_some() && prepared.admission_paused() && prepared.funding_pause.is_none() {
            return false;
        }
        match &prepared.admission {
            None | Some(SourceAdmission::Refreshing) => !self.grants_closed,
            Some(SourceAdmission::Checking { attempt, grant_expiry, is_drained }) =>
                !self.grants_closed && !attempt.is_nil() && grant_expiry.is_none_or(GrantExpiry::valid)
                    && (!*is_drained || pending.planned.is_some()),
            Some(SourceAdmission::Reserved(ReservedDelta { cut, floor, usage, archive, archive_bytes })) => cut.valid()
                && *floor != Lsn(0) && *floor <= base.through
                && cut.journal == base.journal && cut.stream == base.stream
                && cut.through.0.checked_sub(base.through.0) == Some(usage.records)
                && prepared.budget.covers(*usage) && usage.objects == 0
                && *archive_bytes > 0 && archive.namespace == prepared.watermark.version.namespace
                && !archive.key.is_empty() && !archive.version.is_empty()
                && pending.target.seal().is_none_or(|seal| seal == *cut),
        }
    }
}

pub(in crate::multi) fn valid_budget(budget: PreparedDelta) -> bool {
    budget.records <= 256 && budget.bytes <= 8 << 20 && budget.objects == 0
}

pub(in crate::multi) fn delta_required() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/recovery-delta-required",
        "Reserve the final prepared delta before freezing the source")
}

impl ActivationAuthority {
    pub async fn prepared_source_draining(
        &self, work: &HostedSourceDrainWork, installation: Uuid, org: &str, media: HostedDurability,
    ) -> Result<bool> {
        let Some(attempt) = work.prepared_attempt else { return Ok(false); };
        if self.serving_cell != Some(work.source.serving_cell) { return Ok(false); }
        let (head, record) = self.read_record(&work.database).await?;
        let (state, bytes) = record.ok_or_else(unavailable)?;
        if state.prepared_source_needing_drain(work.source.order, attempt) != Some(work.source)
            || state.current_durability() != Some(media)
        { return Ok(false); }
        state.hosted_reservation(installation, org)?;
        self.control_proof(&work.database, self.control_stream(&work.database)?, head, &bytes).await?;
        Ok(true)
    }

    pub async fn record_prepared_source_drained(&self, work: &HostedSourceDrainWork, media: HostedDurability) -> Result<()> {
        let attempt = work.prepared_attempt.ok_or_else(conflict)?;
        if self.serving_cell != Some(work.source.serving_cell) { return Err(conflict()); }
        self.change(&work.database, |state| {
            let state = state.ok_or_else(unavailable)?;
            let (grant_expiry, is_drained) = state.checking_delta(work.source.order, attempt)?;
            if state.source_residence(work.source.order)? != work.source || state.current_durability() != Some(media) {
                return Err(conflict());
            }
            if is_drained { return Ok(None); }
            if state.prepared_source_needing_drain(work.source.order, attempt) != Some(work.source) { return Err(conflict()); }
            let mut next = state.clone();
            next.prepared_move.as_mut().ok_or_else(conflict)?.admission =
                Some(SourceAdmission::Checking { attempt, grant_expiry, is_drained: true });
            Ok(Some(next))
        }).await.map(drop)
    }

    pub(in crate::multi) async fn record_prepared_watermark(
        &self, name: &str, operation: Operation, budget: PreparedDelta, watermark: PreparedWatermark,
    ) -> Result<()> {
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let pending = state.pending(operation)?;
            if state.grants_closed || state.ranked.is_some() || !valid_budget(budget)
                || pending.intent.loss_policy != LossPolicy::Lossless
                || pending.planned.is_some_and(|planned| planned.budget != budget)
                || !state.hosted.as_ref().is_some_and(|hosted| hosted.reservation.is_some())
                || state.recovery_target.is_none()
            {
                return Err(conflict());
            }
            if let Some(prepared) = &state.prepared_move {
                if prepared.budget != budget { return Err(conflict()); }
                let base = prepared.watermark.cut;
                let cut = watermark.cut;
                if prepared.watermark == watermark { return Ok(None); }
                if prepared.admission_paused() || cut.journal != base.journal || cut.stream != base.stream
                    || cut.through <= base.through
                {
                    return Err(conflict());
                }
            }
            let mut next = state.clone();
            next.prepared_move = Some(PreparedMove { watermark: watermark.clone(), budget, admission: None, funding_pause: None });
            if !next.valid_prepared_move() { return Err(conflict()); }
            Ok(Some(next))
        }).await.map(drop)
    }

    pub(in crate::multi) async fn begin_delta_reservation(
        &self, name: &str, operation: Operation, watermark: &PreparedWatermark, recheck: bool,
    ) -> Result<SourceAdmission> {
        let attempt = Uuid::new_v4();
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let pending = state.pending(operation)?;
            let prepared = state.prepared_move.as_ref().ok_or_else(delta_required)?;
            if &prepared.watermark != watermark || !pending.standby_reserved { return Err(conflict()); }
            if prepared.admission.is_some() && !(recheck && prepared.admission == Some(SourceAdmission::Refreshing)) {
                return Ok(None);
            }
            if state.grants_closed || state.retirement.is_some() { return Err(conflict()); }
            if pending.planned.is_some_and(|plan| plan.remaining().is_zero()) { return Err(conflict()); }
            let mut next = state.clone();
            let funding_pause = next.advance_funding_order()?.map(|order| FundingPause { attempt, order, resume_order: None, cancel: false });
            let prepared = next.prepared_move.as_mut().ok_or_else(conflict)?;
            prepared.admission = Some(SourceAdmission::Checking { attempt, grant_expiry: None, is_drained: false });
            prepared.funding_pause = funding_pause;
            Ok(Some(next))
        }).await?;
        let admission = state.prepared_move.and_then(|prepared| prepared.admission).ok_or_else(conflict)?;
        if matches!(&admission, SourceAdmission::Checking { attempt: current, .. } if *current == attempt) {
            tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id, "Prepared recovery paused source grants");
        }
        Ok(admission)
    }

    pub(in crate::multi) async fn fence_delta_admission(
        &self, name: &str, operation: Operation, attempt: Uuid, source: &StreamJournal,
    ) -> Result<SignedApplicationCut> {
        let (head, record) = self.read_record(name).await?;
        let (observed, record) = record.ok_or_else(unavailable)?;
        let (expiry, _) = observed.checking_delta(operation, attempt)?;
        let prepared = observed.prepared_move.as_ref().ok_or_else(delta_required)?;
        if let Some(pause) = prepared.funding_pause {
            if pause.resume_order.is_some() {
                return Err(conflict());
            }
            self.require_funded_delta_source(name, &observed, prepared, source)?;
            self.control_proof(name, self.control_stream(name)?, head, &record).await?;
            let command = GrantChange::Pause { order: pause.order.get() };
            apply_funding_admission(source, prepared.watermark.cut.stream, pause.attempt.as_u128(), command,
                |grant| grant.admission_order == pause.order.get() && grant.pause == Some(pause.attempt.as_u128())).await?;
        }
        let observed_at = (self.clock)();
        let started = Instant::now();
        let elapsed = async {
            let expiry = match expiry {
                Some(expiry) => Some(expiry),
                None => self.record_delta_grant_expiry(name, operation, attempt).await?,
            };
            self.wait_for_grant_expiry(name, observed_at, expiry).await
        };
        let (state, evidence) = if observed.pending(operation)?.planned.is_some() {
            let proof = async {
                self.queue_prepared_source_drain(name, operation, attempt).await?;
                self.wait_for_source_state(name, |state| state.checking_delta(operation, attempt).map(|(_, is_drained)| is_drained)).await
            };
            tokio::select! {
                Ok(state) = proof => (state, "source_release"),
                evidence = elapsed => (self.read(name).await?.1.ok_or_else(unavailable)?, evidence?),
            }
        } else {
            let evidence = elapsed.await?;
            (self.read(name).await?.1.ok_or_else(unavailable)?, evidence)
        };
        state.checking_delta(operation, attempt)?;
        tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id, %attempt,
            phase = "drain_prepared_source_grants", elapsed_ms = started.elapsed().as_secs_f64() * 1000.0,
            succeeded = true, evidence, "recovery phase");
        let prepared = state.prepared_move.as_ref().ok_or_else(delta_required)?;
        if prepared.funding_resume_pending() {
            return Err(conflict());
        }
        let base = prepared.watermark.cut;
        if source.anchor().journal().0 != base.journal { return Err(conflict()); }
        let floor = state.floor.map(|floor| floor.source);
        Ok(self.fence_application_prefix(source, base.stream, floor, SourceFence::SettledPrefix).await?.cut)
    }

    async fn record_delta_grant_expiry(&self, name: &str, operation: Operation, attempt: Uuid) -> Result<Option<GrantExpiry>> {
        let Some(expiry) = self.certify_grant_expiry(name).await else { return Ok(None); };
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            let (grant_expiry, is_drained) = state.checking_delta(operation, attempt)?;
            if grant_expiry.is_some() || is_drained { return Ok(None); }
            let mut next = state.clone();
            next.prepared_move.as_mut().ok_or_else(conflict)?.admission =
                Some(SourceAdmission::Checking { attempt, grant_expiry: Some(expiry), is_drained });
            Ok(Some(next))
        }).await?;
        let (expiry, _) = state.checking_delta(operation, attempt)?;
        if expiry.is_some() {
            tracing::info!(target: "rtdb::recovery", operation_id = %operation.operation_id,
                "Prepared source grant expiry recorded");
        }
        Ok(expiry)
    }

    pub(in crate::multi) async fn finish_delta_reservation(
        &self, name: &str, operation: Operation, watermark: &PreparedWatermark, attempt: Uuid,
        reservation: Option<ReservedDelta>,
    ) -> Result<SourceAdmission> {
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.pending(operation)?;
            let prepared = state.prepared_move.as_ref().ok_or_else(delta_required)?;
            if &prepared.watermark != watermark { return Err(conflict()); }
            match &prepared.admission {
                Some(SourceAdmission::Reserved(_) | SourceAdmission::Refreshing) => return Ok(None),
                Some(SourceAdmission::Checking { attempt: current, .. }) if *current == attempt && !state.grants_closed => (),
                _ => return Err(conflict()),
            }
            let mut next = state.clone();
            if let Some(pause) = prepared.funding_pause {
                if pause.resume_order.is_some() { return Ok(None); }
                if reservation.is_none() {
                    return state.queue_funded_delta_resume(false);
                }
            }
            let admission = match reservation {
                Some(ref reserved) => SourceAdmission::Reserved(reserved.clone()),
                None => SourceAdmission::Refreshing,
            };
            next.prepared_move.as_mut().ok_or_else(conflict)?.admission = Some(admission);
            if !next.valid_prepared_move() { return Err(conflict()); }
            Ok(Some(next))
        }).await?;
        state.prepared_move.and_then(|prepared| prepared.admission).ok_or_else(conflict)
    }

    pub(in crate::multi) async fn finish_funded_delta_resume(
        &self, name: &str, operation: Operation, source: &StreamJournal,
    ) -> Result<bool> {
        let (head, record) = self.read_record(name).await?;
        let (state, record) = record.ok_or_else(unavailable)?;
        state.pending(operation)?;
        let prepared = state.prepared_move.as_ref().ok_or_else(delta_required)?;
        let Some(pause) = prepared.funding_pause else { return Ok(false); };
        let Some(order) = pause.resume_order else { return Ok(false); };
        state.checking_delta(operation, pause.attempt)?;
        self.require_funded_delta_source(name, &state, prepared, source)?;
        self.control_proof(name, self.control_stream(name)?, head, &record).await?;
        let mut digest = Sha256::new();
        digest.update(b"rtdb/funded-delta-resume/v1\0");
        digest.update(pause.attempt.as_bytes());
        let digest = digest.finalize();
        let command = GrantChange::Resume { order: order.get(), pause: pause.attempt.as_u128() };
        let command_id = u128::from_be_bytes(digest[..16].try_into().expect("a 16-byte digest prefix")).max(1);
        apply_funding_admission(source, prepared.watermark.cut.stream, command_id, command,
            |grant| grant.admission_order == order.get() && grant.pause.is_none()).await?;
        self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.pending(operation)?;
            let prepared = state.prepared_move.as_ref().ok_or_else(delta_required)?;
            if prepared.admission == Some(SourceAdmission::Refreshing) { return Ok(None); }
            if prepared.funding_pause != Some(pause) { return Err(conflict()); }
            state.checking_delta(operation, pause.attempt)?;
            if pause.cancel {
                return Ok(Some(state.without_pending_recovery()));
            }
            let mut next = state.clone();
            let prepared = next.prepared_move.as_mut().ok_or_else(conflict)?;
            prepared.funding_pause = None;
            prepared.admission = Some(SourceAdmission::Refreshing);
            Ok(Some(next))
        }).await?;
        Ok(true)
    }

    pub(in crate::multi) async fn queue_funded_delta_resume(&self, name: &str, operation: Operation) -> Result<bool> {
        self.access.require_operator()?;
        let state = self.change(name, |state| {
            let state = state.ok_or_else(unavailable)?;
            state.pending(operation)?;
            state.queue_funded_delta_resume(true)
        }).await?;
        Ok(state.prepared_move.as_ref().is_some_and(PreparedMove::funding_resume_pending))
    }

    fn require_funded_delta_source(
        &self, name: &str, state: &State, prepared: &PreparedMove, source: &StreamJournal,
    ) -> Result<()> {
        self.access.require_operator()?;
        self.require_independent_application(name, source.anchor())?;
        if state.funding_authority != Some(source.funding_authority())
            || state.selected_application(source.anchor())?.is_none_or(|selected| selected.stream != prepared.watermark.cut.stream)
            || prepared.watermark.cut.journal != source.anchor().journal().0
        {
            return Err(conflict());
        }
        Ok(())
    }
}

async fn apply_funding_admission(
    source: &StreamJournal, stream: rtdb_stream_journal::StreamId, operation: u128,
    command: GrantChange, accepts: impl Fn(WriterGrant) -> bool,
) -> Result<()> {
    if source.verified_writer_grant(stream).await.map_err(journal_error)?.is_some_and(&accepts) {
        return Ok(());
    }
    let cut = source.stabilize_writer_grant(stream).await.map_err(journal_error)?;
    if accepts(cut.grant()) {
        return Ok(());
    }
    let outcome = source.change_writer_grant(&cut, operation, command).await.map_err(journal_error)?;
    if matches!(outcome, GrantOutcome::Applied(_))
        && source.verified_writer_grant(stream).await.map_err(journal_error)?.is_some_and(accepts)
    {
        Ok(())
    } else {
        Err(conflict())
    }
}
