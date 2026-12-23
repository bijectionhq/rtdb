use prost::Message as _;
use rtdb_value::{coord::{LogCut, LogId, Version}, hash::Digest};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use rtdb_typed::judge::{BatchOutcome, PreparedBatch};
use rtdb_typed::submit::{Evidence, Head, Refusal, RetainedReceipt, WindowSide, Write};
use crate::family::{proto, typed};
use crate::family::proto::submit_frame::writes::EmptyOrder;
use crate::model::{FrameOrder, OrderFields};

impl OrderFields {
    /// Removing the exact nine order fields also gives the reusable
    /// immutable middle of a split SubmitFrame.
    pub(crate) fn take(frame: &mut proto::SubmitFrame) -> Self {
        Self {
            predecessor_position: frame.predecessor_position.take(),
            predecessor_time: frame.predecessor_time.take(),
            position: frame.position.take(),
            time: frame.time.take(),
            observed: frame.observed.take(),
            effective_observed: frame.effective_observed.take(),
            system_time_hint: frame.system_time_hint.take(),
            system_time_lead: frame.system_time_lead.take(),
            ordering_predecessor_time: frame.ordering_predecessor_time.take(),
        }
    }

    pub(crate) fn write_head(&self, frame: &mut proto::SubmitFrame) {
        frame.predecessor_position = self.predecessor_position;
        frame.predecessor_time = self.predecessor_time;
        frame.position = self.position;
        frame.time = self.time;
        frame.observed = self.observed;
    }

    pub(crate) fn write_tail(&self, frame: &mut proto::SubmitFrame) {
        frame.effective_observed = self.effective_observed;
        frame.system_time_hint = self.system_time_hint;
        frame.system_time_lead = self.system_time_lead;
        frame.ordering_predecessor_time = self.ordering_predecessor_time;
    }
}

/// A durable Submit payload. The log binds its predecessor and payload to the writer's ordered cut.
#[must_use]
#[derive(Debug)]
pub struct SubmitFrame {
    log: LogId,
    order: FrameOrder,
    principal: Digest,
    retry_key: rtdb_value::retry_identity::RetryIdentity,
    fingerprint: Digest,
    publication_manifest: Option<Digest>,
    metadata_digest: Option<Digest>,
    fences: Option<Vec<rtdb_typed::fence::FenceState>>,
    outcome: BatchOutcome,
    reclaimed_bounds: Vec<Write>,
    empty_order: EmptyOrder,
}

impl SubmitFrame {
    pub(crate) fn from_batch(batch: PreparedBatch) -> Self {
        let predecessor = batch.predecessor();
        Self {
            log: predecessor.cut.log,
            order: FrameOrder {
                predecessor_position: predecessor.cut.through, predecessor_time: predecessor.time,
                position: batch.position(), time: batch.time(), observed: batch.observed(), assignment: None,
            },
            principal: *batch.principal(),
            retry_key: batch.retry_key().clone(),
            fingerprint: *batch.fingerprint(),
            publication_manifest: None,
            metadata_digest: None,
            fences: None,
            reclaimed_bounds: batch.reclaimed_bounds().to_vec(),
            outcome: batch.into_outcome(),
            empty_order: EmptyOrder::Unspecified,
        }
    }

    pub(crate) fn with_publication_manifest(mut self, manifest: Option<Digest>) -> Self {
        self.publication_manifest = manifest;
        self
    }

    pub(crate) fn set_fences(&mut self, states: Vec<rtdb_typed::fence::FenceState>) {
        self.fences = Some(states);
    }

    pub(crate) fn set_metadata_digest(&mut self, digest: Option<Digest>) {
        self.metadata_digest = digest;
    }

    pub(crate) fn bind_empty_order(&mut self, submit: &rtdb_typed::submit::Submit) -> Result<()> {
        let ops = match &self.outcome {
            BatchOutcome::Writes { branch, .. } => submit.selected_ops(*branch).ok_or_else(invalid_frame)?,
            BatchOutcome::Refused(_) => &[],
        };
        self.empty_order = self.expected_empty_order(ops, submit.procedure_digest().is_some())?;
        Ok(())
    }

    pub(crate) fn check_empty_order(&self, submission: &crate::family::request::RecordedSubmission) -> Result<()> {
        if self.empty_order != self.expected_empty_order(submission.kept_ops(), submission.denies_procedure())? { return Err(invalid_frame()); }
        Ok(())
    }

    fn expected_empty_order(&self, ops: &[rtdb_typed::submit::Mutation], procedure: bool) -> Result<EmptyOrder> {
        let BatchOutcome::Writes { branch, writes, .. } = &self.outcome else { return Ok(EmptyOrder::Unspecified) };
        let denial = procedure && *branch == rtdb_typed::submit::Branch::Alternative;
        if denial && (!ops.is_empty() || !writes.is_empty()) { return Err(invalid_frame()); }
        if !self.needs_empty_order() { return Ok(EmptyOrder::Unspecified); }
        if denial {
            Ok(EmptyOrder::ProcedureDenial)
        } else if orders_reactions(ops) {
            Ok(EmptyOrder::Reaction)
        } else {
            Err(invalid_frame())
        }
    }

    fn needs_empty_order(&self) -> bool {
        self.publication_manifest.is_none() && self.metadata_digest.is_none() && self.fences.is_none()
            && matches!(&self.outcome, BatchOutcome::Writes { writes, adds, row_deadlines, erasures, fit_denials, .. }
                if writes.is_empty() && adds.is_empty() && row_deadlines.is_empty() && erasures.is_empty() && fit_denials.is_empty())
    }

    pub(crate) fn set_time_assignment(&mut self, assigned: crate::model::AssignedTime) -> Result<()> {
        if self.order.time != assigned.time() { return Err(invalid_frame()); }
        self.order.assignment = Some(assigned.grant());
        Ok(())
    }

    pub(crate) fn check_metadata_digest(&self, expected: Option<Digest>) -> Result<()> {
        if self.metadata_digest != expected {
            return Err(invalid_frame());
        }
        Ok(())
    }

    pub(crate) fn fences(&self) -> Option<&[rtdb_typed::fence::FenceState]> {
        self.fences.as_deref()
    }

    /// Records a publication whose selected branch validated without row effects.
    pub(crate) fn validated_publication(
        predecessor: Head, position: Version, time: Timestamp, observed: Timestamp,
        submission: &crate::model::AdapterSubmission, branch: rtdb_typed::submit::Branch,
        tag: Option<[u8; 32]>,
    ) -> Result<Self> {
        if position <= predecessor.cut.through
            || submission.publication_settlement.is_none()
        {
            return Err(invalid_frame());
        }
        Ok(Self {
            log: predecessor.cut.log,
            order: FrameOrder {
                predecessor_position: position.previous().ok_or_else(invalid_frame)?, predecessor_time: predecessor.time,
                position, time, observed, assignment: None,
            },
            principal: submission.principal, retry_key: submission.submit.retry_key.clone(),
            publication_manifest: submission.publication_manifest,
            metadata_digest: None,
            fences: None,
            reclaimed_bounds: Vec::new(),
            empty_order: EmptyOrder::Unspecified,
            fingerprint: super::fingerprint::ordered_fingerprint(submission, &submission.submit, tag).map_err(|_| invalid_frame())?,
            outcome: BatchOutcome::Writes {
                branch, writes: Vec::new(), bindings: Vec::new(), adds: Vec::new(), condition_adds: Vec::new(),
                row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: Vec::new(), held_losses: Default::default(), rows_owed: 0, copies_ahead: 0, fit_denials: Vec::new(),
            },
        })
    }

    /// Encode the payload for one ordered Submit record: its `rtdb.tx.SubmitFrame` message.
    pub(crate) fn encode(&self) -> Result<Vec<u8>> {
        use proto::submit_frame::{Outcome, Writes};
        let refused = |refusal: proto::TimeRefusal| Outcome::Refused(refusal as i32);
        let outcome = match &self.outcome {
            BatchOutcome::Writes { branch, writes, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => Outcome::Writes(Writes {
                branch: Some(typed::branch(*branch)),
                fit_denials: fit_denials.iter().map(typed::bound_group).collect(),
                writes: writes.iter().map(typed::write).collect(),
                adds: adds.iter().map(typed::add_result).collect(),
                condition_adds: condition_adds.iter().map(typed::add_result).collect(),
                row_deadlines: row_deadlines.iter().map(typed::row_deadline).collect(),
                erasures: erasures.iter().map(|id| id.to_vec()).collect(),
                cancelled: cancelled.iter().map(typed::row_deadline_cancelled).collect(),
                empty_order: self.empty_order as i32,
            }),
            BatchOutcome::Refused(Refusal::OutsideWindow(WindowSide::Early)) => refused(proto::TimeRefusal::OutsideEarly),
            BatchOutcome::Refused(Refusal::OutsideWindow(WindowSide::Late)) => refused(proto::TimeRefusal::OutsideLate),
            BatchOutcome::Refused(Refusal::ClockExhausted) => refused(proto::TimeRefusal::ClockExhausted),
            BatchOutcome::Refused(cause) if cause.bound_denial().is_some() =>
                Outcome::CapacityRefused(crate::family::refusal::adapter_refusal(cause)?),
            BatchOutcome::Refused(Refusal::Fence(cause)) => Outcome::FenceRefused(crate::family::fences::refusal(*cause)),
            BatchOutcome::Refused(_) => return Err(invalid_frame()),
        };
        let mut frame = proto::SubmitFrame {
            database_id: Some(self.log.bytes().to_vec()),
            principal: Some(self.principal.to_vec()),
            retry_key: Some(self.retry_key().as_bytes().to_vec()),
            fingerprint: Some(self.fingerprint.to_vec()),
            publication_manifest: self.publication_manifest.map(|digest| digest.to_vec()),
            metadata_digest: self.metadata_digest.map(|digest| digest.to_vec()),
            fences: self.fences.as_ref().map(|states| proto::FenceOutcome {
                states: states.iter().map(crate::family::fences::state).collect(),
            }),
            reclaimed_bounds: self.reclaimed_bounds.iter().map(typed::write).collect(),
            outcome: Some(outcome),
            ..Default::default()
        };
        let fields = self.order.fields();
        fields.write_head(&mut frame);
        fields.write_tail(&mut frame);
        Ok(frame.encode_to_vec())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        use proto::submit_frame::Outcome;
        let mut frame = proto::SubmitFrame::decode(bytes).map_err(|_| invalid_frame())?;
        let timed_refusal = matches!(&frame.outcome, Some(Outcome::Refused(_)));
        let order = OrderFields::take(&mut frame).open(timed_refusal).ok_or_else(invalid_frame)?;
        let retry_key = rtdb_value::retry_identity::RetryIdentity::decode_ledger_bytes(&present(frame.retry_key)?)
            .map_err(|_| invalid_frame())?;
        let publication_manifest = frame.publication_manifest.map(|manifest| digest(Some(manifest))).transpose()?;
        let metadata_digest = frame.metadata_digest.map(|binding| digest(Some(binding))).transpose()?;
        let log = LogId::from_bytes(digest(frame.database_id)?);
        let mut empty_order = EmptyOrder::Unspecified;
        let outcome = match present(frame.outcome)? {
            Outcome::Writes(applied) => {
                empty_order = EmptyOrder::try_from(applied.empty_order).map_err(|_| invalid_frame())?;
                let branch = typed::branch_of(applied.branch).map_err(|_| invalid_frame())?;
                let writes = applied.writes.into_iter().map(typed::write_of).collect::<Result<Vec<_>>>().map_err(|_| invalid_frame())?;
                let adds = applied.adds.into_iter().map(typed::add_result_of).collect::<Result<Vec<_>>>().map_err(|_| invalid_frame())?;
                let condition_adds = applied.condition_adds.into_iter().map(typed::add_result_of)
                    .collect::<Result<Vec<_>>>().map_err(|_| invalid_frame())?;
                let row_deadlines = applied.row_deadlines.into_iter().map(typed::row_deadline_of).collect::<Result<Vec<_>>>()
                    .map_err(|_| invalid_frame())?;
                let erasures = applied.erasures.into_iter().map(|id| <[u8; 16]>::try_from(id).map_err(|_| invalid_frame()))
                    .collect::<Result<Vec<_>>>()?;
                let cancelled = applied.cancelled.into_iter().map(typed::row_deadline_cancelled_of).collect::<Result<Vec<_>>>()
                    .map_err(|_| invalid_frame())?;
                let fit_denials = applied.fit_denials.into_iter().map(typed::bound_group_of).collect::<Result<Vec<_>>>()
                    .map_err(|_| invalid_frame())?;
                let addresses = cancelled.iter().map(|ended| (&ended.address.key, &ended.address.role))
                    .collect::<std::collections::BTreeSet<_>>();
                if writes.is_empty() && adds.iter().any(|add| add.effective_delta != 0)
                    || !fit_denials.is_empty() && branch != rtdb_typed::submit::Branch::Alternative
                    || !adds.is_sorted_by(|left, right| left.mutation_ordinal < right.mutation_ordinal)
                    || !erasures.is_sorted_by(|left, right| left < right)
                    || !condition_adds.is_empty() && (branch != rtdb_typed::submit::Branch::Primary || writes.is_empty())
                    || condition_adds.iter().enumerate().any(|(index, add)| add.mutation_ordinal as usize != index)
                    || !row_deadlines.is_sorted_by(|left, right| left.mutation_ordinal < right.mutation_ordinal)
                    || row_deadlines.iter().any(|edit| edit.armed.is_some_and(|armed| armed.event_id.is_nil()))
                    || !cancelled.is_empty() && writes.is_empty()
                    || !cancelled.is_sorted_by(|left, right| left.mutation_ordinal <= right.mutation_ordinal)
                    || addresses.len() != cancelled.len()
                    || cancelled.iter().any(|ended| ended.armed.event_id.is_nil()
                        || !rtdb_history::row_deadline::valid_time(ended.armed.at_micros))
                {
                    return Err(invalid_frame());
                }
                BatchOutcome::Writes { branch, writes, bindings: Vec::new(), adds, condition_adds, row_deadlines, cancelled, erasures, held_losses: Default::default(), rows_owed: 0, copies_ahead: 0, fit_denials }
            }
            Outcome::Refused(refusal) => {
                let refusal = match proto::TimeRefusal::try_from(refusal) {
                    Ok(proto::TimeRefusal::OutsideEarly) => Refusal::OutsideWindow(WindowSide::Early),
                    Ok(proto::TimeRefusal::OutsideLate) => Refusal::OutsideWindow(WindowSide::Late),
                    Ok(proto::TimeRefusal::ClockExhausted) => Refusal::ClockExhausted,
                    Ok(proto::TimeRefusal::Unspecified) | Err(_) => return Err(invalid_frame()),
                };
                BatchOutcome::Refused(refusal)
            }
            Outcome::CapacityRefused(refusal) => {
                let cause = crate::family::refusal::adapter_refusal_of(refusal).map_err(|_| invalid_frame())?;
                if cause.bound_denial().is_none() {
                    return Err(invalid_frame());
                }
                BatchOutcome::Refused(cause)
            }
            Outcome::FenceRefused(refusal) => BatchOutcome::Refused(Refusal::Fence(crate::family::fences::refusal_of(refusal)?)),
        };
        if metadata_digest.is_some() && !matches!(outcome, BatchOutcome::Writes { .. }) {
            return Err(invalid_frame());
        }
        let fences = frame.fences.map(|fences| fences.states.into_iter().map(crate::family::fences::state_of)
            .collect::<Result<Vec<_>>>()).transpose()?;
        if fences.as_ref().is_some_and(|states| !matches!(outcome, BatchOutcome::Writes { .. })
            || !states.is_sorted_by(|left, right| left.fence < right.fence))
        {
            return Err(invalid_frame());
        }
        let reclaimed_bounds = frame.reclaimed_bounds.into_iter().map(typed::write_of).collect::<Result<Vec<_>>>()?;
        if !reclaimed_bounds.is_empty()
            && !matches!(&outcome, BatchOutcome::Refused(cause) if cause.bound_denial().is_some())
        {
            return Err(invalid_frame());
        }
        let opened = Self {
            log,
            order,
            principal: digest(frame.principal)?,
            retry_key,
            fingerprint: digest(frame.fingerprint)?,
            publication_manifest,
            metadata_digest,
            fences,
            outcome,
            reclaimed_bounds,
            empty_order,
        };
        if opened.needs_empty_order() != (empty_order != EmptyOrder::Unspecified)
            || empty_order == EmptyOrder::ProcedureDenial && !matches!(&opened.outcome,
                BatchOutcome::Writes { branch: rtdb_typed::submit::Branch::Alternative, .. })
        {
            return Err(invalid_frame());
        }
        Ok(opened)
    }

    pub(crate) fn matches_order(&self, order: &crate::model::RecordOrder) -> bool {
        self.log == LogId::of(order.head().basis.database) && order.accepts(self.order)
    }

    pub fn predecessor(&self) -> Head {
        Head {
            cut: LogCut { log: self.log, through: self.order.predecessor_position },
            time: self.order.predecessor_time,
        }
    }

    pub fn head(&self) -> Head {
        Head {
            cut: LogCut { log: self.log, through: self.order.position },
            time: Some(self.order.time),
        }
    }

    pub(crate) fn time(&self) -> Timestamp {
        self.order.time
    }

    pub fn observed(&self) -> Timestamp {
        self.order.observed
    }

    pub fn fingerprint(&self) -> &Digest {
        &self.fingerprint
    }

    pub(crate) fn publication_manifest(&self) -> Option<Digest> { self.publication_manifest }

    pub(crate) fn reclaimed_bounds(&self) -> &[Write] { &self.reclaimed_bounds }

    /// The receipt evidence this frame's record carries, its batch named by `frame_digest`.
    pub fn evidence(&self, frame_digest: Digest) -> Evidence {
        match self.outcome() {
            BatchOutcome::Writes { branch, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => Evidence::Applied {
                branch: *branch, batch_digest: frame_digest, adds: adds.clone(), row_deadlines: row_deadlines.clone(),
                cancelled: cancelled.clone(), erasures: erasures.clone(),
                condition_adds: condition_adds.clone(),
                fit_denials: fit_denials.clone(),
                fences: self.fences.clone().unwrap_or_default(),
                head: self.head(),
            },
            BatchOutcome::Refused(cause) => Evidence::Refused(cause.clone()),
        }
    }

    pub fn principal(&self) -> &Digest {
        &self.principal
    }

    pub fn retry_key(&self) -> &rtdb_value::retry_identity::RetryIdentity {
        &self.retry_key
    }

    pub fn outcome(&self) -> &BatchOutcome {
        &self.outcome
    }

    /// Reconstruct the receipt at the original applied cut using the verified outer log record's digest.
    pub fn retained_receipt(
        &self,
        applied_head: Head,
        frame_digest: Digest,
    ) -> Result<RetainedReceipt<rtdb_typed::submit::Recorded>> {
        if applied_head != self.head() {
            return Err(invalid_frame());
        }
        let recorded = self.evidence(frame_digest).recorded(applied_head).ok_or_else(invalid_frame)?;
        Ok(RetainedReceipt::Comparable {
            fingerprint: self.fingerprint,
            recorded,
        })
    }
}

fn orders_reactions(ops: &[rtdb_typed::submit::Mutation]) -> bool {
    ops.iter().any(|op| matches!(op, rtdb_typed::submit::Mutation::Reaction(_)))
}

/// A field the frame needs, refusing its absence.
fn present<T>(field: Option<T>) -> Result<T> {
    field.ok_or_else(invalid_frame)
}

fn digest(bytes: Option<Vec<u8>>) -> Result<Digest> {
    <[u8; 32]>::try_from(present(bytes)?).map_err(|_| invalid_frame())
}

fn invalid_frame() -> Anomaly {
    Anomaly::from_code(
        crate::errors::INVALID_SUBMIT_FRAME,
        "Invalid durable Submit frame",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::submit::{AddResult, Branch, Lineage};
    use rtdb_typed::model::{TableDef, TableName};

    fn valid() -> proto::SubmitFrame {
        proto::SubmitFrame {
            database_id: Some(vec![1; 32]),
            predecessor_position: Some(5),
            predecessor_time: Some(100),
            position: Some(6),
            time: Some(101),
            observed: Some(100),
            principal: Some(vec![2; 32]),
            retry_key: Some(rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap().into_bytes()),
            fingerprint: Some(vec![4; 32]),
            publication_manifest: None,
            metadata_digest: None,
            effective_observed: None,
            system_time_hint: None,
            system_time_lead: None,
            ordering_predecessor_time: None,
            fences: None,
            reclaimed_bounds: Vec::new(),
            outcome: Some(proto::submit_frame::Outcome::Refused(proto::TimeRefusal::ClockExhausted as i32)),
        }
    }

    fn applied(writes: Vec<Write>, adds: Vec<AddResult>) -> proto::SubmitFrame {
        proto::SubmitFrame {
            outcome: Some(proto::submit_frame::Outcome::Writes(proto::submit_frame::Writes {
                branch: Some(typed::branch(Branch::Primary)),
                writes: writes.iter().map(typed::write).collect(),
                adds: adds.iter().map(typed::add_result).collect(),
                condition_adds: Vec::new(),
                fit_denials: Vec::new(),
                row_deadlines: Vec::new(),
                erasures: Vec::new(),
                cancelled: Vec::new(),
                empty_order: EmptyOrder::Unspecified as i32,
            })),
            ..valid()
        }
    }

    #[test]
    fn a_validated_publication_can_record_an_effect_free_applied_receipt() {
        let frame = proto::SubmitFrame {
            publication_manifest: Some(vec![7; 32]),
            ..applied(Vec::new(), Vec::new())
        };
        let opened = SubmitFrame::decode(&frame.encode_to_vec()).unwrap();
        assert_eq!(opened.publication_manifest(), Some([7; 32]));
        assert!(matches!(opened.evidence([8; 32]), Evidence::Applied { adds, .. } if adds.is_empty()));
        assert!(SubmitFrame::decode(&applied(Vec::new(), Vec::new()).encode_to_vec()).is_err());
    }

    #[test]
    fn a_metadata_only_submit_binds_its_companion_edit() {
        let frame = proto::SubmitFrame {
            metadata_digest: Some(vec![7; 32]),
            ..applied(Vec::new(), Vec::new())
        };
        let opened = SubmitFrame::decode(&frame.encode_to_vec()).unwrap();
        opened.check_metadata_digest(Some([7; 32])).unwrap();
        assert!(opened.check_metadata_digest(Some([8; 32])).is_err());
        assert!(opened.check_metadata_digest(None).is_err());
    }

    #[test]
    fn a_reaction_only_submit_binds_its_selected_edit() {
        use rtdb_typed::submit::{Mutation, reaction::ReactionMutation};

        let mut frame = applied(Vec::new(), Vec::new());
        let Some(proto::submit_frame::Outcome::Writes(writes)) = &mut frame.outcome else { unreachable!() };
        writes.empty_order = EmptyOrder::Reaction as i32;
        let opened = SubmitFrame::decode(&frame.encode_to_vec()).unwrap();
        let mut submit = rtdb_typed::submit::Submit {
            database_id: [1; 32], retry_key: opened.retry_key().clone(), guards: vec![], within: None,
            ops: vec![Mutation::Reaction(ReactionMutation::Withdraw { id: uuid::Uuid::from_u128(1), owed: rtdb_typed::submit::reaction::OwedWork::Refuse })],
            alternative: None, fence_lineage: None, blinding: None,
        };
        let check = |submit: &rtdb_typed::submit::Submit| {
            let request = crate::transact::GuardedWrite::adapter([2; 32], submit.clone());
            let recorded = crate::transact::RecordedRequest::of(&request, crate::transact::Answered::of(opened.outcome()))
                .unwrap().decode().unwrap();
            opened.check_empty_order(recorded.submission().unwrap())
        };
        check(&submit).unwrap();
        submit.ops.clear();
        assert!(check(&submit).is_err());
    }

    #[test]
    fn retired_escrow_refusal_tag_cannot_supply_a_submit_outcome() {
        let wire = proto::SubmitFrame { outcome: None, ..valid() };
        let mut bytes = wire.encode_to_vec();
        bytes.extend([0x9a, 0x01, 0x00]);
        assert!(SubmitFrame::decode(&bytes).is_err());
    }

    #[test]
    fn submit_frame_checks_order_time_and_rejects_an_empty_applied_outcome() {
        let invalid = [
            proto::SubmitFrame { position: Some(7), ..valid() },
            proto::SubmitFrame { time: Some(i64::MAX), ..valid() },
            proto::SubmitFrame { time: Some(99), ..valid() },
            proto::SubmitFrame { time: Some(102), ..valid() },
            proto::SubmitFrame { retry_key: Some(vec![3; 15]), ..valid() },
            proto::SubmitFrame { retry_key: Some(vec![3; 16]), ..valid() },
            proto::SubmitFrame { retry_key: Some(vec![0x80; 23]), ..valid() },
            proto::SubmitFrame { database_id: Some(vec![1; 31]), ..valid() },
            proto::SubmitFrame { fingerprint: None, ..valid() },
            proto::SubmitFrame { outcome: None, ..valid() },
            proto::SubmitFrame { outcome: Some(proto::submit_frame::Outcome::Refused(proto::TimeRefusal::Unspecified as i32)), ..valid() },
            applied(Vec::new(), Vec::new()),
        ];
        assert!(SubmitFrame::decode(&valid().encode_to_vec()).is_ok());
        assert!(SubmitFrame::decode(&proto::SubmitFrame { predecessor_time: None, time: Some(100), ..valid() }.encode_to_vec()).is_ok(),
            "the first committed timestamp can follow an untimed predecessor");
        assert!(SubmitFrame::decode(&proto::SubmitFrame { time: Some(100), ..valid() }.encode_to_vec()).is_err());
        assert!(SubmitFrame::decode(&proto::SubmitFrame { time: Some(100), ..applied(Vec::new(), vec![AddResult { mutation_ordinal: 0, effective_delta: 0 }]) }.encode_to_vec()).is_ok(), "V11: an applied frame may tie too");
        assert_eq!(SubmitFrame::decode(&[0xff, 7]).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame", "bytes that are no frame");
        for frame in invalid {
            assert_eq!(SubmitFrame::decode(&frame.encode_to_vec()).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame");
        }

        let zero = AddResult { mutation_ordinal: 0, effective_delta: 0 };
        assert!(SubmitFrame::decode(&applied(Vec::new(), vec![zero]).encode_to_vec()).is_ok());
        assert_eq!(SubmitFrame::decode(&applied(Vec::new(), vec![zero, zero]).encode_to_vec()).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame");
    }

    #[test]
    fn a_submit_reproduces_its_floored_and_hinted_time_assignments() {
        for (hint, time, outcome) in [(None, 200, valid().outcome), (Some(400), 220, applied(Vec::new(), vec![AddResult { mutation_ordinal: 0, effective_delta: 0 }]).outcome)] {
            let wire = proto::SubmitFrame {
                time: Some(time), effective_observed: Some(200), system_time_hint: hint,
                system_time_lead: hint.map(|_| 20), ordering_predecessor_time: Some(150), outcome, ..valid()
            };
            let encoded = wire.encode_to_vec();
            let decoded = SubmitFrame::decode(&encoded).unwrap();
            assert_eq!(decoded.encode().unwrap(), encoded);
            let wrong = proto::SubmitFrame { time: Some(time + 1), ..wire };
            assert!(SubmitFrame::decode(&wrong.encode_to_vec()).is_err());
        }
    }

    #[test]
    fn a_checked_receipt_allows_controls_and_preserves_local_predecessor_time() {
        use crate::model::RecordOrder;
        use rtdb_value::coord::{Cut, DatabaseId, TimedCut};

        let db = [7; 16];
        let wire = proto::SubmitFrame {
            database_id: Some(LogId::of(DatabaseId(db)).bytes().to_vec()), ..valid()
        };
        let frame = SubmitFrame::decode(&wire.encode_to_vec()).unwrap();
        let cut = |db, version, time| TimedCut { basis: Cut::new(db, version), system_time: Timestamp(time) };
        let receipt = cut(db, 6, 101);
        let checked = |head, position, committed, replayed| {
            RecordOrder::check(head, position, committed, replayed, Timestamp(101), Timestamp(101))
        };
        let earlier = cut(db, 3, 100);
        let local = checked(earlier, 6, receipt, false).unwrap();
        assert!(frame.matches_order(&local));
        for time in [99, 101] {
            let other = checked(cut(db, 3, time), 6, receipt, false).unwrap();
            assert!(!frame.matches_order(&other), "the frame names another predecessor time");
        }
        assert!(checked(cut(db, 3, 102), 6, receipt, false).is_none());
        assert!(checked(cut([8; 16], 3, 100), 6, receipt, false).is_none());
        assert!(checked(earlier, 5, receipt, false).is_none());
        assert!(checked(earlier, 6, receipt, true).is_none());
        let later = checked(earlier, 7, cut(db, 7, 101), false).unwrap();
        assert!(!frame.matches_order(&later));
    }

    #[test]
    fn an_order_rejects_stray_clock_fields_stale_assignments_and_wrapped_positions() {
        for wire in [
            proto::SubmitFrame { ordering_predecessor_time: Some(100), ..valid() },
            proto::SubmitFrame { system_time_hint: Some(101), ..valid() },
            proto::SubmitFrame { system_time_lead: Some(0), ..valid() },
            proto::SubmitFrame { predecessor_position: Some(u64::MAX), position: Some(u64::MAX), ..valid() },
            proto::SubmitFrame { predecessor_position: Some(u64::MAX), position: Some(0), ..valid() },
            proto::SubmitFrame { effective_observed: Some(101), ordering_predecessor_time: Some(99), ..valid() },
            proto::SubmitFrame { effective_observed: Some(101), ordering_predecessor_time: None, ..valid() },
        ] {
            assert!(SubmitFrame::decode(&wire.encode_to_vec()).is_err());
        }
        let wire = proto::SubmitFrame {
            effective_observed: Some(i64::MIN), ordering_predecessor_time: Some(100),
            system_time_lead: Some(u64::MAX), ..valid()
        };
        let encoded = wire.encode_to_vec();
        let decoded = SubmitFrame::decode(&encoded).unwrap();
        assert_eq!(decoded.encode().unwrap(), encoded);
        assert_eq!(decoded.predecessor().time, Some(Timestamp(100)));
        assert_eq!(decoded.head().time, Some(Timestamp(101)));
    }

    #[test]
    fn a_frame_s_writes_and_results_round_trip_and_its_bytes_are_the_batch_digest_s() {
        let notes = TableName::new("app", "notes").unwrap();
        let def = TableDef { table: notes.clone(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: true, place_by: None, domain: None };
        let writes = vec![
            Write::Define { def, lineage: Lineage::Evolves { added: [("n".to_owned(), 4)].into(), adds: ["m".to_owned()].into(), staged: Vec::new(), bounds: [("by_label".to_owned(), 3)].into() }, visibility: None, uncovered_fields: Default::default() },
            Write::Delete { table: notes.clone(), key: b"k".to_vec(), valid: rtdb_typed::submit::DeleteValidTime::FromCommit, units: Default::default() },
            Write::Drop(notes),
        ];
        let bytes = applied(writes.clone(), vec![AddResult { mutation_ordinal: 1, effective_delta: 0 }]).encode_to_vec();
        let frame = SubmitFrame::decode(&bytes).unwrap();
        let BatchOutcome::Writes { writes: decoded, .. } = frame.outcome() else { panic!("applied writes") };
        assert_eq!(decoded, &writes);
        assert_eq!(frame.encode().unwrap(), bytes, "a frame has one encoding");
        let Evidence::Applied { batch_digest, .. } = frame.evidence(rtdb_typed::submit::batch_digest(&bytes)) else { panic!("applied") };
        assert_eq!(batch_digest, rtdb_typed::submit::batch_digest(&bytes));
    }

    #[test]
    fn a_submit_with_only_the_retired_staged_outcome_refuses() {
        let mut frame = valid();
        frame.outcome = None;
        let mut bytes = frame.encode_to_vec();
        // Field 12 (Staged), containing field 2 (mutation) with value zero.
        bytes.extend_from_slice(&[0x62, 2, 0x10, 0]);
        assert_eq!(SubmitFrame::decode(&bytes).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame");
    }

    #[test]
    fn a_stage_frame_round_trips_with_an_applied_receipt() {
        use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, StagedIndex, Value};
        let notes = TableName::new("app", "notes").unwrap();
        let def = TableDef { table: notes, columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None };
        let staged = vec![StagedIndex {
            index: IndexDef { name: "by_n".to_owned(), kind: IndexKind::Ordered { columns: vec!["n".to_owned()] } },
            added_columns: vec![ColumnDef { name: "n".to_owned(), ty: ColumnType::Int64, nullable: false, backfill: Some(Value::Int64(8)) }],
            target_expires: false,
            owner: b"builder".to_vec(),
            expires_at_micros: 300,
            seed: Some(7),
        }];
        let writes = vec![Write::Define { def, lineage: Lineage::Evolves { added: Default::default(), adds: Default::default(), staged, bounds: Default::default() }, visibility: None, uncovered_fields: Default::default() }];
        let bytes = applied(writes.clone(), Vec::new()).encode_to_vec();
        let frame = SubmitFrame::decode(&bytes).unwrap();
        assert!(matches!(frame.outcome(), BatchOutcome::Writes { writes: decoded, .. } if decoded == &writes));
        assert_eq!(frame.encode().unwrap(), bytes);
        assert!(matches!(frame.evidence(rtdb_typed::submit::batch_digest(&bytes)), Evidence::Applied { .. }));
    }

    #[test]
    fn a_frame_s_cancelled_deadlines_round_trip_into_its_receipt_and_an_unordered_or_nil_one_refuses() {
        use rtdb_typed::submit::{Key, RowDeadlineAddress, RowDeadlineCancelled};
        let notes = TableName::new("app", "notes").unwrap();
        let cancelled = |ordinal: u32, event: u128| RowDeadlineCancelled {
            mutation_ordinal: ordinal,
            address: RowDeadlineAddress { key: Key { table: notes.table_ref(), bytes: bytes::Bytes::from_static(b"k") }, role: format!("expiry-{event}") },
            armed: rtdb_history::row_deadline::Armed { at_micros: 5, event_id: uuid::Uuid::from_u128(event) },
        };
        let with = |ended: Vec<RowDeadlineCancelled>| {
            let mut frame = applied(vec![Write::Delete { table: notes.clone(), key: b"k".to_vec(), valid: rtdb_typed::submit::DeleteValidTime::FromCommit, units: Default::default() }], Vec::new());
            let Some(proto::submit_frame::Outcome::Writes(writes)) = &mut frame.outcome else { unreachable!() };
            writes.cancelled = ended.iter().map(typed::row_deadline_cancelled).collect();
            frame.encode_to_vec()
        };
        let bytes = with(vec![cancelled(0, 1), cancelled(0, 2)]);
        let frame = SubmitFrame::decode(&bytes).unwrap();
        let Evidence::Applied { cancelled: reported, .. } = frame.evidence(rtdb_typed::submit::batch_digest(&bytes)) else { panic!("applied") };
        assert_eq!(reported, vec![cancelled(0, 1), cancelled(0, 2)]);
        assert_eq!(frame.encode().unwrap(), bytes, "a frame has one encoding");
        for invalid in [vec![cancelled(1, 1), cancelled(0, 2)], vec![cancelled(0, 0)], vec![cancelled(0, 1), cancelled(0, 1)]] {
            assert_eq!(SubmitFrame::decode(&with(invalid)).unwrap_err().code.name, "rtdb.adapter/invalid-submit-frame");
        }
    }
}
