use prost::Message as _;
use rtdb_value::{coord::{LogCut, LogId, Version}, hash::Digest};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

use rtdb_typed::judge::{BatchOutcome, PreparedBatch};
use rtdb_typed::submit::{Evidence, Head, Refusal, RetainedReceipt, WindowSide, Write};
use crate::family::{proto, typed};
use crate::system_time::{self, TimeReq};

/// A durable Submit payload. The log binds its predecessor and payload to the writer's ordered cut.
#[must_use]
#[derive(Debug)]
pub struct SubmitFrame {
    predecessor: Head,
    position: Version,
    time: Timestamp,
    observed: Timestamp,
    principal: Digest,
    retry_key: Vec<u8>,
    fingerprint: Digest,
    publication_manifest: Option<Digest>,
    fences: Option<Vec<rtdb_typed::fence::FenceState>>,
    outcome: BatchOutcome,
    reclaimed_bounds: Vec<Write>,
    escrow: Option<rtdb_typed::escrow::Receipt>,
}

impl SubmitFrame {
    pub(crate) fn from_batch(batch: PreparedBatch) -> Self {
        Self {
            predecessor: batch.predecessor(),
            position: batch.position(),
            time: batch.time(),
            observed: batch.observed(),
            principal: *batch.principal(),
            retry_key: batch.retry_key().to_vec(),
            fingerprint: *batch.fingerprint(),
            publication_manifest: None,
            fences: None,
            reclaimed_bounds: batch.reclaimed_bounds().to_vec(),
            escrow: batch.escrow(),
            outcome: batch.into_outcome(),
        }
    }

    pub(crate) fn with_publication_manifest(mut self, manifest: Option<Digest>) -> Self {
        self.publication_manifest = manifest;
        self
    }

    pub(crate) fn set_fences(&mut self, states: Vec<rtdb_typed::fence::FenceState>) {
        self.fences = Some(states);
    }

    pub(crate) fn fence_end_writes(&mut self) -> Option<&mut Vec<Write>> {
        match &mut self.outcome {
            BatchOutcome::Writes { writes, .. } => Some(writes),
            BatchOutcome::Refused(_) => None,
        }
    }

    pub(crate) fn fences(&self) -> Option<&[rtdb_typed::fence::FenceState]> {
        self.fences.as_deref()
    }

    /// Records a rare action refused by the trust fold, with no application effects.
    pub(crate) fn revoked(
        mut predecessor: Head, position: Version, time: Timestamp, observed: Timestamp,
        submission: &crate::transact::AdapterSubmission,
    ) -> Result<Self> {
        if position <= predecessor.cut.through {
            return Err(invalid_frame());
        }
        predecessor.cut.through = Version(position.0 - 1);
        Ok(Self {
            predecessor, position, time, observed, principal: submission.principal, retry_key: submission.submit.retry_key.clone(),
            publication_manifest: submission.publication_manifest,
            fences: None,
            reclaimed_bounds: Vec::new(),
            escrow: None,
            fingerprint: super::ordered_fingerprint(submission, &submission.submit)
                .map(|digest| submission.visibility.bind_submit_fingerprint(digest))
                .map_err(|_| invalid_frame())?,
            outcome: BatchOutcome::Refused(Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized)),
        })
    }

    /// Records a publication whose selected branch validated without row effects.
    pub(crate) fn validated_publication(
        mut predecessor: Head, position: Version, time: Timestamp, observed: Timestamp,
        submission: &crate::transact::AdapterSubmission, branch: rtdb_typed::submit::Branch,
    ) -> Result<Self> {
        if position <= predecessor.cut.through
            || (submission.publication_settlement.is_none() && submission.owner_settlements.is_none())
        {
            return Err(invalid_frame());
        }
        predecessor.cut.through = Version(position.0 - 1);
        Ok(Self {
            predecessor, position, time, observed, principal: submission.principal, retry_key: submission.submit.retry_key.clone(),
            publication_manifest: submission.publication_manifest,
            fences: None,
            reclaimed_bounds: Vec::new(),
            escrow: None,
            fingerprint: super::ordered_fingerprint(submission, &submission.submit)
                .map(|digest| submission.visibility.bind_submit_fingerprint(digest))
                .map_err(|_| invalid_frame())?,
            outcome: BatchOutcome::Writes {
                branch, writes: Vec::new(), bindings: Vec::new(), adds: Vec::new(), condition_adds: Vec::new(),
                row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: Vec::new(), fit_denials: Vec::new(),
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
            }),
            BatchOutcome::Refused(Refusal::OutsideWindow(WindowSide::Early)) => refused(proto::TimeRefusal::OutsideEarly),
            BatchOutcome::Refused(Refusal::OutsideWindow(WindowSide::Late)) => refused(proto::TimeRefusal::OutsideLate),
            BatchOutcome::Refused(Refusal::ClockExhausted) => refused(proto::TimeRefusal::ClockExhausted),
            BatchOutcome::Refused(cause) if cause.bound_denial().is_some() =>
                Outcome::CapacityRefused(crate::transact::adapter_refusal(cause)?),
            BatchOutcome::Refused(Refusal::Fence(cause)) => Outcome::FenceRefused(crate::family::fences::refusal(*cause)),
            BatchOutcome::Refused(Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized)) =>
                Outcome::EscrowUnauthorized(proto::Empty {}),
            BatchOutcome::Refused(_) => return Err(invalid_frame()),
        };
        Ok(proto::SubmitFrame {
            database_id: Some(self.predecessor.cut.log.bytes().to_vec()),
            predecessor_position: Some(self.predecessor.cut.through.0),
            predecessor_time: self.predecessor.time.map(|time| time.0),
            position: Some(self.position.0),
            time: Some(self.time.0),
            observed: Some(self.observed.0),
            principal: Some(self.principal.to_vec()),
            retry_key: Some(self.retry_key().to_vec()),
            fingerprint: Some(self.fingerprint.to_vec()),
            publication_manifest: self.publication_manifest.map(|digest| digest.to_vec()),
            fences: self.fences.as_ref().map(|states| proto::FenceOutcome {
                states: states.iter().map(crate::family::fences::state).collect(),
            }),
            reclaimed_bounds: self.reclaimed_bounds.iter().map(typed::write).collect(),
            escrow: self.escrow.map(typed::escrow_receipt_to_wire),
            outcome: Some(outcome),
        }.encode_to_vec())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        use proto::submit_frame::Outcome;
        let frame = proto::SubmitFrame::decode(bytes).map_err(|_| invalid_frame())?;
        let predecessor_position = present(frame.predecessor_position)?;
        let position = present(frame.position)?;
        let time = Timestamp(present(frame.time)?);
        let observed = Timestamp(present(frame.observed)?);
        let retry_key = present(frame.retry_key)?;
        let publication_manifest = frame.publication_manifest.map(|manifest| digest(Some(manifest))).transpose()?;
        let predecessor = Head {
            cut: LogCut {
                log: LogId::from_bytes(digest(frame.database_id)?),
                through: Version(predecessor_position),
            },
            time: frame.predecessor_time.map(Timestamp),
        };
        let previous = predecessor.time.map(|time| time.0);
        if predecessor_position.checked_add(1) != Some(position)
            || time == Timestamp::MAX
            || previous.is_some_and(|last| time.0 < last)
            || !(16..=64).contains(&retry_key.len())
        {
            return Err(invalid_frame());
        }
        let outcome = match present(frame.outcome)? {
            Outcome::Writes(applied) => {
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
                if writes.is_empty() && (
                    publication_manifest.is_none() && frame.fences.is_none() && row_deadlines.is_empty() && adds.is_empty() && erasures.is_empty() && fit_denials.is_empty()
                    || adds.iter().any(|add| add.effective_delta != 0)
                )
                    || !fit_denials.is_empty() && branch != rtdb_typed::submit::Branch::Alternative
                    || adds.windows(2).any(|adds| adds[0].mutation_ordinal >= adds[1].mutation_ordinal)
                    || erasures.windows(2).any(|ids| ids[0] >= ids[1])
                    || !condition_adds.is_empty() && (branch != rtdb_typed::submit::Branch::Primary || writes.is_empty())
                    || condition_adds.iter().enumerate().any(|(index, add)| add.mutation_ordinal as usize != index)
                    || row_deadlines.windows(2).any(|edits| edits[0].mutation_ordinal >= edits[1].mutation_ordinal)
                    || row_deadlines.iter().any(|edit| edit.armed.is_some_and(|armed| armed.event_id.is_nil()))
                    || !cancelled.is_empty() && writes.is_empty()
                    || cancelled.windows(2).any(|ended| ended[0].mutation_ordinal > ended[1].mutation_ordinal)
                    || addresses.len() != cancelled.len()
                    || cancelled.iter().any(|ended| ended.armed.event_id.is_nil()
                        || !rtdb_history::row_deadline::valid_time(ended.armed.at_micros))
                {
                    return Err(invalid_frame());
                }
                BatchOutcome::Writes { branch, writes, bindings: Vec::new(), adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials }
            }
            Outcome::Refused(refusal) => {
                let expected =
                    system_time::assign(None, previous, TimeReq::Observed(observed.0));
                if expected != Ok(time.0) && previous != Some(time.0) {
                    return Err(invalid_frame());
                }
                let refusal = match proto::TimeRefusal::try_from(refusal) {
                    Ok(proto::TimeRefusal::OutsideEarly) => Refusal::OutsideWindow(WindowSide::Early),
                    Ok(proto::TimeRefusal::OutsideLate) => Refusal::OutsideWindow(WindowSide::Late),
                    Ok(proto::TimeRefusal::ClockExhausted) => Refusal::ClockExhausted,
                    Ok(proto::TimeRefusal::Unspecified) | Err(_) => return Err(invalid_frame()),
                };
                BatchOutcome::Refused(refusal)
            }
            Outcome::CapacityRefused(refusal) => {
                let cause = crate::transact::adapter_refusal_of(refusal).map_err(|_| invalid_frame())?;
                if cause.bound_denial().is_none() {
                    return Err(invalid_frame());
                }
                BatchOutcome::Refused(cause)
            }
            Outcome::FenceRefused(refusal) => BatchOutcome::Refused(Refusal::Fence(crate::family::fences::refusal_of(refusal)?)),
            Outcome::EscrowUnauthorized(_) =>
                BatchOutcome::Refused(Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized)),
        };
        let fences = frame.fences.map(|fences| fences.states.into_iter().map(crate::family::fences::state_of)
            .collect::<Result<Vec<_>>>()).transpose()?;
        if fences.as_ref().is_some_and(|states| !matches!(outcome, BatchOutcome::Writes { .. })
            || states.windows(2).any(|pair| pair[0].fence >= pair[1].fence))
        {
            return Err(invalid_frame());
        }
        let reclaimed_bounds = frame.reclaimed_bounds.into_iter().map(typed::write_of).collect::<Result<Vec<_>>>()?;
        if !reclaimed_bounds.is_empty()
            && !matches!(&outcome, BatchOutcome::Refused(cause) if cause.bound_denial().is_some())
        {
            return Err(invalid_frame());
        }
        let escrow = frame.escrow.as_ref().map(typed::escrow_receipt_from_wire).transpose()?;
        if escrow.is_some() && !matches!(&outcome, BatchOutcome::Writes { branch: rtdb_typed::submit::Branch::Primary, .. }) {
            return Err(invalid_frame());
        }
        Ok(Self {
            predecessor,
            position: Version(position),
            time,
            observed,
            principal: digest(frame.principal)?,
            retry_key,
            fingerprint: digest(frame.fingerprint)?,
            publication_manifest,
            fences,
            outcome,
            reclaimed_bounds,
            escrow,
        })
    }

    pub fn predecessor(&self) -> Head {
        self.predecessor
    }

    pub fn head(&self) -> Head {
        Head {
            cut: LogCut {
                log: self.predecessor().cut.log,
                through: self.position,
            },
            time: Some(self.time),
        }
    }

    pub(crate) fn time(&self) -> Timestamp {
        self.time
    }

    pub fn observed(&self) -> Timestamp {
        self.observed
    }

    pub fn fingerprint(&self) -> &Digest {
        &self.fingerprint
    }

    pub(crate) fn publication_manifest(&self) -> Option<Digest> { self.publication_manifest }

    pub(crate) fn reclaimed_bounds(&self) -> &[Write] { &self.reclaimed_bounds }
    pub(crate) fn escrow(&self) -> Option<rtdb_typed::escrow::Receipt> { self.escrow }

    /// The receipt evidence this frame's record carries, its batch named by `frame_digest`.
    pub fn evidence(&self, frame_digest: Digest) -> Evidence {
        match self.outcome() {
            BatchOutcome::Writes { branch, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => Evidence::Applied {
                branch: *branch, batch_digest: frame_digest, adds: adds.clone(), row_deadlines: row_deadlines.clone(),
                cancelled: cancelled.clone(), erasures: erasures.clone(),
                condition_adds: condition_adds.clone(),
                fit_denials: fit_denials.clone(),
                fences: self.fences.clone().unwrap_or_default(),
                escrow: self.escrow,
                head: self.head(),
            },
            BatchOutcome::Refused(cause) => Evidence::Refused(cause.clone()),
        }
    }

    pub fn principal(&self) -> &Digest {
        &self.principal
    }

    pub fn retry_key(&self) -> &[u8] {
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
    ) -> Result<RetainedReceipt> {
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
            retry_key: Some(vec![3; 16]),
            fingerprint: Some(vec![4; 32]),
            publication_manifest: None,
            fences: None,
            reclaimed_bounds: Vec::new(),
            escrow: None,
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
    fn submit_frame_checks_order_time_and_rejects_an_empty_applied_outcome() {
        let invalid = [
            proto::SubmitFrame { position: Some(7), ..valid() },
            proto::SubmitFrame { time: Some(i64::MAX), ..valid() },
            proto::SubmitFrame { time: Some(99), ..valid() },
            proto::SubmitFrame { time: Some(102), ..valid() },
            proto::SubmitFrame { retry_key: Some(vec![3; 15]), ..valid() },
            proto::SubmitFrame { database_id: Some(vec![1; 31]), ..valid() },
            proto::SubmitFrame { fingerprint: None, ..valid() },
            proto::SubmitFrame { outcome: None, ..valid() },
            proto::SubmitFrame { outcome: Some(proto::submit_frame::Outcome::Refused(proto::TimeRefusal::Unspecified as i32)), ..valid() },
            applied(Vec::new(), Vec::new()),
        ];
        assert!(SubmitFrame::decode(&valid().encode_to_vec()).is_ok());
        assert!(SubmitFrame::decode(&proto::SubmitFrame { predecessor_time: None, time: Some(100), ..valid() }.encode_to_vec()).is_ok(),
            "the first committed timestamp can follow an untimed predecessor");
        assert!(SubmitFrame::decode(&proto::SubmitFrame { time: Some(100), ..valid() }.encode_to_vec()).is_ok(), "V11: a tie with the predecessor's time is accepted");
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
    fn a_frame_s_writes_and_results_round_trip_and_its_bytes_are_the_batch_digest_s() {
        let notes = TableName::new("app", "notes").unwrap();
        let def = TableDef { table: notes.clone(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: true, place_by: None };
        let writes = vec![
            Write::Define { def, lineage: Lineage::Evolves { added: [("n".to_owned(), 4)].into(), adds: ["m".to_owned()].into(), staged: Vec::new() }, visibility: None, uncovered_fields: Default::default() },
            Write::Delete { table: notes.clone(), key: b"k".to_vec(), valid: rtdb_typed::submit::DeleteValidTime::FromCommit },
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
        let def = TableDef { table: notes, columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false, place_by: None };
        let staged = vec![StagedIndex {
            index: IndexDef { name: "by_n".to_owned(), kind: IndexKind::Ordered { columns: vec!["n".to_owned()] } },
            added_columns: vec![ColumnDef { name: "n".to_owned(), ty: ColumnType::Int64, nullable: false, backfill: Some(Value::Int64(8)) }],
            target_expires: false,
            owner: b"builder".to_vec(),
            expires_at_micros: 300,
        }];
        let writes = vec![Write::Define { def, lineage: Lineage::Evolves { added: Default::default(), adds: Default::default(), staged }, visibility: None, uncovered_fields: Default::default() }];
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
            let mut frame = applied(vec![Write::Delete { table: notes.clone(), key: b"k".to_vec(), valid: rtdb_typed::submit::DeleteValidTime::FromCommit }], Vec::new());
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
