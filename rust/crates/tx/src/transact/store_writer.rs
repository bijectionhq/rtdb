use super::*;

pub(super) mod close_cut;

pub(super) fn receipt_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb.store/writer-fence/receipt/v1").into()
}

impl Transact {
    pub fn set_store_writer(incarnation: [u8; 16], fence: StoreWriterFence) -> Self {
        WriterCommand { incarnation, change: WriterChange::Close(fence) }.transaction()
    }

    pub fn claim_store_writer(incarnation: [u8; 16], fence: StoreWriterFence, attempt: [u8; 16]) -> Self {
        WriterCommand { incarnation, change: WriterChange::Claim { fence, attempt } }.transaction()
    }

    pub fn handoff_store_writer(incarnation: [u8; 16], handoff: StoreWriterHandoff) -> Self {
        WriterCommand { incarnation, change: WriterChange::Handoff(handoff) }.transaction()
    }

    /// The successor claim's earliest admissible clock sample.
    pub fn store_writer_reading_floor(&self) -> Option<Timestamp> {
        matches!(self.store_writer_change(), Some(WriterCommand { change: WriterChange::Claim { .. }, .. }))
            .then_some(self.window.not_before).flatten()
    }

    pub(super) fn store_writer_change(&self) -> Option<WriterCommand> {
        match self.guards.as_slice() {
            [Guard::SetStoreWriter { incarnation, fence }] =>
                Some(WriterCommand { incarnation: *incarnation, change: WriterChange::Close(*fence) }),
            [Guard::ClaimStoreWriter { incarnation, fence, attempt }] =>
                Some(WriterCommand { incarnation: *incarnation, change: WriterChange::Claim { fence: *fence, attempt: *attempt } }),
            [Guard::HandoffStoreWriter { incarnation, handoff }] =>
                Some(WriterCommand { incarnation: *incarnation, change: WriterChange::Handoff(*handoff) }),
            _ => None,
        }
    }
}

impl TransactState {
    /// Confirm the exact retained receipt while its handoff still governs the writer.
    pub fn store_writer_handoff_receipt(&self, handoff: StoreWriterHandoff) -> Result<Receipt> {
        let request = Transact::handoff_store_writer(self.index.head().basis.incarnation(), handoff);
        let receipt = self.receipts.get(&Some(receipt_namespace()))
            .and_then(|receipts| receipts.get(&request.key))
            .ok_or_else(unknown_receipt)?;
        if self.index.current_store_writer_handoff() != Some(handoff)
            || self.index.store_writer_handoff_at(receipt.receipt.basis.position()) != Some(handoff)
            || !matches!(receipt.receipt.outcome, Outcome::StoreWriterClosed { .. })
        {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/stale-writer",
                "The store writer handoff is no longer current"));
        }
        Ok(replay(&receipt.receipt))
    }
}

pub(super) struct WriterCommand {
    incarnation: [u8; 16],
    change: WriterChange,
}

#[derive(Clone, Copy)]
enum WriterChange {
    Close(StoreWriterFence),
    Claim { fence: StoreWriterFence, attempt: [u8; 16] },
    Handoff(StoreWriterHandoff),
}

impl WriterCommand {
    pub(super) fn transaction(&self) -> Transact {
        let Self { incarnation, change } = *self;
        let mut hash = Sha256::new();
        let guard = match change {
            WriterChange::Close(fence) => {
                hash.update(b"rtdb.store/writer-fence/v1\0");
                hash.update(incarnation);
                hash.update(fence.epoch.to_be_bytes());
                if let Some(writer) = fence.writer { hash.update(writer); }
                Guard::SetStoreWriter { incarnation, fence }
            }
            WriterChange::Claim { fence, attempt } => {
                hash.update(b"rtdb.store/writer-claim/v1\0");
                hash.update(incarnation);
                hash.update(fence.epoch.to_be_bytes());
                if let Some(writer) = fence.writer { hash.update(writer); }
                hash.update(attempt);
                Guard::ClaimStoreWriter { incarnation, fence, attempt }
            }
            WriterChange::Handoff(handoff) => {
                hash.update(b"rtdb.store/writer-handoff/v1\0");
                hash.update(incarnation);
                hash.update(handoff.operation);
                Guard::HandoffStoreWriter { incarnation, handoff }
            }
        };
        Transact {
            key: hash.finalize().to_vec(), require: Vec::new(), window: Window::default(),
            guards: vec![guard],
            ops: vec![Op::Store(StoreAppend { alternative: None, writes: Vec::new(), bounds: Vec::new(), derives: Vec::new(), window: Window::default() })],
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None,
        }
    }
}

pub(super) fn close_outcome(index: &BranchIndex, epoch: u64) -> Outcome {
    let final_cut = index.head();
    let previous = index.store_writer_claim_at(final_cut.basis.position());
    Outcome::StoreWriterClosed { epoch, final_cut, previous }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_change(
    view: View<'_>, request: &Transact, command: WriterCommand,
    position: u64, now: Timestamp, fingerprint: [u8; 32], canonical_request: CanonicalRequest,
) -> Result<(Resolution, Option<BranchIndex>)> {
    if view.pending { return Err(pending_error()); }
    let WriterCommand { incarnation, change } = command;
    let head = view.index.head();
    let namespace = Some(receipt_namespace());
    let reading_floor = request.store_writer_reading_floor();
    if let Some(floor) = reading_floor
        && now < view.index.last_store_reading().map_or(floor, |last| last.max(floor))
    {
        return Err(store_time_order());
    }
    let reading = reading_floor.map(|_| now);
    let receipt = |cut: BranchCut, outcome| Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome,
        replayed: false, erasure: None, decision_clock: None, store_reading: reading,
    };
    let prior = view.receipts.get(&namespace).and_then(|receipts| receipts.get(&request.key));
    let (effect, outcome) = match change {
        WriterChange::Claim { fence, attempt } => {
            if attempt == [0; 16] {
                return Err(Anomaly::incorrect("rtdb.store/writer-attempt", "A store writer claim needs a nonzero attempt identity"));
            }
            if let Some(prior) = prior {
                if reading_floor.is_some_and(|floor| prior.receipt.store_reading.is_none_or(|sample| sample < floor)) {
                    return Err(store_time_order());
                }
                view.index.require_store_writer(Some((incarnation, fence, prior.receipt.basis.position(), attempt)))?;
                return Ok((Resolution::Answer(replay(&prior.receipt)), None));
            }
            view.index.check_store_writer_claim(incarnation, fence)?;
            (BranchEffect::ClaimStoreWriter { incarnation, fence, attempt }, Outcome::Then)
        }
        WriterChange::Close(fence) => {
            if fence.writer.is_some() {
                return Err(Anomaly::incorrect("rtdb.store/writer-close", "A close command cannot claim the writer"));
            }
            if !view.index.check_store_writer_fence(incarnation, fence)? {
                let owned = prior.filter(|prior| matches!(prior.receipt.outcome,
                    Outcome::StoreWriterClosed { epoch, .. } if epoch == fence.epoch))
                    .ok_or_else(|| Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/writer-close-unavailable",
                        "The closed writer has no exact original closure receipt"))?;
                return Ok((Resolution::Answer(replay(&owned.receipt)), None));
            }
            (BranchEffect::StoreWriterFence { incarnation, fence }, close_outcome(view.index, fence.epoch))
        }
        WriterChange::Handoff(handoff) => {
            if let Some(prior) = prior {
                if prior.fingerprint != fingerprint {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/writer-handoff-operation",
                        "The writer handoff operation already names a different request"));
                }
                return Ok((Resolution::Answer(replay(&prior.receipt)), None));
            }
            let fence = view.index.prepare_store_writer_handoff(incarnation, handoff)?;
            (BranchEffect::StoreWriterHandoff { incarnation, handoff }, close_outcome(view.index, fence.epoch))
        }
    };
    if position <= head.basis.position() || prior.is_some() {
        return Err(invalid_record());
    }
    let system_time = crate::system_time::assign(
        None,
        (head.basis.position() > 0).then_some(head.system_time.0),
        crate::system_time::TimeReq::Observed(now.0),
    ).map(Timestamp).map_err(crate::system_time::time_refusal)?;
    let cut = BranchCut { basis: Basis::new(incarnation, position), system_time };
    let mut after = view.index.clone();
    after.advance(cut)?;
    if let Some(reading) = reading {
        after.record_store_reading(reading)?;
    }
    after.apply(effect.clone())?;
    let record = TransactionRecord::Tx(ResolvedTransact {
        fingerprint, receipt: receipt(cut, outcome), effects: vec![effect], before: None, receipt_namespace: namespace,
        admitted_at: now, workload: None, workload_digest: None, request: Some(canonical_request),
        timed_store: None,
    });
    Ok((Resolution::Append(PreparedAppend { position, record }), Some(after)))
}
