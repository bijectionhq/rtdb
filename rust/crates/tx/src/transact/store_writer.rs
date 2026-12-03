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
    pub fn store_writer_handoff_receipt(&self, set: &db_writer::ReadSet, handoff: StoreWriterHandoff) -> Result<Lookup<Receipt>> {
        let request = Transact::handoff_store_writer(self.cut().basis.incarnation(), handoff);
        let meta = &self.head().meta;
        let found = self.tx_status(set, &request.key, Some(receipt_namespace()))?;
        let Lookup::Found(receipt) = found else { return Ok(found); };
        if meta.current_store_writer_handoff() != Some(handoff)
            || meta.store_writer_handoff_at(receipt.basis.position()) != Some(handoff)
            || !matches!(receipt.outcome, Outcome::StoreWriterClosed { .. })
        {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/stale-writer",
                "The store writer handoff is no longer current"));
        }
        Ok(Lookup::Found(receipt))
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

pub(super) fn close_outcome(meta: &db_writer::FoldMeta, head: Cut, epoch: u64) -> Outcome {
    let previous = meta.store_writer_claim_at(head.basis.position());
    Outcome::StoreWriterClosed { epoch, final_cut: head, previous }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn resolve_change(
    view: &state::View<'_>, request: &Transact, command: WriterCommand,
    position: u64, now: Timestamp, fingerprint: [u8; 32], canonical_request: CanonicalRequest,
    prior: Option<&StoredReceipt>,
) -> Result<decide::Decision> {
    if view.pending { return Err(pending_error()); }
    let WriterCommand { incarnation, change } = command;
    let head = view.cut;
    let meta = view.meta();
    let namespace = Some(receipt_namespace());
    let reading_floor = request.store_writer_reading_floor();
    if let Some(floor) = reading_floor
        && now < meta.last_store_reading().map_or(floor, |last| last.max(floor))
    {
        return Err(store_time_order());
    }
    let reading = reading_floor.map(|_| now);
    let receipt = |cut: Cut, outcome| Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome,
        replayed: false, erasure: None, decision_clock: None, store_reading: reading, adapter: None,
    };
    let (effect, outcome) = match change {
        WriterChange::Claim { fence, attempt } => {
            if attempt == [0; 16] {
                return Err(Anomaly::incorrect("rtdb.store/writer-attempt", "A store writer claim needs a nonzero attempt identity"));
            }
            if let Some(prior) = prior {
                if reading_floor.is_some_and(|floor| prior.receipt.store_reading.is_none_or(|sample| sample < floor)) {
                    return Err(store_time_order());
                }
                meta.require_store_writer(Some((incarnation, fence, prior.receipt.basis.position(), attempt)))?;
                return Ok(decide::Decision::Answer(replay(&prior.receipt)));
            }
            meta.check_store_writer_claim(incarnation, fence)?;
            (FoldMetaEffect::ClaimStoreWriter { incarnation, fence, attempt }, Outcome::Then)
        }
        WriterChange::Close(fence) => {
            if fence.writer.is_some() {
                return Err(Anomaly::incorrect("rtdb.store/writer-close", "A close command cannot claim the writer"));
            }
            if !meta.check_store_writer_fence(incarnation, fence)? {
                let owned = prior.filter(|prior| matches!(prior.receipt.outcome,
                    Outcome::StoreWriterClosed { epoch, .. } if epoch == fence.epoch))
                    .ok_or_else(|| Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/writer-close-unavailable",
                        "The closed writer has no exact original closure receipt"))?;
                return Ok(decide::Decision::Answer(replay(&owned.receipt)));
            }
            (FoldMetaEffect::StoreWriterFence { incarnation, fence }, close_outcome(meta, head, fence.epoch))
        }
        WriterChange::Handoff(handoff) => {
            if let Some(prior) = prior {
                if prior.fingerprint != fingerprint {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/writer-handoff-operation",
                        "The writer handoff operation already names a different request"));
                }
                return Ok(decide::Decision::Answer(replay(&prior.receipt)));
            }
            let fence = meta.prepare_store_writer_handoff(incarnation, handoff)?;
            (FoldMetaEffect::StoreWriterHandoff { incarnation, handoff }, close_outcome(meta, head, fence.epoch))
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
    let cut = Cut { basis: Basis::new(incarnation, position), system_time };
    let tx = ResolvedTransact {
        fingerprint, receipt: receipt(cut, outcome), effects: vec![Effect::Meta(effect)], before: None,
        receipt_namespace: namespace, admitted_at: now, workload: None, workload_digest: None,
        request: Some(canonical_request), timed_store: None, adapter_frame: None,
    };
    Ok(decide::Decision::Append { position, tx, cut })
}
