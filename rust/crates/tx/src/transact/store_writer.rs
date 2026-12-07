use rtdb_fold_persisted::meta::FoldMetaView;
use super::*;

pub(super) mod close_cut;

pub(super) fn receipt_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb.store/writer-fence/receipt/v1").into()
}

impl Transact {
    pub fn set_store_writer(database_id: [u8; 16], fence: StoreWriterFence) -> Self {
        WriterCommand { database_id, change: WriterChange::Close(fence) }.transaction()
    }

    pub fn claim_store_writer(database_id: [u8; 16], fence: StoreWriterFence, attempt: [u8; 16]) -> Self {
        WriterCommand { database_id, change: WriterChange::Claim { fence, attempt } }.transaction()
    }

    pub fn handoff_store_writer(database_id: [u8; 16], handoff: StoreWriterHandoff) -> Self {
        WriterCommand { database_id, change: WriterChange::Handoff(handoff) }.transaction()
    }

    /// The successor claim's earliest admissible clock sample.
    pub fn store_writer_reading_floor(&self) -> Option<Timestamp> {
        matches!(self.store_writer_change(), Some(WriterCommand { change: WriterChange::Claim { .. }, .. }))
            .then_some(self.window.not_before).flatten()
    }

    pub(super) fn store_writer_change(&self) -> Option<WriterCommand> {
        match self.guards.as_slice() {
            [Guard::SetStoreWriter { database_id, fence }] =>
                Some(WriterCommand { database_id: *database_id, change: WriterChange::Close(*fence) }),
            [Guard::ClaimStoreWriter { database_id, fence, attempt }] =>
                Some(WriterCommand { database_id: *database_id, change: WriterChange::Claim { fence: *fence, attempt: *attempt } }),
            [Guard::HandoffStoreWriter { database_id, handoff }] =>
                Some(WriterCommand { database_id: *database_id, change: WriterChange::Handoff(*handoff) }),
            _ => None,
        }
    }
}

impl TransactState {
    /// Confirm the exact retained receipt while its handoff still governs the writer.
    pub fn store_writer_handoff_receipt(&self, set: &rtdb_fold_persisted::persisted::ReadSet, handoff: StoreWriterHandoff) -> Result<Lookup<Receipt>> {
        let request = Transact::handoff_store_writer(self.cut().basis.database_id(), handoff);
        let meta = &self.head().meta;
        let found = self.tx_status(set, &request.key, Some(receipt_namespace()))?;
        let Lookup::Found(receipt) = found else { return Ok(found); };
        if meta.current_writer_handoff() != Some(handoff)
            || meta.writer_handoff_at(receipt.basis.position()) != Some(handoff)
            || !matches!(receipt.outcome, Outcome::StoreWriterClosed { .. })
        {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/stale-writer",
                "The store writer handoff is no longer current"));
        }
        Ok(Lookup::Found(receipt))
    }
}

pub(super) struct WriterCommand {
    database_id: [u8; 16],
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
        let Self { database_id, change } = *self;
        let mut hash = Sha256::new();
        let guard = match change {
            WriterChange::Close(fence) => {
                hash.update(b"rtdb.store/writer-fence/v1\0");
                hash.update(database_id);
                hash.update(fence.epoch.to_be_bytes());
                if let Some(writer) = fence.writer { hash.update(writer); }
                Guard::SetStoreWriter { database_id, fence }
            }
            WriterChange::Claim { fence, attempt } => {
                hash.update(b"rtdb.store/writer-claim/v1\0");
                hash.update(database_id);
                hash.update(fence.epoch.to_be_bytes());
                if let Some(writer) = fence.writer { hash.update(writer); }
                hash.update(attempt);
                Guard::ClaimStoreWriter { database_id, fence, attempt }
            }
            WriterChange::Handoff(handoff) => {
                hash.update(b"rtdb.store/writer-handoff/v1\0");
                hash.update(database_id);
                hash.update(handoff.operation);
                Guard::HandoffStoreWriter { database_id, handoff }
            }
        };
        Transact {
            key: hash.finalize().to_vec(), require: Vec::new(), window: Window::default(),
            guards: vec![guard],
            ops: vec![Op::Store(StoreAppend { alternative: None, writes: Vec::new(), bounds: Vec::new(), derives: Vec::new(), window: Window::default() })],
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Default::default(),
        }
    }
}

pub(super) fn close_outcome(meta: &db_writer::FoldMeta, head: Cut, epoch: u64) -> Outcome {
    let previous = meta.writer_claim_at(head.basis.position());
    Outcome::StoreWriterClosed { epoch, final_cut: head, previous }
}

pub(super) struct WriterChangeResolve<'a> {
    pub(super) request: &'a Transact,
    pub(super) command: WriterCommand,
    pub(super) position: u64,
    /// The time the grant of `position` assigned, `None` where no grant assigned one.
    pub(super) time: Option<super::pipeline::GrantedTime>,
    pub(super) commit_ts: Option<Timestamp>,
    pub(super) now: Timestamp,
    pub(super) fingerprint: [u8; 32],
    pub(super) canonical_request: CanonicalRequest,
    pub(super) prior: Option<&'a StoredReceipt>,
}

pub(super) fn resolve_change(view: &state::View<'_>, input: WriterChangeResolve<'_>) -> Result<decide::Decision> {
    let WriterChangeResolve { request, command, position, time, commit_ts, now, fingerprint, canonical_request, prior } = input;
    view.settlement.require_ready()?;
    let WriterCommand { database_id, change } = command;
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
                meta.require_store_writer(Some((database_id, fence, prior.receipt.basis.position(), attempt)))?;
                return Ok(decide::Decision::Answer(replay(&prior.receipt)));
            }
            meta.check_store_writer_claim(database_id, fence)?;
            (FoldMetaEffect::ClaimStoreWriter { database_id, fence, attempt }, Outcome::Then)
        }
        WriterChange::Close(fence) => {
            if fence.writer.is_some() {
                return Err(Anomaly::incorrect("rtdb.store/writer-close", "A close command cannot claim the writer"));
            }
            if !meta.check_store_writer_fence(database_id, fence)? {
                let owned = prior.filter(|prior| matches!(prior.receipt.outcome,
                    Outcome::StoreWriterClosed { epoch, .. } if epoch == fence.epoch))
                    .ok_or_else(|| Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/writer-close-unavailable",
                        "The closed writer has no exact original closure receipt"))?;
                return Ok(decide::Decision::Answer(replay(&owned.receipt)));
            }
            (FoldMetaEffect::StoreWriterFence { database_id, fence }, close_outcome(meta, head, fence.epoch))
        }
        WriterChange::Handoff(handoff) => {
            if let Some(prior) = prior {
                if prior.fingerprint != fingerprint {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/writer-handoff-operation",
                        "The writer handoff operation already names a different request"));
                }
                return Ok(decide::Decision::Answer(replay(&prior.receipt)));
            }
            let fence = meta.prepare_store_writer_handoff(database_id, handoff)?;
            (FoldMetaEffect::StoreWriterHandoff { database_id, handoff }, close_outcome(meta, head, fence.epoch))
        }
    };
    if position <= head.basis.position() || prior.is_some() {
        return Err(invalid_record());
    }
    let system_time = match time {
        Some(granted) => granted,
        None => crate::system_time::assign(
            None,
            (head.basis.position() > 0).then_some(head.system_time.0),
            crate::system_time::TimeReq::Observed(now.0),
        ).map(Timestamp),
    }.map_err(crate::system_time::time_refusal)?;
    let cut = Cut { basis: Basis::new(database_id, position), system_time };
    let commit_ts = commit_ts.unwrap_or_else(|| cut.system_time.max(meta.census_fold().moment_time()));
    let tx = ResolvedTransact {
        fingerprint, receipt: receipt(cut, outcome), effects: vec![Effect::Meta(effect)], before: None,
        receipt_namespace: namespace, admitted_at: now, commit_ts, workload: None, workload_digest: None,
        request: Some(canonical_request), timed_store: None, adapter_frame: None, receipt_elsewhere: false,
    };
    Ok(decide::Decision::Append { position, tx, cut })
}
