use std::{collections::VecDeque, sync::Arc};

use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::PlacedAttempt;
use rtdb_index::read::{Read, Suffix, read};
use rtdb_types::{Anomaly, Result, SourcePosition, Timestamp, TransactionKey, kernel::Pos};

use crate::{
    PredecessorHead, Resolve, ResolveInput, ResolveRequest, control_order, overflow, tx_id,
    resolved_tx::ResolvedTx,
    source::SourceTransaction,
    source_failure::SourceFailure,
    system_time::DEFAULT_SYSTEM_TIME_LEAD_MICROS,
    writer::{TransactionWriter, WriterPublication},
};

struct ResolvedHead {
    key: TransactionKey,
    receipt_time: Option<Option<Timestamp>>,
}

pub struct TxResolver {
    system_time_lead_micros: u64,
    resolved_head: Option<ResolvedHead>,
    source_position: SourcePosition,
    external_token: Option<Vec<u8>>,
    queue: VecDeque<Arc<ResolvedTx>>,
    memory: Arc<MemoryBudget>,
    token_reservation: Arc<MemoryReservation>,
    queue_reservation: Arc<MemoryReservation>,
    resolve: Arc<dyn Resolve>,
}
impl TxResolver {
    pub fn new(
        seed: Option<TransactionKey>,
        source_position: SourcePosition,
        external_token: Option<Vec<u8>>,
        memory: &Arc<MemoryBudget>,
        resolve: Arc<dyn Resolve>,
    ) -> Result<Self> {
        let token_reservation = memory.reserve(external_token.as_ref().map_or(0, Vec::capacity).checked_add(512).ok_or_else(overflow)?)?;
        let queue_reservation = memory.reserve(128 + 8 * std::mem::size_of::<Arc<ResolvedTx>>())?;
        Ok(Self {
            system_time_lead_micros: DEFAULT_SYSTEM_TIME_LEAD_MICROS,
            resolved_head: seed.map(|key| ResolvedHead {
                key,
                receipt_time: None,
            }),
            source_position,
            external_token,
            queue: VecDeque::with_capacity(8),
            memory: Arc::clone(memory),
            token_reservation,
            queue_reservation,
            resolve,
        })
    }
    pub fn with_system_time_lead(mut self, microseconds: u64) -> Self {
        self.system_time_lead_micros = microseconds;
        self
    }

    pub fn resolved_head(&self) -> Option<TransactionKey> { self.resolved_head.as_ref().map(|head| head.key) }
    /// The position after the resolved head: the next batch's position where nothing else is appended between batches.
    pub fn next_position(&self) -> Result<Pos> {
        let next = self.resolved_head().map_or(Ok(0), |head| head.tx_id.0.checked_add(1).ok_or_else(overflow))?;
        u64::try_from(next).map(Pos).map_err(|_| overflow())
    }
    fn observed_receipt_time(&self) -> Option<Option<Timestamp>> {
        self.resolved_head.as_ref().map_or(Some(None), |head| head.receipt_time)
    }
    fn predecessor(&self) -> PredecessorHead {
        PredecessorHead {
            head: self.resolved_head(),
            receipt_time: self.observed_receipt_time(),
            staged: !self.queue.is_empty(),
            system_time_lead_micros: self.system_time_lead_micros,
        }
    }

    pub fn receipt_clock_ready(&self) -> bool { self.observed_receipt_time().is_some() }

    pub fn preserve_receipt_clock(&mut self, previous: &Self) {
        if let (Some(head), Some(prior)) = (&mut self.resolved_head, &previous.resolved_head)
            && head.key == prior.key
        {
            head.receipt_time = prior.receipt_time;
        }
    }

    pub async fn initialize_receipt_clock(&mut self, applied: Read) -> Result<()> {
        if let Some(head) = &mut self.resolved_head && head.receipt_time.is_none() {
            if applied.tx_basis() != Some(head.key) {
                return Err(Anomaly::fault("rtdb.tx/receipt-predecessor", "The receipt clock requires the exact applied predecessor"));
            }
            head.receipt_time = Some(self.resolve.head_receipt_time(applied, head.key).await?);
        }
        Ok(())
    }
    pub fn source_position(&self) -> SourcePosition { self.source_position }
    pub fn external_token(&self) -> Option<&[u8]> { self.external_token.as_deref() }
    pub fn staged_rows(&self) -> Result<u64> { self.queue.iter().try_fold(0u64, |rows, tx| rows.checked_add(tx.writes().row_count()?).ok_or_else(overflow)) }
    pub fn advance_source(&mut self, position: SourcePosition) -> Result<()> {
        if position < self.source_position { return Err(Anomaly::fault("rtdb.tx/source-watermark", "Resolve-side source watermark moved backwards")); }
        self.source_position = position;
        Ok(())
    }
    pub fn observe_applied_serving(&mut self, key: TransactionKey) -> Result<()> {
        if !self.queue.is_empty() || self.resolved_head().is_some_and(|previous| {
            previous.tx_id >= key.tx_id || previous.system_time > key.system_time
        }) {
            return Err(Anomaly::fault("rtdb.tx/serving-predecessor", "The serving transaction does not extend the physical prefix"));
        }
        self.resolved_head = Some(ResolvedHead { key, receipt_time: self.observed_receipt_time() });
        self.advance_source(self.source_position.max(SourcePosition(key.tx_id.0)))
    }

    /// Transfers the oldest staged value before the read-back caller validates and applies it.
    pub fn take_head(&mut self) -> Option<Arc<ResolvedTx>> { self.queue.pop_front() }
    pub fn discard_staged(&mut self) { self.queue.clear(); }
    pub fn resolving_read(&self, durable: Read) -> Result<Read> {
        let resolving = if self.queue.is_empty() {
            durable
        } else {
            let writes = self.queue.iter().map(|tx| Arc::clone(tx.writes())).collect::<Vec<_>>();
            let suffix = Suffix { writes: &writes, meta: durable.meta() };
            read(durable.head(), Some(suffix), durable.cut())?
        };
        if resolving.tx_basis() != self.resolved_head() { return Err(Anomaly::fault("rtdb.tx/resolved-basis", "Resolver head differs from durable and staged snapshots")); }
        Ok(resolving)
    }

    /// Stages the skipped transaction outcome after its source payload has been persisted for inspection.
    pub async fn resolve_skipped(&mut self, durable: Read, at: Pos, position: SourcePosition, log_time: Timestamp, attempt: Option<PlacedAttempt>) -> Result<Arc<ResolvedTx>> {
        let reason = Anomaly::fault("xtdb/skipped-tx", "Transaction was skipped");
        self.resolve_source_abort(durable, at, position, log_time, attempt, reason, false).await
    }

    pub async fn resolve_placed_fence(&mut self, durable: Read, at: Pos, attempt: PlacedAttempt, log_time: Timestamp) -> Result<Arc<ResolvedTx>> {
        let reason = Anomaly::new(rtdb_types::AnomalyCategory::Conflict, "rtdb/attempt-fenced",
            "The receiver closed the original attempt before it could apply");
        self.resolve_source_abort(durable, at, attempt.position(), log_time, Some(attempt), reason, true).await
    }

    pub async fn resolve_source_abort(&mut self, durable: Read, at: Pos, position: SourcePosition, log_time: Timestamp, attempt: Option<PlacedAttempt>, reason: Anomaly, fenced: bool) -> Result<Arc<ResolvedTx>> {
        let read = self.resolving_read(durable)?;
        let input = ResolveInput::SourceAbort { position, log_time, attempt, reason, fenced };
        let outcome = self.resolve.resolve(ResolveRequest { read, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time)
    }

    pub async fn resolve_source(&mut self, durable: Read, at: Pos, position: SourcePosition, log_time: Timestamp, request: SourceTransaction) -> Result<Arc<ResolvedTx>> {
        rtdb_types::boxed_with(self, |this| this.resolve_source_for_writer(durable, at, position, log_time, request, None)).await
    }

    pub async fn resolve_source_for_writer(&mut self, durable: Read, at: Pos, position: SourcePosition, log_time: Timestamp, request: SourceTransaction,
        writer: Option<WriterPublication<'_>>,
    ) -> Result<Arc<ResolvedTx>> {
        rtdb_types::boxed_with(self, |this| this.resolve_source_at(durable, at, position, log_time, request, writer)).await
            .map_err(Anomaly::from)
    }

    /// `at` is the log position reserved for the batch, which is its transaction id; `position` is where its request
    /// was read from the source log.
    async fn resolve_source_at(&mut self, durable: Read, at: Pos, position: SourcePosition, log_time: Timestamp,
        request: SourceTransaction, writer: Option<WriterPublication<'_>>,
    ) -> std::result::Result<Arc<ResolvedTx>, SourceFailure> {
        let read = self.resolving_read(durable)?;
        let input = ResolveInput::Source { position, log_time, request, writer };
        let outcome = self.resolve.resolve(ResolveRequest { read, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time).map_err(SourceFailure::from)
    }

    pub async fn resolve_external(
        &mut self,
        durable: Read,
        at: Pos,
        now: Timestamp,
        system_time: Option<Timestamp>,
        token: Option<Vec<u8>>,
        writer: &mut dyn TransactionWriter,
    ) -> Result<Arc<ResolvedTx>> {
        let read = self.resolving_read(durable)?;
        let input = ResolveInput::External { position: self.source_position, now, system_time, token, writer };
        let outcome = self.resolve.resolve(ResolveRequest { read, at, predecessor: self.predecessor(), input }).await?;
        self.stage_resolved(outcome.resolved, outcome.receipt_time)
    }

    pub fn prepared_publication_key(&self, at: Pos, appended: Timestamp) -> Result<TransactionKey> {
        Ok(TransactionKey { tx_id: tx_id(at)?, system_time: self.predecessor().smooth(appended)? })
    }

    fn previous_system_time(&self) -> Option<i64> { self.resolved_head().map(|key| key.system_time.0) }

    fn stage_resolved(
        &mut self,
        resolved: ResolvedTx,
        receipt_time: Timestamp,
    ) -> Result<Arc<ResolvedTx>> {
        let position = resolved.source_position();
        if position < self.source_position { return Err(Anomaly::fault("rtdb.tx/source-watermark", "Resolve-side source watermark moved backwards")); }
        let key = resolved.result().tx_key();
        match control_order::source_order(
            resolved.placed_attempt().is_some(), position.0, self.resolved_head().map(|head| head.tx_id.0), key.tx_id.0,
        ) {
            control_order::SourceOrder::PlacedPositionMismatch =>
                return Err(Anomaly::fault("rtdb.tx/placed-attempt-position", "A placed attempt must match its transaction result")),
            control_order::SourceOrder::Nonadvancing =>
                return Err(Anomaly::fault("rtdb.tx/transaction-order", "Resolved transaction position does not advance its predecessor")),
            control_order::SourceOrder::Admitted => (),
        }
        if resolved.writes().tx_key() != key
            || key.system_time == Timestamp::MAX
            || !crate::system_time::advances(self.previous_system_time(), key.system_time.0)
        {
            return Err(Anomaly::fault("rtdb.tx/system-time", "Resolved transaction does not advance its predecessor's system time"));
        }
        let next_token_charge = resolved.external_token_buffer().map(|token| self.memory.reserve(token.capacity().checked_add(512).ok_or_else(overflow)?)).transpose()?;
        if self.queue.len() == self.queue.capacity() {
            let capacity = self.queue.capacity().max(4).checked_mul(2).ok_or_else(overflow)?;
            let charge = self.memory.reserve(capacity.checked_mul(std::mem::size_of::<Arc<ResolvedTx>>()).and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?)?;
            self.queue.reserve_exact(capacity - self.queue.len());
            self.queue_reservation = charge;
        }
        let resolved = Arc::new(resolved);
        self.queue.push_back(Arc::clone(&resolved));
        self.resolved_head = Some(ResolvedHead { key, receipt_time: Some(Some(receipt_time)) });
        self.source_position = position;
        if let Some(token) = resolved.external_token_buffer() {
            self.external_token = Some(token.clone());
            self.token_reservation = next_token_charge.ok_or_else(|| Anomaly::fault("rtdb.tx/token-reservation", "External token has no reservation"))?;
        }
        Ok(resolved)
    }
}
