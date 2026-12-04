use std::sync::Arc;

use prost::Message;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{PlacedAttempt, envelope::{ReplicaBody, ReplicaEnvelope}};
use rtdb_format::generated::xtdb::log::proto::{self, AcceptanceStage, resolved_tx::DbOp};
use rtdb_index::StagedWrite;
use rtdb_types::{Anomaly, AnomalyCategory, Result, SourcePosition, Timestamp};

use crate::{TransactionResult, overflow};
use crate::control_order::staging_clock_upper;
use crate::replica::uncovered;
use crate::writer::WriterPublication;

pub struct OwnedReplicaBody { body: ReplicaBody, _reservation: Arc<MemoryReservation>, _table_reservations: Vec<Arc<MemoryReservation>> }
impl OwnedReplicaBody {
    pub fn body(&self) -> &ReplicaBody { &self.body }
    fn acceptance_stage(&self) -> Option<&AcceptanceStage> {
        let ReplicaBody::ResolvedTx(tx) = &self.body else { return None; };
        tx.acceptance_stage.as_ref()
    }
}

#[derive(Clone, Copy)]
pub enum ResolvedInput {
    Position(SourcePosition),
    Placed(PlacedAttempt),
}

impl ResolvedInput {
    pub fn position(self) -> SourcePosition {
        match self { Self::Position(position) => position, Self::Placed(attempt) => attempt.position() }
    }
}

pub struct ResolvedTx {
    writes: Arc<StagedWrite>,
    result: TransactionResult,
    input: ResolvedInput,
    external_token: Option<Vec<u8>>,
    db_op: Option<DbOp>,
    inline_replica: Option<OwnedReplicaBody>,
    _reservation: Arc<MemoryReservation>,
}

impl ResolvedTx {
    /// Retains the resolved deltas and assigns event origins when the writer records them.
    pub fn new(
        writes: StagedWrite, result: TransactionResult, input: ResolvedInput, token: Option<Vec<u8>>,
        db_op: Option<DbOp>, memory: &Arc<MemoryBudget>, write_event_origins: bool,
    ) -> Result<Self> {
        let bound = 4096usize.checked_add(token.as_ref().map_or(0, Vec::capacity)).and_then(|bytes| bytes.checked_add(db_op_bytes(db_op.as_ref()).ok()?)).and_then(|bytes| bytes.checked_add(result.error().map(crate::values::anomaly_bytes).transpose().ok()?.unwrap_or(0))).ok_or_else(overflow)?;
        let reservation = memory.reserve(bound)?;
        let writes = if write_event_origins && writes.row_count()? > 0 { writes.assign_event_origins(memory)? } else { writes };
        Ok(Self { writes: Arc::new(writes), result, input, external_token: token, db_op, inline_replica: None, _reservation: reservation })
    }

    pub fn writes(&self) -> &Arc<StagedWrite> { &self.writes }
    pub fn result(&self) -> &TransactionResult { &self.result }
    pub fn source_position(&self) -> SourcePosition { self.input.position() }
    pub fn placed_attempt(&self) -> Option<PlacedAttempt> {
        match self.input { ResolvedInput::Placed(attempt) => Some(attempt), ResolvedInput::Position(_) => None }
    }
    pub fn external_token(&self) -> Option<&[u8]> { self.external_token.as_deref() }
    pub(crate) fn external_token_buffer(&self) -> Option<&Vec<u8>> { self.external_token.as_ref() }
    pub fn db_op(&self) -> Option<&DbOp> { self.db_op.as_ref() }
    pub fn inline_replica_body(&self) -> Option<&ReplicaBody> { self.inline_replica.as_ref().map(OwnedReplicaBody::body) }
    pub fn staging_clock_upper(&self) -> Option<Timestamp> {
        self.inline_replica.as_ref()?.acceptance_stage()?.clock_upper_micros.map(Timestamp)
    }

    pub fn prepare_inline_replica(&mut self, writer: Option<&WriterPublication<'_>>, until: Timestamp, log_before: Option<rtdb_types::TimedLogCutoff>, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (writer, maximum) = if log_before.is_some() {
            writer.and_then(|writer| writer.maximum_timed_original_bytes.map(|maximum| (writer, maximum)))
                .ok_or_else(|| Anomaly::unsupported(
                    "rtdb.owned/timed-original-quorum-unavailable",
                    "The installed log cannot enforce the original quorum cutoff",
                ))?
        } else {
            writer.and_then(|writer| writer.maximum_inline_bytes.map(|maximum| (writer, maximum)))
                .ok_or_else(|| Anomaly::unsupported("rtdb.owned/replica-inline-unavailable", "The writer has no installed inline replica limit"))?
        };
        // The sample uses a fixed-width field. Reserving it before the
        // capacity check makes substituting the live sample size invariant.
        // The sealed log cutoff and certificate digest are the only source
        // for the guarded append, so the frame cannot name other clock evidence.
        let mut body = self.encode_replica_body(memory, Some(AcceptanceStage {
            clock_upper_micros: Some(0), cutoff_micros: Some(until.0),
            log_cutoff_micros: log_before.map(|cutoff| cutoff.before().0),
            clock_certificate_sha256: log_before.map(|cutoff| cutoff.certificate_sha256().to_vec()),
        }))?;
        if ReplicaEnvelope::maximum_encoded_len(body.body()) > maximum {
            return Err(Anomaly::incorrect("rtdb.owned/replica-inline-bound", "The resolved transaction exceeds the writer's inline replica limit").with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded));
        }
        // The effect and receipt are encoded, and the candidate can still be discarded.
        // Round up the sampled clock because its microsecond coordinate was truncated.
        let Some(upper) = staging_clock_upper((writer.clock)().0, until.0) else {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.owned/expired", "Owned transaction reached its deadline before staging"));
        };
        let ReplicaBody::ResolvedTx(proto::ResolvedTx { acceptance_stage: Some(stage), .. }) = &mut body.body else {
            return Err(Anomaly::fault("rtdb.tx/acceptance-stage", "Prepared replica body has no acceptance stage"));
        };
        stage.clock_upper_micros = Some(upper);
        self.inline_replica = Some(body);
        Ok(())
    }

    /// Serializes only this transaction's deltas, including zero-row schema declarations.
    /// The append owner supplies the term and sequence after obtaining this body.
    pub fn to_replica_body(&self, memory: &Arc<MemoryBudget>) -> Result<OwnedReplicaBody> {
        let stage = self.inline_replica.as_ref().and_then(OwnedReplicaBody::acceptance_stage).cloned();
        self.encode_replica_body(memory, stage)
    }

    fn encode_replica_body(&self, memory: &Arc<MemoryBudget>, acceptance_stage: Option<AcceptanceStage>) -> Result<OwnedReplicaBody> {
        let mut tables = Vec::new();
        let mut table_reservations = Vec::new();
        let mut bound = 65_536usize.checked_add(db_op_bytes(self.db_op.as_ref())?).ok_or_else(overflow)?;
        for (table, write) in self.writes.tables() {
            let batch = write.batch().ok_or_else(|| Anomaly::fault("rtdb.tx/missing-table-batch", "Resolved table declaration has no Arrow batch"))?;
            let declaration_page;
            let page = if write.declared_columns().is_empty() {
                batch.arrow()
            } else {
                let schema = rtdb_format::catalog::schema_with_declarations(
                    batch.arrow().schema_ref().as_ref().clone(), write.declared_columns(),
                )?;
                declaration_page = batch.arrow().clone().with_schema(Arc::new(schema))
                    .map_err(|error| Anomaly::incorrect("rtdb.tx/declaration-schema", error.to_string()))?;
                &declaration_page
            };
            let history_page;
            let page = if write.is_adopted_history() {
                let mut metadata = page.schema_ref().metadata().clone();
                metadata.insert(crate::replica::ADOPTED_HISTORY_METADATA.into(), "1".into());
                history_page = page.clone().with_schema(Arc::new(page.schema_ref().as_ref().clone().with_metadata(metadata)))
                    .map_err(|error| uncovered(error.to_string()))?;
                &history_page
            } else { page };
            let bytes = crate::ipc::encode(page.schema_ref(), [page], memory)?;
            let name = format!("{}/{}", table.schema, table.table);
            bound = bound.checked_add(name.capacity()).and_then(|bound| bound.checked_add(512)).ok_or_else(overflow)?;
            let (bytes, reservation) = bytes.into_parts();
            tables.push((name, bytes));
            table_reservations.push(reservation);
        }
        let error = self.result.encoded_error()?;
        bound = bound.checked_add(error.as_ref().map_or(0, |error| error.as_slice().len())).and_then(|bound| bound.checked_add(self.external_token.as_ref().map_or(0, Vec::capacity))).ok_or_else(overflow)?;
        let reservation = memory.reserve(bound)?;
        let key = self.result.tx_key();
        let placed_attempt = match self.input {
            ResolvedInput::Placed(attempt) => Some(rtdb_format::envelope::encode_replica_outcome_attempt(attempt).into()),
            ResolvedInput::Position(_) => None,
        };
        let body = ReplicaBody::ResolvedTx(proto::ResolvedTx {
            tx_id: Some(key.tx_id.0), system_time_micros: Some(key.system_time.0), committed: Some(self.result.committed()), error: error.map(|error| bytes::Bytes::copy_from_slice(error.as_slice())),
            table_data: tables.into_iter().collect(),
            db_op: self.db_op.clone(), external_source_token: self.external_token.clone(), src_msg_id: Some(self.source_position().0),
            placed_attempt, acceptance_stage, search_delta: None, placed_slot_terminal: None, placed_direct_admission: None,
        });
        Ok(OwnedReplicaBody { body, _reservation: reservation, _table_reservations: table_reservations })
    }
}

fn db_op_bytes(operation: Option<&DbOp>) -> Result<usize> {
    let encoded = match operation { Some(DbOp::AttachDatabase(value)) => value.encoded_len(), Some(DbOp::DetachDatabase(value)) => value.encoded_len(), None => 0 };
    encoded.checked_mul(4).and_then(|bytes| bytes.checked_add(512)).ok_or_else(overflow)
}
