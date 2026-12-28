#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod native_step;

use rtdb_adapter_api::carried;
use rtdb_adapter_api::status::{field_refused, invalid_request_status};
use rtdb_adapter_api::typed as typed_wire;
use rtdb_adapter_api::typed::append::{self, AppendEnvelopeError};
use rtdb_adapter_api::typed::rows::SubmitBatch;
use rtdb_auth::{Right, RightSet, WritePath, WriteUse};
use rtdb_tx_contract::premises::FencePremises;
use typed_wire::{submit_cut_to_wire, submit_refusal_to_wire};
use rtdb_storage_encoding::coord::{DatabaseId, LogId, SpeculativeGeneration};
use rtdb_storage_encoding::reach::limit_of;
use rtdb_wire::told::{field::present};
use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use prost::Message;
use rtdb_typed_model::{model::TableName, submit::{self as tx, HistoryWindow}};
use rtdb_budget::memory::MemoryBudget;
use {rtdb_value::{error::Anomaly, id::TableRef, timestamp::Timestamp}};
use tonic::Status;

use crate::protocol::{
    Outcome, RefusalEffect, SubmitResult, Verb, WriterBinding, database::to_wire, proto::{self, Reason},
    decode::data as decode, fields::retry_identity,
    status::{RefusalVerbExt as _, WriteRefused, reason_for_anomaly, status_from_anomaly},
};

pub struct SubmitFrame {
    pub(crate) database: DatabaseId,
    pub(crate) basis: Option<SpeculativeGeneration>,
    pub(crate) within: Option<HistoryWindow>,
    pub append_bytes: Option<usize>,
}

/// Admit the frame and distinguish wire errors from the typed envelope refusal.
pub fn submit(request: &rtdb_adapter_api::v1::TransactRequest, wire_bytes: usize) -> Result<SubmitFrame, Status> {
    if request.program() != Some(rtdb_adapter_api::v1::TransactionProgram::Structured) {
        return Err(invalid_request_status("Expected a structured transaction"));
    }
    let database = decode::database(&request.database_id)?;
    let _ = retry_identity(request.retry_identity.as_ref())?;
    let basis = request.basis_generation.as_ref().map(rtdb_adapter_api::typed::speculative_generation).transpose()?;
    let (not_before, before) = proto::HistoryWindow::limits(request.within.as_ref()).map_err(field_refused)?;
    let within = HistoryWindow::from_bounds(not_before.map(Timestamp), before.map(Timestamp))
        .map_err(|_| invalid_request_status("adapter history window requires not_before < before"))?;
    let append_bytes = match append::framing(request, wire_bytes) {
        Ok(usage) => Some(usage.bytes),
        Err(AppendEnvelopeError::EnvelopeExceeded) => None,
        Err(AppendEnvelopeError::Malformed(status)) => return Err(status),
        Err(AppendEnvelopeError::OverMemory(error)) => return Err(status_from_anomaly(error, RefusalEffect::NotApplied)),
    };
    Ok(SubmitFrame { database, basis, within, append_bytes })
}

#[derive(Debug)]
pub enum DataSubmitError {
    Malformed(Status),
    EnvelopeExceeded,
    RequiresOrderedControl,
    OverMemory(Anomaly),
}

impl DataSubmitError {
    /// What a caller is told of a submission that cannot be lowered. A malformed one keeps the reason that its reader gave.
    pub(crate) fn reason(self) -> Reason {
        match self {
            Self::RequiresOrderedControl => Reason::Unsupported(proto::Unsupported { feature: "ordered-control".into() }),
            Self::EnvelopeExceeded => Reason::AppendEnvelopeExceeded(proto::Empty {}),
            Self::OverMemory(error) => reason_for_anomaly(&error),
            Self::Malformed(status) => super::status::decode_status_refusal(&status)
                .and_then(|refusal| refusal.reason())
                .unwrap_or(Reason::InvalidRequest(Default::default())),
        }
    }
}

impl From<Status> for DataSubmitError {
    fn from(error: Status) -> Self {
        Self::Malformed(error)
    }
}

impl From<AppendEnvelopeError> for DataSubmitError {
    fn from(error: AppendEnvelopeError) -> Self {
        match error {
            AppendEnvelopeError::Malformed(status) => Self::Malformed(status),
            AppendEnvelopeError::EnvelopeExceeded => Self::EnvelopeExceeded,
            AppendEnvelopeError::OverMemory(error) => Self::OverMemory(error),
        }
    }
}

/// Convert the outcome of an already applied record or a retained receipt of `database`.
pub fn complete_submit(database: DatabaseId, recorded: tx::Recorded) -> SubmitResult {
    let add_result = |add: tx::AddResult| proto::AddResult {
        mutation_ordinal: add.mutation_ordinal,
        effective_delta: add.effective_delta,
    };
    match recorded {
        tx::Recorded::Applied {
            head,
            batch_digest,
            adds,
            erasures,
            ..
        } => SubmitResult::Applied(proto::Applied {
            decision: None,
            replayed: false,
            commit: None,
            cut: Some(submit_cut_to_wire(database, head)),
            batch_digest: Bytes::copy_from_slice(&batch_digest),
            sealed: None,
            frame: None,
            adds: adds.into_iter().map(add_result).collect(),
            erasures: erasures.into_iter().map(|erasure| Bytes::copy_from_slice(&erasure)).collect(),
        }),
        tx::Recorded::Refused { head, cause } => refused_submit(database, Some(submit_cut_to_wire(database, head)), &cause, false),
    }
}

/// The reply to a submission the ordered transaction pipeline answered or recorded, from the receipt it returned.
/// A receipt from another database or without an adapter outcome leaves the outcome unknown.
pub fn receipt_submit(
    database: DatabaseId,
    receipt: &rtdb_typed_model::submit::AdapterReceipt,
) -> Outcome<SubmitResult> {
    use rtdb_storage_encoding::coord::LogCut;

    let unavailable = || proto::Reason::Unavailable(proto::Empty {});
    let evidence = native_step::receipt(database.0, receipt.basis.database_id(), receipt.adapter.as_ref())
        .ok_or_else(unavailable)?;
    let db_log = rtdb_storage_encoding::coord::LogId::of(database);
    let applied = tx::Head {
        cut: LogCut {
            log: db_log,
            through: receipt.basis.version(),
        },
        time: Some(receipt.system_time),
    };
    match evidence {
        tx::Evidence::Validated { head, fences } => {
            // A receipt of fences answers no request that the wire can carry.
            if !native_step::validates(db_log.bytes(), head.cut.log.bytes(), fences.is_some()) { return Err(unavailable()); }
            Ok(SubmitResult::Validated(proto::Validated {
                cut: Some(submit_cut_to_wire(database, *head)),
            }))
        }
        // A key whose receipt was erased or undone is decided. It is no refusal of this request, so it has its own outcome.
        tx::Evidence::Unrecorded(tx::Refusal::RetryUnverifiable { position }) => {
            Ok(SubmitResult::AnswerErased(proto::AnswerErased {
                cut: Some(proto::Cut { database_id: to_wire(database), position: Some(position.0), time_micros: None }),
                ..Default::default()
            }))
        }
        tx::Evidence::Unrecorded(refusal) => Ok(refused_submit(database, None, refusal, evidence.prior_use_unknown())),
        tx::Evidence::Applied { .. } | tx::Evidence::Refused(_) => {
            let mut result = evidence.recorded(applied).map(|recorded| complete_submit(database, recorded)).ok_or_else(unavailable)?;
            if let SubmitResult::Applied(applied) = &mut result {
                applied.decision = receipt.decision.map(|binding| proto::DecisionEvidence { salt: Bytes::copy_from_slice(&binding.salt) });
                applied.replayed = receipt.replayed;
            }
            Ok(result)
        }
    }
}

fn refused_submit(database: DatabaseId, recorded_at: Option<proto::Cut>, refusal: &tx::Refusal, prior_use_unknown: bool) -> SubmitResult {
    let reason = submit_refusal_to_wire(database, refusal);
    // The writer decided the submit, and it says where an earlier one under the key can stand.
    let refused = if native_step::refusal_settled(prior_use_unknown) { WriteRefused::settled(reason) } else { WriteRefused::open(reason) };
    let effect = refused.effect(Verb::Transact);
    SubmitResult::Refused { recorded_at, reason: refused.into_reason(), effect, evidence: None, appended_nothing: false }
}

/// Lower a typed submission for the bound writer's log. Its rows are decoded by table; each put names one.
/// A floor or a requirement for keeper votes needs the ordered control port.
pub fn lower_data_submit(
    writer: &WriterBinding,
    request: &rtdb_adapter_api::v1::TransactRequest,
    wire_bytes: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<tx::Submit, DataSubmitError> {
    use native_step::DataFrame;
    let frame = submit(request, wire_bytes)?;
    let ordered = native_step::ordered_frame(
        request.expect_versions.is_some(), request.require_keeper_quorum,
    );
    let append_bytes = match native_step::data_frame(frame.append_bytes, ordered, frame.database.0, writer.database.0) {
        DataFrame::EnvelopeExceeded => return Err(DataSubmitError::EnvelopeExceeded),
        DataFrame::RequiresOrder => return Err(DataSubmitError::RequiresOrderedControl),
        DataFrame::WrongDatabase => return Err(invalid_request_status("adapter submission names another database").into()),
        DataFrame::Decode(size) => size,
    };
    let transaction = decode_transaction(request, frame.within, append_bytes, memory)?;
    if !transaction.fences.is_empty() {
        return Err(invalid_request_status("Fence premises require an ordered adapter submission").into());
    }
    Ok(transaction.bind(writer.db_log))
}

pub struct DecodedSubmit {
    pub database: DatabaseId,
    pub order: Option<SubmitOrder>,
}

pub struct SubmitOrder {
    pub transaction: Result<SubmitTransaction, DataSubmitError>,
    pub basis: Option<SpeculativeGeneration>,
    pub report_work: bool,
    pub commit_requirement: rtdb_frame_evidence::commit_proof::CommitRequirement,
    /// The versions a fresh decision requires.
    pub versions: Option<rtdb_domain::table_versions::VersionExpectation>,
    /// The digest the decision's signed commitment binds.
    pub request: rtdb_storage_encoding::hash::Digest,
}

impl DecodedSubmit {
    pub fn decode(request: &rtdb_adapter_api::v1::TransactRequest, wire_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<Self, Status> {
        let frame = submit(request, wire_bytes)?;
        let versions = crate::protocol::table_versions::expectation(request.expect_versions.as_ref())?;
        let order = frame.append_bytes.map(|append_bytes| SubmitOrder {
            transaction: decode_transaction(request, frame.within, append_bytes, memory),
            basis: frame.basis,
            report_work: request.report_work,
            commit_requirement: rtdb_frame_evidence::commit_proof::CommitRequirement::for_reply(request.require_keeper_quorum),
            versions,
            request: rtdb_adapter_api::evidence::request::submit_digest(request),
        });
        Ok(Self { database: frame.database, order })
    }

    pub fn required_rights(&self) -> RightSet {
        self.order.as_ref()
            .and_then(|order| order.transaction.as_ref().ok())
            .map_or_else(|| RightSet::only(Right::Write), SubmitTransaction::required_rights)
    }
}

pub struct SubmitTransaction {
    retry_key: rtdb_domain::retry_identity::RetryIdentity,
    pub(crate) guards: Vec<tx::Guard>,
    pub(crate) ops: Vec<tx::Mutation>,
    within: Option<tx::HistoryWindow>,
    blinding: Option<tx::Blinding>,
    pub fences: FencePremises,
}

impl SubmitTransaction {
    /// The client's retry key, which scopes the submission's receipt and the pins armed on it.
    pub fn retry_key(&self) -> &rtdb_domain::retry_identity::RetryIdentity { &self.retry_key }

    pub fn required_rights(&self) -> RightSet {
        let ops = || self.ops.iter();
        RightSet::of_write(WritePath::Typed, WriteUse {
            erases: ops().any(|op| matches!(op, tx::Mutation::Erase(_))),
            writes: !rtdb_typed_engine::submit::erases_only(&self.ops),
            reads: !self.guards.is_empty() || tx::reads_rows(&self.ops),
        })
    }

    pub fn bind(self, db_log: LogId) -> tx::Submit {
        tx::Submit {
            fence_lineage: None,
            blinding: self.blinding,
            database_id: db_log.bytes(),
            retry_key: self.retry_key,
            guards: self.guards,
            ops: self.ops,
            within: self.within,
        }
    }
}

fn lower_common_guards(request: &rtdb_adapter_api::v1::TransactRequest) -> Result<Vec<tx::Guard>, Status> {
    request.guards.iter().map(typed_wire::guard).collect()
}

fn decode_transaction(
    request: &rtdb_adapter_api::v1::TransactRequest, within: Option<tx::HistoryWindow>, append_bytes: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<SubmitTransaction, DataSubmitError> {
    let rows = bounded_rows(request, append_bytes, memory)?;
    let ops = decode_ops(request, &rows)?;
    Ok(SubmitTransaction {
        retry_key: retry_identity(request.retry_identity.as_ref())?,
        guards: lower_common_guards(request)?,
        blinding: blinding(request)?,
        ops,
        within,
        fences: FencePremises {
            claims: Vec::new(),
            expected_incarnation: expected_incarnation(request)?,
        },
    })
}

/// The incarnation that the write is for, or none if the request says that any is right. Silence is refused.
fn expected_incarnation(request: &rtdb_adapter_api::v1::TransactRequest) -> Result<Option<rtdb_typed_model::fence::FenceIncarnation>, Status> {
    rtdb_adapter_api::v1::transact_request::Incarnation::told(request.incarnation.as_ref()).map_err(field_refused)?
        .map(|bytes| typed_wire::incarnation(bytes)).transpose()
}

/// The requester's blinding value. Absence and a value are the two forms, so an empty value is refused.
fn blinding(request: &rtdb_adapter_api::v1::TransactRequest) -> Result<Option<tx::Blinding>, Status> {
    request.blinding.as_deref().map(|value| value.try_into().map(tx::Blinding::new)
        .map_err(|_| invalid_request_status("A blinding value has 32 bytes"))).transpose()
}

#[cfg(test)]
pub fn lower_submit_ops(
    request: &rtdb_adapter_api::v1::TransactRequest, memory: &Arc<MemoryBudget>,
) -> Result<Vec<tx::Mutation>, DataSubmitError> {
    let append_bytes = append::framing(request, request.encoded_len())?.bytes;
    let rows = bounded_rows(request, append_bytes, memory)?;
    decode_ops(request, &rows)
}

fn bounded_rows(
    request: &rtdb_adapter_api::v1::TransactRequest, append_bytes: usize, memory: &Arc<MemoryBudget>,
) -> Result<BTreeMap<TableName, SubmitBatch>, DataSubmitError> {
    let (rows, _) = append::decode_rows_columnar(request, append_bytes, memory)?;
    Ok(rows)
}

fn decode_ops(
    request: &rtdb_adapter_api::v1::TransactRequest,
    rows: &BTreeMap<TableName, SubmitBatch>,
) -> Result<Vec<tx::Mutation>, DataSubmitError> {
    let ops = lower_mutations(&request.mutations, rows)?;
    Ok(ops)
}

fn lower_unique(wire: &proto::UniqueCondition) -> Result<tx::UniqueCondition, Status> {
    Ok(tx::UniqueCondition {
        table: typed_wire::table(wire.table.as_ref())?,
        index: wire.index.clone(),
        place: wire.place.to_vec(),
        values: wire.values.iter().map(|value| typed_wire::value(Some(value))).collect::<Result<_, _>>()?,
    })
}

fn permit(digest: &[u8]) -> Result<[u8; 32], Status> {
    digest.try_into().map_err(|_| invalid_request_status("adapter permit digest must be 32 bytes"))
}

/// The put of the row at `put.row` of its table's rows, its commit terms over the row's own values.
fn lower_put(put: &proto::Put, rows: &BTreeMap<TableName, SubmitBatch>) -> Result<(TableName, tx::PutRow), Status> {

    let table = typed_wire::table(put.table.as_ref())?;
    let batch = rows.get(&table)
        .ok_or_else(|| invalid_request_status("a put names a missing typed row"))?;
    let row = present("put.row", put.row).map_err(field_refused)?;
    let mut put_row = batch.put_row(row as usize).map_err(invalid_request_status)?;
    if !put_row.units.is_empty() {
        return Err(invalid_request_status("put row must carry its erasure keys in scope_keys"));
    }
    put_row.units = scope_keys(&put.scope_keys)?;
    for term in &put.terms {
        apply_term(&mut put_row, term)?;
    }
    Ok((table, put_row))
}

fn commit_assignment(term: &proto::CommitTerm) -> Result<native_step::Assignment, Status> {
    use proto::commit_term::Term;
    use rtdb_typed_model::model::{EXPIRES, VALID_FROM, VALID_TO};
    let plus = match term.term.as_ref().ok_or_else(|| invalid_request_status("missing commit term"))? {
        Term::CommitTimePlusMicros(plus) => Some(*plus),
        Term::CommitPosition(_) => None,
    };
    let column = term.column.as_str();
    let target = native_step::commit_target(column == VALID_FROM, column == VALID_TO, column == EXPIRES, rtdb_storage_encoding::id::reserved_column(&column));
    Ok(native_step::assignment(target, plus))
}

fn apply_term(put_row: &mut tx::PutRow, term: &proto::CommitTerm) -> Result<(), Status> {
    use native_step::Assignment;
    let column = term.column.as_str();
    match commit_assignment(term)? {
        Assignment::From(plus_micros) => put_row.valid_from = Some(tx::Instant::CommitTime { plus_micros }),
        Assignment::To(plus_micros) => put_row.valid_to = Some(tx::Instant::CommitTime { plus_micros }),
        Assignment::Expires(plus_micros) => put_row.expires = Some(tx::Instant::CommitTime { plus_micros }),
        Assignment::Reserved => return Err(invalid_request_status("a commit term names a system column")),
        Assignment::NeedsTime => return Err(invalid_request_status("a system time takes a commit time")),
        Assignment::ColumnTime(plus_micros) => {
            put_row.columns.insert(column.to_owned(), tx::Term::CommitTime { plus_micros });
        }
        Assignment::ColumnPosition => {
            put_row.columns.insert(column.to_owned(), tx::Term::CommitPosition);
        }
    }
    Ok(())
}

/// Scope keys form one bounded set per mutation.
fn scope_keys(wire: &[Bytes]) -> Result<std::collections::BTreeSet<Vec<u8>>, Status> {
    if !native_step::unit_limit(wire.len(), rtdb_typed_model::model::MAX_ROW_UNITS) {
        return Err(invalid_request_status("too many scope keys"));
    }
    let units: std::collections::BTreeSet<_> = wire.iter().map(|unit| unit.to_vec()).collect();
    if !native_step::distinct_entries(units.len(), wire.len()) { return Err(invalid_request_status("a mutation repeats a scope key")); }
    Ok(units)
}

fn lower_retract(retract: &proto::Retract) -> Result<tx::Mutation, Status> {
    let carried::Ends { from, to } = carried::retract(retract);
    let row = retract.row.as_ref().ok_or_else(|| invalid_request_status("missing adapter retract row"))?;
    let key = typed_wire::primary_key(&row.primary_key)?;
    Ok(tx::Mutation::Retract {
        table: typed_wire::table(row.table.as_ref())?,
        place: key.prefix,
        id: key.suffix,
        from: limit_of("retract.from", from).map_err(field_refused)?,
        to: limit_of("retract.to", to).map_err(field_refused)?,
        units: scope_keys(&retract.scope_keys)?,
    })
}

fn lower_mutations(
    mutations: &[proto::Mutation],
    rows: &BTreeMap<TableName, SubmitBatch>,
) -> Result<Vec<tx::Mutation>, DataSubmitError> {
    mutations.iter().map(|mutation| {
        if let Some(schema) = lower_schema_op(mutation)? { return Ok(schema); }
        if let Some(row) = lower_row_op(mutation, rows)? { return Ok(row); }
        lower_upkeep_op(mutation)?.ok_or_else(|| invalid_request_status("missing adapter mutation").into())
    }).collect()
}

// As in the append envelope, each operation belongs to one family. Name the other
// families explicitly so a new wire operation must be considered in every decoder.
fn lower_schema_op(mutation: &proto::Mutation) -> Result<Option<tx::Mutation>, Status> {
    use proto::mutation::Op;

    Ok(Some(match &mutation.op {
        Some(Op::Define(wire)) => {
            let typed_wire::DecodedDefinition { def, visibility, uncovered_fields } = typed_wire::definition(wire)?;
            use native_step::Definition;
            match native_step::definition(uncovered_fields.len(), visibility) {
                Definition::Coverage(visibility) => tx::Mutation::DefineWithCoverage { def, visibility, uncovered_fields },
                Definition::Governed(visibility) => tx::Mutation::DefineGoverned { def, visibility },
                Definition::Plain => tx::Mutation::Define(def),
            }
        }
        Some(Op::RequireUnique(wire)) => tx::Mutation::RequireUnique(lower_unique(wire)?),
        Some(Op::DropTable(drop)) => tx::Mutation::DropTable {
            table: typed_wire::table(drop.table.as_ref())?,
            permit: permit(&drop.permit_digest)?,
        },
        None | Some(
            Op::Put(_) | Op::DeleteRow(_) | Op::Retract(_) | Op::InstantSeries(_)
            | Op::AtomicAdd(_) | Op::Erase(_) | Op::Floor(_)
        ) => return Ok(None),
    }))
}

fn lower_row_op(
    mutation: &proto::Mutation, rows: &BTreeMap<TableName, SubmitBatch>,
) -> Result<Option<tx::Mutation>, Status> {
    use proto::mutation::Op;

    Ok(Some(match &mutation.op {
        Some(Op::Put(put)) => {
            let (table, row) = lower_put(put, rows)?;
            tx::Mutation::Put { table, row }
        }
        Some(Op::InstantSeries(edit)) => tx::Mutation::InstantSeries(typed_wire::instant_edit(edit)?),
        Some(Op::DeleteRow(delete)) => {
            let row = delete.row.as_ref().ok_or_else(|| invalid_request_status("missing adapter delete row"))?;
            let key = typed_wire::primary_key(&row.primary_key)?;
            tx::Mutation::Delete {
                table: typed_wire::table(row.table.as_ref())?, place: key.prefix, id: key.suffix,
                units: scope_keys(&delete.scope_keys)?,
            }
        }
        Some(Op::Retract(retract)) => lower_retract(retract)?,
        Some(Op::AtomicAdd(delta)) => lower_atomic_add(delta)?,
        None | Some(
            Op::Define(_) | Op::RequireUnique(_) | Op::DropTable(_)
            | Op::Erase(_) | Op::Floor(_)
        ) => return Ok(None),
    }))
}

fn lower_atomic_add(d: &proto::AtomicAdd) -> Result<tx::Mutation, Status> {
    let carried::DeltaForm { delta, min, max } = carried::delta(d);
    Ok(tx::Mutation::AtomicAdd(tx::AtomicAdd {
        table: typed_wire::table(d.table.as_ref())?, key: typed_wire::primary_key(&d.primary_key)?,
        column: d.column.clone(), delta: present("atomic_add.delta", delta).map_err(field_refused)?, min, max,
    }))
}

fn lower_upkeep_op(mutation: &proto::Mutation) -> Result<Option<tx::Mutation>, DataSubmitError> {
    use proto::mutation::Op;

    Ok(Some(match &mutation.op {
        Some(Op::Erase(erase)) => {
            erase.whole().map_err(field_refused)?;
            tx::Mutation::Erase(tx::EraseUnits {
                units: erase.units.iter().map(|unit| unit.to_vec()).collect(),
                permit: permit(&erase.permit_digest)?,
                requested_at: erase.requested_micros.map(rtdb_value::timestamp::Timestamp),
            })
        }
        Some(Op::Floor(_)) => return Err(DataSubmitError::RequiresOrderedControl),
        None | Some(
            Op::Define(_) | Op::RequireUnique(_) | Op::DropTable(_) | Op::Put(_)
            | Op::DeleteRow(_) | Op::Retract(_) | Op::InstantSeries(_) | Op::AtomicAdd(_)
        ) => return Ok(None),
    }))
}

#[cfg(test)]
mod tests {
    use crate::protocol::database::to_wire;
    use super::*;

    #[test]
    fn only_a_user_column_accepts_a_commit_position() {
        use super::native_step::{Assignment, CommitTarget, assignment};

        for target in [CommitTarget::From, CommitTarget::To, CommitTarget::Expires] {
            assert!(matches!(assignment(target, None), Assignment::NeedsTime));
        }
        assert!(matches!(assignment(CommitTarget::Invalid, None), Assignment::Reserved));
        assert!(matches!(assignment(CommitTarget::Column, None), Assignment::ColumnPosition));
        assert!(matches!(assignment(CommitTarget::Expires, Some(-1)), Assignment::Expires(-1)));
    }

    #[test]
    fn a_validated_receipt_binds_both_the_database_and_the_log() {
        use rtdb_storage_encoding::coord::{Cut, LogCut, Version};
        let database = DatabaseId([1; 16]);
        let other = DatabaseId([2; 16]);
        let receipt = |basis: DatabaseId, log, fences| tx::AdapterReceipt {
            basis: Cut::new(basis.0, 3), system_time: Timestamp(10),
            adapter: Some(tx::Evidence::Validated {
                head: tx::Head { cut: LogCut { log: LogId::of(log), through: Version(3) }, time: Some(Timestamp(10)) },
                fences,
            }),
            reservation_guard: None, decision: None, replayed: false,
        };
        assert!(receipt_submit(database, &receipt(other, database, None)).is_err());
        assert!(receipt_submit(database, &receipt(database, other, Some(vec![]))).is_err());
        assert!(matches!(receipt_submit(database, &receipt(database, database, None)), Ok(SubmitResult::Validated(_))));
        assert!(receipt_submit(database, &receipt(database, database, Some(vec![]))).is_err());
    }

    #[test]
    fn scope_keys_are_distinct_and_bounded() {
        let key = Bytes::from_static(&[0, 255]);
        assert!(scope_keys(&[key.clone(), key]).is_err());
        let keys = (0..=rtdb_typed_model::model::MAX_ROW_UNITS)
            .map(|index| Bytes::copy_from_slice(&index.to_be_bytes())).collect::<Vec<_>>();
        assert!(scope_keys(&keys).is_err());
        assert!(scope_keys(&keys[1..]).is_ok());
    }

    #[test]
    fn opaque_short_scope_erase_round_trips() {
        let database = DatabaseId([7; 16]);
        let old = vec![0, 255];
        let ops = vec![
            tx::Mutation::Erase(tx::EraseUnits { units: [old].into(), permit: [9; 32], requested_at: None }),
        ];
        let submit = tx::Submit { fence_lineage: None, blinding: None, database_id: LogId::of(database).bytes(), retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![],
            ops: ops.clone(), within: None };
        let wire = typed_wire::submit_to_wire(&submit, database, "jobs", Some(1), None).unwrap();
        assert_eq!(lower_submit_ops(&wire, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap(), ops);
    }

    #[test]
    fn a_submit_says_which_incarnation_it_is_for() {
        let silent = rtdb_adapter_api::v1::TransactRequest { within: Some(proto::HistoryWindow::open()), ..Default::default() };
        assert!(expected_incarnation(&silent).is_err());
        let any = rtdb_adapter_api::v1::TransactRequest { incarnation: Some(rtdb_adapter_api::v1::transact_request::Incarnation::of(None)), ..silent.clone() };
        assert_eq!(expected_incarnation(&any).unwrap(), None);
        let cut = rtdb_adapter_api::v1::TransactRequest {
            incarnation: Some(rtdb_adapter_api::v1::transact_request::Incarnation::of(Some(Bytes::from_static(&[5; 3])))), ..silent
        };
        assert!(expected_incarnation(&cut).is_err());
    }

    #[test]
    fn decoded_submit_orders_its_admitted_transaction() {
        use prost::Message;

        let database = DatabaseId([6; 16]);
        let basis = SpeculativeGeneration { incarnation: [7; 16], generation: 4 };
        let mut request = rtdb_adapter_api::v1::TransactRequest {
            database_id: to_wire(database),
            retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(Bytes::from_static(&[8; 16]))) }),
            basis_generation: Some(typed_wire::speculative_generation_to_wire(basis)),
            mutations: vec![proto::Mutation { op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
                units: vec![Bytes::from_static(b"tenant-unit")], permit_digest: Bytes::from_static(&[9; 32]),
                requested_micros: None, listed: Some(1),
            })) }],
            within: Some(proto::HistoryWindow::open()), bound: Some(rtdb_adapter_api::v1::transact_request::Bound::of(None)), incarnation: Some(rtdb_adapter_api::v1::transact_request::Incarnation::of(None)), ..Default::default()
        };
        let decoded = DecodedSubmit::decode(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert_eq!(decoded.database, database);
        assert_eq!(decoded.required_rights(), RightSet::only(Right::Erase));
        let order = decoded.order.unwrap();
        assert_eq!(order.basis, Some(basis));
        let log = LogId::from_bytes([4; 32]);
        let ordered = order.transaction.unwrap().bind(log);
        assert_eq!(ordered.database_id, log.bytes());
        assert!(tx::erases_only(&ordered.ops));

        let oversized = DecodedSubmit::decode(&request, tx::SUBMIT_BATCH.max_bytes as usize + 1, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert!(oversized.order.is_none());
        assert_eq!(oversized.required_rights(), RightSet::only(Right::Write));
        let mut retired = request.encode_to_vec();
        prost::encoding::bytes::encode(16, &vec![11; 31], &mut retired);
        assert!(rtdb_adapter_api::evidence::retired_wire::check_request_fields::<rtdb_adapter_api::v1::TransactRequest>(&retired).is_err());
        request.basis_generation.as_mut().unwrap().incarnation = Bytes::from_static(&[7; 15]);
        assert!(DecodedSubmit::decode(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
    }

    #[test]
    fn typed_submit_round_trips_atomic_add_and_puts_across_tables() {
        use prost::Message;
        use rtdb_typed_model::{filter::{Predicate, ValidSelect}, model::{TableDef, Value}};
        use rtdb_storage_encoding::coord::{LogId, WriterEpoch};

        let database = DatabaseId([7; 16]);
        let db_log = LogId::of(database);
        let table = TableName::new("app", "records").unwrap();
        let another = TableName::new("app", "other").unwrap();
        let def = TableDef {
            table: table.clone(), columns: vec![], indexes: vec![], valid_mode: true.into(), expires: true, primary_key: vec!["_id".into()], partition_by: None,
        };
        let first = vec![0, 128];
        let second = vec![255; 32];
        let make_put = |table: &TableName, id: &[u8], data, valid_from, valid_to| tx::Mutation::Put {
            table: table.clone(),
            row: tx::PutRow {
                id: id.to_vec(), place: b"home".to_vec(), units: [b"unit/unit".to_vec(), first.clone(), second.clone()].into(),
                valid_from, valid_to,
                expires: Some(tx::Instant::CommitTime { plus_micros: 5 }),
                columns: [
                    ("data".into(), tx::Term::Value(data)),
                    ("ordered".into(), tx::Term::CommitPosition),
                    ("at".into(), tx::Term::CommitTime { plus_micros: 1 }),
                ].into(),
            },
        };
        let guard = tx::Guard::Absent { predicate: Predicate {
            table: table.clone(), partition_in: [b"home".to_vec()].into(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: None,
        } };
        let delta = tx::Mutation::AtomicAdd(tx::AtomicAdd {
            table: table.clone(), key: rtdb_typed_model::model::PrimaryKey { prefix: b"home".to_vec(), suffix: b"counter".to_vec() }, column: "counter".into(),
            delta: -2, min: Some(0), max: None,
        });
        let single = tx::Submit {
            fence_lineage: None, blinding: None, database_id: db_log.bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(),
            guards: vec![], ops: vec![delta.clone()], within: None,
        };
        let wire = typed_wire::submit_to_wire(&single, database, "named", Some(4), None).unwrap();
        let decoded = DecodedSubmit::decode(&wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert_eq!(decoded.required_rights(), RightSet::only(Right::Write).with(Right::Read));
        assert_eq!(decoded.order.unwrap().transaction.unwrap().bind(db_log), single);
        let probe = tx::UniqueCondition {
            table: table.clone(), index: "by_data".into(), place: b"home".to_vec(), values: vec![Value::Int64(42)],
        };
        for (op, reads) in [
            (tx::Mutation::RequireUnique(probe), true),
        ] {
            let wire = typed_wire::submit_to_wire(&tx::Submit { ops: vec![op], ..single.clone() }, database, "named", Some(4), None).unwrap();
            let rights = DecodedSubmit::decode(&wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().required_rights();
            assert!(rights.contains(Right::Write));
            assert_eq!(rights.contains(Right::Read), reads, "a condition named beside the writes reads as one that guards them");
        }
        {
            let submit = tx::Submit {
                fence_lineage: None, blinding: None,
                database_id: db_log.bytes(), retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![guard.clone()],
                ops: vec![
                    make_put(&table, b"primary", Value::List(vec![]), None, Some(tx::Instant::At(30))),
                    make_put(&another, b"other", Value::Struct(BTreeMap::new()), Some(tx::Instant::At(i64::MIN)), None),
                    tx::Mutation::Define(def.clone()),
                    tx::Mutation::Delete {
                        table: table.clone(), place: b"home".to_vec(), id: b"old".to_vec(), units: [first.clone()].into(),
                    },
                    tx::Mutation::Retract {
                        table: table.clone(), place: b"home".to_vec(), id: b"prior".to_vec(), from: Some(tx::Instant::At(6)),
                        to: None, units: [first.clone(), second.clone()].into(),
                    },
                    delta.clone(),
                    tx::Mutation::Erase(tx::EraseUnits { units: [first.clone(), second.clone()].into(), permit: [9; 32], requested_at: None }),
                    tx::Mutation::RequireUnique(tx::UniqueCondition {
                        table: table.clone(), index: "by_data".into(), place: b"home".to_vec(), values: vec![Value::Int64(42)],
                    }),
                    make_put(
                        &table, b"scheduled", Value::List(vec![Value::Id(vec![5])]),
                        Some(tx::Instant::CommitTime { plus_micros: 4 }), None,
                    ),
                ],
                within: tx::HistoryWindow::between(Timestamp(10), Timestamp(20)),
            };
            let wire = typed_wire::submit_to_wire(&submit, database, "named", Some(4), None).unwrap();
            assert_eq!(wire.database, "named");
            assert_eq!(wire.database_id.as_ref(), database.0);
            assert_eq!(wire.writer_epoch, Some(4));
            assert_eq!(wire.rows.len(), 2);
            let binding = WriterBinding { database, db_log, epoch: WriterEpoch(4) };
            assert_eq!(lower_data_submit(&binding, &wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap(), submit);
            let strict = rtdb_adapter_api::v1::TransactRequest { require_keeper_quorum: true, ..wire.clone() };
            let memory = rtdb_budget::memory::MemoryBudget::new(1 << 26);
            let other = DatabaseId([0x55; 16]);
            let foreign = WriterBinding { database: other, db_log: LogId::of(other), epoch: WriterEpoch(4) };
            assert!(matches!(lower_data_submit(&foreign, &wire, wire.encoded_len(), &memory),
                Err(DataSubmitError::Malformed(status)) if status.message() == "adapter submission names another database"));
            assert!(matches!(lower_data_submit(&foreign, &strict, strict.encoded_len(), &memory),
                Err(DataSubmitError::RequiresOrderedControl)));
            let order = DecodedSubmit::decode(&strict, strict.encoded_len(), &memory).unwrap().order.unwrap();
            assert_eq!(order.commit_requirement, rtdb_frame_evidence::commit_proof::CommitRequirement::KeeperQuorum);
            assert!(matches!(lower_data_submit(&binding, &strict, strict.encoded_len(), &memory), Err(DataSubmitError::RequiresOrderedControl)));
            let guarded = rtdb_adapter_api::v1::TransactRequest {
                expect_versions: Some(proto::VersionExpectation { catalog: Some(7), ..Default::default() }),
                ..wire
            };
            let bytes = guarded.encoded_len();
            let order = DecodedSubmit::decode(&guarded, bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().order.unwrap();
            assert_eq!(order.versions.unwrap().catalog, Some(7));
            assert!(matches!(lower_data_submit(&binding, &guarded, bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26)), Err(DataSubmitError::RequiresOrderedControl)));
        }
    }

    #[test]
    fn a_window_and_a_removal_say_where_they_have_no_limit() {
        use proto::{HistoryWindow, ValidTimeBound, valid_time_bound::Bound};
        assert_eq!(HistoryWindow::limits(Some(&HistoryWindow::open())), Ok((None, None)));
        assert_eq!(HistoryWindow::limits(Some(&HistoryWindow::between(Some(3), Some(0)))), Ok((Some(3), Some(0))));
        assert_eq!(HistoryWindow::limits(None).unwrap_err().to_string(), "within is missing");
        let endless = HistoryWindow { end: None, ..HistoryWindow::open() };
        assert_eq!(HistoryWindow::limits(Some(&endless)).unwrap_err().to_string(), "within.end is missing");

        let table = proto::Table { schema: "app".into(), name: "rows".into() };
        let row = proto::RowId { table: Some(table), primary_key: rtdb_storage_encoding::row_key::row_key(b"home", b"row").into() };
        let bound = |bound| Some(ValidTimeBound { bound });
        let retract = |from, to| lower_retract(&proto::Retract { row: Some(row.clone()), from, to, scope_keys: Vec::new() });
        let open = || bound(Some(Bound::Unbounded(proto::Empty {})));
        assert!(matches!(retract(open(), bound(Some(Bound::AtMicros(0)))),
            Ok(tx::Mutation::Retract { from: None, to: Some(tx::Instant::At(0)), .. })));
        assert_eq!(retract(None, open()).unwrap_err().message(), "retract.from is missing");
        assert_eq!(retract(open(), bound(None)).unwrap_err().message(), "retract.to is missing");
    }

}
