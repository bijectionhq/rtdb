#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod native_step;

use rtdb_adapter_api::carried;
use rtdb_adapter_api::status::{field_refused, invalid_request_status};
use rtdb_adapter_api::typed as typed_wire;
use rtdb_adapter_api::typed::append::{self, AppendEnvelopeError, AppendMode, binding_refs};
use rtdb_adapter_api::typed::rows::SubmitBatch;
use rtdb_auth::{Right, RightSet, WritePath, WriteUse};
use rtdb_tx::publication::{Part, PartError};
use rtdb_tx::transact::FencePremises;
use typed_wire::{submit_cut_to_wire, submit_refusal_to_wire};
use rtdb_value::coord::{DatabaseId, LogId, SpeculativeGeneration};
use rtdb_wire::told::{field::present, holds::{Placement, placed}, reach::limit_of, unit::{Unit, UnitForm, unit_of}};
use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use prost::Message;
use rtdb_typed::{fence::FenceLineageName, generation_floor::GenerationLease, model::TableName, reservation::Turn, submit::{self as tx, HistoryWindow}};
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::{admission::ClientAdmissionTag, error::Anomaly, id::TableRef, timestamp::Timestamp};
use tonic::Status;

use crate::protocol::{
    Outcome, RefusalEffect, SubmitResult, Verb, WriterBinding, database::to_wire, proto::{self, refusal::Reason},
    decode::data as decode, fields::retry_identity,
    status::{RefusalVerbExt as _, WriteRefused, reason_for_anomaly, status_from_anomaly},
};

pub struct SubmitFrame {
    pub(crate) database: DatabaseId,
    pub(crate) basis: Option<SpeculativeGeneration>,
    pub(crate) within: Option<HistoryWindow>,
    pub append_bytes: Option<usize>,
    client_admission_tag: Option<ClientAdmissionTag>,
    generation_lease: Option<GenerationLease>,
}

pub fn decode_client_admission_tag(tag: Option<&rtdb_wire::admission::v1::ClientAdmissionTag>) -> Result<Option<ClientAdmissionTag>, Status> {
    tag.map(ClientAdmissionTag::try_from).transpose()
        .map_err(|error| super::status::status_from_anomaly(error, RefusalEffect::NotApplied))
}

pub(crate) fn decode_generation_lease(bytes: &[u8]) -> Result<Option<GenerationLease>, Status> {
    if native_step::lease_absent(bytes.len()) {
        return Ok(None);
    }
    GenerationLease::decode(bytes).map(Some)
        .ok_or_else(|| invalid_request_status("Invalid generation lease"))
}

/// Admit the frame and distinguish wire errors from the typed envelope refusal.
pub fn submit(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<SubmitFrame, Status> {
    let database = decode::database(&request.database_id)?;
    let _ = retry_identity(request.retry_identity.as_ref())?;
    let client_admission_tag = decode_client_admission_tag(request.client_admission_tag.as_ref())?;
    let generation_lease = decode_generation_lease(&request.generation_lease)?;
    let basis = request.basis_generation.as_ref().map(rtdb_adapter_api::typed::speculative_generation).transpose()?;
    let (not_before, before) = proto::HistoryWindow::limits(request.within.as_ref()).map_err(field_refused)?;
    let within = HistoryWindow::from_bounds(not_before.map(Timestamp), before.map(Timestamp))
        .map_err(|_| invalid_request_status("adapter history window requires not_before < before"))?;
    let append_bytes = match append::framing(request, wire_bytes, AppendMode::Submission) {
        Ok(usage) => Some(usage.bytes),
        Err(AppendEnvelopeError::EnvelopeExceeded) => None,
        Err(AppendEnvelopeError::Malformed(status)) => return Err(status),
        Err(AppendEnvelopeError::OverMemory(error)) => return Err(status_from_anomaly(error, RefusalEffect::NotApplied)),
    };
    Ok(SubmitFrame { database, basis, within, append_bytes, client_admission_tag, generation_lease })
}

#[derive(Debug)]
pub enum DataSubmitError {
    Malformed(Status),
    EnvelopeExceeded,
    RequiresOrderedControl,
    UnitIdTooShort,
    OverMemory(Anomaly),
}

impl DataSubmitError {
    /// What a caller is told of a submission that cannot be lowered. A malformed one keeps the reason that its reader gave.
    pub(crate) fn reason(self) -> Reason {
        match self {
            Self::RequiresOrderedControl => Reason::Unsupported(proto::refusal::Unsupported { feature: "ordered-control".into() }),
            Self::EnvelopeExceeded => Reason::AppendEnvelopeExceeded(proto::Empty {}),
            Self::UnitIdTooShort => Reason::UnitIdTooShort(proto::Empty {}),
            Self::OverMemory(error) => reason_for_anomaly(&error),
            Self::Malformed(status) => super::status::decode_status_refusal(&status)
                .and_then(|refusal| refusal.reason)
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
            branch,
            batch_digest,
            adds,
            condition_adds,
            row_deadlines,
            cancelled,
            erasures,
            fit_denials,
            fences,
            ..
        } => SubmitResult::Applied(proto::Applied {
            write_admission: None,
            decision: None,
            replayed: false,
            commit: None,
            cut: Some(submit_cut_to_wire(database, head)),
            took_alternative: branch == tx::Branch::Alternative,
            batch_digest: Bytes::copy_from_slice(&batch_digest),
            sealed: None,
            frame: None,
            fences: fences.into_iter().map(typed_wire::fences::state_to_wire).collect(),
            fit_denials: fit_denials.iter().map(typed_wire::bound_group_to_wire).collect(),
            adds: adds.into_iter().map(add_result).collect(),
            condition_adds: condition_adds.into_iter().map(add_result).collect(),
            erasures: erasures.into_iter().map(|erasure| Bytes::copy_from_slice(&erasure)).collect(),
            row_deadlines: row_deadlines.into_iter().map(deadline_edited).collect(),
            cancelled_deadlines: cancelled.into_iter().map(|ended| proto::RowDeadlineCancelled {
                mutation_ordinal: ended.mutation_ordinal,
                address: Some(proto::RowDeadlineAddress {
                    table: Some(proto::Table { schema: ended.address.key.table.schema, name: ended.address.key.table.table }),
                    row_key: ended.address.key.bytes,
                    purpose: ended.address.role,
                }),
                armed: Some(proto::ArmedRowDeadline {
                    at_micros: ended.armed.at_micros,
                    event_id: Bytes::copy_from_slice(ended.armed.event_id.as_bytes()),
                    edit_generation: Bytes::copy_from_slice(&ended.armed.edit_generation()),
                }),
            }).collect(),
        }),
        tx::Recorded::Refused { head, cause } => refused_submit(database, Some(submit_cut_to_wire(database, head)), &cause, false),
    }
}

fn deadline_edited(edit: tx::RowDeadlineEdited) -> proto::RowDeadlineEdited {
    proto::RowDeadlineEdited {
        mutation_ordinal: edit.mutation_ordinal,
        address: Some(proto::RowDeadlineAddress {
            table: Some(proto::Table { schema: edit.address.key.table.schema, name: edit.address.key.table.table }),
            row_key: edit.address.key.bytes,
            purpose: edit.address.role,
        }),
        outcome: Some(match edit.armed {
            Some(armed) => proto::row_deadline_edited::Outcome::Armed(proto::ArmedRowDeadline {
                at_micros: armed.at_micros,
                event_id: Bytes::copy_from_slice(armed.event_id.as_bytes()),
                edit_generation: Bytes::copy_from_slice(&armed.edit_generation()),
            }),
            None => proto::row_deadline_edited::Outcome::Cancelled(proto::Empty {}),
        }),
        minimum_arm: edit.minimum_arm.map(|arm| match arm {
            tx::DeadlineMinimumArm::Absolute => proto::row_deadline_edited::MinimumArm::Absolute as i32,
            tx::DeadlineMinimumArm::CommitRelative => proto::row_deadline_edited::MinimumArm::CommitRelative as i32,
        }),
    }
}

/// The reply to a submission the ordered transaction pipeline answered or recorded, from the receipt it returned.
/// A receipt from another database or without an adapter outcome leaves the outcome unknown.
pub fn receipt_submit(
    database: DatabaseId,
    receipt: &rtdb_typed::submit::AdapterReceipt,
) -> Outcome<SubmitResult> {
    use rtdb_value::coord::LogCut;

    let unavailable = || proto::refusal::Reason::Unavailable(proto::Empty {});
    let evidence = native_step::receipt(database.0, receipt.basis.database_id(), receipt.adapter.as_ref())
        .ok_or_else(unavailable)?;
    let db_log = rtdb_value::coord::LogId::of(database);
    let applied = tx::Head {
        cut: LogCut {
            log: db_log,
            through: receipt.basis.version(),
        },
        time: Some(receipt.system_time),
    };
    match evidence {
        tx::Evidence::Validated { head, branch, fences } => {
            use native_step::Validation;
            match native_step::validation(db_log.bytes(), head.cut.log.bytes(), fences.as_ref()) {
                Validation::WrongLog => Err(unavailable()),
                Validation::FenceNoop(fences) => Ok(SubmitResult::FenceNoop(proto::Applied {
                    cut: Some(submit_cut_to_wire(database, *head)),
                    took_alternative: *branch == tx::Branch::Alternative,
                    fences: fences.iter().copied().map(typed_wire::fences::state_to_wire).collect(),
                    ..Default::default()
                })),
                Validation::Validated => Ok(SubmitResult::Validated(proto::Validated {
                    cut: Some(submit_cut_to_wire(database, *head)),
                    took_alternative: Some(*branch == tx::Branch::Alternative),
                })),
            }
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
                applied.write_admission = receipt.admission.as_deref()
                    .map(rtdb_wire::admission::decode_write_admission).transpose().map_err(|_| unavailable())?;
                applied.decision = receipt.decision.map(|binding| proto::DecisionEvidence { salt: Bytes::copy_from_slice(&binding.salt) });
                applied.replayed = receipt.replayed;
            }
            Ok(result)
        }
    }
}

fn refused_submit(database: DatabaseId, recorded_at: Option<proto::Cut>, refusal: &tx::Refusal, prior_use_unknown: bool) -> SubmitResult {
    let (reason, site) = submit_refusal_to_wire(database, refusal);
    // The writer decided the submit, and it says where an earlier one under the key can stand.
    let refused = if native_step::refusal_settled(prior_use_unknown) { WriteRefused::settled(reason) } else { WriteRefused::open(reason) };
    let effect = refused.effect(Verb::Submit);
    SubmitResult::Refused { recorded_at, reason: refused.into_reason(), site, effect, evidence: None, appended_nothing: false }
}

/// Lower a typed submission for the bound writer's log. Its rows are decoded by table; each put names one.
/// A floor or a requirement for keeper votes needs the ordered control port.
pub fn lower_data_submit(
    writer: &WriterBinding,
    request: &proto::SubmitRequest,
    wire_bytes: usize,
    memory: &Arc<MemoryBudget>,
) -> Result<tx::Submit, DataSubmitError> {
    use native_step::DataFrame;
    let frame = submit(request, wire_bytes)?;
    let ordered = native_step::ordered_frame(
        frame.client_admission_tag.is_some(), frame.generation_lease.is_some(), request.expect_epochs.is_some(), request.require_keeper_quorum,
    );
    let append_bytes = match native_step::data_frame(frame.append_bytes, ordered, frame.database.0, writer.database.0) {
        DataFrame::EnvelopeExceeded => return Err(DataSubmitError::EnvelopeExceeded),
        DataFrame::RequiresOrder => return Err(DataSubmitError::RequiresOrderedControl),
        DataFrame::WrongDatabase => return Err(invalid_request_status("adapter submission names another database").into()),
        DataFrame::Decode(size) => size,
    };
    let transaction = decode_transaction(request, frame.within, append_bytes, AppendMode::Submission, memory)?;
    if native_step::ordered_transaction(!transaction.fences.is_empty(), request.custody_edep.is_some()) {
        return Err(invalid_request_status("Fence premises and erasure dependency stamps require an ordered adapter submission").into());
    }
    Ok(transaction.bind(writer.db_log))
}

/// Decode a part under a publication target that admission has already decoded.
pub fn lower_publication_part(request: &proto::SubmitRequest, wire_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<Part, DataSubmitError> {
    use native_step::PublicationBody;
    let body = native_step::publication_body(
        request.expect_epochs.is_some(), request.require_keeper_quorum,
        request.alternative.as_ref().map(|arm| (arm.condition.is_some(), arm.on_false.as_slice())),
    ).ok_or(DataSubmitError::RequiresOrderedControl)?;
    let append_bytes = append::framing(request, wire_bytes, AppendMode::PublicationPart)?.bytes;
    let part = match body {
        PublicationBody::Continuation(edits) => {
            let rows = bounded_rows(request, append_bytes, AppendMode::PublicationPart, memory)?;
            let primary = lower_mutations(&request.mutations, &rows)?;
            let on_false = lower_mutations(edits, &rows)?;
            let guards = lower_common_guards(request)?;
            Part::fragment(guards, primary, None, on_false)
        }
        PublicationBody::Transaction => {
            let transaction = decode_transaction(request, None, append_bytes, AppendMode::PublicationPart, memory)?;
            Part::new(transaction.guards, transaction.ops, transaction.alternative)
        }
    };
    if request.fence_lineage.is_some() {
        return Err(invalid_request_status("A publication part carries no fence write and names no fence lineage").into());
    }
    let fence_claims = typed_wire::fences::claims(&request.fence_claims)?;
    let incarnation = expected_incarnation(request)?;
    part.and_then(|part| part.with_fence_claims(fence_claims).with_expected_incarnation(incarnation))
        .map_err(|error| {
            let message = if error == PartError::MissingIncarnation {
                "A global expectation needs the database incarnation"
            } else {
                "Publication parts must be transactional"
            };
            invalid_request_status(message).into()
        })
}

pub struct DecodedSubmit {
    pub database: DatabaseId,
    pub order: Option<SubmitOrder>,
}

pub struct SubmitOrder {
    pub transaction: Result<SubmitTransaction, DataSubmitError>,
    pub turn: Outcome<Turn>,
    pub basis: Option<SpeculativeGeneration>,
    pub reserve_dedicated_turn_before: Option<Timestamp>,
    pub report_work: bool,
    pub commit_requirement: rtdb_history::commit_proof::CommitRequirement,
    pub custody_edep: Option<u64>,
    pub client_admission_tag: Option<ClientAdmissionTag>,
    pub generation_lease: Option<GenerationLease>,
    /// The structural epochs a fresh decision requires.
    pub epochs: Option<rtdb_tx::adapter::EpochExpectation>,
    /// The digest the decision's signed commitment binds.
    pub request: rtdb_value::hash::Digest,
}

impl DecodedSubmit {
    pub fn decode(request: &proto::SubmitRequest, wire_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<Self, Status> {
        let frame = submit(request, wire_bytes)?;
        let custody_edep = request.custody_edep;
        let epochs = crate::protocol::epochs::expectation(request.expect_epochs.as_ref())?;
        let order = frame.append_bytes.map(|append_bytes| SubmitOrder {
            transaction: decode_transaction(request, frame.within, append_bytes, AppendMode::Submission, memory),
            turn: dedicated_turn(request.dedicated_turn.as_ref()),
            basis: frame.basis,
            reserve_dedicated_turn_before: request.reserve_dedicated_turn_before_micros.map(Timestamp),
            report_work: request.report_work,
            commit_requirement: rtdb_history::commit_proof::CommitRequirement::for_reply(request.require_keeper_quorum),
            custody_edep,
            client_admission_tag: frame.client_admission_tag,
            generation_lease: frame.generation_lease,
            epochs,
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
    retry_key: rtdb_value::retry_identity::RetryIdentity,
    pub(crate) guards: Vec<tx::Guard>,
    pub(crate) ops: Vec<tx::Mutation>,
    pub(crate) alternative: Option<tx::Alternative>,
    within: Option<tx::HistoryWindow>,
    fence_lineage: Option<FenceLineageName>,
    blinding: Option<tx::Blinding>,
    pub fences: FencePremises,
}

impl SubmitTransaction {
    /// The client's retry key, which scopes the submission's receipt and the pins armed on it.
    pub fn retry_key(&self) -> &rtdb_value::retry_identity::RetryIdentity { &self.retry_key }

    pub fn required_rights(&self) -> RightSet {
        let ops = || self.ops.iter().chain(self.alternative.iter().flat_map(|branch| &branch.on_false));
        RightSet::of_write(WritePath::Typed, WriteUse {
            erases: ops().any(|op| matches!(op, tx::Mutation::Erase(_))),
            writes: !tx::erases_only(&self.ops, self.alternative.as_ref()),
            reads: !self.guards.is_empty() || self.alternative.is_some() || tx::reads_rows(&self.ops),
        })
    }

    pub fn bind(self, db_log: LogId) -> tx::Submit {
        tx::Submit {
            fence_lineage: self.fence_lineage,
            blinding: self.blinding,
            database_id: db_log.bytes(),
            retry_key: self.retry_key,
            guards: self.guards,
            ops: self.ops,
            alternative: self.alternative,
            within: self.within,
        }
    }
}

fn lower_common_guards(request: &proto::SubmitRequest) -> Result<Vec<tx::Guard>, Status> {
    request.guards.iter().map(typed_wire::guard)
        .chain(request.expect_global.iter().map(typed_wire::expect_global_from_wire)).collect()
}

fn decode_transaction(
    request: &proto::SubmitRequest, within: Option<tx::HistoryWindow>, append_bytes: usize, mode: AppendMode,
    memory: &Arc<MemoryBudget>,
) -> Result<SubmitTransaction, DataSubmitError> {
    let rows = bounded_rows(request, append_bytes, mode, memory)?;
    let (ops, alternative) = lower_branches(request, &rows)?;
    Ok(SubmitTransaction {
        retry_key: retry_identity(request.retry_identity.as_ref())?,
        guards: lower_common_guards(request)?,
        fence_lineage: fence_lineage(request, &ops, alternative.as_ref())?,
        blinding: blinding(request)?,
        ops,
        alternative,
        within,
        fences: FencePremises {
            claims: typed_wire::fences::claims(&request.fence_claims)?,
            expected_incarnation: expected_incarnation(request)?,
        },
    })
}

/// The incarnation that the write is for, or none if the request says that any is right. Silence is refused.
fn expected_incarnation(request: &proto::SubmitRequest) -> Result<Option<rtdb_typed::fence::FenceIncarnation>, Status> {
    proto::submit_request::Incarnation::told(request.incarnation.as_ref()).map_err(field_refused)?
        .map(|bytes| typed_wire::fences::incarnation(bytes)).transpose()
}

/// The requester's blinding value. Absence and a value are the two forms, so an empty value is refused.
fn blinding(request: &proto::SubmitRequest) -> Result<Option<tx::Blinding>, Status> {
    request.blinding.as_deref().map(|value| value.try_into().map(tx::Blinding::new)
        .map_err(|_| invalid_request_status("A blinding value has 32 bytes"))).transpose()
}

/// The submit's lineage name, present exactly when either branch writes a fence.
fn fence_lineage(
    request: &proto::SubmitRequest, ops: &[tx::Mutation], alternative: Option<&tx::Alternative>,
) -> Result<Option<FenceLineageName>, Status> {
    use native_step::WriteLineage;
    let fence_lineage = request.fence_lineage.as_deref().map(|name| FenceLineageName::new(name)
        .ok_or_else(|| invalid_request_status("A fence lineage name is 1 to 64 bytes of [0-9A-Za-z._-]"))).transpose()?;
    let writes = |branch: &[tx::Mutation]| branch.iter().any(|op| matches!(op, tx::Mutation::Fence(_)));
    match native_step::write_lineage(fence_lineage, writes(ops), alternative.is_some_and(|arm| writes(&arm.on_false))) {
        WriteLineage::Mismatch => Err(invalid_request_status("A submit names a fence lineage exactly when it carries a fence write")),
        WriteLineage::Unfenced => Ok(None),
        WriteLineage::Fenced(name) => Ok(Some(name)),
    }
}

pub fn dedicated_turn(ticket: Option<&proto::DedicatedTurnTicket>) -> Outcome<Turn> {
    let invalid = || proto::refusal::Reason::InvalidRequest(Default::default());
    let attempt = ticket.map(|wire| typed_wire::dedicated_turn_from_wire(wire).ok_or_else(invalid)).transpose()?;
    Ok(Turn { attempt })
}

/// The operations of a typed submission's two branches, lowered as [`lower_data_submit`] lowers them: its primary
/// mutations, and its alternative's condition and mutations. The decoded submit carries both branches through writer
/// selection and ordering. Its rows are charged against the envelope as they are decoded ([`append::decode_rows`]).
#[cfg(test)]
pub fn lower_submit_branches(
    request: &proto::SubmitRequest, memory: &Arc<MemoryBudget>,
) -> Result<(Vec<tx::Mutation>, Option<tx::Alternative>), DataSubmitError> {
    let append_bytes = append::framing(request, request.encoded_len(), AppendMode::Submission)?.bytes;
    let rows = bounded_rows(request, append_bytes, AppendMode::Submission, memory)?;
    lower_branches(request, &rows)
}

fn bounded_rows(
    request: &proto::SubmitRequest, append_bytes: usize, mode: AppendMode, memory: &Arc<MemoryBudget>,
) -> Result<BTreeMap<TableName, SubmitBatch>, DataSubmitError> {
    let (rows, _) = append::decode_rows_columnar(request, append_bytes, mode, memory)?;
    Ok(rows)
}

fn lower_branches(
    request: &proto::SubmitRequest,
    rows: &BTreeMap<TableName, SubmitBatch>,
) -> Result<(Vec<tx::Mutation>, Option<tx::Alternative>), DataSubmitError> {
    let invalid = || invalid_request_status("invalid adapter submission");
    let alternative = request
        .alternative
        .as_ref()
        .map(|alternative| {
            let condition = lower_condition(alternative.condition.as_ref().ok_or_else(invalid)?)?;
            Ok::<_, DataSubmitError>(tx::Alternative {
                condition,
                on_false: lower_mutations(&alternative.on_false, rows)?,
            })
        })
        .transpose()?;
    let ops = lower_mutations(&request.mutations, rows)?;
    let condition_adds = match alternative.as_ref().map(|arm| &arm.condition) {
        Some(tx::Condition::Adds(group)) => group.adds(),
        _ => &[],
    };
    tx::validate_unit_ids(ops.iter().chain(alternative.iter().flat_map(|arm| &arm.on_false)), condition_adds)
        .map_err(|_| DataSubmitError::UnitIdTooShort)?;
    Ok((ops, alternative))
}

fn lower_condition(condition: &proto::alternative::Condition) -> Result<tx::Condition, Status> {
    use proto::alternative::Condition;
    let invalid = || invalid_request_status("invalid adapter submission");
    Ok(match condition {
        Condition::Guards(group) => {
            let guards = group.guards.iter().map(typed_wire::guard).collect::<Result<Vec<_>, _>>()?;
            tx::Condition::Guards(tx::AssertionGroup::new(guards).ok_or_else(invalid)?)
        }
        Condition::RequireUnique(condition) => tx::Condition::RequireUnique(lower_unique(condition)?),
        Condition::ScopedUnique(condition) => tx::Condition::ScopedUnique(lower_scoped_unique(condition)?),
        Condition::RequireUniqueAll(group) => {
            let tuples = group.tuples.iter().map(lower_unique).collect::<Result<Vec<_>, _>>()?;
            tx::Condition::RequireUniqueAll(tx::UniqueGroup::new(tuples).ok_or_else(invalid)?)
        }
        Condition::AdmittedBoundFit(condition) => {
            let groups = condition.groups.iter().map(typed_wire::bound_group).collect::<Result<_, _>>()?;
            tx::Condition::AdmittedBoundFit(tx::AdmittedBoundFit::new(groups).ok_or_else(invalid)?)
        }
        Condition::Adds(group) => {
            let adds = group.adds.iter().map(lower_add).collect::<Result<Vec<_>, _>>()?;
            tx::Condition::Adds(tx::BoundedAddGroup::new(adds).ok_or_else(invalid)?)
        }
    })
}

fn lower_scoped_unique(condition: &proto::ScopedUnique) -> Result<tx::ScopedUnique, Status> {
    let invalid = || invalid_request_status("invalid adapter submission");
    let tuples = condition.tuples.iter().map(|tuple| {
        let holders = tuple.holders.iter().map(rtdb_adapter_api::carried::holder).map(|holder| Ok(tx::ScopedHolder {
            id: holder.id.to_vec(),
            database: holder.database.as_ref().try_into().map_err(|_| invalid())?,
            position: holder.position,
            valid_from: holder.valid_from,
            valid_to: holder.valid_to,
            custody: holder.custody.as_ref().try_into().map_err(|_| invalid())?,
        })).collect::<Result<_, Status>>()?;
        let values = tuple.values.iter().map(|value| typed_wire::value(Some(value))).collect::<Result<_, _>>()?;
        let final_holders = tuple.final_holders.iter().map(|holder| Ok(tx::ScopedFinalHolder {
            id: holder.id.to_vec(),
            custody: holder.custody.as_ref().try_into().map_err(|_| invalid())?,
        })).collect::<Result<_, Status>>()?;
        Ok(tx::ScopedTuple { values, holders, final_holders })
    }).collect::<Result<_, Status>>()?;
    let table = typed_wire::table(condition.table.as_ref())?;
    let index = condition.index.clone();
    let scope = condition.scope.to_vec();
    let claim = if native_step::awaiting_claim(condition.held_log.len(), condition.held_through, condition.tuples.len()) {
        tx::ScopedUnique::awaiting(table, index, scope)
    } else {
        tx::ScopedUnique::new(table, index, scope, rtdb_value::coord::LogCut {
            log: rtdb_value::coord::LogId::from_bytes(condition.held_log.as_ref().try_into().map_err(|_| invalid())?),
            through: rtdb_value::coord::Version(condition.held_through),
        }, tuples)
    };
    claim.ok_or_else(invalid)
}

fn lower_unique(wire: &proto::UniqueCondition) -> Result<tx::UniqueCondition, Status> {
    Ok(tx::UniqueCondition {
        table: typed_wire::table(wire.table.as_ref())?,
        index: wire.index.clone(),
        place: wire.place.to_vec(),
        values: wire.values.iter().map(|value| typed_wire::value(Some(value))).collect::<Result<_, _>>()?,
    })
}

fn lower_bound_debits(wire: &[proto::BoundDebit]) -> Result<tx::BoundDebits, Status> {
    let invalid = || invalid_request_status("Each distinct bound debit needs a group and recognized disposition");
    let entries = wire.iter().map(|debit| {
        let group = typed_wire::bound_group(debit.group.as_ref().ok_or_else(invalid)?)?;
        let disposition = match native_step::debit_policy(
            debit.disposition, proto::BoundDisposition::Refuse as i32, proto::BoundDisposition::OweDebt as i32,
        ) {
            native_step::Debit::Refuse => tx::BoundDisposition::Refuse,
            native_step::Debit::Owe => tx::BoundDisposition::OweDebt,
            native_step::Debit::Invalid => return Err(invalid()),
        };
        Ok(tx::BoundDebit { group, disposition })
    }).collect::<Result<_, Status>>()?;
    tx::BoundDebits::new(entries).ok_or_else(invalid)
}

fn lower_add(add: &proto::BoundedAdd) -> Result<tx::BoundedAdd, Status> {
    let carried::AddForm { delta, min, max } = carried::add(add);
    Ok(tx::BoundedAdd {
        bound_debits: lower_bound_debits(&add.bound_debits)?,
        delta: present("add.delta", delta).map_err(field_refused)?,
        min: present("add.min", min).map_err(field_refused)?,
        max: present("add.max", max).map_err(field_refused)?,
        table: typed_wire::table(add.table.as_ref())?,
        place: add.place.to_vec(),
        id: add.id.to_vec(),
        column: add.column.clone(),
        overflow: match proto::Overflow::try_from(add.overflow) {
            Ok(proto::Overflow::Refuse) => rtdb_index::total::Overflow::Refuse,
            Ok(proto::Overflow::Clamp) => rtdb_index::total::Overflow::Clamp,
            Err(_) => return Err(invalid_request_status("a bounded add names an unknown overflow policy")),
        },
        expires: add.expires_at_micros,
        units_on_create: add.units_on_create.iter().map(|unit| unit.to_vec()).collect(),
        bindings: if native_step::has_bindings(add.bindings.len()) { binding_refs(&add.bindings)? } else { Vec::new() },
    })
}

fn permit(digest: &[u8]) -> Result<[u8; 32], Status> {
    digest.try_into().map_err(|_| invalid_request_status("adapter permit digest must be 32 bytes"))
}

fn generation_unit(unit: &proto::GenerationUnit) -> Result<Vec<u8>, Status> {
    let Unit { protection, generation } = unit_of(UnitForm { protection: &unit.protection, generation: unit.generation }).map_err(field_refused)?;
    Ok(rtdb_value::key_id::GenerationUnit { protection, generation }.to_unit())
}

/// The put of the row at `put.row` of its table's rows, its commit terms over the row's own values.
fn lower_put(put: &proto::Put, rows: &BTreeMap<TableName, SubmitBatch>) -> Result<(TableName, tx::PutRow), Status> {
    use rtdb_typed::model::MAX_ROW_UNITS;

    let table = typed_wire::table(put.table.as_ref())?;
    let batch = rows.get(&table)
        .ok_or_else(|| invalid_request_status("a put names a missing typed row"))?;
    let row = present("put.row", put.row).map_err(field_refused)?;
    let mut put_row = batch.put_row(row as usize).map_err(invalid_request_status)?;
    if !native_step::unit_limit(put.generation_units.len(), MAX_ROW_UNITS) {
        return Err(invalid_request_status("a put exceeds its generation unit cap"));
    }
    for unit in &put.generation_units {
        put_row.units.insert(generation_unit(unit)?);
    }
    for term in &put.terms {
        apply_term(&mut put_row, term)?;
    }
    Ok((table, put_row))
}

fn apply_term(put_row: &mut tx::PutRow, term: &proto::CommitTerm) -> Result<(), Status> {
    use proto::commit_term::Term;
    use rtdb_typed::model::{EXPIRES, VALID_FROM, VALID_TO};
    use native_step::CommitTarget;
    let plus = match term.term.as_ref().ok_or_else(|| invalid_request_status("missing commit term"))? {
        Term::CommitTimePlusMicros(plus) => Some(*plus),
        Term::CommitPosition(_) => None,
    };
    let instant = || plus.map(|plus_micros| tx::Instant::CommitTime { plus_micros })
        .ok_or_else(|| invalid_request_status("a system time takes a commit time"));
    let column = term.column.as_str();
    match native_step::commit_target(column == VALID_FROM, column == VALID_TO, column == EXPIRES, column.starts_with('_')) {
        CommitTarget::From => put_row.valid_from = Some(instant()?),
        CommitTarget::To => put_row.valid_to = Some(instant()?),
        CommitTarget::Expires => put_row.expires = Some(instant()?),
        CommitTarget::Invalid => return Err(invalid_request_status("a commit term names a system column")),
        CommitTarget::Column => {
            let term = match plus {
                Some(plus_micros) => tx::Term::CommitTime { plus_micros },
                None => tx::Term::CommitPosition,
            };
            put_row.columns.insert(column.to_owned(), term);
        }
    }
    Ok(())
}

fn lower_row_deadline(edit: &proto::RowDeadlineEdit) -> Result<tx::RowDeadlineEdit, Status> {
    use proto::row_deadline_edit::Edit as Wire;
    use rtdb_history::row_deadline::Edit;
    let invalid = || invalid_request_status("invalid row deadline");
    let address = edit.address.as_ref().ok_or_else(invalid)?;
    let table = address.table.as_ref().ok_or_else(invalid)?;
    let event = |bytes: &[u8]| uuid::Uuid::from_slice(bytes).map_err(|_| invalid());
    Ok(tx::RowDeadlineEdit {
        address: tx::RowDeadlineAddress {
            key: tx::Key { table: TableRef::new(&table.schema, &table.name), bytes: address.row_key.clone() },
            role: address.purpose.clone(),
        },
        edit: match edit.edit.as_ref().ok_or_else(invalid)? {
            Wire::SetAtMicros(at_micros) => Edit::Set { at_micros: *at_micros },
            Wire::Move(value) => Edit::Move {
                event_id: event(&value.event_id)?,
                at_micros: present("row_deadline.move.at_micros", value.at_micros).map_err(field_refused)?,
            },
            Wire::Cancel(value) => Edit::Cancel { event_id: event(&value.event_id)? },
            Wire::SetAtCommitTimePlusMicros(plus_micros) => Edit::SetAtCommit { plus_micros: *plus_micros },
            Wire::MoveAtCommit(value) => Edit::MoveAtCommit {
                event_id: event(&value.event_id)?,
                plus_micros: present("row_deadline.move_at_commit.commit_time_plus_micros", value.commit_time_plus_micros)
                    .map_err(field_refused)?,
            },
            Wire::SetMinimum(value) => Edit::SetMinimum {
                at_micros: value.at_micros.ok_or_else(invalid)?,
                plus_micros: value.commit_time_plus_micros.ok_or_else(invalid)?,
            },
        },
    })
}

fn lower_hold(hold: &proto::Hold) -> Result<tx::Hold, Status> {
    use proto::hold::At;
    hold.whole().map_err(field_refused)?;
    let told = hold.at.as_ref().map(|at| match at {
        At::Place(place) => Placement::At(place),
        At::SourcePlace(_) => Placement::Source,
    });
    let at = match placed(told).map_err(field_refused)? {
        Placement::At(place) => tx::HoldAt::Place(place.to_vec()),
        Placement::Source => tx::HoldAt::Source,
    };
    let on = hold.on.iter().map(|on| {
        let stands = present("hold.on.stands", on.stands).map_err(field_refused)?;
        Ok((on.unit.to_vec(), if stands { tx::HeldUnit::Stands } else { tx::HeldUnit::MayBeGone }))
    }).collect::<Result<std::collections::BTreeMap<_, _>, Status>>()?;
    if !native_step::distinct_entries(on.len(), hold.on.len()) { return Err(invalid_request_status("a hold repeats a unit that it is on")); }
    let rows = hold.rows.iter().map(|row| Ok((typed_wire::table(row.table.as_ref())?, row.id.to_vec())))
        .collect::<Result<std::collections::BTreeSet<_>, Status>>()?;
    if !native_step::distinct_entries(rows.len(), hold.rows.len()) { return Err(invalid_request_status("a hold repeats a record that it is on")); }
    Ok(tx::Hold { id: hold.id.to_vec(), at, on, rows })
}

/// The units a removal carries, as a canonical set names them.
fn removal_units(wire: &[Bytes]) -> Result<std::collections::BTreeSet<Vec<u8>>, Status> {
    let units: std::collections::BTreeSet<_> = wire.iter().map(|unit| unit.to_vec()).collect();
    if !native_step::distinct_entries(units.len(), wire.len()) { return Err(invalid_request_status("a removal repeats an erasure unit")); }
    Ok(units)
}

fn lower_retract(retract: &proto::Retract) -> Result<tx::Mutation, Status> {
    let carried::Ends { from, to } = carried::retract(retract);
    let row = retract.row.as_ref().ok_or_else(|| invalid_request_status("missing adapter retract row"))?;
    Ok(tx::Mutation::Retract {
        table: typed_wire::table(row.table.as_ref())?,
        place: row.place.to_vec(),
        id: row.id.to_vec(),
        from: limit_of("retract.from", from).map_err(field_refused)?,
        to: limit_of("retract.to", to).map_err(field_refused)?,
        units: removal_units(&retract.units)?,
    })
}

fn lower_mutations(
    mutations: &[proto::Mutation],
    rows: &BTreeMap<TableName, SubmitBatch>,
) -> Result<Vec<tx::Mutation>, DataSubmitError> {
    use proto::mutation::Op;

    mutations
        .iter()
        .map(|mutation| {
            if !native_step::outer_debits(mutation.bound_debits.len(), matches!(&mutation.op, Some(Op::Put(_) | Op::PutBound(_)))) {
                return Err(invalid_request_status("Outer bound debits require a put").into());
            }
            match &mutation.op {
            Some(Op::Define(wire)) => {
                let typed_wire::DecodedDefinition { def, visibility, uncovered_fields } = typed_wire::definition(wire)?;
                use native_step::Definition;
                Ok(match native_step::definition(uncovered_fields.len(), visibility) {
                    Definition::Coverage(visibility) => tx::Mutation::DefineWithCoverage { def, visibility, uncovered_fields },
                    Definition::Governed(visibility) => tx::Mutation::DefineGoverned { def, visibility },
                    Definition::Plain => tx::Mutation::Define(def),
                })
            }
            Some(Op::PrepareIndex(wire)) => Ok(typed_wire::prepare_index(wire)?),
            Some(Op::RequireUnique(wire)) => Ok(tx::Mutation::RequireUnique(lower_unique(wire)?)),
            Some(Op::AddOwnerCounter(wire)) => Ok(tx::Mutation::AddOwnerCounter(typed_wire::owner_counter::add_from_wire(wire)?)),
            Some(Op::SettleOwnerCounter(wire)) => Ok(tx::Mutation::SettleOwnerCounter(
                typed_wire::owner_counter::settlement_from_wire(wire)?)),
            Some(Op::Observe(wire)) => Ok(tx::Mutation::Observe(typed_wire::guard(wire)?)),
            Some(Op::DropTable(drop)) => Ok(tx::Mutation::DropTable {
                table: typed_wire::table(drop.table.as_ref())?,
                permit: permit(&drop.permit_digest)?,
            }),
            Some(Op::Put(put)) => {
                let (table, mut row) = lower_put(put, rows)?;
                row.bound_debits = lower_bound_debits(&mutation.bound_debits)?;
                Ok(tx::Mutation::Put { table, row })
            }
            Some(Op::PutBound(bound)) => {
                let put = bound.carrier.as_ref().ok_or_else(|| invalid_request_status("missing bound put carrier"))?;
                let (table, mut row) = lower_put(put, rows)?;
                row.bound_debits = lower_bound_debits(&mutation.bound_debits)?;
                Ok(tx::Mutation::PutBound { table, row, bindings: binding_refs(&bound.bindings)? })
            }
            Some(Op::InstantSeries(edit)) => Ok(tx::Mutation::InstantSeries(typed_wire::instant_edit(edit)?)),
            Some(Op::DeleteRow(delete)) => {
                let row = delete.row.as_ref().ok_or_else(|| invalid_request_status("missing adapter delete row"))?;
                Ok(tx::Mutation::Delete {
                    table: typed_wire::table(row.table.as_ref())?, place: row.place.to_vec(), id: row.id.to_vec(),
                    units: removal_units(&delete.units)?,
                })
            }
            Some(Op::Retract(retract)) => Ok(lower_retract(retract)?),
            Some(Op::Delta(d)) => {
                let carried::DeltaForm { delta, min_bound, max_bound } = carried::delta(d);
                Ok(tx::Mutation::Delta(tx::FieldDelta {
                    table: typed_wire::table(d.table.as_ref())?, place: d.place.to_vec(), id: d.id.to_vec(),
                    column: d.column.clone(), delta: present("delta.delta", delta).map_err(field_refused)?, min_bound, max_bound,
                }))
            }
            Some(Op::Add(add)) => Ok(tx::Mutation::Add(lower_add(add)?)),
            Some(Op::Erase(erase)) => {
                erase.whole().map_err(field_refused)?;
                Ok(tx::Mutation::Erase(tx::EraseUnits {
                    units: erase.units.iter().map(|unit| Ok(unit.to_vec()))
                        .chain(erase.generation_units.iter().map(generation_unit)).collect::<Result<_, Status>>()?,
                    permit: permit(&erase.permit_digest)?,
                    hold: limit_of("erase.spared", carried::erase_hold(erase)).map_err(field_refused)?.map(lower_hold).transpose()?,
                    requested_at: erase.requested_micros.map(rtdb_value::timestamp::Timestamp),
                }))
            }
            Some(Op::RowDeadline(edit)) => Ok(tx::Mutation::RowDeadline(lower_row_deadline(edit)?)),
            Some(Op::Reaction(edit)) => Ok(tx::Mutation::Reaction(typed_wire::reaction_from_wire(edit)?)),
            Some(Op::RaiseFence(wire)) => Ok(tx::Mutation::Fence(typed_wire::fences::raise(wire)?)),
            Some(Op::SealFenceRange(wire)) => Ok(tx::Mutation::Fence(typed_wire::fences::seal(wire)?)),
            Some(Op::ConfirmFences(wire)) => Ok(tx::Mutation::Fence(typed_wire::fences::confirm(wire)?)),
            Some(Op::LineageStamp(wire)) => Ok(tx::Mutation::Fence(typed_wire::fences::stamp_write(wire)?)),
            Some(Op::SetGlobal(change)) => Ok(tx::Mutation::SetGlobal {
                key: typed_wire::global_key(&change.key)?,
                value_digest: change.value_digest.as_ref().try_into().map_err(|_| invalid_request_status("invalid global value digest"))?,
            }),
            Some(Op::Floor(_)) => Err(DataSubmitError::RequiresOrderedControl),
            None => Err(invalid_request_status("missing adapter mutation").into()),
            }
        })
        .collect()
}


#[cfg(test)]
mod tests {
    use crate::protocol::database::to_wire;
    use super::*;

    #[test]
    fn a_validated_receipt_binds_both_the_database_and_the_log() {
        use rtdb_value::coord::{Cut, LogCut, Version};
        let database = DatabaseId([1; 16]);
        let other = DatabaseId([2; 16]);
        let receipt = |basis: DatabaseId, log, fences| tx::AdapterReceipt {
            basis: Cut::new(basis.0, 3), system_time: Timestamp(10),
            adapter: Some(tx::Evidence::Validated {
                head: tx::Head { cut: LogCut { log: LogId::of(log), through: Version(3) }, time: Some(Timestamp(10)) },
                branch: tx::Branch::Primary, fences,
            }),
            reservation_guard: None, admission: None, decision: None, replayed: false,
        };
        assert!(receipt_submit(database, &receipt(other, database, None)).is_err());
        assert!(receipt_submit(database, &receipt(database, other, Some(vec![]))).is_err());
        assert!(matches!(receipt_submit(database, &receipt(database, database, None)), Ok(SubmitResult::Validated(_))));
        assert!(matches!(receipt_submit(database, &receipt(database, database, Some(vec![]))), Ok(SubmitResult::FenceNoop(_))));
    }

    #[test]
    fn owner_counter_retirement_lowers_as_retirement() {
        let wire = proto::OwnerCounterSettlement {
            address: Some(proto::OwnerCounterAddress {
                database_id: Bytes::copy_from_slice(&[1; 16]),
                owner: Some(0),
                epoch: 1,
                window_end_micros: 10,
                scope: Bytes::from_static(b"meter"),
                actor: Bytes::copy_from_slice(&[5; 32]),
            }),
            revision: 1,
            serving_owner: Some(0),
            outcome: Some(proto::owner_counter_settlement::Outcome::Retire(
                proto::Empty {},
            )),
        };
        let mutation = proto::Mutation {
            op: Some(proto::mutation::Op::SettleOwnerCounter(wire)),
            bound_debits: Vec::new(),
        };
        let lowered = lower_mutations(&[mutation], &Default::default()).unwrap();
        assert!(matches!(
            lowered.as_slice(),
            [tx::Mutation::SettleOwnerCounter(
                rtdb_typed::owner_counter::Settlement {
                    outcome: rtdb_typed::owner_counter::Outcome::Retire,
                    ..
                }
            )]
        ));
    }




    #[test]
    fn r97_native_submit_refuses_a_short_unit_in_the_false_arm() {
        let database = DatabaseId([7; 16]);
        let erase = tx::Mutation::Erase(tx::EraseUnits { units: [vec![0; 7]].into(), permit: [9; 32], hold: None, requested_at: None });
        let table = TableName::new("app", "jobs").unwrap();
        let submit = tx::Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(database).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(),
            guards: vec![],
            ops: vec![],
            alternative: Some(tx::Alternative {
                condition: tx::Condition::RequireUnique(tx::UniqueCondition {
                    table, index: "by_id".into(), place: vec![1], values: vec![rtdb_typed::model::Value::Int64(1)],
                }),
                on_false: vec![erase],
            }),
            within: None,
        };
        let wire = typed_wire::submit_to_wire(&submit, database, "jobs", Some(1), None).unwrap();
        let lowered = lower_submit_branches(&wire, &rtdb_budget::memory::MemoryBudget::new(1 << 26));
        assert!(matches!(lowered, Err(DataSubmitError::UnitIdTooShort)), "{lowered:?}");
    }

    #[test]
    fn public_exact_generation_purge_round_trips() {
        use rtdb_value::key_id::GenerationUnit;

        let database = DatabaseId([7; 16]);
        let old = GenerationUnit { protection: [5; 32], generation: 6 };
        let ops = vec![
            tx::Mutation::Erase(tx::EraseUnits { units: [old.to_unit()].into(), permit: [9; 32], hold: None, requested_at: None }),
        ];
        let submit = tx::Submit { fence_lineage: None, blinding: None, database_id: LogId::of(database).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![],
            ops: ops.clone(), alternative: None, within: None };
        let wire = typed_wire::submit_to_wire(&submit, database, "jobs", Some(1), None).unwrap();
        assert_eq!(lower_submit_branches(&wire, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().0, ops);
    }

    #[test]
    fn public_reaction_edits_round_trip_through_submit_admission() {
        use rtdb_typed::submit::reaction::{ReactionInterest, ReactionMutation};
        use rtdb_value::{coord::Version, place::Selector};
        use rtdb_domain::{cell::KeyHashRange};
        use uuid::Uuid;

        let database = DatabaseId([7; 16]);
        let id = Uuid::from_u128(73);
        let event = Uuid::from_u128(74);
        let table = TableName::new("app", "jobs").unwrap();
        let enroll = ReactionInterest::new(id, table,
            Some(Selector::Places([b"member".to_vec()].into())), KeyHashRange::new(0, 1 << 32)).unwrap();
        let ops = vec![
            tx::Mutation::Reaction(ReactionMutation::Enroll(enroll)),
            tx::Mutation::Reaction(ReactionMutation::Advance { interest: id, place: b"member".to_vec(), event, through: Version(9), lost: None }),
            tx::Mutation::Reaction(ReactionMutation::Withdraw { id, owed: rtdb_typed::submit::reaction::OwedWork::GiveUp }),
        ];
        let submit = tx::Submit {
            fence_lineage: None, blinding: None,
            database_id: LogId::of(database).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![],
            ops: ops.clone(), alternative: None, within: None,
        };
        let mut wire = typed_wire::submit_to_wire(&submit, database, "jobs", Some(1), None).unwrap();
        assert_eq!(lower_submit_branches(&wire, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().0, ops);
        let Some(proto::mutation::Op::Reaction(advance)) = &mut wire.mutations[1].op else { panic!("expected a reaction mutation"); };
        let Some(proto::reaction_edit::Edit::Advance(advance)) = &mut advance.edit else { panic!("expected a cursor advance"); };
        advance.through = None;
        assert!(matches!(lower_submit_branches(&wire, &rtdb_budget::memory::MemoryBudget::new(1 << 26)), Err(DataSubmitError::Malformed(_))));
    }


    #[test]
    fn a_submit_says_which_incarnation_it_is_for() {
        let silent = proto::SubmitRequest { within: Some(proto::HistoryWindow::open()), ..Default::default() };
        assert!(expected_incarnation(&silent).is_err());
        let any = proto::SubmitRequest { incarnation: Some(proto::submit_request::Incarnation::of(None)), ..silent.clone() };
        assert_eq!(expected_incarnation(&any).unwrap(), None);
        let cut = proto::SubmitRequest {
            incarnation: Some(proto::submit_request::Incarnation::of(Some(Bytes::from_static(&[5; 3])))), ..silent
        };
        assert!(expected_incarnation(&cut).is_err());
    }

    #[test]
    fn submit_tag_validation_is_definite_and_preserves_a_present_empty_tag() {
        use rtdb_wire::admission::v1::ClientAdmissionTag;

        let mut request = proto::SubmitRequest {
            database_id: to_wire(DatabaseId([6; 16])), retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(Bytes::from_static(&[8; 16]))) }),
            within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        };
        for (version, len) in [(0, 0), (1, 1025)] {
            request.client_admission_tag = Some(ClientAdmissionTag { version, payload: vec![0; len] });
            let status = DecodedSubmit::decode(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).err().unwrap();
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert_eq!(refusal.effect, proto::refusal::Effect::NotApplied as i32);
            let reason = match version {
                0 => proto::refusal::Reason::ClientAdmissionTagInvalid(proto::Empty {}),
                _ => proto::refusal::Reason::ClientAdmissionTagTooLarge(proto::Empty {}),
            };
            assert_eq!(refusal.reason, Some(reason));
        }
        request.client_admission_tag = Some(ClientAdmissionTag { version: 1, payload: vec![] });
        let decoded = DecodedSubmit::decode(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert!(decoded.order.unwrap().client_admission_tag.unwrap().payload().is_empty());
    }

    #[test]
    fn a_submit_decodes_the_dedicated_turn_deadline() {
        let request = proto::SubmitRequest {
            database_id: to_wire(DatabaseId([6; 16])),
            retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(Bytes::from_static(&[8; 16]))) }),
            reserve_dedicated_turn_before_micros: Some(12),
            within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        };
        let order = DecodedSubmit::decode(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().order.unwrap();
        assert_eq!(order.reserve_dedicated_turn_before, Some(Timestamp(12)));
    }

    #[test]
    fn decoded_submit_orders_its_admitted_transaction_and_dedicated_turn() {
        use prost::Message;
        use rtdb_typed::reservation::Ticket;

        let database = DatabaseId([6; 16]);
        let basis = SpeculativeGeneration { incarnation: [7; 16], generation: 4 };
        let mut request = proto::SubmitRequest {
            database_id: to_wire(database),
            retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(Bytes::from_static(&[8; 16]))) }),
            basis_generation: Some(typed_wire::speculative_generation_to_wire(basis)),
            dedicated_turn: Some(proto::DedicatedTurnTicket { database_id: to_wire(database), sequence: 3, lapse_micros: Some(7) }),
            mutations: vec![proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
                generation_units: vec![], units: vec![Bytes::from_static(b"tenant-unit")], permit_digest: Bytes::from_static(&[9; 32]), spared: Some(proto::erase_units::Spared::NoHold(proto::Empty {})),
                requested_micros: None, listed: Some(1),
            })) }],
            within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        };
        let decoded = DecodedSubmit::decode(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert_eq!(decoded.database, database);
        assert_eq!(decoded.required_rights(), RightSet::only(Right::Erase));
        let order = decoded.order.unwrap();
        assert_eq!(order.basis, Some(basis));
        let turn = order.turn.unwrap();
        assert_eq!(turn.attempt, Some(Ticket::new(database.0, 3, Timestamp(7))));
        let log = LogId::from_bytes([4; 32]);
        let ordered = order.transaction.unwrap().bind(log);
        assert_eq!(ordered.database_id, log.bytes());
        assert!(tx::erases_only(&ordered.ops, ordered.alternative.as_ref()));

        let oversized = DecodedSubmit::decode(&request, tx::SUBMIT_BATCH.max_bytes as usize + 1, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert!(oversized.order.is_none());
        assert_eq!(oversized.required_rights(), RightSet::only(Right::Write));
        let mut retired = request.encode_to_vec();
        prost::encoding::bytes::encode(16, &vec![11; 31], &mut retired);
        assert!(rtdb_adapter_api::evidence::retired_wire::check_request_fields::<proto::SubmitRequest>(&retired).is_err());
        request.basis_generation.as_mut().unwrap().incarnation = Bytes::from_static(&[7; 15]);
        assert!(DecodedSubmit::decode(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
    }

    #[test]
    fn typed_submit_encoder_round_trips_both_mutation_arms_and_their_puts() {
        use prost::Message;
        use rtdb_index::lifecycle::StageLease;
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::{TableDef, Value}};
        use rtdb_value::coord::{LogId, WriterEpoch};

        let database = DatabaseId([7; 16]);
        let db_log = LogId::of(database);
        let table = TableName::new("app", "records").unwrap();
        let another = TableName::new("app", "other").unwrap();
        let def = TableDef {
            table: table.clone(), columns: vec![], indexes: vec![], valid_mode: true.into(), expires: true, place_by: None,
            domain: None,
        };
        let generation = rtdb_value::key_id::GenerationUnit { protection: [8; 32], generation: 2 };
        let second = rtdb_value::key_id::GenerationUnit { protection: [7; 32], generation: 4 };
        let make_put = |table: &TableName, id: &[u8], data, valid_from, valid_to| tx::Mutation::Put {
            table: table.clone(),
            row: tx::PutRow {
                bound_debits: Default::default(),
                id: id.to_vec(), place: b"home".to_vec(), units: [b"unit/unit".to_vec(), generation.to_unit(), second.to_unit()].into(),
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
            table: table.clone(), places: [b"home".to_vec()].into(), families: Default::default(),
            valid: ValidSelect::All, filter: None,
        } };
        let bounded = tx::BoundedAdd {
            bound_debits: Default::default(),
            table: table.clone(), place: b"home".to_vec(), id: b"counter".to_vec(), column: "counter".into(),
            delta: 2, min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse, expires: Some(100),
            units_on_create: [b"unit/unit".to_vec()].into(),
            bindings: Vec::new(),
        };
        let delta = tx::Mutation::Delta(tx::FieldDelta {
            table: table.clone(), place: b"home".to_vec(), id: b"counter".to_vec(), column: "counter".into(),
            delta: -2, min_bound: Some(0), max_bound: None,
        });
        let single = tx::Submit {
            fence_lineage: None, blinding: None, database_id: db_log.bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(),
            guards: vec![], ops: vec![delta.clone()], alternative: None, within: None,
        };
        let wire = typed_wire::submit_to_wire(&single, database, "named", Some(4), None).unwrap();
        let decoded = DecodedSubmit::decode(&wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert_eq!(decoded.required_rights(), RightSet::only(Right::Write).with(Right::Read));
        assert_eq!(decoded.order.unwrap().transaction.unwrap().bind(db_log), single);
        let probe = tx::UniqueCondition {
            table: table.clone(), index: "by_data".into(), place: b"home".to_vec(), values: vec![Value::Int64(42)],
        };
        for (op, reads) in [
            (tx::Mutation::Observe(guard.clone()), true),
            (tx::Mutation::RequireUnique(probe), true),
            (tx::Mutation::RowDeadline(tx::RowDeadlineEdit {
                address: tx::RowDeadlineAddress {
                    key: tx::Key { table: table.table_ref(), bytes: rtdb_value::place::row_key(b"home", b"probed").into() },
                    role: "wake".into(),
                },
                edit: rtdb_history::row_deadline::Edit::Set { at_micros: 75 },
            }), true),
            (tx::Mutation::Add(bounded.clone()), false),
        ] {
            let wire = typed_wire::submit_to_wire(&tx::Submit { ops: vec![op], ..single.clone() }, database, "named", Some(4), None).unwrap();
            let rights = DecodedSubmit::decode(&wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().required_rights();
            assert!(rights.contains(Right::Write));
            assert_eq!(rights.contains(Right::Read), reads, "a condition named beside the writes reads as one that guards them");
        }
        let mut unknown = typed_wire::submit_to_wire(
            &tx::Submit { ops: vec![tx::Mutation::Add(bounded.clone())], ..single.clone() }, database, "named", Some(4), None,
        ).unwrap();
        let Some(proto::mutation::Op::Add(add)) = &mut unknown.mutations[0].op else { panic!("expected a bounded add"); };
        add.overflow = 7;
        let refused = DecodedSubmit::decode(&unknown, unknown.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().order.unwrap().transaction.err().unwrap();
        assert!(matches!(refused.reason(), Reason::InvalidRequest(_)), "an unknown overflow policy is no Refuse");
        let add_condition = tx::Condition::Adds(tx::BoundedAddGroup::new(vec![bounded.clone()]).unwrap());
        let guard_condition = tx::Condition::Guards(tx::AssertionGroup::new(vec![guard.clone()]).unwrap());
        let unique_condition = tx::Condition::RequireUnique(tx::UniqueCondition {
            table: table.clone(), index: "by_data".into(), place: b"home".to_vec(), values: vec![Value::Int64(42)],
        });
        let mut unique_tuples = unique_condition.unique_conditions().to_vec();
        unique_tuples.push(tx::UniqueCondition {
            table: another.clone(), index: "by_data".into(), place: b"elsewhere".to_vec(), values: vec![Value::Int64(43)],
        });
        let unique_group = tx::Condition::RequireUniqueAll(tx::UniqueGroup::new(unique_tuples).unwrap());
        let fit_condition = tx::Condition::AdmittedBoundFit(tx::AdmittedBoundFit::new(vec![
            tx::BoundGroup { table: table.clone(), index: "limit".into(), scope: vec![Value::Binary(vec![1; 32])] },
            tx::BoundGroup { table: another.clone(), index: "ceiling".into(), scope: Vec::new() },
            ]).unwrap());
        for condition in [guard_condition, add_condition, unique_condition, unique_group, fit_condition] {
            let submit = tx::Submit {
                fence_lineage: None, blinding: None,
                database_id: db_log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![guard.clone()],
                ops: vec![
                    make_put(&table, b"primary", Value::List(vec![]), None, Some(tx::Instant::At(30))),
                    make_put(&another, b"other", Value::Struct(BTreeMap::new()), Some(tx::Instant::At(i64::MIN)), None),
                    tx::Mutation::PrepareIndex {
                        def: def.clone(),
                        lease: StageLease { owner: b"builder".to_vec(), expires_at_micros: 120 },
                    },
                    tx::Mutation::Add(bounded.clone()),
                    delta.clone(),
                    tx::Mutation::Erase(tx::EraseUnits { units: [generation.to_unit(), second.to_unit()].into(), permit: [9; 32], hold: None, requested_at: None }),
                ],
                alternative: Some(tx::Alternative {
                    condition,
                    on_false: vec![
                        tx::Mutation::RequireUnique(tx::UniqueCondition {
                            table: table.clone(), index: "by_data".into(), place: b"home".to_vec(), values: vec![Value::Int64(42)],
                        }),
                        make_put(
                            &table, b"fallback", Value::List(vec![Value::Id(vec![5])]),
                            Some(tx::Instant::CommitTime { plus_micros: 4 }), None,
                        ),
                        tx::Mutation::RowDeadline(tx::RowDeadlineEdit {
                            address: tx::RowDeadlineAddress {
                                key: tx::Key { table: table.table_ref(), bytes: rtdb_value::place::row_key(b"home", b"fallback").into() },
                                role: "wake".into(),
                            },
                            edit: rtdb_history::row_deadline::Edit::Set { at_micros: 75 },
                        }),
                    ],
                }),
                within: tx::HistoryWindow::between(Timestamp(10), Timestamp(20)),
            };
            let wire = typed_wire::submit_to_wire(&submit, database, "named", Some(4), None).unwrap();
            assert_eq!(wire.database, "named");
            assert_eq!(wire.database_id.as_ref(), database.0);
            assert_eq!(wire.writer_epoch, Some(4));
            assert_eq!(wire.rows.len(), 2);
            let binding = WriterBinding { database, db_log, epoch: WriterEpoch(4) };
            assert_eq!(lower_data_submit(&binding, &wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap(), submit);
            let strict = proto::SubmitRequest { require_keeper_quorum: true, ..wire.clone() };
            let memory = rtdb_budget::memory::MemoryBudget::new(1 << 26);
            let other = DatabaseId([0x55; 16]);
            let foreign = WriterBinding { database: other, db_log: LogId::of(other), epoch: WriterEpoch(4) };
            assert!(matches!(lower_data_submit(&foreign, &wire, wire.encoded_len(), &memory),
                Err(DataSubmitError::Malformed(status)) if status.message() == "adapter submission names another database"));
            assert!(matches!(lower_data_submit(&foreign, &strict, strict.encoded_len(), &memory),
                Err(DataSubmitError::RequiresOrderedControl)));
            let order = DecodedSubmit::decode(&strict, strict.encoded_len(), &memory).unwrap().order.unwrap();
            assert_eq!(order.commit_requirement, rtdb_history::commit_proof::CommitRequirement::KeeperQuorum);
            assert!(matches!(lower_data_submit(&binding, &strict, strict.encoded_len(), &memory), Err(DataSubmitError::RequiresOrderedControl)));
            assert!(matches!(lower_publication_part(&strict, strict.encoded_len(), &memory), Err(DataSubmitError::RequiresOrderedControl)));
            let guarded = proto::SubmitRequest {
                expect_epochs: Some(proto::EpochExpectation { catalog: Some(7), ..Default::default() }),
                ..wire
            };
            let bytes = guarded.encoded_len();
            let order = DecodedSubmit::decode(&guarded, bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().order.unwrap();
            assert_eq!(order.epochs.unwrap().catalog, Some(7));
            assert!(matches!(lower_data_submit(&binding, &guarded, bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26)), Err(DataSubmitError::RequiresOrderedControl)));
            assert!(matches!(lower_publication_part(&guarded, bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26)), Err(DataSubmitError::RequiresOrderedControl)));
        }
    }

    #[test]
    fn commit_relative_deadlines_round_trip_in_submit_and_publication_parts() {
        use prost::Message as _;
        use rtdb_history::row_deadline::Edit;
        use rtdb_value::coord::{LogId, WriterEpoch};

        let database = DatabaseId([7; 16]);
        let db_log = LogId::of(database);
        let address = tx::RowDeadlineAddress {
            key: tx::Key {
                table: TableName::new("app", "records").unwrap().table_ref(),
                bytes: rtdb_value::place::row_key(b"home", b"a").into(),
            },
            role: "wake".into(),
        };
        let ops = [
            Edit::SetAtCommit { plus_micros: 0 },
            Edit::MoveAtCommit { event_id: uuid::Uuid::from_u128(1), plus_micros: -17 },
            Edit::SetMinimum { at_micros: 0, plus_micros: -17 },
        ].into_iter().map(|edit| tx::Mutation::RowDeadline(tx::RowDeadlineEdit {
            address: address.clone(), edit,
        })).collect();
        let submit = tx::Submit {
            fence_lineage: None, blinding: None,
            database_id: db_log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![], ops, alternative: None, within: None,
        };
        let wire = typed_wire::submit_to_wire(&submit, database, "named", Some(4), None).unwrap();
        let bytes = wire.encode_to_vec();
        let wire = proto::SubmitRequest::decode(bytes.as_slice()).unwrap();
        let binding = WriterBinding { database, db_log, epoch: WriterEpoch(4) };
        assert_eq!(lower_data_submit(&binding, &wire, bytes.len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap(), submit);
        for (absolute, offset) in [(None, Some(0)), (Some(0), None)] {
            let mut malformed = wire.clone();
            let Some(proto::mutation::Op::RowDeadline(edit)) = malformed.mutations[2].op.as_mut() else {
                panic!("expected a row deadline");
            };
            edit.edit = Some(proto::row_deadline_edit::Edit::SetMinimum(proto::row_deadline_edit::SetMinimum {
                at_micros: absolute, commit_time_plus_micros: offset,
            }));
            assert!(lower_data_submit(&binding, &malformed, malformed.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
            assert!(lower_publication_part(&malformed, malformed.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
        }
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 26);
        assert_eq!(lower_publication_part(&wire, bytes.len(), &memory).unwrap(), Part::new(vec![], submit.ops.clone(), None).unwrap());
        let mut staged = wire;
        staged.alternative = Some(proto::Alternative { condition: None, on_false: staged.mutations.split_off(1) });
        let mut primary = submit.ops;
        let fallback = primary.split_off(1);
        assert_eq!(lower_publication_part(&staged, staged.encoded_len(), &memory).unwrap(),
            Part::fragment(vec![], primary, None, fallback).unwrap());
        staged.alternative.as_mut().unwrap().on_false.clear();
        assert!(matches!(lower_publication_part(&staged, staged.encoded_len(), &memory),
            Err(DataSubmitError::Malformed(status)) if status.message() == "missing adapter alternative condition"));
        staged.require_keeper_quorum = true;
        assert!(matches!(lower_publication_part(&staged, staged.encoded_len(), &memory), Err(DataSubmitError::RequiresOrderedControl)));
    }

    #[test]
    fn a_mixed_deadline_minimum_receipt_names_the_selected_term_and_instant() {
        use proto::row_deadline_edited::{MinimumArm, Outcome};
        use rtdb_history::row_deadline::Armed;
        use rtdb_value::coord::{LogCut, Version};

        let database = DatabaseId([7; 16]);
        let head = tx::Head {
            cut: LogCut { log: LogId::of(database), through: Version(2) },
            time: Some(Timestamp(200)),
        };
        let event_id = uuid::Uuid::from_u128(1);
        for (arm, expected) in [
            (tx::DeadlineMinimumArm::Absolute, MinimumArm::Absolute),
            (tx::DeadlineMinimumArm::CommitRelative, MinimumArm::CommitRelative),
        ] {
            let recorded = tx::Recorded::Applied {
                head, branch: tx::Branch::Primary, batch_digest: [0; 32],
                adds: vec![], condition_adds: vec![], cancelled: vec![], erasures: vec![], fit_denials: vec![],
                fences: Vec::new(),
                row_deadlines: vec![tx::RowDeadlineEdited {
                    mutation_ordinal: 0,
                    address: tx::RowDeadlineAddress {
                        key: tx::Key { table: TableRef::new("app", "jobs"), bytes: Bytes::from_static(b"job") },
                        role: "wake".into(),
                    },
                    armed: Some(Armed { at_micros: 240, event_id }),
                    minimum_arm: Some(arm),
                }],
            };
            let mut receipt = tx::AdapterReceipt {
                basis: rtdb_value::coord::Cut::new(database.0, 2), system_time: Timestamp(200),
                adapter: Some(recorded.into()), reservation_guard: None, admission: None, decision: None, replayed: false,
            };
            let Ok(SubmitResult::Applied(applied)) = receipt_submit(database, &receipt) else { panic!("expected an applied receipt") };
            receipt.replayed = true;
            let Ok(SubmitResult::Applied(replay)) = receipt_submit(database, &receipt) else { panic!("expected an applied replay") };
            assert!(!applied.replayed);
            assert_eq!(applied.cut, Some(submit_cut_to_wire(database, head)), "the reply names the cut of its record");
            assert_eq!(replay, proto::Applied { replayed: true, ..applied.clone() }, "a replay repeats the decision and says so");
            receipt.system_time = Timestamp(201);
            assert!(receipt_submit(database, &receipt).is_err());
            receipt.system_time = Timestamp(200);
            receipt.basis = rtdb_value::coord::Cut::new(database.0, 3);
            assert!(receipt_submit(database, &receipt).is_err());
            let [edited] = applied.row_deadlines.as_slice() else { panic!("expected one deadline edit") };
            assert_eq!(edited.minimum_arm, Some(expected as i32));
            let Some(Outcome::Armed(armed)) = &edited.outcome else { panic!("expected an armed deadline") };
            assert_eq!(armed.at_micros, 240);
            assert_eq!(armed.event_id.as_ref(), event_id.as_bytes());
        }
    }

    #[test]
    fn a_wire_wakeup_tags_only_the_payload_and_arms_its_wake() {
        use rtdb_adapter_api::typed::wakeup;
        use rtdb_typed::{wakeup::{WakeupAddress, PAYLOAD, PURPOSE}, model::Value};

        let table = TableName::new("app", "wakeups").unwrap();
        let address = WakeupAddress::new(table.clone(), b"custody".to_vec(), uuid::Uuid::from_u128(1)).unwrap();
        assert!(wakeup::enroll(&address, Vec::new(), Default::default(), 10).is_err());
        let units = [b"source".to_vec()].into();
        let enrollment = wakeup::enroll(&address, b"opaque".to_vec(), units, 10).unwrap();
        let rows = typed_wire::submit_rows(std::slice::from_ref(&enrollment.rows)).unwrap();
        let columnar_rows = typed_wire::submit_rows_columnar(std::slice::from_ref(&enrollment.rows), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        let [wake, body] = rows[&table].as_slice() else { panic!("expected both wakeup rows"); };
        let (wake, body) = (wake.image(), body.image());
        let guard = typed_wire::guard(&enrollment.guard).unwrap();
        assert!(guard.predicate().unwrap().matches(wake));
        assert!(!guard.predicate().unwrap().matches(body));
        assert!(wake.units.is_empty());
        assert_eq!(body.units, std::collections::BTreeSet::from([b"source".to_vec()]));
        assert_eq!(body.columns.get(PAYLOAD), Some(&Value::Binary(b"opaque".to_vec())));
        assert_eq!(wake.place, body.place);
        let applied = lower_mutations(&enrollment.mutations, &columnar_rows).unwrap();
        let [tx::Mutation::Put { .. }, tx::Mutation::Put { .. }, tx::Mutation::RowDeadline(deadline)] = applied.as_slice()
            else { panic!("expected two puts and an arming"); };
        assert_eq!(deadline.address.role, PURPOSE);
        assert_eq!(deadline.address.key.bytes.as_ref(), wake.key());
        let proto::mutation::Op::RowDeadline(wire) = enrollment.mutations[2].op.clone().unwrap() else { unreachable!() };
        let fired = proto::RowDueEvent { address: wire.address, ..Default::default() };
        assert_eq!(wakeup::fired_address(&fired).unwrap(), address);
        let (guard, deletes) = wakeup::complete(&address, wake, 13).unwrap();
        assert!(matches!(typed_wire::guard(&guard).unwrap(), tx::Guard::Unchanged { since: 13, .. }));
        assert_eq!(lower_mutations(&deletes, &columnar_rows).unwrap(), address.row_ids().map(|id| tx::Mutation::Delete {
            table: table.clone(), place: b"custody".to_vec(), id, units: Default::default(),
        }));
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
        let row = proto::RowId { table: Some(table), place: Bytes::from_static(b"home"), id: Bytes::from_static(b"row") };
        let bound = |bound| Some(ValidTimeBound { bound });
        let retract = |from, to| lower_retract(&proto::Retract { row: Some(row.clone()), from, to, units: Vec::new() });
        let open = || bound(Some(Bound::Unbounded(proto::Empty {})));
        assert!(matches!(retract(open(), bound(Some(Bound::AtMicros(0)))),
            Ok(tx::Mutation::Retract { from: None, to: Some(tx::Instant::At(0)), .. })));
        assert_eq!(retract(None, open()).unwrap_err().message(), "retract.from is missing");
        assert_eq!(retract(open(), bound(None)).unwrap_err().message(), "retract.to is missing");
    }

    #[test]
    fn an_erase_says_that_it_spares_no_hold() {
        let erase = |spared| lower_mutations(&[proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
            units: vec![Bytes::from_static(b"subject")], permit_digest: Bytes::from_static(&[7; 32]), generation_units: Vec::new(),
            requested_micros: None, spared, listed: Some(1),
        })) }], &BTreeMap::new());
        assert!(erase(Some(proto::erase_units::Spared::NoHold(proto::Empty {}))).is_ok());
        let Err(DataSubmitError::Malformed(refused)) = erase(None) else { panic!("a lost hold is not an erase without one") };
        assert_eq!(refused.message(), "erase.spared is missing");
    }

    #[test]
    fn a_hold_says_where_its_copies_go() {
        use proto::hold::At;
        let hold = |at| lower_hold(&proto::Hold { id: Bytes::from_static(b"hold"), at, on: Vec::new(), rows: Vec::new(), listed: Some(0) });
        assert_eq!(hold(Some(At::Place(Bytes::from_static(b"custody")))).unwrap().at, tx::HoldAt::Place(b"custody".to_vec()));
        assert_eq!(hold(Some(At::SourcePlace(proto::Empty {}))).unwrap().at, tx::HoldAt::Source);
        assert_eq!(hold(None).unwrap_err().message(), "hold.at is missing");
        assert_eq!(hold(Some(At::Place(Bytes::new()))).unwrap_err().message(), "hold.place is missing");
    }

    #[test]
    fn a_hold_says_of_each_unit_whether_it_stands() {
        let on = |unit: &'static [u8], stands| proto::hold::On { unit: Bytes::from_static(unit), stands };
        let mut hold = proto::Hold {
            id: Bytes::from_static(b"hold"), at: Some(proto::hold::At::SourcePlace(proto::Empty {})),
            on: vec![on(b"unit/row", Some(true)), on(b"unit/file", Some(false))],
            rows: Vec::new(), listed: Some(2),
        };
        assert_eq!(lower_hold(&hold).unwrap().on,
            [(b"unit/row".to_vec(), tx::HeldUnit::Stands), (b"unit/file".to_vec(), tx::HeldUnit::MayBeGone)].into());
        let lost = proto::Hold { on: hold.on[..1].to_vec(), ..hold.clone() };
        assert_eq!(lower_hold(&lost).unwrap_err().message(), "hold.listed has another number of entries than its sender counted");
        hold.on.push(on(b"unit/row", Some(false)));
        hold.listed = Some(3);
        assert_eq!(lower_hold(&hold).unwrap_err().message(), "a hold repeats a unit that it is on");
        hold.on = vec![on(b"unit/row", None)];
        hold.listed = Some(1);
        assert_eq!(lower_hold(&hold).unwrap_err().message(), "hold.on.stands is missing", "a hold does not guess that its unit can be gone");
    }

    #[test]
    fn a_hold_names_each_record_once_and_with_its_table() {
        let table = TableName::new("app", "records").unwrap();
        let row = || proto::hold::Row { table: Some(typed_wire::table_to_wire(&table)), id: Bytes::from_static(b"row") };
        let hold = |rows| lower_hold(&proto::Hold {
            id: Bytes::from_static(b"hold"), at: Some(proto::hold::At::SourcePlace(proto::Empty {})), on: Vec::new(), rows, listed: None,
        }.counted());
        assert_eq!(hold(vec![row()]).unwrap().rows, [(table.clone(), b"row".to_vec())].into());
        assert!(hold(vec![row(), row()]).is_err());
        assert!(hold(vec![proto::hold::Row { table: None, ..row() }]).is_err());
    }

    #[test]
    fn a_generation_that_was_left_out_is_not_the_first_one() {
        let unit = |generation| generation_unit(&proto::GenerationUnit { protection: Bytes::from_static(&[7; 32]), generation });
        assert_eq!(unit(Some(0)).unwrap(), rtdb_value::key_id::GenerationUnit { protection: [7; 32], generation: 0 }.to_unit());
        assert_eq!(unit(None).unwrap_err().message(), "generation is missing");
        let expectation = proto::ExpectGlobal {
            record: Some(proto::GlobalRef { record: Some(proto::global_ref::Record::Named(proto::global_ref::Named { key: Bytes::from_static(b"key") })) }),
            generation: None,
        };
        assert_eq!(typed_wire::expect_global_from_wire(&expectation).unwrap_err().message(), "expect_global.generation is missing");
    }

    #[test]
    fn expect_global_lowers_definition_and_named_records_and_refuses_with_conflict() {
        use proto::global_ref::{Definition, Named, Record};
        use rtdb_value::coord::Version;
        let table = TableName::new("app", "records").unwrap();
        let wanted = [
            Record::Definition(Definition { table: Some(typed_wire::table_to_wire(&table)) }),
            Record::Named(Named { key: bytes::Bytes::from_static(b"installed-program") }),
        ];
        let expectations = wanted.into_iter().map(|record| proto::ExpectGlobal {
            record: Some(proto::GlobalRef { record: Some(record) }), generation: Some(7),
        }).collect();
        let request = proto::SubmitRequest { expect_global: expectations, conditions: 2, within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default() };
        let lowered = decode_transaction(&request, None, 0, AppendMode::Submission, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert_eq!(lowered.guards, vec![
            tx::Guard::Global { record: tx::GlobalRef::Definition(table), generation: Version(7) },
            tx::Guard::Global { record: tx::GlobalRef::Named(b"installed-program".to_vec()), generation: Version(7) },
        ]);
    }

    #[test]
    fn a_submit_names_a_valid_fence_lineage_exactly_when_it_writes_a_fence() {
        use rtdb_typed::fence::{FenceKey, FenceLineage, FenceValue, FenceWrite};

        let database = DatabaseId([7; 16]);
        let raise = tx::Mutation::Fence(FenceWrite::Raise {
            key: FenceKey { lineage: FenceLineage::first(DatabaseId([8; 16])), slot: 1 },
            value: FenceValue::at(2).unwrap(),
            issued_under: None,
        });
        let submit = tx::Submit {
            fence_lineage: FenceLineageName::new("installation-a"), blinding: None, database_id: LogId::of(database).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([3; 16]).unwrap(), guards: vec![], ops: vec![raise], alternative: None, within: None,
        };
        let mut wire = typed_wire::submit_to_wire(&submit, database, "ledger", Some(1), None).unwrap();
        assert_eq!(wire.fence_lineage.as_deref(), Some("installation-a"));
        assert_eq!(decode_transaction(&wire, None, 1 << 20, AppendMode::Submission, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().bind(LogId::of(database)), submit);

        for refused in [None, Some("not a name".to_owned()), Some("x".repeat(65))] {
            wire.fence_lineage = refused;
            assert!(decode_transaction(&wire, None, 1 << 20, AppendMode::Submission, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
        }
        wire.fence_lineage = Some("installation-a".into());
        wire.mutations.clear();
        assert!(decode_transaction(&wire, None, 1 << 20, AppendMode::Submission, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err(), "a lineage name without a fence write is refused");
        assert!(lower_publication_part(&wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());

        let conditional = tx::Submit {
            ops: vec![],
            alternative: Some(tx::Alternative {
                condition: tx::Condition::RequireUnique(tx::UniqueCondition {
                    table: TableName::new("app", "jobs").unwrap(), index: "by_id".into(),
                    place: vec![1], values: vec![rtdb_typed::model::Value::Int64(1)],
                }),
                on_false: submit.ops.clone(),
            }),
            ..submit
        };
        let wire = typed_wire::submit_to_wire(&conditional, database, "ledger", Some(1), None).unwrap();
        let mut received = proto::SubmitRequest::decode(wire.encode_to_vec().as_slice()).unwrap();
        let memory = MemoryBudget::new(1 << 26);
        assert_eq!(decode_transaction(&received, None, 1 << 20, AppendMode::Submission, &memory).unwrap().bind(LogId::of(database)), conditional);
        assert!(lower_publication_part(&received, received.encoded_len(), &memory).is_err());
        received.fence_lineage = None;
        assert!(decode_transaction(&received, None, 1 << 20, AppendMode::Submission, &memory).is_err());
    }

}
