use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::typed as typed_wire;
use rtdb_adapter_api::typed::append::{self, AppendEnvelopeError, AppendMode, binding_refs};
use rtdb_adapter_api::typed::rows::SubmitRow;
use rtdb_tx::publication::{Part, PartError};
use rtdb_tx::transact::FencePremises;
use crate::protocol::database::to_wire;
use rtdb_value::coord::{DatabaseId, LogId, SpeculativeGeneration};
use std::collections::BTreeMap;

use bytes::Bytes;
use prost::Message;
use rtdb_typed::{model::TableName, reservation::{InvalidDescriptor, Requirement, Standing, Ticket, Turn}, submit as tx};
use rtdb_value::{id::TableRef, labels::ReaderScopeToken, timestamp::Timestamp};
use tonic::Status;

use crate::protocol::{
    Outcome, SubmitResult, Verb, WriterBinding, proto,
    status::RefusalVerbExt as _,
};

#[derive(Debug)]
pub enum DataSubmitError {
    Malformed(Status),
    EnvelopeExceeded,
    RequiresOrderedControl,
    UnitIdTooShort,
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
            escrow,
            fences,
        } => SubmitResult::Applied(proto::Applied {
            cut: Some(cut(database, head)),
            took_alternative: branch == tx::Branch::Alternative,
            batch_digest: Bytes::copy_from_slice(&batch_digest),
            sealed: None,
            frame: None,
            xact_opening: None,
            fences: fences.into_iter().map(typed_wire::fences::state_to_wire).collect(),
            fit_denials: fit_denials.iter().map(typed_wire::bound_group_to_wire).collect(),
            escrow: escrow.map(typed_wire::escrow::escrow_receipt_to_wire),
            adds: adds.into_iter().map(add_result).collect(),
            condition_adds: condition_adds.into_iter().map(add_result).collect(),
            erasures: erasures.into_iter().map(|erasure| Bytes::copy_from_slice(&erasure)).collect(),
            row_deadlines: row_deadlines.into_iter().map(|edit| proto::RowDeadlineEdited {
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
                        edit_generation: Bytes::copy_from_slice(armed.event_id.as_bytes()),
                    }),
                    None => proto::row_deadline_edited::Outcome::Cancelled(proto::Empty {}),
                }),
                minimum_arm: edit.minimum_arm.map(|arm| match arm {
                    tx::DeadlineMinimumArm::Absolute => proto::row_deadline_edited::MinimumArm::Absolute as i32,
                    tx::DeadlineMinimumArm::CommitRelative => proto::row_deadline_edited::MinimumArm::CommitRelative as i32,
                }),
            }).collect(),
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
                    edit_generation: Bytes::copy_from_slice(ended.armed.event_id.as_bytes()),
                }),
            }).collect(),
        }),
        tx::Recorded::Refused { head, cause } => refused_submit(database, Some(cut(database, head)), &cause),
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
    if receipt.basis.database_id() != database.0 {
        return Err(unavailable());
    }
    let db_log = rtdb_value::coord::LogId::of(database);
    let applied = tx::Head {
        cut: LogCut {
            log: db_log,
            through: receipt.basis.version(),
        },
        time: Some(receipt.system_time),
    };
    match &receipt.adapter {
        Some(tx::Evidence::Validated { head, branch, fences: Some(fences) }) if head.cut.log == db_log => {
            Ok(SubmitResult::FenceNoop(proto::Applied {
                cut: Some(cut(database, *head)),
                took_alternative: *branch == tx::Branch::Alternative,
                fences: fences.iter().copied().map(typed_wire::fences::state_to_wire).collect(),
                ..Default::default()
            }))
        }
        Some(tx::Evidence::Validated { head, branch, .. }) if head.cut.log == db_log => {
            Ok(SubmitResult::Validated(proto::Validated {
                cut: Some(cut(database, *head)),
                took_alternative: *branch == tx::Branch::Alternative,
            }))
        }
        Some(tx::Evidence::Unrecorded(refusal)) => Ok(refused_submit(database, None, refusal)),
        Some(evidence) => evidence
            .recorded(applied)
            .map(|recorded| complete_submit(database, recorded))
            .ok_or_else(unavailable),
        None => Err(unavailable()),
    }
}

fn cut(database: DatabaseId, head: tx::Head) -> proto::Cut {
    proto::Cut {
        database_id: to_wire(database),
        position: head.cut.through.0,
        time_micros: head.time.map(|time| time.0),
    }
}

fn refused_submit(database: DatabaseId, recorded_at: Option<proto::Cut>, refusal: &tx::Refusal) -> SubmitResult {
    let (site, cause) = refusal.site_and_cause();
    let site = site.map(|site| match site {
        tx::SubmitSite::Condition => proto::SubmitSite::Condition,
        tx::SubmitSite::Primary => proto::SubmitSite::Primary,
        tx::SubmitSite::Alternative => proto::SubmitSite::Alternative,
    });
    SubmitResult::Refused { recorded_at, reason: submit_refusal(database, cause), site }
}

fn submit_refusal(database: DatabaseId, refusal: &tx::Refusal) -> proto::refusal::Reason {
    use proto::{
        Empty,
        refusal::{self, Reason},
    };

    let index = |index: usize| u32::try_from(index).ok();
    match *refusal {
        tx::Refusal::OutsideWindow(side) => Reason::OutsideWindow(refusal::OutsideWindow {
            side: match side {
                tx::WindowSide::Early => refusal::outside_window::Side::Early.into(),
                tx::WindowSide::Late => refusal::outside_window::Side::Late.into(),
            },
        }),
        tx::Refusal::NotAfterPredecessor { predecessor } => {
            Reason::NotAfterPredecessor(refusal::NotAfterPredecessor {
                predecessor_micros: Some(predecessor.0),
            })
        }
        tx::Refusal::LeadsTooFar => Reason::LeadsTooFar(Empty {}),
        tx::Refusal::ClockExhausted => Reason::ClockExhausted(Empty {}),
        tx::Refusal::BasisRetired { guard, floor } => Reason::BasisRetired(refusal::BasisRetired {
            cause: refusal::RetiredCause::Floor.into(),
            floor: Some(floor.0),
            guard_index: index(guard),
        }),
        tx::Refusal::BasisAfterPredecessor { guard, predecessor } => Reason::BasisAfterPredecessor(refusal::BasisAfterPredecessor {
            guard_index: index(guard), predecessor: predecessor.0,
        }),
        tx::Refusal::AssertFailed { guard } => Reason::AssertFailed(refusal::AssertFailed {
            guard_index: index(guard), ..Default::default()
        }),
        tx::Refusal::CounterBound { mutation } => index(mutation)
            .map_or(Reason::IncompleteHistory(Empty {}), |mutation_index| {
                Reason::CounterBound(refusal::CounterBound { mutation_index })
            }),
        tx::Refusal::CounterType { mutation } => index(mutation)
            .map_or(Reason::IncompleteHistory(Empty {}), |mutation_index| {
                Reason::CounterType(refusal::CounterType { mutation_index })
            }),
        tx::Refusal::Expired { mutation } => Reason::Expired(refusal::Expired { mutation_index: index(mutation) }),
        tx::Refusal::RowDeadline { .. } => Reason::InvalidRequest(Empty {}),
        tx::Refusal::RowAbsent { mutation } => Reason::RowAbsent(refusal::RowAbsent { mutation_index: index(mutation) }),
        tx::Refusal::ProtectedRowUnreadable => Reason::ProtectedRowUnreadable(proto::Empty {}),
        tx::Refusal::InvalidReadWitness => Reason::InvalidReadWitness(proto::Empty {}),
        tx::Refusal::ErasedAggregateField => Reason::ErasedAggregateField(proto::Empty {}),
        tx::Refusal::ConstraintAboveWriter => Reason::ConstraintAboveWriter(proto::Empty {}),
        tx::Refusal::UnknownTable { ref table } => Reason::UnknownTable(refusal::UnknownTable { table: Some(typed_wire::table_to_wire(table)) }),
        tx::Refusal::InvalidMutation { mutation } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::InvalidMutation(refusal::InvalidMutation { mutation_index })
            }),
        tx::Refusal::IncompatibleDefinition { mutation, ref table } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::IncompatibleDefinition(refusal::IncompatibleDefinition { mutation_index, table: Some(typed_wire::table_to_wire(table)) })
            }),
        tx::Refusal::IndexBuilding { mutation, coverage } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::IndexBuilding(refusal::IndexBuilding { mutation_index, coverage: Some(typed_wire::coverage_to_wire(coverage)) })
            }),
        tx::Refusal::StageHeld { mutation, ref owner } => index(mutation)
            .map_or(Reason::InvalidRequest(Empty {}), |mutation_index| {
                Reason::StageHeld(refusal::StageHeld { mutation_index, owner: Bytes::copy_from_slice(owner) })
            }),
        tx::Refusal::RetryUnverifiable { position } => {
            Reason::RetryUnverifiable(refusal::RetryUnverifiable {
                position: position.0,
            })
        }
        tx::Refusal::KeyConflict => Reason::KeyConflict(Empty {}),
        tx::Refusal::KeyExpired => Reason::KeyExpired(Empty {}),
        tx::Refusal::Erased { mutation, ref unit } => Reason::Erased(refusal::Erased { mutation_index: index(mutation), unit: Bytes::copy_from_slice(unit) }),
        tx::Refusal::GenerationBelowFloor { mutation, protection, generation, floor } => {
            use rtdb_typed::generation_floor::GenerationFloor;
            Reason::GenerationBelowFloor(refusal::GenerationBelowFloor {
                mutation_index: index(mutation), protection: Bytes::copy_from_slice(&protection), generation: Some(generation),
                minimum_generation: match floor {
                    GenerationFloor::AtLeast(minimum) => Some(minimum),
                    GenerationFloor::Exhausted => None,
                },
            })
        }
        tx::Refusal::Duplicate { ref table, ref index } => Reason::Duplicate(refusal::Duplicate {
            table: Some(typed_wire::table_to_wire(table)), index: index.clone(),
        }),
        // The bound the refused write named, and the fit/full bit only where the judge gave it: to a writer cleared for the bound.
        tx::Refusal::CapacityExceeded(ref capacity) => Reason::CapacityExceeded(
            capacity.disclosure.as_ref().map_or_else(refusal::CapacityExceeded::default, |disclosure| refusal::CapacityExceeded {
                table: Some(typed_wire::table_to_wire(&disclosure.table)),
                index: disclosure.index.clone(),
                scope: disclosure.scope.iter().map(typed_wire::value_to_wire).collect(),
                full: Some(disclosure.full),
                contributing_mutation_indices: disclosure.contributors.mutations.iter().copied().collect(),
                contributing_condition_add_indices: disclosure.contributors.condition_adds.iter().copied().collect(),
                first_crossing: disclosure.first_crossing.map(|crossing| refusal::capacity_exceeded::Crossing {
                    mutation_index: crossing.mutation_index,
                    headroom: crossing.headroom,
                }),
                exact_bound: disclosure.exact_bound,
            }),
        ),
        // A bound row the judge had not read is re-read and judged again before any answer; one that reaches here is evidence
        // the resolver could not gather, as `EvidenceUnavailable` is.
        tx::Refusal::ReservationDeferred { .. } => Reason::Unavailable(Empty {}),
        tx::Refusal::ExternalEscrow(cause) => {
            use proto::refusal::escrow_denied::Kind;
            use rtdb_typed::escrow::Refusal;
            let kind = match cause {
                Refusal::Unauthorized => Kind::Unauthorized,
                Refusal::Fenced => Kind::Fenced,
                Refusal::Exhausted => Kind::Exhausted,
                Refusal::Invalid => Kind::Invalid,
                Refusal::LeaseUnavailable => Kind::LeaseUnavailable,
                Refusal::ReceiptUnknown => Kind::ReceiptUnknown,
                Refusal::SettlementRequired => Kind::SettlementRequired,
            };
            Reason::EscrowDenied(proto::refusal::EscrowDenied { kind: kind as i32 })
        }
        tx::Refusal::Reaction(ref error) => super::status::reason_for_anomaly(error),
        tx::Refusal::Fence(cause) => {
            use rtdb_typed::fence::FenceRefusal;
            match cause {
                FenceRefusal::Fenced { fence, current } => Reason::Fenced(refusal::Fenced {
                    epoch: None,
                    fence: Some(typed_wire::fences::id_to_wire(fence)),
                    current: current.map(|state| typed_wire::fences::value_to_wire(state.value)),
                    raised_at: current.map(|state| state.raised_at.0),
                }),
                FenceRefusal::FencesUnconfirmed { fence } => Reason::FencesUnconfirmed(refusal::FencesUnconfirmed {
                    fence: Some(typed_wire::fences::id_to_wire(fence)),
                }),
                FenceRefusal::FencesUnenrolled { fence } => Reason::FencesUnenrolled(refusal::FencesUnenrolled {
                    fence: Some(typed_wire::fences::id_to_wire(fence)),
                }),
            }
        }
        tx::Refusal::GlobalChanged => Reason::GlobalChanged(refusal::GlobalChanged { guard_ordinal: None }),
        tx::Refusal::GlobalChangedAt { guard } => Reason::GlobalChanged(refusal::GlobalChanged { guard_ordinal: index(guard) }),
        tx::Refusal::BindingClosed { mutation, binding_ref_index, ref binding_ref } => Reason::BindingClosed(proto::refusal::BindingClosed {
            mutation_ordinal: index(mutation),
            binding_ref_index: index(binding_ref_index),
            binding_ref: Some(append::binding_ref_to_wire(binding_ref)),
        }),
        tx::Refusal::BindingProposalExpired { mutation, binding_ref_index } => {
            Reason::BindingProposalExpired(proto::refusal::BindingProposalExpired {
                mutation_ordinal: index(mutation),
                binding_ref_index: index(binding_ref_index),
            })
        }
        tx::Refusal::BindingProbeRetired => Reason::EraseRetired(Empty {}),
        tx::Refusal::DescendantBindingUnread { .. } => Reason::Busy(refusal::Busy::default()),
        tx::Refusal::BindingConflict { mutation, current, binding_ref_index, ref binding_ref } => {
            Reason::BindingConflict(proto::refusal::BindingConflict {
                mutation_ordinal: index(mutation),
                current_unit: current.bytes().into(),
                binding_ref_index: index(binding_ref_index),
                binding_ref: Some(append::binding_ref_to_wire(binding_ref)),
            })
        }
        tx::Refusal::IncarnationChanged => Reason::IncarnationChanged(Empty {}),
        tx::Refusal::UnitIdTooShort => Reason::UnitIdTooShort(proto::Empty {}),
        tx::Refusal::InvalidKey | tx::Refusal::EvidenceUnavailable | tx::Refusal::BoundUnread { .. } | tx::Refusal::UniqueUnread(_)
        | tx::Refusal::ArmObservationsUnread(_) | tx::Refusal::BindingUnread { .. } | tx::Refusal::BindingParked => {
            Reason::IncompleteHistory(Empty {})
        }
        tx::Refusal::HistoryRegressed { head } => {
            Reason::LogRegressed(refusal::LogRegressed {
                head: Some(cut(database, head)),
            })
        }
        tx::Refusal::At { ref cause, .. } => submit_refusal(database, cause),
    }
}

/// Lower a typed submission for the bound writer's log. Its rows are decoded by table; each put names one.
/// A floor requires the ordered control port.
pub fn lower_data_submit(
    writer: &WriterBinding,
    request: &proto::SubmitRequest,
    wire_bytes: usize,
) -> Result<tx::Submit, DataSubmitError> {
    let frame = crate::protocol::verbs::data::submit(request, wire_bytes)?;
    let append_bytes = frame.append_bytes.ok_or(DataSubmitError::EnvelopeExceeded)?;
    if frame.database != writer.database {
        return Err(invalid_request_status("adapter submission names another database").into());
    }
    let transaction = decode_transaction(request, frame.within, append_bytes)?;
    if !transaction.fences.is_empty() || !transaction.tenancy_claims.is_empty()
        || transaction.ops.iter().chain(transaction.alternative.iter().flat_map(|arm| &arm.on_false))
            .any(|op| matches!(op, tx::Mutation::SetTenancy(_)))
        || request.edep_cover.is_some() {
        return Err(invalid_request_status("Fence premises and erasure dependency stamps require an ordered adapter submission").into());
    }
    Ok(transaction.bind(writer.db_log))
}

/// Decode a part under a publication target that admission has already decoded.
pub(crate) fn lower_publication_part(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<Part, DataSubmitError> {
    let append_bytes = append::framing(request, wire_bytes, AppendMode::PublicationPart)?.bytes;
    let tenancy_claims = request.tenancy_claims.iter().map(typed_wire::tenancy::claim)
        .collect::<Result<Vec<_>, _>>()?;
    let part = match &request.alternative {
        Some(continuation) if continuation.condition.is_none() => {
            let rows = bounded_rows(request, append_bytes)?;
            let primary = lower_mutations(&request.mutations, &rows)?;
            let on_false = lower_mutations(&continuation.on_false, &rows)?;
            let guards = lower_common_guards(request)?;
            Part::fragment(guards, primary, None, on_false)
        }
        _ => {
            let transaction = decode_transaction(request, None, append_bytes)?;
            Part::new(transaction.guards, transaction.ops, transaction.alternative)
        }
    };
    let fence_claims = typed_wire::fences::claims(&request.fence_claims)?;
    let incarnation = request.expected_incarnation.as_deref().map(typed_wire::fences::incarnation).transpose()?;
    part.and_then(|part| part.with_fence_claims(fence_claims).with_tenancy_claims(tenancy_claims).with_expected_incarnation(incarnation))
        .map_err(|error| {
            let message = if error == PartError::MissingIncarnation {
                "A global expectation needs the database incarnation"
            } else {
                "Publication parts must be transactional"
            };
            invalid_request_status(message).into()
        })
}

pub(crate) struct DecodedSubmit {
    pub(crate) database: DatabaseId,
    pub(crate) seal: proto::SealKind,
    pub(crate) basis: Option<SpeculativeGeneration>,
    pub(crate) order: Option<SubmitOrder>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ConflictReservation {
    pub(crate) requirement: Requirement,
    pub(crate) deadline: Timestamp,
}

impl ConflictReservation {
    pub(crate) fn decode(wire: &proto::ReserveOnConflict, verb: Verb) -> Result<Self, Status> {
        use proto::reservation_requirement::Form;

        let requirement = match wire.requirement.as_ref().and_then(|requirement| requirement.form.as_ref()) {
            Some(Form::Public(_)) => Ok(Requirement::Public),
            Some(Form::Clauses(clauses)) => Requirement::clauses(&clauses.sets, |set| &set.tokens),
            None => Err(InvalidDescriptor),
        }.map_err(|error| reservation_descriptor_status(verb, error))?;
        let deadline = wire.deadline_micros.ok_or_else(|| invalid_request_status("A conflict reservation needs a deadline"))?;
        Ok(Self { requirement, deadline: Timestamp(deadline) })
    }
}

pub(crate) struct SubmitOrder {
    pub(crate) transaction: Result<SubmitTransaction, DataSubmitError>,
    pub(crate) turn: Outcome<Turn>,
    pub(crate) seal: proto::SealKind,
    pub(crate) basis: Option<SpeculativeGeneration>,
    pub(crate) reader_scope_token: Option<ReaderScopeToken>,
    pub(crate) reserve_on_conflict: Option<ConflictReservation>,
    pub(crate) report_work: bool,
    pub(crate) external_tenure: Option<proto::ExternalTenureAttestation>,
    pub(crate) edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
}

impl DecodedSubmit {
    pub(crate) fn decode(request: &proto::SubmitRequest, wire_bytes: usize) -> Result<Self, Status> {
        let frame = crate::protocol::verbs::data::submit(request, wire_bytes)?;
        let seal = request.seal_evidence();
        let reader_scope_token = if frame.append_bytes.is_none() { None } else {
            request.reader_scope_token.as_deref().map(typed_wire::reader_scope_token).transpose()?
        };
        let reserve_on_conflict = if frame.append_bytes.is_none() { None } else {
            request.reserve_on_conflict.as_ref().map(|offer| ConflictReservation::decode(offer, Verb::Submit)).transpose()?
        };
        let edep_cover = rtdb_adapter_api::evidence::edep::admit(request.edep_cover.as_ref(), None)
            .map_err(|error| crate::protocol::status::status_from_anomaly(error, proto::RefusalEffect::NotApplied))?;
        let order = frame.append_bytes.map(|append_bytes| SubmitOrder {
            transaction: decode_transaction(request, frame.within, append_bytes),
            turn: reservation_turn(request.reservation_ticket.as_ref(), &request.standing),
            seal,
            basis: frame.basis,
            reader_scope_token,
            reserve_on_conflict,
            report_work: request.report_work,
            external_tenure: request.external_tenure.clone(),
            edep_cover,
        });
        Ok(Self { database: frame.database, seal, basis: frame.basis, order })
    }

    pub(crate) fn erases_only(&self) -> bool {
        self.order.as_ref()
            .and_then(|order| order.transaction.as_ref().ok())
            .is_some_and(|transaction| tx::erases_only(&transaction.ops, transaction.alternative.as_ref()))
    }
}

pub(crate) struct SubmitTransaction {
    retry_key: Vec<u8>,
    pub(crate) guards: Vec<tx::Guard>,
    pub(crate) ops: Vec<tx::Mutation>,
    pub(crate) alternative: Option<tx::Alternative>,
    within: Option<tx::HistoryWindow>,
    pub(crate) fences: FencePremises,
    pub(crate) tenancy_claims: Vec<rtdb_typed::tenancy::TenancyClaim>,
}

impl SubmitTransaction {
    pub(crate) fn bind(self, db_log: LogId) -> tx::Submit {
        tx::Submit {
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
    request: &proto::SubmitRequest, within: Option<tx::HistoryWindow>, append_bytes: usize,
) -> Result<SubmitTransaction, DataSubmitError> {
    let rows = bounded_rows(request, append_bytes)?;
    let (ops, alternative) = lower_branches(request, &rows)?;
    Ok(SubmitTransaction {
        retry_key: request.retry_key.to_vec(),
        guards: lower_common_guards(request)?,
        ops,
        alternative,
        within,
        tenancy_claims: request.tenancy_claims.iter().map(typed_wire::tenancy::claim).collect::<Result<_, _>>()?,
        fences: FencePremises {
            claims: typed_wire::fences::claims(&request.fence_claims)?,
            expected_incarnation: request.expected_incarnation.as_deref().map(typed_wire::fences::incarnation).transpose()?,
        },
    })
}

fn descriptor_refusal() -> proto::refusal::Reason {
    proto::refusal::Reason::InvalidReservationDescriptor(proto::Empty {})
}

pub(crate) fn reservation_descriptor_status(verb: Verb, error: InvalidDescriptor) -> Status {
    super::status::status_from_refusal(proto::Refusal::for_verb(verb, descriptor_refusal(), false), error.to_string())
}

pub(crate) fn reservation_standing(wire: &[proto::TokenSet]) -> Result<Standing, InvalidDescriptor> {
    Standing::new(wire, |set| &set.tokens)
}

pub(crate) fn reservation_turn(ticket: Option<&proto::ReservationTicket>, standing: &[proto::TokenSet]) -> Outcome<Turn> {
    let invalid = || proto::refusal::Reason::InvalidRequest(proto::Empty {});
    let attempt = ticket.map(|ticket| {
        if ticket.sequence == 0 { return Err(invalid()); }
        let database = ticket.database_id.as_ref().try_into().map_err(|_| invalid())?;
        let lapse = Timestamp(ticket.lapse_micros.ok_or_else(invalid)?);
        Ok(Ticket::new(database, ticket.sequence, lapse))
    }).transpose()?;
    let standing = reservation_standing(standing).map_err(|_| descriptor_refusal())?;
    Ok(Turn { attempt, standing })
}

/// The operations of a typed submission's two branches, lowered as [`lower_data_submit`] lowers them: its primary
/// mutations, and its alternative's condition and mutations. The decoded submit carries both branches through writer
/// selection and ordering. Its rows are charged against the envelope as they are decoded ([`append::decode_rows`]).
pub fn lower_submit_branches(
    request: &proto::SubmitRequest,
) -> Result<(Vec<tx::Mutation>, Option<tx::Alternative>), DataSubmitError> {
    let append_bytes = append::framing(request, request.encoded_len(), AppendMode::Submission)?.bytes;
    let rows = bounded_rows(request, append_bytes)?;
    lower_branches(request, &rows)
}

fn bounded_rows(request: &proto::SubmitRequest, append_bytes: usize) -> Result<BTreeMap<TableName, Vec<SubmitRow>>, DataSubmitError> {
    let (rows, _) = append::decode_rows(request, append_bytes)?;
    Ok(rows)
}

fn lower_branches(
    request: &proto::SubmitRequest,
    rows: &BTreeMap<TableName, Vec<SubmitRow>>,
) -> Result<(Vec<tx::Mutation>, Option<tx::Alternative>), DataSubmitError> {
    use proto::alternative::Condition;

    let invalid = || invalid_request_status("invalid adapter submission");
    let alternative = request
        .alternative
        .as_ref()
        .map(|alternative| {
            let condition = match alternative.condition.as_ref().ok_or_else(invalid)? {
                Condition::Guards(group) => {
                    let guards = group.guards.iter().map(typed_wire::guard).collect::<Result<Vec<_>, _>>()?;
                    tx::Condition::Guards(tx::AssertionGroup::new(guards).ok_or_else(invalid)?)
                }
                Condition::RequireUnique(condition) => tx::Condition::RequireUnique(lower_unique(condition)?),
                Condition::RequireUniqueAll(group) => {
                    let tuples = group.tuples.iter().map(lower_unique).collect::<Result<Vec<_>, _>>()?;
                    tx::Condition::RequireUniqueAll(tx::UniqueGroup::new(tuples).ok_or_else(invalid)?)
                }
                Condition::FitsBound(condition) => tx::Condition::FitsBound(tx::FitCondition {
                    bound: tx::BoundGroup {
                        table: typed_wire::table(condition.table.as_ref())?,
                        index: condition.index.clone(),
                        scope: condition.scope.iter().map(|value| typed_wire::value(Some(value))).collect::<Result<_, _>>()?,
                    },
                    additional_bounds: condition.additional_bounds.iter().map(typed_wire::bound_group).collect::<Result<_, _>>()?,
                }),
                Condition::Adds(group) => {
                    let adds = group.adds.iter().map(lower_add).collect::<Result<Vec<_>, _>>()?;
                    tx::Condition::Adds(tx::BoundedAddGroup::new(adds).ok_or_else(invalid)?)
                }
            };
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

fn lower_unique(wire: &proto::UniqueCondition) -> Result<tx::UniqueCondition, Status> {
    Ok(tx::UniqueCondition {
        table: typed_wire::table(wire.table.as_ref())?,
        index: wire.index.clone(),
        place: wire.place.to_vec(),
        values: wire.values.iter().map(|value| typed_wire::value(Some(value))).collect::<Result<_, _>>()?,
    })
}

fn lower_add(add: &proto::BoundedAdd) -> Result<tx::BoundedAdd, Status> {
    Ok(tx::BoundedAdd {
        table: typed_wire::table(add.table.as_ref())?,
        place: add.place.to_vec(),
        id: add.id.to_vec(),
        column: add.column.clone(),
        delta: add.delta,
        min: add.min,
        max: add.max,
        overflow: match add.overflow() {
            proto::Overflow::Refuse => rtdb_index::total::Overflow::Refuse,
            proto::Overflow::Clamp => rtdb_index::total::Overflow::Clamp,
        },
        expires: add.expires_at_micros,
        units_on_create: add.units_on_create.iter().map(|unit| unit.to_vec()).collect(),
    })
}

fn permit(digest: &[u8]) -> Result<[u8; 32], Status> {
    digest.try_into().map_err(|_| invalid_request_status("adapter permit digest must be 32 bytes"))
}

fn generation_unit(unit: &proto::GenerationUnit) -> Result<Vec<u8>, Status> {
    let protection = unit.protection.as_ref().try_into()
        .map_err(|_| invalid_request_status("a generation unit's protection identity must be 32 bytes"))?;
    Ok(rtdb_value::unit_digest::GenerationUnit { protection, generation: unit.generation }.to_unit())
}

/// The put of the row at `put.row` of its table's rows, its commit terms over the row's own values.
fn lower_put(put: &proto::Put, rows: &BTreeMap<TableName, Vec<SubmitRow>>) -> Result<(TableName, tx::PutRow), Status> {
    use proto::commit_term::Term;
    use rtdb_typed::model::{EXPIRES, MAX_ROW_UNITS, VALID_FROM, VALID_TO};

    let table = typed_wire::table(put.table.as_ref())?;
    let row = rows.get(&table).and_then(|rows| rows.get(put.row as usize))
        .ok_or_else(|| invalid_request_status("a put names a missing typed row"))?;
    let mut put_row = row.put();
    if put.generation_units.len() > MAX_ROW_UNITS {
        return Err(invalid_request_status("a put exceeds its generation unit cap"));
    }
    for unit in &put.generation_units {
        put_row.units.insert(generation_unit(unit)?);
    }
    for term in &put.terms {
        let plus = match term.term.as_ref().ok_or_else(|| invalid_request_status("missing commit term"))? {
            Term::CommitTimePlusMicros(plus) => Some(*plus),
            Term::CommitPosition(_) => None,
        };
        let instant = || plus.map(|plus_micros| tx::Instant::CommitTime { plus_micros })
            .ok_or_else(|| invalid_request_status("a system time takes a commit time"));
        match term.column.as_str() {
            VALID_FROM => put_row.valid_from = Some(instant()?),
            VALID_TO => put_row.valid_to = Some(instant()?),
            EXPIRES => put_row.expires = Some(instant()?),
            column if column.starts_with('_') => return Err(invalid_request_status("a commit term names a system column")),
            column => {
                let term = match plus {
                    Some(plus_micros) => tx::Term::CommitTime { plus_micros },
                    None => tx::Term::CommitPosition,
                };
                put_row.columns.insert(column.to_owned(), term);
            }
        }
    }
    Ok((table, put_row))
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
            Wire::Move(value) => Edit::Move { event_id: event(&value.event_id)?, at_micros: value.at_micros },
            Wire::Cancel(value) => Edit::Cancel { event_id: event(&value.event_id)? },
            Wire::SetAtCommitTimePlusMicros(plus_micros) => Edit::SetAtCommit { plus_micros: *plus_micros },
            Wire::MoveAtCommit(value) => Edit::MoveAtCommit {
                event_id: event(&value.event_id)?, plus_micros: value.commit_time_plus_micros,
            },
            Wire::SetMinimum(value) => Edit::SetMinimum {
                at_micros: value.at_micros.ok_or_else(invalid)?,
                plus_micros: value.commit_time_plus_micros.ok_or_else(invalid)?,
            },
        },
    })
}

fn lower_hold(hold: &proto::Hold) -> Result<tx::Hold, Status> {
    let at = match (&hold.source_place, hold.place.is_empty()) {
        (None, _) => tx::HoldAt::Place(hold.place.to_vec()),
        (Some(_), true) => tx::HoldAt::Source,
        (Some(_), false) => return Err(invalid_request_status("a hold cannot name both a place and its source")),
    };
    Ok(tx::Hold { id: hold.id.to_vec(), at })
}

fn lower_retract(retract: &proto::Retract) -> Result<tx::Mutation, Status> {
    use proto::valid_time_bound::Bound;
    let bound = |value: &proto::ValidTimeBound| match value.bound.as_ref() {
        Some(Bound::AtMicros(micros)) => Ok(tx::Instant::At(*micros)),
        Some(Bound::CommitTimePlusMicros(plus_micros)) => Ok(tx::Instant::CommitTime { plus_micros: *plus_micros }),
        None => Err(invalid_request_status("missing adapter valid-time bound")),
    };
    let row = retract.row.as_ref().ok_or_else(|| invalid_request_status("missing adapter retract row"))?;
    Ok(tx::Mutation::Retract {
        table: typed_wire::table(row.table.as_ref())?,
        place: row.place.to_vec(),
        id: row.id.to_vec(),
        from: retract.from.as_ref().map(bound).transpose()?,
        to: retract.to.as_ref().map(bound).transpose()?,
    })
}

fn lower_mutations(
    mutations: &[proto::Mutation],
    rows: &BTreeMap<TableName, Vec<SubmitRow>>,
) -> Result<Vec<tx::Mutation>, DataSubmitError> {
    use proto::mutation::Op;

    mutations
        .iter()
        .map(|mutation| match &mutation.op {
            Some(Op::Define(wire)) => {
                let typed_wire::DecodedDefinition { def, visibility, uncovered_fields } = typed_wire::definition(wire)?;
                if !uncovered_fields.is_empty() {
                    return Ok(tx::Mutation::DefineWithCoverage { def, visibility, uncovered_fields });
                }
                Ok(match visibility {
                    Some(visibility) => tx::Mutation::DefineGoverned { def, visibility },
                    None => tx::Mutation::Define(def),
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
                let (table, row) = lower_put(put, rows)?;
                Ok(tx::Mutation::Put { table, row })
            }
            Some(Op::PutBound(bound)) => {
                let put = bound.carrier.as_ref().ok_or_else(|| invalid_request_status("missing bound put carrier"))?;
                let (table, row) = lower_put(put, rows)?;
                Ok(tx::Mutation::PutBound { table, row, bindings: binding_refs(&bound.bindings)? })
            }
            Some(Op::Delete(row)) => Ok(tx::Mutation::Delete {
                table: typed_wire::table(row.table.as_ref())?, place: row.place.to_vec(), id: row.id.to_vec(),
            }),
            Some(Op::Retract(retract)) => Ok(lower_retract(retract)?),
            Some(Op::Add(add)) => Ok(tx::Mutation::Add(lower_add(add)?)),
            Some(Op::Erase(erase)) => Ok(tx::Mutation::Erase(tx::EraseUnits {
                units: erase.units.iter().map(|unit| Ok(unit.to_vec()))
                    .chain(erase.generation_units.iter().map(generation_unit)).collect::<Result<_, Status>>()?,
                permit: permit(&erase.permit_digest)?,
                hold: erase.hold.as_ref().map(lower_hold).transpose()?,
            })),
            Some(Op::RaiseGenerationFloor(raise)) => Ok(tx::Mutation::RaiseGenerationFloor {
                protection: raise.protection.as_ref().try_into().map_err(|_| invalid_request_status("invalid wrapping protection"))?,
                minimum: raise.minimum_generation.ok_or_else(|| invalid_request_status("missing generation floor"))?,
            }),
            Some(Op::RowDeadline(edit)) => Ok(tx::Mutation::RowDeadline(lower_row_deadline(edit)?)),
            Some(Op::Reaction(edit)) => Ok(tx::Mutation::Reaction(typed_wire::reaction_from_wire(edit)?)),
            Some(Op::EscrowTenure(movement)) =>
                Ok(tx::Mutation::ExternalEscrow(typed_wire::escrow::escrow_movement_from_wire(movement)?)),
            Some(Op::RaiseFence(wire)) => Ok(tx::Mutation::Fence(typed_wire::fences::raise(wire)?)),
            Some(Op::SealFenceRange(wire)) => Ok(tx::Mutation::Fence(typed_wire::fences::seal(wire)?)),
            Some(Op::ConfirmFences(wire)) => Ok(tx::Mutation::Fence(typed_wire::fences::confirm(wire)?)),
            Some(Op::LineageStamp(wire)) => Ok(tx::Mutation::Fence(rtdb_typed::fence::FenceWrite::Stamp {
                stamp: typed_wire::fences::stamp(wire)?, ledger: wire.ledger,
            })),
            Some(Op::SetGlobal(change)) => Ok(tx::Mutation::SetGlobal {
                key: typed_wire::global_key(&change.key)?,
                value_digest: change.value_digest.as_ref().try_into().map_err(|_| invalid_request_status("invalid global value digest"))?,
            }),
            Some(Op::SetTenancy(wire)) => Ok(tx::Mutation::SetTenancy(typed_wire::tenancy::set_tenancy(wire)?)),
            Some(Op::Floor(_)) => Err(DataSubmitError::RequiresOrderedControl),
            None => Err(invalid_request_status("missing adapter mutation").into()),
        })
        .collect()
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owner_counter_retirement_lowers_as_retirement() {
        let wire = proto::OwnerCounterSettlement {
            address: Some(proto::OwnerCounterAddress {
                database_id: Bytes::copy_from_slice(&[1; 16]),
                owner: 0,
                epoch: 1,
                window_end_micros: 10,
                scope: Bytes::from_static(b"meter"),
            }),
            revision: 1,
            serving_owner: 0,
            outcome: Some(proto::owner_counter_settlement::Outcome::Retire(
                proto::Empty {},
            )),
        };
        let mutation = proto::Mutation {
            op: Some(proto::mutation::Op::SettleOwnerCounter(wire)),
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
    fn set_tenancy_lowers_in_both_ordered_envelopes() {
        let wire = proto::SetTenancy {
            table: Some(proto::Table { schema: "app".into(), name: "custody".into() }),
            family: Bytes::from_static(b"custody"),
            decision: Bytes::copy_from_slice(&[7; 32]),
            seats: vec![proto::TenancySeat {
                range: Some(proto::CoordinateRange { start: 5, end: 15 }),
                participant: Bytes::from_static(b"owner"), claims_required: true,
            }],
            ..Default::default()
        };
        let request = proto::SubmitRequest {
            mutations: vec![proto::Mutation { op: Some(proto::mutation::Op::SetTenancy(wire.clone())) }],
            ..Default::default()
        };
        let ordinary = decode_transaction(&request, None, 0).unwrap();
        assert_eq!(ordinary.ops, vec![tx::Mutation::SetTenancy(typed_wire::tenancy::set_tenancy(&wire).unwrap())]);
        let part = lower_publication_part(&request, 0).unwrap();
        assert_eq!(Part::decode(&part.encode()).unwrap(), part);
        let empty = proto::Mutation { op: Some(proto::mutation::Op::SetTenancy(proto::SetTenancy::default())) };
        assert!(lower_mutations(&[empty], &Default::default()).is_err());
    }

    #[test]
    fn publication_parts_keep_the_tenancy_claims_they_stage() {
        let claim = proto::TenancyClaim {
            table: Some(proto::Table { schema: "app".into(), name: "custody".into() }),
            family: Bytes::from_static(b"custody"),
            range: Some(proto::CoordinateRange { start: 5, end: 10 }),
            participant: Bytes::from_static(b"participant"),
            tenure: 7,
        };
        let request = proto::SubmitRequest { tenancy_claims: vec![claim], ..Default::default() };
        let transaction = decode_transaction(&request, None, 0).unwrap();
        assert_eq!(transaction.tenancy_claims.len(), 1);
        let part = lower_publication_part(&request, 0).unwrap();
        assert_eq!(part.tenancy_claims().len(), 1);
        assert_eq!(Part::decode(&part.encode()).unwrap(), part);
    }

    #[test]
    fn ordered_binding_wire_requires_exact_proposals_and_echoes_the_refused_reference() {
        use rtdb_typed::erase::binding::{BindingIntent, BoundUnit};

        let unit = BoundUnit::new_dated(54, 100, [3; 10]).unwrap();
        let binding = proto::UnitBindingRef {
            place: b"singleton".as_slice().into(),
            subject: vec![4; 32].into(),
            proposed_unit: unit.bytes().into(),
            must_exist: true,
            attach_only: false,
            descendant: None,
        };
        let decoded = binding_refs(std::slice::from_ref(&binding)).unwrap();
        assert_eq!(decoded[0].subject, [4; 32]);
        assert_eq!(decoded[0].intent, BindingIntent::Existing(unit));
        assert!(binding_refs(&[proto::UnitBindingRef { proposed_unit: Default::default(), ..binding.clone() }]).is_err());
        assert!(binding_refs(&[proto::UnitBindingRef { subject: vec![4; 31].into(), ..binding.clone() }]).is_err());
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::BindingClosed {
                mutation: 2, binding_ref_index: 1, binding_ref: decoded[0].clone(),
            }),
            proto::refusal::Reason::BindingClosed(proto::refusal::BindingClosed {
                mutation_ordinal: Some(2), binding_ref_index: Some(1), binding_ref: Some(binding.clone()),
            }),
        );
        let current = BoundUnit::new_dated(54, 100, [6; 10]).unwrap();
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::BindingConflict {
                mutation: 2, current, binding_ref_index: 1, binding_ref: decoded[0].clone(),
            }),
            proto::refusal::Reason::BindingConflict(proto::refusal::BindingConflict {
                mutation_ordinal: Some(2),
                current_unit: current.bytes().into(),
                binding_ref_index: Some(1),
                binding_ref: Some(binding),
            }),
        );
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
            record: Some(proto::GlobalRef { record: Some(record) }), generation: 7,
        }).collect();
        let request = proto::SubmitRequest { expect_global: expectations, ..Default::default() };
        let lowered = decode_transaction(&request, None, 0).unwrap();
        assert_eq!(lowered.guards, vec![
            tx::Guard::Global { record: tx::GlobalRef::Definition(table), generation: Version(7) },
            tx::Guard::Global { record: tx::GlobalRef::Named(b"installed-program".to_vec()), generation: Version(7) },
        ]);
        assert_eq!(
            submit_refusal(DatabaseId([1; 16]), &tx::Refusal::GlobalChangedAt { guard: 1 }),
            proto::refusal::Reason::GlobalChanged(proto::refusal::GlobalChanged { guard_ordinal: Some(1) }),
        );
    }


    #[test]
    fn arm_observations_round_trip_on_both_wire_arms() {
        let database = DatabaseId([6; 16]);
        let log = LogId::of(database);
        let observed = |byte| tx::Guard::Witnessed { sealed: vec![byte; 32] };
        let request = tx::Submit {
            database_id: log.bytes(), retry_key: vec![7; 16], guards: vec![observed(1)], within: None,
            ops: vec![tx::Mutation::Observe(observed(2))],
            alternative: Some(tx::Alternative {
                condition: tx::Condition::Guards(tx::AssertionGroup::new(vec![observed(3)]).unwrap()),
                on_false: vec![tx::Mutation::Observe(observed(4))],
            }),
        };
        let wire = typed_wire::submit_to_wire(&request, database, "ledger-data", None, proto::SealKind::Exact, None, None).unwrap();
        let lower = DecodedSubmit::decode(&wire, wire.encoded_len()).unwrap().order.unwrap().transaction.unwrap();
        assert_eq!(lower.bind(log), request);
        assert!(super::super::verbs::data_features().iter().any(|name| name == "typed.arm-observations"));
    }

    #[test]
    fn tenure_fence_submit_carries_claims_and_returns_committed_noop_values() {
        use rtdb_typed::fence::{FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceLineage, FenceNamespace, FenceState, FenceValue, FenceWrite};
        use rtdb_value::coord::{Cut, LogCut, Version};

        let database = DatabaseId([6; 16]);
        let log = LogId::of(database);
        let lineage = FenceLineage::first(DatabaseId([7; 16]));
        let key = FenceKey { lineage, slot: 2 };
        let id = FenceId { namespace: FenceNamespace([5; 32]), key };
        let operation = FenceWrite::Raise { key, value: FenceValue::at(9).unwrap(), issued_under: None };
        let submit = tx::Submit {
            database_id: log.bytes(), retry_key: vec![7; 16], guards: vec![],
            ops: vec![tx::Mutation::Fence(operation)], alternative: None, within: None,
        };
        let wire = typed_wire::submit_to_wire(&submit, database, "ledger-data", None, proto::SealKind::Exact, None, None).unwrap();
        let claim = FenceClaim { fence: id, value: std::num::NonZeroU64::MIN };
        let incarnation = FenceIncarnation { database, marker: Version(2) };
        let wire = typed_wire::fences::submit_premises(wire, &[claim], Some(incarnation));
        let mut lowered = DecodedSubmit::decode(&wire, wire.encoded_len()).unwrap().order.unwrap().transaction.unwrap();
        assert_eq!(std::mem::take(&mut lowered.fences), FencePremises { claims: vec![claim], expected_incarnation: Some(incarnation) });
        assert_eq!(lowered.bind(log).ops, submit.ops);

        let cut = Cut::new(database.0, 12);
        let time = Timestamp(1_000);
        let head = tx::Head { cut: LogCut { log, through: cut.version() }, time: Some(time) };
        let fence = FenceState { fence: id, value: FenceValue::at(9).unwrap(), raised_at: Version(8) };
        let receipt = tx::AdapterReceipt {
            basis: cut, system_time: time, reservation_guard: None, xact_opening: None,
            adapter: Some(tx::Evidence::Validated { head, branch: tx::Branch::Primary, fences: Some(vec![fence]) }),
        };
        let Ok(SubmitResult::FenceNoop(answer)) = receipt_submit(database, &receipt) else { panic!("fence no-op") };
        assert_eq!(answer.cut.as_ref().unwrap().position, 12);
        assert_eq!(typed_wire::fences::state(&answer.fences[0]).unwrap(), fence);
        assert!(super::super::verbs::data::applied(&answer, &database.0).is_err());
        assert!(super::super::verbs::data::fence_noop(&answer, &database.0).is_ok());
    }

    #[test]
    fn r97_native_submit_refuses_a_short_unit_in_the_false_arm() {
        let database = DatabaseId([7; 16]);
        let erase = tx::Mutation::Erase(tx::EraseUnits { units: [vec![0; 7]].into(), permit: [9; 32], hold: None });
        let table = TableName::new("app", "jobs").unwrap();
        let submit = tx::Submit {
            database_id: LogId::of(database).bytes(),
            retry_key: vec![3; 16],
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
        let wire = typed_wire::submit_to_wire(&submit, database, "jobs", Some(1), proto::SealKind::Covering, None, None).unwrap();
        let lowered = lower_submit_branches(&wire);
        assert!(matches!(lowered, Err(DataSubmitError::UnitIdTooShort)), "{lowered:?}");
    }

    #[test]
    fn public_generation_floor_raise_and_exact_purge_round_trip() {
        use rtdb_value::unit_digest::GenerationUnit;

        let database = DatabaseId([7; 16]);
        let old = GenerationUnit { protection: [5; 32], generation: 6 };
        let ops = vec![
            tx::Mutation::RaiseGenerationFloor { protection: old.protection, minimum: 8 },
            tx::Mutation::Erase(tx::EraseUnits { units: [old.to_unit()].into(), permit: [9; 32], hold: None }),
        ];
        let submit = tx::Submit { database_id: LogId::of(database).bytes(), retry_key: vec![3; 16], guards: vec![],
            ops: ops.clone(), alternative: None, within: None };
        let wire = typed_wire::submit_to_wire(&submit, database, "jobs", Some(1), proto::SealKind::Covering, None, None).unwrap();
        assert_eq!(lower_submit_branches(&wire).unwrap().0, ops);
    }

    #[test]
    fn public_reaction_edits_round_trip_through_submit_admission() {
        use rtdb_typed::submit::reaction::{ReactionInterest, ReactionMutation};
        use rtdb_value::{cell::KeyHashRange, coord::Version, place::Selector};
        use uuid::Uuid;

        let database = DatabaseId([7; 16]);
        let id = Uuid::from_u128(73);
        let event = Uuid::from_u128(74);
        let table = TableName::new("app", "jobs").unwrap();
        let enroll = ReactionInterest::new(id, table,
            Some(Selector::Places([b"member".to_vec()].into())), KeyHashRange::new(0, 1 << 32)).unwrap();
        let ops = vec![
            tx::Mutation::Reaction(ReactionMutation::Enroll(enroll)),
            tx::Mutation::Reaction(ReactionMutation::Advance { interest: id, place: b"member".to_vec(), event, through: Version(9) }),
            tx::Mutation::Reaction(ReactionMutation::Withdraw(id)),
        ];
        let submit = tx::Submit {
            database_id: LogId::of(database).bytes(), retry_key: vec![3; 16], guards: vec![],
            ops: ops.clone(), alternative: None, within: None,
        };
        let mut wire = typed_wire::submit_to_wire(&submit, database, "jobs", Some(1), proto::SealKind::Covering, None, None).unwrap();
        assert_eq!(lower_submit_branches(&wire).unwrap().0, ops);
        let Some(proto::mutation::Op::Reaction(advance)) = &mut wire.mutations[1].op else { panic!("expected a reaction mutation"); };
        let Some(proto::reaction_edit::Edit::Advance(advance)) = &mut advance.edit else { panic!("expected a cursor advance"); };
        advance.through = None;
        assert!(matches!(lower_submit_branches(&wire), Err(DataSubmitError::Malformed(_))));
    }


    #[test]
    fn a_submit_requests_a_bounded_reservation_on_conflict() {
        use prost::Message as _;

        use proto::reservation_requirement::{Clauses, Form};
        let clauses = |sets| proto::ReservationRequirement { form: Some(Form::Clauses(Clauses { sets })) };
        let request = proto::SubmitRequest {
            database_id: to_wire(DatabaseId([6; 16])),
            retry_key: Bytes::from_static(&[8; 16]),
            reserve_on_conflict: Some(proto::ReserveOnConflict {
                requirement: Some(proto::ReservationRequirement { form: Some(Form::Public(proto::Empty {})) }),
                deadline_micros: Some(12),
            }),
            ..Default::default()
        };
        let order = DecodedSubmit::decode(&request, request.encoded_len()).unwrap().order.unwrap();
        assert_eq!(order.reserve_on_conflict, Some(ConflictReservation {
            requirement: Requirement::Public, deadline: Timestamp(12),
        }));
        for requirement in [None, Some(proto::ReservationRequirement::default()), Some(clauses(vec![])),
            Some(clauses(vec![proto::TokenSet { tokens: vec![Bytes::from_static(&[5; 31])] }])),
        ] {
            let malformed = proto::ReserveOnConflict { requirement, deadline_micros: Some(12) };
            let status = ConflictReservation::decode(&malformed, Verb::Submit).unwrap_err();
            let refusal = proto::Refusal::decode(status.details()).unwrap();
            assert!(matches!(refusal.reason, Some(proto::refusal::Reason::InvalidReservationDescriptor(_))));
        }
    }

    #[test]
    fn decoded_submit_orders_its_admitted_transaction_and_opaque_standing() {
        use prost::Message;

        let database = DatabaseId([6; 16]);
        let basis = SpeculativeGeneration { incarnation: [7; 16], generation: 4 };
        let mut request = proto::SubmitRequest {
            database_id: to_wire(database),
            retry_key: Bytes::from_static(&[8; 16]),
            seal_evidence: proto::SealKind::Exact.into(),
            basis_generation: Some(typed_wire::speculative_generation_to_wire(basis)),
            standing: vec![proto::TokenSet { tokens: vec![Bytes::from_static(&[5; 32])] }],
            reservation_ticket: Some(proto::ReservationTicket { database_id: to_wire(database), sequence: 3, lapse_micros: Some(7) }),
            reader_scope_token: Some(Bytes::from_static(&[11; 32])),
            mutations: vec![proto::Mutation { op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
                generation_units: vec![], units: vec![Bytes::from_static(b"tenant-unit")], permit_digest: Bytes::from_static(&[9; 32]), hold: None,
            })) }],
            ..Default::default()
        };
        let decoded = DecodedSubmit::decode(&request, request.encoded_len()).unwrap();
        assert_eq!(decoded.database, database);
        assert_eq!(decoded.basis, Some(basis));
        assert_eq!(decoded.seal, proto::SealKind::Exact);
        assert!(decoded.erases_only());
        let order = decoded.order.unwrap();
        assert_eq!(order.basis, Some(basis));
        assert_eq!(order.seal, proto::SealKind::Exact);
        assert_eq!(order.reader_scope_token, Some(ReaderScopeToken([11; 32])));
        let turn = order.turn.unwrap();
        assert_eq!(turn.standing.sets()[0].tokens(), &[[5; 32]]);
        assert_eq!(turn.attempt, Some(Ticket::new(database.0, 3, Timestamp(7))));
        let log = LogId::from_bytes([4; 32]);
        let ordered = order.transaction.unwrap().bind(log);
        assert_eq!(ordered.database_id, log.bytes());
        assert!(tx::erases_only(&ordered.ops, ordered.alternative.as_ref()));

        let oversized = DecodedSubmit::decode(&request, tx::SUBMIT_ENVELOPE.max_bytes as usize + 1).unwrap();
        assert!(oversized.order.is_none());
        assert!(!oversized.erases_only());
        request.reader_scope_token = Some(Bytes::from_static(&[11; 31]));
        assert!(DecodedSubmit::decode(&request, request.encoded_len()).is_err());
        request.reader_scope_token = None;
        request.basis_generation.as_mut().unwrap().incarnation = Bytes::from_static(&[7; 15]);
        assert!(DecodedSubmit::decode(&request, request.encoded_len()).is_err());
    }

    #[test]
    fn typed_submit_encoder_round_trips_both_mutation_arms_and_their_puts() {
        use prost::Message;
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::{StageLease, TableDef, Value}};
        use rtdb_value::coord::{LogId, WriterEpoch};

        let database = DatabaseId([7; 16]);
        let db_log = LogId::of(database);
        let table = TableName::new("app", "records").unwrap();
        let another = TableName::new("app", "other").unwrap();
        let def = TableDef {
            table: table.clone(), columns: vec![], indexes: vec![], valid_time: true, expires: true, place_by: None,
        };
        let generation = rtdb_value::unit_digest::GenerationUnit { protection: [8; 32], generation: 2 };
        let second = rtdb_value::unit_digest::GenerationUnit { protection: [7; 32], generation: 4 };
        let make_put = |table: &TableName, id: &[u8], data, valid_from, valid_to| tx::Mutation::Put {
            table: table.clone(),
            row: tx::PutRow {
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
            table: table.clone(), place: b"home".to_vec(), id: b"counter".to_vec(), column: "counter".into(),
            delta: 2, min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse, expires: Some(100),
            units_on_create: [b"unit/unit".to_vec()].into(),
        };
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
        let fit_condition = tx::Condition::FitsBound(tx::FitCondition {
            bound: tx::BoundGroup { table: table.clone(), index: "limit".into(), scope: vec![Value::Binary(vec![1; 32])] },
            additional_bounds: vec![tx::BoundGroup { table: another.clone(), index: "ceiling".into(), scope: Vec::new() }],
        });
        for condition in [guard_condition, add_condition, unique_condition, unique_group, fit_condition] {
            let submit = tx::Submit {
                database_id: db_log.bytes(), retry_key: vec![3; 16], guards: vec![guard.clone()],
                ops: vec![
                    make_put(&table, b"primary", Value::List(vec![]), None, Some(tx::Instant::At(30))),
                    make_put(&another, b"other", Value::Struct(BTreeMap::new()), Some(tx::Instant::At(i64::MIN)), None),
                    tx::Mutation::PrepareIndex {
                        def: def.clone(),
                        lease: StageLease { owner: b"builder".to_vec(), expires_at_micros: 120 },
                    },
                    tx::Mutation::Add(bounded.clone()),
                    tx::Mutation::Erase(tx::EraseUnits { units: [generation.to_unit(), second.to_unit()].into(), permit: [9; 32], hold: None }),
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
            let wire = typed_wire::submit_to_wire(&submit, database, "named", Some(4), proto::SealKind::Exact, None, None).unwrap();
            assert_eq!(wire.database, "named");
            assert_eq!(wire.database_id.as_ref(), database.0);
            assert_eq!(wire.writer_epoch, Some(4));
            assert_eq!(wire.seal_evidence(), proto::SealKind::Exact);
            assert_eq!(wire.rows.len(), 2);
            let binding = WriterBinding { database, db_log, epoch: WriterEpoch(4) };
            assert_eq!(lower_data_submit(&binding, &wire, wire.encoded_len()).unwrap(), submit);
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
            database_id: db_log.bytes(), retry_key: vec![3; 16], guards: vec![], ops, alternative: None, within: None,
        };
        let wire = typed_wire::submit_to_wire(&submit, database, "named", Some(4), proto::SealKind::Exact, None, None).unwrap();
        let bytes = wire.encode_to_vec();
        let wire = proto::SubmitRequest::decode(bytes.as_slice()).unwrap();
        let binding = WriterBinding { database, db_log, epoch: WriterEpoch(4) };
        assert_eq!(lower_data_submit(&binding, &wire, bytes.len()).unwrap(), submit);
        for (absolute, offset) in [(None, Some(0)), (Some(0), None)] {
            let mut malformed = wire.clone();
            let Some(proto::mutation::Op::RowDeadline(edit)) = malformed.mutations[2].op.as_mut() else {
                panic!("expected a row deadline");
            };
            edit.edit = Some(proto::row_deadline_edit::Edit::SetMinimum(proto::row_deadline_edit::SetMinimum {
                at_micros: absolute, commit_time_plus_micros: offset,
            }));
            assert!(lower_data_submit(&binding, &malformed, malformed.encoded_len()).is_err());
            assert!(lower_publication_part(&malformed, malformed.encoded_len()).is_err());
        }
        assert_eq!(lower_publication_part(&wire, bytes.len()).unwrap(), Part::new(vec![], submit.ops, None).unwrap());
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
                adds: vec![], condition_adds: vec![], cancelled: vec![], erasures: vec![], fit_denials: vec![], escrow: None,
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
            let SubmitResult::Applied(applied) = complete_submit(database, recorded) else { panic!("expected an applied receipt") };
            let [edited] = applied.row_deadlines.as_slice() else { panic!("expected one deadline edit") };
            assert_eq!(edited.minimum_arm, Some(expected as i32));
            let Some(Outcome::Armed(armed)) = &edited.outcome else { panic!("expected an armed deadline") };
            assert_eq!(armed.at_micros, 240);
            assert_eq!(armed.event_id.as_ref(), event_id.as_bytes());
        }
    }

    #[test]
    fn a_wire_duty_tags_only_the_payload_and_arms_the_custody_wake() {
        use rtdb_adapter_api::typed::duty;
        use rtdb_typed::{duty::{DutyAddress, PAYLOAD, PURPOSE}, model::Value};

        let table = TableName::new("app", "duties").unwrap();
        let address = DutyAddress::new(table.clone(), b"custody".to_vec(), uuid::Uuid::from_u128(1)).unwrap();
        assert!(duty::enroll(&address, Vec::new(), Default::default(), 10).is_err());
        let units = [b"source".to_vec()].into();
        let enrollment = duty::enroll(&address, b"opaque".to_vec(), units, 10).unwrap();
        let rows = typed_wire::submit_rows(&[enrollment.rows]).unwrap();
        let [wake, body] = rows[&table].as_slice() else { panic!("expected both duty rows"); };
        let (wake, body) = (wake.image(), body.image());
        let guard = typed_wire::guard(&enrollment.guard).unwrap();
        assert!(guard.predicate().unwrap().matches(wake));
        assert!(!guard.predicate().unwrap().matches(body));
        assert!(wake.units.is_empty());
        assert_eq!(body.units, std::collections::BTreeSet::from([b"source".to_vec()]));
        assert_eq!(body.columns.get(PAYLOAD), Some(&Value::Binary(b"opaque".to_vec())));
        assert_eq!(wake.place, body.place);
        let applied = lower_mutations(&enrollment.mutations, &rows).unwrap();
        let [tx::Mutation::Put { .. }, tx::Mutation::Put { .. }, tx::Mutation::RowDeadline(deadline)] = applied.as_slice()
            else { panic!("expected two puts and an arming"); };
        assert_eq!(deadline.address.role, PURPOSE);
        assert_eq!(deadline.address.key.bytes.as_ref(), wake.key());
        let proto::mutation::Op::RowDeadline(wire) = enrollment.mutations[2].op.clone().unwrap() else { unreachable!() };
        let fired = proto::RowDueEvent { address: wire.address, ..Default::default() };
        assert_eq!(duty::fired_address(&fired).unwrap(), address);
        let (guard, deletes) = duty::complete(&address, wake, 13).unwrap();
        assert!(matches!(typed_wire::guard(&guard).unwrap(), tx::Guard::Unchanged { since: 13, .. }));
        assert_eq!(lower_mutations(&deletes, &rows).unwrap(), address.row_ids().map(|id| tx::Mutation::Delete {
            table: table.clone(), place: b"custody".to_vec(), id,
        }));
    }

    #[test]
    fn source_place_hold_is_distinct_from_a_hold_at_the_empty_place() {
        let fixed = proto::Hold { id: Bytes::from_static(b"hold"), place: Bytes::new(), source_place: None };
        assert_eq!(lower_hold(&fixed).unwrap().at, tx::HoldAt::Place(Vec::new()));
        let mut source = proto::Hold { source_place: Some(proto::Empty {}), ..fixed };
        assert_eq!(lower_hold(&source).unwrap().at, tx::HoldAt::Source);
        source.place = Bytes::from_static(b"explicit");
        assert!(lower_hold(&source).is_err());
    }
}
