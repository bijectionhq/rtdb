//! Decode and dispatch the three principal-scoped publication operations.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use prost::Message as _;
use rtdb_adapter_api::status::invalid_request_status;
use rtdb_auth::{RightSet, WritePath, WriteUse};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_tx::{anchors::StageBindingLocation, publication::{Part, PartCell, PartKey, PublicationId, StageLease}};
use rtdb_typed::erase::binding::BindingRef;
use rtdb_typed::fence::FenceIncarnation;
use rtdb_typed::generation_floor::GenerationLease;
use rtdb_typed::submit::HistoryWindow;
use rtdb_value::{admission::ClientAdmissionTag, coord::DatabaseId, error::{Anomaly, Kind, NotFoundKind}, hash::Digest, labels::DecisionVisibility, retry_identity::RetryIdentity, timestamp::Timestamp};
use rtdb_domain::{admission::WriteAdmission, cell::CellRange};
use sha2::{Digest as _, Sha256};
use tonic::Status;

use crate::verbs::submitted::{Ordered, submit_reply};
use crate::data::publication_step::{
    ReplySeal, StageField, Step, WriterLookup, admit_terminal, is_asked, missing_receipt, name_fits, pin_settlement, reply_seal, requires_turn,
    stage_inputs, take_page, terminal_update, writer_lookup,
};
use crate::data::writer_step::{publication_verb, verb_of};
use super::{WriteCall, authority_step::Change, change_port::append_as, refusal_of, submit_grant, unsettled_write_reason};
use crate::protocol::decode::data::database;
use crate::protocol::{
    DataSubmitError, RefusalEffect, Verb, WriterBinding,
    database::{rebound, to_wire}, lower_publication_part,
    proto::{self, refusal::Reason},
    status::{RefusalVerbExt as _, WriteStatus, open_refusal, status_from_anomaly, status_from_refusal, unsettled_write_status, unsupported_status},
    fields,
};

pub(in crate::data) struct PublicationTarget {
    pub(in crate::data) name: String,
    /// None only where the sender said that the call is for whichever writer serves.
    pub(in crate::data) writer_epoch: Option<u64>,
    database: DatabaseId,
    key: RetryIdentity,
    expected_incarnation: Option<FenceIncarnation>,
}

pub(in crate::data) fn target(target: &Option<proto::PublicationTarget>) -> Result<PublicationTarget, Status> {
    let target = target.as_ref().ok_or_else(|| invalid_request_status("A publication must name its target"))?;
    fields::require(name_fits(target.database.len(), None), "A publication must name its database")?;
    let database = database(&target.database_id)?;
    let key = fields::retry_identity(target.publication_identity.as_ref())?;
    let expected_incarnation = proto::publication_target::Incarnation::told(target.incarnation.as_ref())
        .map_err(rtdb_adapter_api::status::field_refused)?
        .map(|bytes| rtdb_adapter_api::typed::fences::incarnation(bytes)).transpose()?;
    let writer_epoch = proto::publication_target::Bound::told(target.bound.as_ref())
        .map_err(rtdb_adapter_api::status::field_refused)?.copied();
    Ok(PublicationTarget {
        name: target.database.clone(),
        writer_epoch,
        database,
        key,
        expected_incarnation,
    })
}

fn digest(bytes: &[u8]) -> Result<Digest, Status> {
    bytes.try_into().map_err(|_| invalid_request_status("A publication digest must contain 32 bytes"))
}

fn cell(cell: Option<proto::PublicationCell>) -> Result<PartCell, Status> {
    use proto::publication_cell::Location;

    match cell.and_then(|cell| cell.location) {
        Some(Location::Home(_)) => Ok(PartCell::HOME),
        Some(Location::Span(span)) => PartCell::range(CellRange {
            start: rtdb_adapter_api::told::field::present("cell.span.start", span.start)
                .map_err(rtdb_adapter_api::status::field_refused)?,
            end: span.end,
        })
            .map_err(|_| invalid_request_status("A publication cell span must be nonempty")),
        None => Err(invalid_request_status("A stage must name its placement cell or span")),
    }
}

fn refusal(verb: Verb, reason: Reason, after_handoff: bool) -> Status {
    status_from_refusal(proto::Refusal::for_verb(verb, reason, after_handoff), "Publication refused")
}

/// The refusal of a publication staged in another birth of the name. Publish leaves its key unsettled. Stage and Abandon
/// are not keyed, so theirs says that it speaks of this call only.
fn rebound_publication(verb: Verb, bound: DatabaseId) -> Status {
    let message = if verb.is_keyed_write() { "Publication refused" } else {
        "This call applied nothing: its publication belongs to another database. An earlier call there may have applied"
    };
    status_from_refusal(proto::Refusal::for_verb(verb, rebound(bound), false), message)
}

fn publish_refusal(reason: Reason) -> Status {
    status_from_refusal(open_refusal(reason), "Publication refused")
}

/// `reason` came behind the writer's judgement of the key, which it takes nothing back of.
fn left_open(reason: Reason) -> WriteStatus { WriteStatus::unsettled(publish_refusal(reason)) }

/// A decoded Publish bound to its writer: every check that runs before the writer compares the key's receipt.
struct PublishOrder {
    epoch: u64,
    manifest: Digest,
    within: Option<HistoryWindow>,
    turn: rtdb_typed::reservation::Turn,
    reserve_dedicated_turn_before: Option<Timestamp>,
    custody_edep: Option<u64>,
    terminal: Option<Part>,
    change: Change,
    writer: WriterBinding,
    id: PublicationId,
    visibility: DecisionVisibility,
    write_admission: Option<WriteAdmission>,
}

fn stage_refusal(error: Anomaly, bindings: &BTreeMap<StageBindingLocation, BindingRef>) -> WriteStatus {
    let verb = Verb::AdmitPublicationPart;
    if let Some(location) = rtdb_tx::errors::staged_binding_location(&error)
        && let Some(binding) = bindings.get(&location)
    {
        return WriteStatus::before(verb, refusal(verb, Reason::BindingClosed(proto::refusal::BindingClosed {
            mutation_ordinal: Some(location.mutation_ordinal),
            binding_ref_index: Some(location.binding_ref_index),
            binding_ref: Some(rtdb_adapter_api::typed::append::binding_ref_to_wire(binding)),
        }), false));
    }
    WriteStatus::answered(verb, error)
}

fn lower_part(
    verb: Verb, target: &PublicationTarget, part: proto::PublicationPart, wire_bytes: usize, memory: &Arc<MemoryBudget>,
) -> Result<Part, Status> {
    let request = part.into_append(
        target.name.clone(), to_wire(target.database), target.writer_epoch,
        rtdb_adapter_api::typed::retry_key_to_wire(&target.key),
        target.expected_incarnation.map(|incarnation| Bytes::copy_from_slice(&incarnation.bytes())),
    );
    lower_publication_part(&request, wire_bytes, memory).map_err(|error| match error {
        DataSubmitError::EnvelopeExceeded => refusal(verb, Reason::AppendEnvelopeExceeded(proto::Empty {}), false),
        DataSubmitError::UnitIdTooShort => refusal(verb, Reason::UnitIdTooShort(proto::Empty {}), false),
        DataSubmitError::Malformed(status) => status,
        DataSubmitError::OverMemory(error) => status_from_anomaly(error, RefusalEffect::NotApplied),
        DataSubmitError::RequiresOrderedControl => unsupported_status("ordered-control", "Publication parts must be transactional"),
    })
}

fn stage_body(
    target: &PublicationTarget, part: proto::PublicationPart, wire_bytes: usize, memory: &Arc<MemoryBudget>,
) -> Result<Part, Status> {
    let part = lower_part(Verb::AdmitPublicationPart, target, part, wire_bytes, memory)?;
    if part.carries_erasure() {
        return Err(unsupported_status("publication-erase", "A staged part cannot carry erasure"));
    }
    Ok(part)
}

/// The rights of a typed write with these parts. A part carries no erase.
fn part_rights(part: Option<&Part>) -> RightSet {
    RightSet::of_write(WritePath::Typed, WriteUse { erases: false, writes: true, reads: part.is_some_and(Part::reads_rows) })
}

fn publication_terminal(
    mut terminal: Option<proto::PublicationPart>, expectations: Vec<proto::ExpectGlobal>, incarnation: Option<FenceIncarnation>,
) -> Option<proto::PublicationPart> {
    let existing = terminal.as_ref().map_or(0, |part| part.conditions);
    if let Some(count) = terminal_update(existing, expectations.len() as u64, incarnation.is_some()) {
        let part = terminal.get_or_insert_with(Default::default);
        part.conditions = count;
        part.expect_global.extend(expectations);
    }
    terminal
}

impl WriteCall {
    async fn publication_binding(
        &self, step: Step, target: &PublicationTarget,
    ) -> Result<(Change, WriterBinding, PublicationId), Status> {
        let verb = verb_of(publication_verb(step));
        let pre = |reason| refusal(verb, reason, false);
        let change = self.permit_change().map_err(pre)?;
        let serving = self.database_id();
        let WriterLookup::Ask(asked) = writer_lookup(
            step, u128::from_be_bytes(target.database.0), u128::from_be_bytes(serving.0), target.writer_epoch,
        ) else {
            return Err(rebound_publication(verb, serving));
        };
        let binding = self.bind_writer(asked).await.map_err(pre)?;
        if !is_asked(asked, binding.epoch.0) {
            return Err(pre(Reason::Fenced(proto::refusal::Fenced { fence: None, current: None, raised_at: None, epoch: Some(binding.epoch.0) })));
        }
        let id = PublicationId {
            database: binding.db_log, principal: self.receipt_principal(), key: target.key.clone(),
        };
        Ok((change, binding, id))
    }

    async fn publish_scope(&self, epoch: u64) -> Result<(), Status> {
        self.attachment().adapter_scope(epoch, self.principal.capability().map(|capability| capability.pool().as_str()))
            .await.map_err(|error| unsettled_write_status(rtdb_wire::grpc::anomaly(error)))
    }

    pub(in crate::data) async fn stage_part(
        &self, target: PublicationTarget, request: proto::AdmitPublicationPartRequest, wire_bytes: usize,
        memory: &Arc<MemoryBudget>,
    ) -> Result<proto::AdmitPublicationPartReply, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::AdmitPublicationPart, status);
        let refused = |reason| before(refusal(Verb::AdmitPublicationPart, reason, false));
        let decoded = || -> Result<_, Status> {
            let key = PartKey { cell: cell(request.cell)?, name: request.part_name.to_vec() };
            fields::require(name_fits(key.name.len(), Some(rtdb_typed::model::MAX_KEY_BYTES)), "The part name is outside its bounds")?;
            let expected = proto::admit_publication_part_request::Replaces::told(request.replaces.as_ref())
                .map_err(rtdb_adapter_api::status::field_refused)?.map(|bytes| digest(bytes)).transpose()?;
            let (body, until) = stage_inputs(request.part, request.lease_until_micros).map_err(|field| {
                invalid_request_status(match field {
                    StageField::Part => "A stage must contain its part",
                    StageField::Lease => "A stage must name lease_until_micros, the keeper time until which its part is held",
                })
            })?;
            Ok((key, expected, body, until))
        };
        let (key, expected, body, until) = decoded().map_err(before)?;
        let (change, writer, id) = self.publication_binding(Step::Stage, &target).await.map_err(before)?;
        let lease = Some(StageLease::Requested { until: Timestamp(until) });
        let part = stage_body(&target, body, wire_bytes, memory).map_err(before)?.with_stage_lease(lease);
        let (visibility, _) = self.submit_admission(part_rights(Some(&part)), None).map_err(refused)?;
        self.admit_writer_guard(part.all_guards().filter_map(|guard| guard.predicate()).any(|predicate| predicate.every_place()))
            .map_err(refused)?;
        let bindings = part.stage_binding_refs().map(|(location, binding)| (location, binding.clone())).collect();
        let staged = self.attachment().adapter_stage_publication(
            append_as(&change, &writer, writer.epoch.0), submit_grant(&self.principal),
            id, key, expected, part, visibility, &self.cancellation,
        )
            .await.map_err(|error| stage_refusal(error, &bindings))?;
        Ok(proto::AdmitPublicationPartReply {
            part_digest: Bytes::copy_from_slice(&staged.part), manifest: Bytes::copy_from_slice(&staged.manifest),
            lease_until_micros: Some(until),
        })
    }

    async fn publish_order(
        &self, target: &PublicationTarget, request: proto::PublishRequest, tag: Option<ClientAdmissionTag>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<PublishOrder, Status> {
        let epoch = target.writer_epoch.ok_or_else(|| invalid_request_status("Publish requires a writer epoch"))?;
        let manifest = digest(&request.manifest)?;
        let (not_before, before) = proto::HistoryWindow::limits(request.within.as_ref())
            .map_err(rtdb_adapter_api::status::field_refused)?;
        let within = HistoryWindow::from_bounds(not_before.map(Timestamp), before.map(Timestamp)).map_err(invalid_request_status)?;
        // SHARD-v2 R40: the reservation turn the assembled decision is ordered by, decoded as Submit's is.
        let turn = crate::protocol::dedicated_turn(request.dedicated_turn.as_ref())
            .map_err(|reason| refusal(Verb::Publish, reason, false))?;
        let reserve_dedicated_turn_before = request.reserve_dedicated_turn_before_micros.map(Timestamp);
        let wire_bytes = request.encoded_len();
        let custody_edep = request.custody_edep;
        rtdb_value::needed::agrees("conditions", request.conditions, request.expect_global.len() as u64)
            .map_err(rtdb_adapter_api::status::field_refused)?;
        let terminal = publication_terminal(request.terminal, request.expect_global, target.expected_incarnation);
        let terminal = terminal.map(|part| lower_part(Verb::Publish, target, part, wire_bytes, memory)).transpose()?;
        let terminal = admit_terminal(terminal.map(|part| {
            let erases = part.carries_erasure();
            (part, erases)
        })).map_err(|_| unsupported_status("publication-erase", "A publication cannot carry erasure"))?;
        let (change, writer, id) = self.publication_binding(Step::Publish, target).await?;
        if self.principal.capability().is_some() {
            // Authenticate the grant's pool against the serving writer.
            self.publish_scope(writer.epoch.0).await?;
        }
        let (visibility, write_admission) = self.submit_admission(part_rights(terminal.as_ref()), tag).map_err(publish_refusal)?;
        Ok(PublishOrder {
            epoch, manifest, within, turn, reserve_dedicated_turn_before, custody_edep, terminal, change, writer, id,
            visibility, write_admission,
        })
    }

    pub(in crate::data) async fn publish_parts(
        &self, target: PublicationTarget, request: proto::PublishRequest,
        tag: Option<ClientAdmissionTag>, generation_lease: Option<GenerationLease>, memory: &Arc<MemoryBudget>,
    ) -> Result<proto::SubmitReply, WriteStatus> {
        let requirement = rtdb_history::commit_proof::CommitRequirement::for_reply(request.require_keeper_quorum);
        let request_digest = rtdb_adapter_api::evidence::request::publish_digest(&request);
        let PublishOrder {
            epoch, manifest, within, turn, reserve_dedicated_turn_before, custody_edep, terminal, change, writer, id,
            visibility, write_admission,
        } = self.publish_order(&target, request, tag, memory).await.map_err(WriteStatus::unappended)?;
        let require_turn_support = requires_turn(turn.attempt.is_some(), reserve_dedicated_turn_before.is_some());
        let principal = id.principal;
        let retry_key = id.receipt_key();
        let published = self.attachment().adapter_publish(
            append_as(&change, &writer, epoch), submit_grant(&self.principal), Some(request_digest), requirement,
            id, manifest, terminal.as_ref(), within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, self.descendant_reader.clone(), &self.cancellation,
        )
            .await;
        let (receipt, exact) = match published {
            Ok(published) => published,
            Err(error) => {
                if missing_receipt(error.prior_use_unknown(), error.is(&Kind::NotFound(NotFoundKind::CutRetired))) {
                    return Err(left_open(unsettled_write_reason(writer.database, &error)));
                }
                let ended = WriteStatus::answered(Verb::Publish, error);
                let (ended, key) = pin_settlement(ended.leaves_open(), ended, &retry_key)?;
                if self.key_applied(&change, key).await {
                    return Err(WriteStatus::unsettled(ended.into_status()));
                }
                return Err(ended);
            }
        };
        let mut result = self.submit_receipt(writer.database, &receipt, exact, requirement).await
            .map_err(left_open)?;
        self.add_conflict_reservation(writer.epoch.0, principal, &retry_key, &receipt, within, reserve_dedicated_turn_before, &mut result).await
            .map_err(left_open)?;
        self.publish_scope(writer.epoch.0).await.map_err(WriteStatus::unsettled)?;
        self.check_reader_authority().await.map_err(left_open)?;
        submit_reply(Ordered::Publication, to_wire(target.database), result).map_err(WriteStatus::unsettled)
    }

    pub(in crate::data) async fn publish_reply_pages(
        &self, target: PublicationTarget, request: proto::PublishRequest,
        tag: Option<ClientAdmissionTag>, generation_lease: Option<GenerationLease>, memory: &Arc<MemoryBudget>,
    ) -> Result<PublicationPages, WriteStatus> {
        let request_sha256 = rtdb_adapter_api::evidence::publication::request_digest(&request);
        let manifest = request.manifest.clone();
        let receipt_key = rtdb_typed::submit::receipt_key(&self.receipt_principal(), &target.key);
        let reply = self.publish_parts(target, request, tag, generation_lease, memory).await?;
        let mut pages = PublicationPages::of(manifest, receipt_key.into_bytes().into(), request_sha256, reply, memory)
            .map_err(WriteStatus::behind)?;
        let scoped = self.principal.capability().map(|capability| (capability, capability.pool_signer()));
        match reply_seal(scoped) {
            ReplySeal::Local => {}
            ReplySeal::MissingSigner => return Err(left_open(Reason::Unavailable(proto::Empty {}))),
            ReplySeal::Sign(capability, signer) => {
                rtdb_adapter_api::evidence::publication::seal(&mut pages.commitment, capability.cell().as_str(), capability.pool().as_str(), &signer)
                    .map_err(WriteStatus::behind)?;
            }
        }
        Ok(pages)
    }

    pub(in crate::data) async fn abandon_parts(&self, target: PublicationTarget, request: proto::AbandonRequest) -> Result<proto::AbandonReply, WriteStatus> {
        let before = |status| WriteStatus::before(Verb::Abandon, status);
        let manifest = digest(&request.manifest).map_err(before)?;
        let (change, writer, id) = self.publication_binding(Step::Abandon, &target).await.map_err(before)?;
        let released_bytes = self.attachment().adapter_abandon(
            append_as(&change, &writer, writer.epoch.0), submit_grant(&self.principal),
            id, manifest, &self.cancellation,
        )
            .await.map_err(|error| WriteStatus::answered(Verb::Abandon, error))?;
        Ok(proto::AbandonReply { released_bytes })
    }
}

/// One prepared reply and the admission that pays for its encoded bytes until delivery.
pub(in crate::data) struct PublicationPages {
    commitment: proto::PublicationReplyCommitment,
    bytes: Bytes,
    offset: usize,
    _memory: Arc<MemoryReservation>,
}

impl PublicationPages {
    fn of(
        manifest: Bytes, receipt_key: Bytes, request_sha256: Digest, reply: proto::SubmitReply, memory: &Arc<MemoryBudget>,
    ) -> rtdb_value::error::Result<Self> {
        let memory = memory.reserve(reply.encoded_len())?;
        let bytes = Bytes::from(reply.encode_to_vec());
        let commitment = proto::PublicationReplyCommitment {
            database_id: reply.database_id, receipt_key, manifest, length: bytes.len() as u64,
            reply_sha256: Bytes::copy_from_slice(&Sha256::digest(&bytes)), seal: Bytes::new(),
            request_sha256: Bytes::copy_from_slice(&request_sha256),
        };
        Ok(Self { commitment, bytes, offset: 0, _memory: memory })
    }
}

impl Iterator for PublicationPages {
    type Item = proto::PublicationReplyPage;

    fn next(&mut self) -> Option<Self::Item> {
        let (start, end) = take_page(&mut self.offset, self.bytes.len(), rtdb_adapter_api::evidence::publication::PAGE_BYTES)?;
        Some(proto::PublicationReplyPage {
            commitment: Some(self.commitment.clone()), offset: start as u64, payload: self.bytes.slice(start..end),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::proto::submit_reply;

    #[test]
    fn publication_target_binds_scope_and_preserves_stage_envelope() {
        let database = DatabaseId([6; 16]);
        let key = RetryIdentity::perpetual([7; 16]).unwrap();
        let mut wire = proto::PublicationTarget {
            database: "orders".into(), database_id: to_wire(database), bound: Some(proto::publication_target::Bound::WriterEpoch(12)),
            publication_identity: Some(rtdb_adapter_api::typed::retry_key_to_wire(&key)),
            incarnation: Some(proto::publication_target::Incarnation::of(None)),
        };
        let decoded = target(&Some(wire.clone())).unwrap();
        assert_eq!(decoded.database, database);
        assert_eq!(decoded.name, "orders");
        assert_eq!(decoded.writer_epoch, Some(12));
        assert_eq!(decoded.key, key);
        assert!(target(&Some(proto::PublicationTarget { database: String::new(), ..wire.clone() })).is_err());
        let max = rtdb_typed::model::MAX_KEY_BYTES;
        assert!(!name_fits(0, Some(max)));
        assert!(name_fits(max, Some(max)));
        assert!(!name_fits(max + 1, Some(max)));

        let wire_bytes = crate::protocol::APPEND_ENVELOPE.max_bytes as usize + 1;
        let error = stage_body(&decoded, proto::PublicationPart::default(), wire_bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).err().unwrap();
        let refusal = crate::protocol::decode_status_refusal(&error).unwrap();
        assert!(matches!(refusal.reason, Some(Reason::AppendEnvelopeExceeded(_))));

        wire.database_id = Bytes::from_static(&[6; 15]);
        assert!(target(&Some(wire.clone())).is_err());
        wire.database_id = to_wire(database);
        assert_eq!(target(&Some(proto::PublicationTarget {
            bound: Some(proto::publication_target::Bound::AnyEpoch(proto::Empty {})), ..wire.clone()
        })).unwrap().writer_epoch, None);
        assert!(target(&Some(proto::PublicationTarget { bound: None, ..wire.clone() })).is_err(), "silence names no writer");
        assert!(target(&Some(proto::PublicationTarget { incarnation: None, ..wire.clone() })).is_err(), "silence is not any incarnation");
        wire.publication_identity = None;
        assert!(target(&Some(wire)).is_err());
    }

    #[test]
    fn stage_echoes_the_closed_reference_from_the_original_part() {
        use rtdb_typed::{
            erase::binding::{BindingIntent, BoundUnit},
            model::TableName,
            submit::{Mutation, PutRow},
        };
        let table = TableName::new("app", "orders").unwrap();
        let row = PutRow {
            bound_debits: Default::default(),
            id: b"row".to_vec(), place: b"tenant".to_vec(), units: Default::default(),
            valid_from: None, valid_to: None, expires: None, columns: Default::default(),
        };
        let unit = BoundUnit::new_dated(54, 0, [1; 10]).unwrap();
        let closed = BindingRef { place: row.place.clone(), subject: [7; 32], intent: BindingIntent::Existing(unit) };
        let first = BindingRef {
            subject: [8; 32], intent: BindingIntent::Propose(BoundUnit::new_dated(55, 0, [2; 10]).unwrap()), ..closed.clone()
        };
        let primary = vec![Mutation::Put { table: table.clone(), row: row.clone() }];
        let fallback = vec![Mutation::PutBound { table, row, bindings: vec![first, closed.clone(), closed.clone()] }];
        let part = Part::fragment(vec![], primary, None, fallback).unwrap();
        let bindings = part.stage_binding_refs().map(|(location, binding)| (location, binding.clone())).collect();
        let location = StageBindingLocation { mutation_ordinal: 1, binding_ref_index: 1 };
        assert_eq!(part.stage_binding_refs().map(|(location, _)| location).collect::<Vec<_>>(), [
            StageBindingLocation { mutation_ordinal: 1, binding_ref_index: 0 },
            location,
            StageBindingLocation { mutation_ordinal: 1, binding_ref_index: 2 },
        ]);

        let error = rtdb_tx::errors::staged_binding_closed(location, unit.bytes());
        let status = stage_refusal(error, &bindings).into_status();
        assert_eq!(crate::protocol::decode_status_refusal(&status).unwrap().reason,
            Some(Reason::BindingClosed(proto::refusal::BindingClosed {
                mutation_ordinal: Some(1), binding_ref_index: Some(1),
                binding_ref: Some(rtdb_adapter_api::typed::append::binding_ref_to_wire(&closed)),
            })));

        for error in [rtdb_tx::errors::binding_replan(), Anomaly::erased(unit.bytes())] {
            let status = stage_refusal(error, &bindings).into_status();
            assert!(!matches!(crate::protocol::decode_status_refusal(&status).and_then(|refusal| refusal.reason),
                Some(Reason::BindingClosed(_))));
        }
    }

    #[test]
    fn stage_accepts_an_add_with_local_fallback_and_a_false_arm_continuation() {
        let target = PublicationTarget {
            name: "orders".into(), database: DatabaseId([6; 16]), writer_epoch: Some(12), key: RetryIdentity::perpetual([7; 16]).unwrap(),
            expected_incarnation: None,
        };
        let table = proto::Table { schema: "app".into(), name: "orders".into() };
        let row = || proto::BoundedAdd {
            table: Some(table.clone()), place: Bytes::from_static(b"tenant"), id: Bytes::from_static(b"counter"),
            column: "count".into(), delta: Some(-1), min: Some(0), max: Some(10), overflow: proto::Overflow::Refuse as i32,
            ..Default::default()
        };
        let on_false = vec![proto::Mutation { op: Some(proto::mutation::Op::Add(row())), bound_debits: Vec::new() }];
        let conditioned = proto::Alternative {
            condition: Some(proto::alternative::Condition::Adds(proto::BoundedAddGroup { adds: vec![row()] })),
            on_false: on_false.clone(),
        };
        let continuation = proto::Alternative { condition: None, on_false };
        let part = |alternative| stage_body(&target, proto::PublicationPart {
            alternative: Some(alternative), ..Default::default()
        }, 256, &rtdb_budget::memory::MemoryBudget::new(1 << 26));
        assert!(part(conditioned).is_ok());
        assert!(part(continuation.clone()).is_ok());
        assert!(part(proto::Alternative::default()).is_err());
        assert!(rtdb_adapter_api::typed::append::framing(&proto::SubmitRequest {
            alternative: Some(continuation), within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
        }, 256, rtdb_adapter_api::typed::append::AppendMode::Submission).is_err());
    }

    #[test]
    fn a_part_whose_answer_tells_about_stored_rows_needs_read() {
        use rtdb_auth::Right;
        use rtdb_typed::submit::{Condition, GlobalRef, Guard, Mutation, UniqueCondition};
        use rtdb_value::coord::Version;

        let guard = Guard::Global { record: GlobalRef::Named(b"selector".to_vec()), generation: Version(7) };
        let unique = UniqueCondition {
            table: rtdb_typed::model::TableName::new("app", "orders").unwrap(), index: "by_id".into(), place: b"home".to_vec(), values: Vec::new(),
        };
        let write = RightSet::only(Right::Write);
        let part = |guards, primary, condition, on_false| part_rights(Some(&Part::fragment(guards, primary, condition, on_false).unwrap()));
        let global = Mutation::SetGlobal { key: b"selector".to_vec(), value_digest: [3; 32] };
        assert_eq!(part_rights(None), write);
        assert_eq!(part(vec![], vec![global.clone()], None, vec![global]), write);
        for rights in [
            part(vec![guard.clone()], vec![], None, vec![]),
            part(vec![], vec![Mutation::Observe(guard)], None, vec![]),
            part(vec![], vec![], None, vec![Mutation::RequireUnique(unique.clone())]),
            part(vec![], vec![], Some(Condition::RequireUnique(unique)), vec![]),
        ] {
            assert_eq!(rights, write.with(Right::Read));
        }
    }

    #[test]
    fn stage_and_publish_lower_global_expectations_as_incarnation_bound_common_guards() {
        use rtdb_typed::submit::{GlobalRef, Guard};
        use rtdb_value::coord::Version;

        let database = DatabaseId([6; 16]);
        let incarnation = FenceIncarnation { database, marker: Version(2) };
        let mut target = PublicationTarget {
            name: "orders".into(), database, writer_epoch: Some(12), key: RetryIdentity::perpetual([7; 16]).unwrap(),
            expected_incarnation: Some(incarnation),
        };
        let expectation = proto::ExpectGlobal {
            record: Some(proto::GlobalRef { record: Some(proto::global_ref::Record::Named(proto::global_ref::Named {
                key: Bytes::from_static(b"selector"),
            })) }),
            generation: Some(7),
        };
        let guard = Guard::Global { record: GlobalRef::Named(b"selector".to_vec()), generation: Version(7) };
        let partial = proto::PublicationPart {
            expect_global: vec![expectation.clone()],
            conditions: 1,
            alternative: Some(proto::Alternative {
                condition: None,
                on_false: vec![proto::Mutation { bound_debits: Vec::new(), op: Some(proto::mutation::Op::SetGlobal(proto::SetGlobal {
                    key: Bytes::from_static(b"selector"), value_digest: Bytes::from_static(&[3; 32]),
                })) }],
            }),
            ..Default::default()
        };
        let staged = stage_body(&target, partial.clone(), 256, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert_eq!(staged.expected_incarnation(), Some(incarnation));
        assert_eq!(staged.guards().cloned().collect::<Vec<_>>(), vec![guard.clone()]);

        let terminal = publication_terminal(None, vec![expectation], target.expected_incarnation).unwrap();
        let terminal = lower_part(Verb::Publish, &target, terminal, 256, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        assert_eq!(terminal.expected_incarnation(), Some(incarnation));
        assert_eq!(terminal.guards().cloned().collect::<Vec<_>>(), vec![guard]);
        target.expected_incarnation = None;
        assert!(stage_body(&target, partial, 256, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_err());
    }

    #[test]
    fn a_wide_publication_reply_pages_the_exact_canonical_outcome() {
        use rtdb_adapter_api::evidence::publication::{PAGE_BYTES, open};

        let reply = proto::SubmitReply {
            database_id: Bytes::from_static(&[5; 16]),
            outcome: Some(submit_reply::Outcome::Applied(proto::Applied {
                adds: (0..100_000).map(|mutation_ordinal| proto::AddResult { mutation_ordinal, effective_delta: 1 }).collect(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let memory = MemoryBudget::new(4 << 20);
        let mut pages = PublicationPages::of(Bytes::from_static(&[2; 32]), Bytes::from_static(&[3; 32]), [4; 32], reply.clone(), &memory).unwrap();
        let commitment = pages.commitment.clone();
        let mut assembled = Vec::new();
        for page in &mut pages {
            assert_eq!(page.commitment.as_ref(), Some(&commitment));
            assert_eq!(page.offset as usize, assembled.len());
            assert!(!page.payload.is_empty() && page.payload.len() <= PAGE_BYTES);
            assembled.extend_from_slice(&page.payload);
        }
        assert!(assembled.len() > PAGE_BYTES);
        assert_eq!(open(&commitment, assembled.into()).unwrap(), reply);
    }
}
