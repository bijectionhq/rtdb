//! A transaction's record and receipt as the tx outcome/retry family's protobuf messages (Pass B §3.3, I04-05).
//!
//! A record's bytes are its `rtdb.tx.TransactionRecord` message, which its entry's `TxBatch` section embeds and a
//! cross-shard share carries whole; a receipt row's body is its `rtdb.tx.StoredReceipt` message. Neither carries a
//! version byte: the family's schema identity is the `TxBatch` section's derived `SchemaId`, which a leader admits
//! through `SchemaAdmitted` before it writes the family.

use prost::Message;
use rtdb_fold_persisted::history::held_copies_step::HeldCopiesStep;
use rtdb_value::{coord::{LogCut, LogId}, id::Iid};

use {
    rtdb_typed::held_losses::{HeldLosses, LossRecord},
    rtdb_typed::submit::{Evidence, Head},
    crate::family::{self, array, entity_id, entity_id_of, fields, fields_of, iid_of, interval, interval_of, kept_fields::{self, LossCounts}, placement, placement_of, proto, refusal::{adapter_refusal, adapter_refusal_of}, required, table_of, table_ref, timestamp_of, typed::{add_result, add_result_of, branch, branch_of, cancelled_deadline, cancelled_deadline_of, row_deadline, row_deadline_cancelled, row_deadline_cancelled_of, row_deadline_of}},
};

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod outcome_step;
use outcome_step::AdmissionRoute;

impl TransactionRecord {
    /// The record's `rtdb.tx.TransactionRecord` message. An admitted transaction needs its request, and its
    /// receipt carries no adapter evidence: the submit frame the record carries restores it.
    pub fn encode(&self) -> Result<Bytes> {
        let Self::Tx(tx) = self;
        if tx.write_admission.is_some() {
            return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "A committed admission requires its authenticated owner section"));
        }
        encode_tx(tx, true).map(Bytes::from)
    }

    /// The record [`TransactionRecord::encode`] encoded, its adapter evidence restored from the submit frame it carries,
    /// refusing one whose request does not bind its receipt's key and admission time.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (fingerprint, payload, tail) = recorded::split_record(bytes)
            .ok_or_else(|| family::invalid("Malformed transaction fingerprint or receipt field"))?;
        let message: proto::TransactionRecord = family::decode(tail)?;
        refuse_extensions(&message)?;
        if message.fingerprint.is_some() || message.receipt.is_some() {
            return Err(family::invalid("Repeated or out-of-order transaction fingerprint or receipt"));
        }
        let mut metadata = message.metadata.map(Metadata::of_message).transpose()?.unwrap_or_default();
        let mut receipt = receipt_of(required(payload, "a receipt")?)?;
        adopt_frame(&mut receipt, message.adapter_frame.as_deref())?;
        let request = RecordedRequest::from_log(required(message.recorded_request, "a record's request")?);
        // Both bare shares and entry batches carry the same source. Replay still checks
        // the request fingerprint, seat, frame and selected effects before adoption.
        let decoded = std::cell::OnceCell::new();
        metadata.set_generation_floors(super::opened::restored_floors(receipt.adapter.as_ref(), || {
            let read = request.decode().map_err(|_| invalid_record())?;
            Ok(decoded.get_or_init(|| read))
        })?);
        let dated_units = message.dated_units.into_iter()
            .map(|unit| dated_work::unit_from_message(unit, &receipt)).collect::<Result<_>>()?;
        let receipt_units = receipt_units_of(message.receipt_units_count, message.receipt_units)?;
        let ended_labels = ended_labels_of(message.ended_labels_count, message.ended_labels)?;
        let held_losses = held_losses_of(family::listed(message.held_losses_count, message.held_losses, "the losses of the holds")?)?;
        let tx = ResolvedTransact {
            fingerprint: required(fingerprint, "a record's fingerprint")?.try_into()
                .map_err(|_| family::invalid("A tx outcome record's fingerprint is not 32 bytes"))?,
            receipt,
            metadata,
            dated_units,
            receipt_units,
            ended_labels,
            held_losses,
            effects: message.effects.into_iter().map(effect_of).collect::<Result<_>>()?,
            write_admission: None,
            reaction_retirements: None,
            receipt_namespace: message.receipt_namespace.map(|namespace| array(namespace, "receipt namespace")).transpose()?,
            admitted_at: timestamp_of(message.admitted_at, "a record's admission time")?,
            census_moment: timestamp_of(message.commit_ts, "a record's census moment")?,
            request: Some(request),
            adapter_frame: message.adapter_frame,
            opened: Default::default(),
            appended: None,
        };
        tx.validate_admission()?;
        tx.check_unit_mints(tx.dated_units())?;
        Ok(Self::Tx(tx))
    }
}

fn refuse_extensions(message: &proto::TransactionRecord) -> Result<()> {
    use proto::effect::Kind;
    let retired_receipt = message.receipt_namespace.as_deref() == Some(crate::anchors::anchor_namespace().as_slice())
        || message.receipt_namespace.as_deref() == Some(crate::hold_copies::hold_copy_namespace().as_slice());
    let retired_effect = message.effects.iter()
        .any(|effect| matches!(effect.kind, Some(Kind::Anchor(_) | Kind::Marker(_) | Kind::Closure(_))));
    if outcome_step::extends_record(message.text_erase.is_some(), message.row_addresses.is_some(), retired_receipt, retired_effect) {
        return Err(rtdb_format::log_record::extension_unsupported());
    }
    if message.authority.is_some() {
        return Err(invalid_record());
    }
    Ok(())
}

/// Restores the adapter evidence of a receipt, which states none itself, from the submit frame of its record.
fn adopt_frame(receipt: &mut Receipt, frame: Option<&[u8]>) -> Result<()> {
    if receipt.adapter.is_some() {
        return Err(invalid_record());
    }
    if let Some(frame) = frame {
        let evidence = crate::adapter::SubmitFrame::decode(frame)?.evidence(rtdb_typed::submit::batch_digest(frame));
        receipt.adapter = Some(evidence);
        check_adapter_receipt(receipt)?;
    }
    Ok(())
}

/// One encoding per set: strictly ascending, so every replica's receipt row and fold digest agree.
fn receipt_units_of(count: Option<u64>, units: Vec<Vec<u8>>) -> Result<BTreeSet<Vec<u8>>> {
    let units = family::listed(count, units, "the units of a receipt")?;
    if !units.is_sorted_by(|left, right| left < right) {
        return Err(invalid_record());
    }
    Ok(units.into_iter().collect())
}

/// Each names a label by its digest, or is the unknown label. No record spells one, because it outlives an erase.
fn ended_labels_of(count: Option<u64>, labels: Vec<Vec<u8>>) -> Result<BTreeSet<Vec<u8>>> {
    let labels = family::listed(count, labels, "the ended labels")?;
    if !labels.is_sorted_by(|left, right| left < right) || labels.iter().any(|label| !outcome_step::label_length(label.len())) {
        return Err(invalid_record());
    }
    Ok(labels.into_iter().collect())
}

fn held_losses_message(ordinal: u32, losses: &HeldLosses) -> proto::HeldErasureLosses {
    let LossRecord { counted, lines, omitted, copies, outside, unfound, unfound_omitted, digested: _ } = losses.clone().into();
    proto::HeldErasureLosses {
        ordinal: Some(ordinal), counted, unfound,
        omitted: Some(omitted), copies: Some(copies), outside: Some(outside), unfound_omitted: Some(unfound_omitted),
        lines: lines.into_iter().map(|(hold, kind, versions)| proto::held_erasure_losses::Line {
            hold: Some(hold), kind: Some(kind), versions: Some(versions),
        }).collect(),
    }
}

/// One encoding per map, as for the units: strictly ascending operations, each with its losses in their one form.
fn held_losses_of(messages: Vec<proto::HeldErasureLosses>) -> Result<BTreeMap<u32, HeldLosses>> {
    // One without an ordinal sorts below the first operation, and is refused below.
    if !messages.is_sorted_by(|left, right| outcome_step::ordinals_ascend(left.ordinal, right.ordinal)) { return Err(invalid_record()); }
    messages.into_iter().map(|message| {
        let LossCounts { omitted, copies, outside, unfound_omitted } = kept_fields::losses(&message);
        let record = LossRecord {
            counted: message.counted,
            omitted: required(omitted, "how many lines of an erase's losses are left out")?,
            copies: required(copies, "the copies of an erase")?,
            outside: required(outside, "the versions outside a hold")?,
            unfound: message.unfound,
            unfound_omitted: required(unfound_omitted, "how many unfound units are left out")?,
            // Its own log names each hold itself.
            digested: false,
            lines: message.lines.into_iter().map(|line| Ok((
                required(line.hold, "the hold of a loss")?, required(line.kind, "the kind of a loss")?,
                required(line.versions, "the versions of a loss")?,
            ))).collect::<Result<_>>()?,
        };
        Ok((required(message.ordinal, "the operation of an erase's losses")?, HeldLosses::try_from(record).map_err(|_| invalid_record())?))
    }).collect()
}

pub(super) fn trust_message(edit: &rtdb_fold_persisted::history::TrustRevocations) -> proto::TrustRevocations {
    proto::TrustRevocations { rows: edit.rows().iter().map(|row| proto::TerminalPrincipalRevocation {
        cell: row.cell().to_owned(),
        principal: row.principal().to_vec(),
        revocation_id: row.revocation_id().as_bytes().to_vec(),
    }).collect() }
}

pub(super) fn trust_of(message: proto::TrustRevocations) -> Result<rtdb_fold_persisted::history::TrustRevocations> {
    let rows = message.rows.into_iter().map(|row| {
        let principal = array(row.principal, "revoked principal")?;
        let id = uuid::Uuid::from_slice(&row.revocation_id).map_err(|_| invalid_record())?;
        rtdb_domain::principal_revocation::TerminalPrincipalRevocation::new(row.cell, principal, id)
    }).collect::<Result<_>>()?;
    rtdb_fold_persisted::history::TrustRevocations::new(rows)?.ok_or_else(invalid_record)
}

impl ResolvedTransact {
    pub(crate) fn is_router_retirement(&self) -> bool {
        use crate::typed::routers::{decode_generation, router_generations_table, router_namespace};
        use rtdb_index::generation::RouterGenerationState;

        self.receipt_namespace == Some(router_namespace()) && self.validate_admission().is_ok()
            && matches!(self.effects.as_slice(), [Effect::Put { table, cells, .. }]
                if *table == router_generations_table() && decode_generation(cells).is_ok_and(|generation|
                    matches!(generation.state(), RouterGenerationState::Retired { .. })))
    }


    pub(super) fn validate_admission(&self) -> Result<()> {
        let named = |namespace: [u8; 32]| self.receipt_namespace == Some(namespace);
        match outcome_step::admission_route(
            named(crate::request::resolution_namespace()), named(crate::request::held_copies_namespace()),
            named(crate::typed::routers::router_namespace()),
            named(crate::anchors::anchor_namespace()) || named(crate::hold_copies::hold_copy_namespace()),
        ) {
            AdmissionRoute::Resolution => super::decide::resolve::validate_admission(self),
            AdmissionRoute::HeldCopies => super::decide::held_copies::validate_admission(self),
            AdmissionRoute::Router => super::decide::router::validate_admission(self),
            AdmissionRoute::Retired => Err(rtdb_format::log_record::extension_unsupported()),
            AdmissionRoute::Ordinary => self.validate_request(),
        }
    }

    fn validate_request(&self) -> Result<()> {
        if self.request.is_some() {
            // The whole of it, so a record that carries more than its answer keeps is refused here.
            let key = &self.decoded_request().map_err(|_| invalid_record())?.key;
            let time_matches = match self.submit_frame()? {
                Some(frame) => {
                    frame.observed() == self.admitted_at && frame.head().time == Some(self.receipt.system_time)
                }
                None => self.admitted_at <= self.receipt.system_time,
            };
            if *key != self.receipt.key || !time_matches {
                return Err(invalid_record());
            }
        }
        Ok(())
    }
}

/// Encodes `tx` for an entry's `TxBatch` payload without cloning `tx` or `tx.receipt`:
/// owner sections carry metadata, write admission, and reaction retirements outside the batch.
pub(super) fn encode_for_entry(tx: &ResolvedTransact) -> Result<Vec<u8>> {
    encode_tx(tx, false)
}

fn encode_tx(tx: &ResolvedTransact, include_metadata: bool) -> Result<Vec<u8>> {
    let Some(request) = &tx.request else {
        return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "An admitted transaction needs its request"));
    };
    tx.check_unit_mints(tx.dated_units())?;
    let (length, write) = receipt_writer(&tx.receipt, false)?;
    let message = proto::TransactionRecord {
        fingerprint: None, receipt: None,
        metadata: if include_metadata { tx.metadata.message()? } else { None },
        effects: tx.effects.iter().map(effect).collect(),
        receipt_namespace: tx.receipt_namespace.map(|namespace| namespace.to_vec()),
        admitted_at: Some(tx.admitted_at.0),
        // Field 7 retains its original descriptor name and schema identity.
        commit_ts: Some(tx.census_moment.0),
        adapter_frame: tx.adapter_frame.clone(),
        text_erase: None,
        row_addresses: None,
        authority: None,
        dated_units: tx.dated_units().iter().map(dated_work::unit_message).collect(),
        receipt_units_count: outcome_step::declared_count(tx.receipt_units.len()),
        ended_labels_count: outcome_step::declared_count(tx.ended_labels.len()),
        held_losses_count: outcome_step::declared_count(tx.held_losses.len()),
        receipt_units: tx.receipt_units.iter().cloned().collect(),
        ended_labels: tx.ended_labels.iter().cloned().collect(),
        recorded_request: Some(request.as_bytes().to_vec()),
        held_losses: tx.held_losses.iter().map(|(ordinal, losses)| held_losses_message(*ordinal, losses)).collect(),
    };
    recorded::encode_record(&tx.fingerprint, length, message.encoded_len(), write, |mut bytes| {
        message.encode(&mut bytes).ok()?;
        Some(bytes)
    }).ok_or_else(|| Anomaly::from_code(crate::errors::RECORD_ENCODING, "Cannot encode the declared transaction length"))
}

// Freeze each generated payload once so sizing and emission share the same bytes.
fn adapter_bytes(message: answer::Adapter<proto::adapter_evidence::Applied, proto::AdapterRefusal>) -> answer::Adapter<Vec<u8>> {
    match message {
        answer::Adapter::Applied(body) => answer::Adapter::Applied(body.encode_to_vec()),
        answer::Adapter::Refused(body) => answer::Adapter::Refused(body.encode_to_vec()),
    }
}

/// Both durable owners borrow the key and any failed guard ordinals.
/// Only the retained row carries adapter evidence alongside the outcome.
pub(super) fn receipt_writer(
    receipt: &Receipt, include_adapter: bool,
) -> Result<(usize, impl FnOnce(Vec<u8>) -> Option<Vec<u8>> + '_)> {
    let origin = recorded::Origin {
        key: receipt.key.as_bytes(),
        database: receipt.basis.database_id(),
        position: receipt.basis.position(),
        time: receipt.system_time.0,
    };
    check_adapter_receipt(receipt)?;
    let answer = answer_writer::Writer {
        outcome: decision(&receipt.outcome)?,
        erasure: receipt.erasure.map(|time| time.0),
        adapter: if include_adapter { receipt.adapter.as_ref().map(adapter_message).transpose()?.map(adapter_bytes) } else { None },
        cancelled_deadlines: receipt.cancelled_deadlines.iter().map(|row| cancelled_deadline(row).encode_to_vec()).collect(),
    };
    let length = answer.receipt_len(origin).ok_or_else(|| {
        Anomaly::from_code(crate::errors::RECORD_ENCODING, "The receipt exceeds this platform's size limit")
    })?;
    Ok((length, move |bytes| answer.write(origin, bytes)))
}

/// Independent schema encoding for byte comparisons in the regression suite.
#[cfg(test)]
pub(super) fn receipt(receipt: &Receipt) -> Result<proto::Receipt> {
    check_adapter_receipt(receipt)?;
    Ok(proto::Receipt {
        key: Some(receipt.key.as_bytes().to_vec()),
        basis: Some(family::cut(receipt.basis)),
        system_time: Some(receipt.system_time.0),
        outcome: Some(outcome(&receipt.outcome)?),
        erasure: receipt.erasure.map(|time| time.0),
        adapter: receipt.adapter.as_ref().map(evidence).transpose()?,
        cancelled_deadlines: receipt.cancelled_deadlines.iter().map(cancelled_deadline).collect(),
    })
}

// A stored row and a frame reconstructed during replay must tell one
// story. Reject contradictions before encoding drops the redundant head
// or a reader projects the adapter answer without the native outcome.
pub(super) fn check_adapter_receipt(receipt: &Receipt) -> Result<()> {
    use answer::Adapter;
    if receipt.is_request_local() { return Err(invalid_record().with_prior_use_unknown()); }
    let Some(answer) = &receipt.adapter else { return Ok(()) };
    let evidence = match answer {
        Evidence::Applied { .. } => Adapter::Applied(answer),
        Evidence::Refused(cause) => Adapter::Refused(cause),
        Evidence::Validated { .. } | Evidence::Unrecorded(_) => return Err(invalid_record().with_prior_use_unknown()),
    };
    match receipt.outcome.paired(evidence) {
        Some(Adapter::Applied(applied)) if applied.matches_recorded_head(evidence_head(receipt.timed_cut())) => Ok(()),
        Some(Adapter::Refused((error, cause))) if !error.prior_use_unknown()
            && error.code.kind == error.kind && error.code == adapter_resolve::recorded_refusal(cause).code => Ok(()),
        _ => Err(invalid_record().with_prior_use_unknown()),
    }
}

/// Open the exact origin once. A second key, basis or timestamp cannot replace it.
pub(super) fn receipt_of(bytes: &[u8]) -> Result<Receipt> {
    let (origin, answer) = recorded::Origin::split(bytes).ok_or_else(|| family::invalid("Malformed receipt origin"))?;
    let receipt = answer::split(answer).ok_or_else(|| family::invalid("Malformed receipt answer"))?;
    let basis = Basis::new(origin.database, origin.position);
    let system_time = Timestamp(origin.time);
    let head = evidence_head(Cut { basis, system_time });
    let decoded = Receipt {
        key: rtdb_value::retry_identity::RetryIdentity::decode_ledger_bytes(origin.key)
            .map_err(|_| crate::errors::invalid_record())?,
        basis,
        system_time,
        outcome: outcome_of(receipt.outcome)?,
        replayed: false,
        erasure: receipt.erasure.map(Timestamp),
        adapter: receipt.adapter.map(|evidence| evidence_of(evidence, head)).transpose()?,
        reservation_guard: None,
        admission: None, decision: None,
        cancelled_deadlines: receipt.cancelled_deadlines.into_iter()
            .map(|bytes| cancelled_deadline_of(family::decode(bytes)?)).collect::<Result<_>>()?,
    };
    check_adapter_receipt(&decoded)?;
    Ok(decoded)
}

const REFUSAL_CODES: &[(i32, rtdb_value::error::Code)] = &[
    (proto::RecordedRefusalCode::WindowExpired as i32, crate::errors::WINDOW_EXPIRED),
    (proto::RecordedRefusalCode::KeyExpired as i32, crate::errors::KEY_EXPIRED),
    (proto::RecordedRefusalCode::KeyWindowTooLong as i32, crate::errors::KEY_WINDOW_TOO_LONG),
    (proto::RecordedRefusalCode::InvalidWindow as i32, crate::errors::INVALID_WINDOW),
    (proto::RecordedRefusalCode::InvalidRequirement as i32, crate::errors::INVALID_REQUIREMENT),
    (proto::RecordedRefusalCode::RequirementFailed as i32, crate::errors::REQUIREMENT_FAILED),
    (proto::RecordedRefusalCode::WrittenBasis as i32, crate::errors::WRITTEN_BASIS),
    (proto::RecordedRefusalCode::FeatureRequired as i32, crate::errors::FEATURE_REQUIRED),
    (proto::RecordedRefusalCode::UnknownIndex as i32, crate::errors::UNKNOWN_INDEX),
    (proto::RecordedRefusalCode::UnknownTable as i32, crate::errors::UNKNOWN_TABLE),
    (proto::RecordedRefusalCode::AlreadyPresent as i32, crate::errors::ALREADY_PRESENT),
    (proto::RecordedRefusalCode::ConstraintExists as i32, crate::errors::CONSTRAINT_EXISTS),
    (proto::RecordedRefusalCode::EmptyValidTime as i32, crate::errors::EMPTY_VALID_TIME),
    (proto::RecordedRefusalCode::IndexExists as i32, crate::errors::INDEX_EXISTS),
    (proto::RecordedRefusalCode::IndexInUse as i32, crate::errors::INDEX_IN_USE),
    (proto::RecordedRefusalCode::IndexKey as i32, crate::errors::INDEX_KEY),
    (proto::RecordedRefusalCode::InvalidConstraint as i32, crate::errors::INVALID_CONSTRAINT),
    (proto::RecordedRefusalCode::InvalidIndex as i32, crate::errors::INVALID_INDEX),
    (proto::RecordedRefusalCode::InvalidTable as i32, crate::errors::INVALID_TABLE),
    (proto::RecordedRefusalCode::InvalidTtl as i32, crate::errors::INVALID_TTL),
    (proto::RecordedRefusalCode::InvalidValidTime as i32, crate::errors::INVALID_VALID_TIME),
    (proto::RecordedRefusalCode::LabelledTime as i32, crate::errors::LABELLED_TIME),
    (proto::RecordedRefusalCode::MixedVisibilityLabels as i32, crate::errors::MIXED_VISIBILITY_LABELS),
    (proto::RecordedRefusalCode::SchemaHistory as i32, crate::errors::SCHEMA_HISTORY),
    (proto::RecordedRefusalCode::SystemTable as i32, crate::errors::SYSTEM_TABLE),
    (proto::RecordedRefusalCode::VisibilityColumnRequired as i32, crate::errors::VISIBILITY_COLUMN_REQUIRED),
    (proto::RecordedRefusalCode::VisibilityDeclaration as i32, crate::errors::VISIBILITY_DECLARATION),
    (proto::RecordedRefusalCode::VisibilityLabel as i32, crate::errors::VISIBILITY_LABEL),
    (proto::RecordedRefusalCode::WriteScope as i32, crate::errors::WRITE_SCOPE),
    (proto::RecordedRefusalCode::ClockRefused as i32, crate::errors::CLOCK_REFUSED),
    (proto::RecordedRefusalCode::PlacementImmutable as i32, rtdb_catalog::errors::PLACEMENT_IMMUTABLE),
    (proto::RecordedRefusalCode::PlacementLocality as i32, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY),
    (proto::RecordedRefusalCode::ReservedField as i32, rtdb_fold_persisted::errors::RESERVED_FIELD),
    (proto::RecordedRefusalCode::FencesUnenrolled as i32, rtdb_typed::errors::FENCES_UNENROLLED),
    (proto::RecordedRefusalCode::FencesUnconfirmed as i32, rtdb_typed::errors::FENCES_UNCONFIRMED),
    (proto::RecordedRefusalCode::Fenced as i32, rtdb_typed::errors::FENCED),
    (proto::RecordedRefusalCode::SchemaKey as i32, rtdb_fold_persisted::errors::SCHEMA_KEY),
    (proto::RecordedRefusalCode::SchemaKeyChange as i32, rtdb_fold_persisted::errors::SCHEMA_KEY_CHANGE),
    (proto::RecordedRefusalCode::SchemaType as i32, rtdb_fold_persisted::errors::SCHEMA_TYPE),
    (proto::RecordedRefusalCode::SchemaTypeChange as i32, rtdb_fold_persisted::errors::SCHEMA_TYPE_CHANGE),
    (proto::RecordedRefusalCode::UndeclaredColumn as i32, rtdb_fold_persisted::errors::UNDECLARED_COLUMN),
];

/// The generic kind and the payload-bearing erased unit are the only
/// declarations supplied by the details. Named declarations take priority,
/// even if their names coincide with the corresponding kind's own name.
fn refusal_code(error: &Anomaly, received: Option<i32>) -> Option<i32> {
    let fallback = if error.erased_unit().is_some() && error.code.name == rtdb_value::error::ERASED_UNIT {
        Some(proto::RecordedRefusalCode::ErasedUnit as i32)
    } else if error.is_caller_error() && error.code.name == error.kind.name() {
        Some(proto::RecordedRefusalCode::Kind as i32)
    } else {
        None
    };
    refusal_label::select(
        REFUSAL_CODES, &error.code, fallback, error.code.kind == error.kind, error.prior_use_unknown(), received,
    )
}

fn encode_refusal(error: &Anomaly) -> Result<(i32, Vec<u8>)> {
    let code = refusal_code(error, None)
        .ok_or_else(|| Anomaly::from_code(crate::errors::RECORD_ENCODING, "Only a definite recorded refusal may enter a receipt"))?;
    let details = serde_json::to_vec(error)
        .map_err(|error| Anomaly::from_code(crate::errors::RECORD_ENCODING, error.to_string()))?;
    Ok((code, details))
}

fn decode_refusal(code: i32, details: &[u8]) -> Result<Anomaly> {
    let wire_code = proto::RecordedRefusalCode::try_from(code).map_err(|_| invalid_record())?;
    let mut error: Anomaly = serde_json::from_slice(details).map_err(|_| invalid_record())?;
    if let Some(declared) = refusal_label::lookup(REFUSAL_CODES, code) {
        error.code = declared.clone();
    } else if wire_code == proto::RecordedRefusalCode::ErasedUnit {
        error.code = rtdb_value::error::Code::new(rtdb_value::error::ERASED_UNIT, error.kind.clone());
    }
    refusal_code(&error, Some(code)).ok_or_else(invalid_record)?;
    Ok(error)
}

pub(super) fn record_plain_refusal(error: &Anomaly) -> Result<Outcome> {
    let (code, details) = encode_refusal(error)?;
    Ok(Outcome::Refused { error: decode_refusal(code, &details)? })
}

fn decision(outcome: &Outcome) -> Result<answer::Decision<Vec<u8>, failed_guards::Packed<'_>>> {
    outcome.as_ref().try_map(
        |failed| failed_guards::declare(failed).ok_or_else(|| {
            Anomaly::from_code(crate::errors::RECORD_ENCODING, "Otherwise requires encodable failed guards in strictly increasing order")
        }),
        encode_refusal,
    )
}

#[cfg(test)]
fn outcome(outcome: &Outcome) -> Result<proto::Outcome> {
    use proto::outcome::Kind;
    let kind = match outcome {
        Outcome::Then => Kind::Then(proto::Empty {}),
        Outcome::Otherwise { failed } => Kind::Otherwise(proto::outcome::Otherwise {
            failed: failed.iter().map(|&i| i as u64).collect(),
        }),
        Outcome::Refused { error } => {
            let (code, details) = encode_refusal(error)?;
            Kind::RecordedRefusal(proto::RecordedRefusal { code: Some(code), details: Some(details) })
        }
    };
    Ok(proto::Outcome { kind: Some(kind) })
}

fn outcome_of(outcome: answer::Decision<&[u8], Vec<usize>>) -> Result<Outcome> {
    outcome.try_map(Ok, |(code, details)| decode_refusal(code, details))
}

/// Recorded adapter evidence. A validation and an unrecorded refusal answer at the head and are never stored, and a
/// regressed history is never recorded: each is refused.
fn adapter_message(evidence: &Evidence) -> Result<answer::Adapter<proto::adapter_evidence::Applied, proto::AdapterRefusal>> {
    use answer::Adapter as Kind;
    let kind = match evidence {
        Evidence::Applied { branch: applied, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences, .. } => Kind::Applied(proto::adapter_evidence::Applied {
            branch: Some(branch(*applied)),
            batch_digest: Some(batch_digest.to_vec()),
            fit_denials: fit_denials.iter().map(family::typed::bound_group).collect(),
            adds: adds.iter().map(add_result).collect(),
            condition_adds: condition_adds.iter().map(add_result).collect(),
            row_deadlines: row_deadlines.iter().map(row_deadline).collect(),
            erasures: erasures.iter().map(|id| id.to_vec()).collect(),
            cancelled: cancelled.iter().map(row_deadline_cancelled).collect(),
            fences: fences.iter().map(family::fences::state).collect(),
        }),
        Evidence::Refused(refusal) => Kind::Refused(adapter_refusal(refusal)?),
        Evidence::Validated { .. } | Evidence::Unrecorded(_) => {
            return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "Only a recorded adapter outcome is stored"));
        }
    };
    Ok(kind)
}

#[cfg(test)]
fn evidence(evidence: &Evidence) -> Result<proto::AdapterEvidence> {
    use proto::adapter_evidence::Kind;
    let kind = match adapter_message(evidence)? {
        answer::Adapter::Applied(body) => Kind::Applied(body),
        answer::Adapter::Refused(body) => Kind::Refused(body),
    };
    Ok(proto::AdapterEvidence { kind: Some(kind) })
}

pub(super) fn evidence_head(Cut { basis, system_time }: Cut) -> Head {
    Head {
        cut: LogCut { log: LogId::of(basis.database), through: basis.version() },
        time: Some(system_time),
    }
}

fn evidence_of(evidence: answer::Adapter<&[u8]>, head: Head) -> Result<Evidence> {
    let bytes = match evidence {
        answer::Adapter::Applied(bytes) => bytes,
        answer::Adapter::Refused(bytes) => return Ok(Evidence::Refused(adapter_refusal_of(family::decode(bytes)?)?)),
    };
    let applied: proto::adapter_evidence::Applied = family::decode(bytes)?;
    Ok(Evidence::Applied {
        head,
        branch: branch_of(applied.branch)?,
        fit_denials: applied.fit_denials.into_iter().map(family::typed::bound_group_of).collect::<Result<_>>()?,
        batch_digest: array(required(applied.batch_digest, "an applied batch's digest")?, "batch digest")?,
        adds: applied.adds.into_iter().map(add_result_of).collect::<Result<_>>()?,
        condition_adds: applied.condition_adds.into_iter().map(add_result_of).collect::<Result<_>>()?,
        row_deadlines: applied.row_deadlines.into_iter().map(row_deadline_of).collect::<Result<_>>()?,
        cancelled: applied.cancelled.into_iter().map(row_deadline_cancelled_of).collect::<Result<_>>()?,
        erasures: applied.erasures.into_iter().map(|id| array(id, "erasure id")).collect::<Result<_>>()?,
        fences: applied.fences.into_iter().map(family::fences::state_of).collect::<Result<_>>()?,
    })
}

fn iid(iid: &Iid) -> Option<Vec<u8>> { Some(iid.0.to_vec()) }

/// A kept count's event as the family carries it (SHARD-v2 R44): the fields the erase and the count do not give, and its digest.
fn kept_event(event: &rtdb_index::kept_total::KeptEvent) -> proto::effect::erase_versions::kept_count::Event {
    use proto::effect::erase_versions::kept_count::{Event, event::Deadline};
    Event {
        database: event.database.to_vec(), ended_at: Some(event.ended_at), owner: Some(event.owner), generation: event.generation,
        version_time: event.version.system_from, source_version: Some(event.version.version), version_ordinal: event.version.ordinal,
        deadline: event.deadline.map(|micros| Deadline { micros }), id: event.id().to_vec(),
    }
}

/// The event [`kept_event`] carried for the count of `projection` of the erase of `table`'s row `id` at `iid`: refused where
/// the digest it carries is not the digest of the event it names, so a tampered field never reaches a settle-once ledger.
fn kept_event_of(
    event: proto::effect::erase_versions::kept_count::Event, table: &rtdb_value::id::TableRef, id: &rtdb_value::id::EntityId,
    iid: Iid, projection: [u8; 32],
) -> Result<rtdb_index::kept_total::KeptEvent> {
    let rtdb_value::id::EntityId::Binary(key) = id else {
        return Err(super::db_writer::kept_event_forged("A kept event names a row with no logical place"));
    };
    let (place, _) = rtdb_value::place::split_key(key)
        .ok_or_else(|| super::db_writer::kept_event_forged("A kept event names a row with no logical place"))?;
    let decoded = rtdb_index::kept_total::KeptEvent {
        database: array(event.database, "kept event database")?, ended_at: required(event.ended_at, "the version that ended a kept event")?,
        owner: required(event.owner, "the owner of a kept event")?, table: table.clone(),
        generation: event.generation, projection, place: place.to_vec(),
        version: rtdb_index::projection::VersionId {
            iid: iid.0, system_from: event.version_time,
            version: required(event.source_version, "a kept event's source version")?, ordinal: event.version_ordinal,
        },
        deadline: event.deadline.map(|deadline| deadline.micros),
    };
    if event.id != decoded.id() {
        return Err(super::db_writer::kept_event_forged("A kept event's identity is not the digest of the event it names"));
    }
    Ok(decoded)
}





impl ResolvedTransact {
    /// Whether the decoder reads back each part of the record that it can refuse for a value its type admits. A put is
    /// refused only for cells that nest too deeply, five messages below the record: effect, put, cells, cell and value. A
    /// delete, an erase, a placement, a family erase and a census index have no such value: each of their fields is
    /// written as its type holds it, and the decoder takes every value of that type.
    pub(super) fn check_carried(&self) -> Result<()> {
        let room = family::nesting::Room::at(5).ok_or_else(invalid_record)?;
        let opens = self.effects.iter().all(|carried| opens_again(carried, room)) && self.receipt.cancelled_deadlines.iter()
            .all(|ended| cancelled_deadline_of(cancelled_deadline(ended)).is_ok_and(|read| read == *ended));
        if !opens { return Err(invalid_record()); }
        if let Outcome::Refused { error } = &self.receipt.outcome {
            let (code, details) = encode_refusal(error)?;
            decode_refusal(code, &details)?;
        }
        Ok(())
    }
}

fn opens_again(carried: &Effect, room: family::nesting::Room) -> bool {
    match carried {
        Effect::Put { cells, .. } => cells.values().all(|value| family::nests_within(value, room)),
        Effect::CountGroup { .. } | Effect::EraseVersions { .. } | Effect::BindingPremise { .. } | Effect::LineageAttach(_)
        | Effect::FoldExpired { .. } => effect_of(effect(carried)).is_ok_and(|read| read == *carried),
        Effect::Delete { .. } | Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::Place { .. }
        | Effect::DeletePlaced { .. } | Effect::FamilyErase { .. } | Effect::RowsOwed { .. } | Effect::HeldCopies { .. } | Effect::CensusIndex { .. } => true,
    }
}

/// `effect` as the family carries it.
pub(super) fn effect(effect: &Effect) -> proto::Effect {
    use proto::effect::{self as message, Kind};
    let kind = match effect {
        Effect::Put { table, valid, cells } => Kind::Put(message::Put {
            table: Some(table_ref(table)), valid: Some(interval(*valid)), cells: Some(fields(cells)),
        }),
        Effect::Delete { table, id, valid, units } => Kind::Delete(message::Delete {
            table: Some(table_ref(table)), id: Some(entity_id(id)), valid: Some(interval(*valid)), units: family::typed::set(units),
            units_count: Some(units.len() as u64),
        }),
        Effect::Erase { table, id } => Kind::Erase(message::Erase { table: Some(table_ref(table)), id: Some(entity_id(id)) }),
        Effect::CountGroup { group, count } => Kind::CountGroup(count_group_message(group, count)),
        Effect::Place { table, placement: class } => Kind::Place(message::Place { table: Some(table_ref(table)), placement: Some(placement(class)) }),
        Effect::DeletePlaced { table, id, iid: placed, valid, units } => Kind::DeletePlaced(message::DeletePlaced {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(placed), valid: Some(interval(*valid)), units: family::typed::set(units),
            units_count: Some(units.len() as u64),
        }),
        effect => return proto::Effect { kind: erase_kind(effect) },
    };
    proto::Effect { kind: Some(kind) }
}

/// An effect of an erase, or one that [`bound_kind`] writes.
fn erase_kind(effect: &Effect) -> Option<proto::effect::Kind> {
    use proto::effect::{self as message, Kind};
    Some(match effect {
        Effect::EraseIid { table, id, iid: erased } => Kind::EraseIid(message::EraseIid {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(erased),
        }),
        Effect::EraseVersions { table, id, iid: erased, versions, ends_visible, kept_counts } => Kind::EraseVersions(message::EraseVersions {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(erased),
            versions: versions.iter().map(|mark| proto::EraseMark { time: Some(mark.time.0), ordinal: Some(mark.ordinal), version: Some(mark.version) }).collect(),
            versions_count: Some(versions.len() as u64),
            ends_visible: Some(*ends_visible),
            kept_counts: kept_counts.iter().map(kept_count_message).collect(),
        }),
        Effect::FamilyErase { issuer, position, units, part, more } => Kind::FamilyErase(message::FamilyErase {
            issuer: Some(issuer.to_vec()), position: Some(*position), units: units.iter().map(|unit| unit.to_vec()).collect(),
            units_count: Some(units.len() as u64), part: Some(*part), more: Some(*more),
        }),
        Effect::RowsOwed { subjects } => Kind::RowsOwed(message::RowsOwed { subjects: Some(*subjects) }),
        Effect::HeldCopies { unit, step } => Kind::HeldCopies(held_copies_message(unit, *step)),
        effect => return bound_kind(effect),
    })
}

/// An effect on what binds units, folds and census rows. [`effect`] and [`erase_kind`] write every other one, so none of them
/// is asked for here.
fn bound_kind(effect: &Effect) -> Option<proto::effect::Kind> {
    use proto::effect::{self as message, Kind};
    Some(match effect {
        Effect::BindingPremise { carrier, point, decision, adopted_from } => Kind::BindingPremise(message::BindingPremise {
            binding_cell: Some(point.cell),
            subject: Some(point.subject.to_vec()),
            unit: Some(decision.unit().bytes()),
            created: Some(matches!(decision, rtdb_typed::erase::binding::BindingDecision::Create(_))),
            carrier_cell: match carrier { rtdb_value::cell::Cell::Home => None, rtdb_value::cell::Cell::At(cell) => Some(*cell) },
            adopted_from: adopted_from.map(|id| id.0.to_vec()),
        }),
        Effect::LineageAttach(attach) => Kind::LineageAttach(lineage_attach_message(attach)),
        Effect::FoldExpired { table, place, projection, events } =>
            Kind::FoldedExpiry(family::typed::folded_expiry(table, place, projection, events)),
        Effect::CensusIndex { table, rows } => Kind::CensusIndex(message::CensusIndex {
            table: Some(table_ref(table)),
            rows: rows.iter().map(|(row, slices)| proto::CensusRow {
                iid: iid(row),
                slices: slices.iter().map(|(valid, bytes)| proto::CensusSlice { valid: Some(interval(*valid)), bytes: Some(*bytes) }).collect(),
            }).collect(),
        }),
        Effect::Put { .. } | Effect::Delete { .. } | Effect::Erase { .. } | Effect::CountGroup { .. } | Effect::Place { .. }
        | Effect::DeletePlaced { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. } | Effect::FamilyErase { .. }
        | Effect::RowsOwed { .. } | Effect::HeldCopies { .. } => return None,
    })
}

fn count_group_message(
    group: &rtdb_fold_persisted::history::CountedGroup, count: &rtdb_fold_persisted::history::GroupCount,
) -> proto::effect::CountGroup {
    proto::effect::CountGroup {
        group: Some(proto::CountedGroup {
            table: Some(table_ref(&group.table)), constraint: Some(group.constraint.clone()), epoch: Some(group.epoch),
            group: Some(group.group.to_vec()),
        }),
        count: count.steps().iter().map(|(time, step)| proto::CountStep { time: Some(time.0), step: Some(*step) }).collect(),
    }
}

fn kept_count_message(count: &crate::record_effect::KeptCount) -> proto::effect::erase_versions::KeptCount {
    proto::effect::erase_versions::KeptCount {
        index: Some(count.index.clone()), projection: Some(count.projection.to_vec()),
        event: count.event.as_ref().map(kept_event),
        group: count.group.as_ref().map(family::typed::kept_group),
    }
}

fn held_copies_message(unit: &[u8; 32], step: HeldCopiesStep) -> proto::effect::HeldCopies {
    use proto::effect::held_copies::{Removed, Step};
    proto::effect::HeldCopies { unit: Some(unit.to_vec()), step: Some(match step {
        HeldCopiesStep::Written { copies } => Step::Written(copies),
        HeldCopiesStep::Finished { copies } => Step::Finished(copies),
        HeldCopiesStep::Removed { part, more } => Step::Removed(Removed { part: Some(part), more: Some(more) }),
    }) }
}

fn lineage_attach_message(attach: &rtdb_typed::erase::binding::LineageAttach) -> proto::effect::LineageAttach {
    use proto::effect::lineage_attach::{LedgerMark, Route};
    use rtdb_typed::erase::binding::AdoptionWitness;

    let (route, basis) = match &attach.witness {
        AdoptionWitness::Birth(basis) => (Route::Birth, basis),
        AdoptionWitness::Probe(basis) => (Route::Probe, basis),
    };
    proto::effect::LineageAttach {
        unit: Some(attach.unit.bytes()),
        descendant: Some(attach.descendant.0.to_vec()),
        route: route.into(),
        marks: basis.iter().map(|(issuer, mark)| LedgerMark {
            ledger: Some(issuer.0.to_vec()),
            partition: Some(0),
            mark: Some(mark.0),
        }).collect(),
    }
}

/// The mark of each issuer that a lineage attachment stands on.
fn lineage_basis(
    marks: Vec<proto::effect::lineage_attach::LedgerMark>,
) -> Result<BTreeMap<rtdb_value::coord::DatabaseId, rtdb_value::coord::Version>> {
    use rtdb_value::coord::{DatabaseId, Version};
    let mut basis = BTreeMap::new();
    for mark in marks {
        let issuer = DatabaseId(array(required(mark.ledger, "a lineage ledger")?, "lineage ledger")?);
        let through = Version(required(mark.mark, "the lineage mark")?);
        if !outcome_step::lineage_mark_ok(mark.partition, basis.insert(issuer, through).is_some()) {
            return Err(invalid_record());
        }
    }
    Ok(basis)
}

/// The effect [`effect`] carried.
pub(super) fn effect_of(effect: proto::Effect) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match required(effect.kind, "an effect's kind")? {
        Kind::Put(put) => Effect::Put { table: table_of(put.table)?, valid: interval_of(put.valid)?, cells: fields_of(put.cells)? },
        Kind::Delete(delete) => Effect::Delete {
            table: table_of(delete.table)?, id: entity_id_of(delete.id)?, valid: interval_of(delete.valid)?, units: family::typed::set_of(family::listed(delete.units_count, delete.units, "a delete's units")?, "a delete's units")?,
        },
        Kind::Erase(erase) => Effect::Erase { table: table_of(erase.table)?, id: entity_id_of(erase.id)? },
        Kind::CountGroup(count) => count_group_of(count)?,
        Kind::Place(place) => Effect::Place { table: table_of(place.table)?, placement: placement_of(place.placement)? },
        Kind::DeletePlaced(delete) => Effect::DeletePlaced {
            table: table_of(delete.table)?, id: entity_id_of(delete.id)?, iid: iid_of(delete.iid)?, valid: interval_of(delete.valid)?, units: family::typed::set_of(family::listed(delete.units_count, delete.units, "a delete's units")?, "a delete's units")?,
        },
        kind => return erase_effect_of(kind),
    })
}

/// An effect of an erase, or one that [`bound_effect_of`] reads.
fn erase_effect_of(kind: proto::effect::Kind) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match kind {
        Kind::EraseIid(erase) => Effect::EraseIid { table: table_of(erase.table)?, id: entity_id_of(erase.id)?, iid: iid_of(erase.iid)? },
        Kind::EraseVersions(erase) => erase_versions_of(erase)?,
        Kind::FamilyErase(family) => Effect::FamilyErase {
            issuer: array(required(family.issuer, "a family erase's issuer")?, "family erase issuer")?,
            position: required(family.position, "a family erase's position")?,
            units: family::listed(family.units_count, family.units, "the units of a family erase")?.into_iter().map(|unit| array(unit, "family erase unit")).collect::<Result<_>>()?,
            part: required(family.part, "the part of a family erase")?,
            more: required(family.more, "whether a later record names the rest of a family erase")?,
        },
        Kind::RowsOwed(owed) => Effect::RowsOwed { subjects: required(owed.subjects, "what an erase owes its ledger")? },
        Kind::HeldCopies(copies) => held_copies_of(copies)?,
        kind => return bound_effect_of(kind),
    })
}

/// An effect on what binds units, folds and census rows. [`effect_of`] and [`erase_effect_of`] read every other kind.
fn bound_effect_of(kind: proto::effect::Kind) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match kind {
        Kind::BindingPremise(premise) => binding_premise_of(premise)?,
        Kind::LineageAttach(attach) => {
            use proto::effect::lineage_attach::Route;
            use rtdb_typed::erase::binding::{AdoptionWitness, BoundUnit, LineageAttach};
            use rtdb_value::coord::DatabaseId;

            let unit = attach.unit.as_deref().and_then(BoundUnit::from_bytes).ok_or_else(invalid_record)?;
            let descendant = DatabaseId(array(required(attach.descendant, "the attaching descendant")?, "attaching descendant")?);
            let basis = lineage_basis(attach.marks)?;
            let witness = match Route::try_from(attach.route) {
                Ok(Route::Birth) => AdoptionWitness::Birth(basis),
                Ok(Route::Probe) => AdoptionWitness::Probe(basis),
                _ => return Err(invalid_record()),
            };
            Effect::LineageAttach(LineageAttach { unit, descendant, witness })
        }
        Kind::FoldedExpiry(fold) => {
            let (table, place, projection, events) = family::typed::folded_expiry_of(fold)?;
            Effect::FoldExpired { table, place, projection, events }
        }
        Kind::CensusIndex(census) => census_index_of(census)?,
        Kind::Anchor(_) | Kind::Marker(_) | Kind::Closure(_) | Kind::Put(_) | Kind::Delete(_) | Kind::Erase(_) | Kind::CountGroup(_)
        | Kind::Place(_) | Kind::DeletePlaced(_) | Kind::EraseIid(_) | Kind::EraseVersions(_) | Kind::FamilyErase(_) | Kind::RowsOwed(_)
        | Kind::HeldCopies(_) => return Err(rtdb_format::log_record::extension_unsupported()),
    })
}

fn count_group_of(count: proto::effect::CountGroup) -> Result<Effect> {
    let group = required(count.group, "a counted group")?;
    Ok(Effect::CountGroup {
        group: rtdb_fold_persisted::history::CountedGroup {
            table: table_of(group.table)?,
            constraint: required(group.constraint, "a counted group's constraint")?,
            epoch: required(group.epoch, "a counted group's epoch")?,
            group: array(required(group.group, "a counted group's key")?, "counted group key")?,
        },
        count: rtdb_fold_persisted::history::GroupCount::from_steps(count.count.into_iter()
            .map(|step| Ok((timestamp_of(step.time, "a count step's time")?, required(step.step, "a count step")?)))
            .collect::<Result<_>>()?)
            .map_err(|error| family::invalid(error.message.unwrap_or_default()))?,
    })
}

fn erase_versions_of(erase: proto::effect::EraseVersions) -> Result<Effect> {
    let (table, id, iid) = (table_of(erase.table)?, entity_id_of(erase.id)?, iid_of(erase.iid)?);
    let kept_counts = erase.kept_counts.into_iter().map(|count| kept_count_of(count, &table, &id, iid)).collect::<Result<_>>()?;
    Ok(Effect::EraseVersions {
        table, id, iid,
        versions: family::listed(erase.versions_count, erase.versions, "an erase's versions")?.into_iter().map(|mark| Ok(rtdb_fold_core::erasure::EraseMark {
            time: timestamp_of(mark.time, "an erased version's time")?, version: required(mark.version, "an erased version's transaction")?, ordinal: required(mark.ordinal, "an erased version's ordinal")?,
        })).collect::<Result<_>>()?,
        ends_visible: required(erase.ends_visible, "whether an erase ends its row's visible version")?,
        kept_counts,
    })
}

fn kept_count_of(
    count: proto::effect::erase_versions::KeptCount, table: &rtdb_value::id::TableRef, id: &rtdb_value::id::EntityId, iid: Iid,
) -> Result<crate::record_effect::KeptCount> {
    let projection = array(required(count.projection, "a kept count's projection")?, "kept count projection")?;
    let event = count.event.map(|event| kept_event_of(event, table, id, iid, projection)).transpose()?;
    let group = count.group.map(|group| {
        let source = event.as_ref().ok_or_else(|| super::db_writer::kept_event_forged("A kept group needs its exact event"))?;
        family::typed::kept_group_of(group, &source.place)
    }).transpose()?;
    Ok(crate::record_effect::KeptCount { index: required(count.index, "a kept count's index name")?, projection, event, group })
}

fn held_copies_of(copies: proto::effect::HeldCopies) -> Result<Effect> {
    use proto::effect::held_copies::Step;
    Ok(Effect::HeldCopies {
        unit: array(required(copies.unit, "the unit of held copies")?, "held copies unit")?,
        step: match required(copies.step, "a step of held copies")? {
            Step::Written(copies) => HeldCopiesStep::Written { copies },
            Step::Finished(copies) => HeldCopiesStep::Finished { copies },
            Step::Removed(removed) => HeldCopiesStep::Removed {
                part: required(removed.part, "a part of a removal")?, more: required(removed.more, "whether copies are left")?,
            },
        },
    })
}

fn binding_premise_of(premise: proto::effect::BindingPremise) -> Result<Effect> {
    use rtdb_typed::erase::binding::{BindingDecision, BindingPoint, BoundUnit};
    use rtdb_value::cell::Cell;
    let point = BindingPoint {
        cell: required(premise.binding_cell, "a binding premise's cell")?,
        subject: array(required(premise.subject, "a binding premise's subject")?, "binding premise subject")?,
    };
    let unit = premise.unit.as_deref().and_then(BoundUnit::from_bytes)
        .filter(|unit| unit.anchor().cell_number() == point.cell)
        .ok_or_else(invalid_record)?;
    let decision = if required(premise.created, "the binding verdict")? {
        BindingDecision::Create(unit)
    } else {
        BindingDecision::Existing(unit)
    };
    let adopted_from = premise.adopted_from.map(|id| array(id, "a binding premise's descendant")
        .map(rtdb_value::coord::DatabaseId)).transpose()?;
    Ok(Effect::BindingPremise { carrier: premise.carrier_cell.map_or(Cell::Home, Cell::At), point, decision, adopted_from })
}

fn census_index_of(census: proto::effect::CensusIndex) -> Result<Effect> {
    Ok(Effect::CensusIndex {
        table: table_of(census.table)?,
        rows: census.rows.into_iter().map(|row| Ok((
            iid_of(row.iid)?,
            row.slices.into_iter()
                .map(|slice| Ok((interval_of(slice.valid)?, required(slice.bytes, "a census slice's bytes")?)))
                .collect::<Result<_>>()?,
        ))).collect::<Result<_>>()?,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_index::lifecycle::SectionCoverage;
    use rtdb_value::{coord::{DatabaseId, Version as LogVersion}, id::PlacementClass, unit_digest::UnitDigest};

    use super::*;
    use rtdb_typed::submit::{AddResult, Branch, Key, Refusal, RowDeadlineAddress, RowDeadlineEdited, SubmitSite};

    fn check_owner_writers(stored: &Receipt) {
        for include_adapter in [false, true] {
            let mut reference = receipt(stored).unwrap();
            if !include_adapter { reference.adapter = None; }
            let expected = reference.encode_to_vec();
            let prefix = vec![0xfe, 0x01, 0x80];
            let (n, write) = receipt_writer(stored, include_adapter).unwrap();
            assert_eq!(n, expected.len());
            assert_eq!(write(prefix.clone()).unwrap(), [prefix, expected].concat());
        }
    }

    #[test]
    fn a_nested_message_is_appended_in_its_declared_length() {
        use answer_writer::Nested as _;

        for size in [0, 1, 126, 127, 128, 16_383, 16_384, 70_000] {
            for deadlines in [0, 1, 200] {
                let refused = proto::AdapterRefusal::default();
                let applied = proto::adapter_evidence::Applied {
                    batch_digest: Some(vec![0x80; size]),
                    erasures: vec![vec![7; 16]; deadlines],
                    ..Default::default()
                };
                let mut out = vec![0xfe, 0x01, 0x80];
                let (one, none) = (applied.encode_to_vec(), refused.encode_to_vec());
                for _ in 0..2 { one.emit(&mut out); }
                none.emit(&mut out);
                assert_eq!((one.length(), none.length()), (applied.encoded_len(), refused.encoded_len()));
                assert_eq!(out, [&[0xfe, 0x01, 0x80][..], &one, &one, &none].concat());
                assert_eq!(proto::adapter_evidence::Applied::decode(&one[..]).unwrap(), applied);
            }
        }
    }

    #[test]
    fn every_declared_receipted_refusal_preserves_its_code_and_context() {
        let codes = REFUSAL_CODES.iter().map(|(_, code)| code.clone())
            .chain([rtdb_value::error::ConflictKind::Conflict, rtdb_value::error::ConflictKind::ReactionSourcesRetired]
                .map(|kind| rtdb_value::error::Kind::Conflict(kind).code()));
        for code in codes {
            let error = Anomaly::from_code(code, "a definite refusal").with_context("before", 12.into());
            let original = Outcome::Refused { error: error.clone() };
            check_owner_writers(&Receipt { outcome: original.clone(), ..record(Vec::new(), Metadata::default()).receipt });
            let stored = outcome(&original).unwrap();
            assert!(matches!(stored.kind, Some(proto::outcome::Kind::RecordedRefusal(_))));
            assert_eq!(outcome_of(answer::outcome(&stored.encode_to_vec()).unwrap()).unwrap(), original);
            assert!(encode_refusal(&error.with_prior_use_unknown()).is_err());
        }
    }

    #[test]
    fn a_refusal_has_one_label_and_keeps_the_kind_bound_to_its_code() {
        use proto::RecordedRefusalCode as Wire;

        // This declaration and the kind's own code coincide. The writer
        // emits the declaration, so the generic label would be an alias.
        let error = Anomaly::from_code(rtdb_typed::errors::FENCES_UNCONFIRMED, "confirm enrollment");
        assert_eq!(error.code, error.kind.code());
        let (tag, details) = encode_refusal(&error).unwrap();
        assert_eq!(tag, Wire::FencesUnconfirmed as i32);
        assert!(decode_refusal(Wire::Kind as i32, &details).is_err());
        assert!(decode_refusal(Wire::ErasedUnit as i32, &details).is_err());
        assert!(decode_refusal(0, &details).is_err());
        assert!(decode_refusal(i32::MAX, &details).is_err());
        assert_eq!(decode_refusal(tag, &details).unwrap(), error);

        let mut mismatched = error;
        mismatched.kind = crate::errors::ALREADY_PRESENT.kind;
        assert!(encode_refusal(&mismatched).is_err());
        assert!(decode_refusal(tag, &serde_json::to_vec(&mismatched).unwrap()).is_err());

        let mut erased = Anomaly::erased(vec![1, 2]);
        let (tag, details) = encode_refusal(&erased).unwrap();
        assert_eq!(tag, Wire::ErasedUnit as i32);
        assert_eq!(decode_refusal(tag, &details).unwrap(), erased);
        erased.code = Anomaly::erased(vec![1, 3]).code;
        assert!(encode_refusal(&erased).is_err());
    }

    #[test]
    fn only_a_single_packed_list_of_ordered_failures_selects_otherwise() {
        for failed in [vec![0], vec![1, 127, 128, 16_383, 16_384, usize::MAX], (0..256).collect()] {
            let original = Outcome::Otherwise { failed };
            check_owner_writers(&Receipt { outcome: original.clone(), ..record(Vec::new(), Metadata::default()).receipt });
            let stored = outcome(&original).unwrap().encode_to_vec();
            assert_eq!(outcome_of(answer::outcome(&stored).unwrap()).unwrap(), original);
        }
        for failed in [vec![], vec![0, 0], vec![3, 2]] {
            let wire = proto::Outcome {
                kind: Some(proto::outcome::Kind::Otherwise(proto::outcome::Otherwise {
                    failed: failed.iter().map(|&i| i as u64).collect(),
                })),
            };
            assert!(super::decision(&Outcome::Otherwise { failed }).is_err());
            assert!(answer::outcome(&wire.encode_to_vec()).is_none());
        }
        for invalid in [
            &[18, 2, 10, 0][..],                  // Explicit empty packed list.
            &[18, 2, 8, 1],                      // Unpacked field.
            &[18, 4, 10, 2, 129, 0],             // Non-minimal ordinal.
            &[18, 4, 10, 2, 0, 128],             // Interrupted second ordinal.
            &[18, 6, 10, 1, 0, 10, 1, 1],       // Two packed lists.
            &[18, 5, 10, 1, 0, 8, 1],           // Mixed forms.
        ] {
            assert!(answer::outcome(invalid).is_none());
        }
    }

    #[test]
    fn a_retired_or_uncertain_refusal_never_becomes_a_retry_answer() {
        use rtdb_value::submessage;

        let error = Anomaly::from_code(crate::errors::WINDOW_EXPIRED, "window closed");
        let mut row = record(Vec::new(), Metadata::default()).receipt;
        row.outcome = Outcome::Refused { error: error.clone() };
        let bytes = receipt(&row).unwrap().encode_to_vec();
        assert_eq!(receipt_of(&bytes).unwrap(), row);
        let (_, suffix) = recorded::Origin::split(&bytes).unwrap();
        let (typed, rest) = submessage::split(suffix, 34).unwrap();
        let invalid = |branch: &[u8]| {
            let mut damaged = bytes[..bytes.len() - suffix.len()].to_vec();
            submessage::append(&mut damaged, 34, branch);
            damaged.extend_from_slice(rest);
            assert!(receipt_of(&damaged).is_err());
        };
        for refusal in [error.clone(), error.with_prior_use_unknown()] {
            let json = serde_json::to_vec(&refusal).unwrap();
            let mut retired = Vec::new();
            submessage::append(&mut retired, 26, &json);
            invalid(&retired);
            invalid(&[retired.as_slice(), typed].concat());
            invalid(&[typed, retired.as_slice()].concat());
            if refusal.prior_use_unknown() {
                let mut denied = Vec::new();
                let body = proto::RecordedRefusal {
                    code: Some(proto::RecordedRefusalCode::WindowExpired as i32), details: Some(json),
                };
                submessage::append(&mut denied, 34, &body.encode_to_vec());
                invalid(&denied);
            }
        }
        invalid(&[typed, typed].concat());
        invalid(&[10, 0, 18, 0]);
        invalid(&[10, 1, 0]);
    }

    #[test]
    fn an_untyped_schema_key_records_the_original_refusal() {
        let fields = StructFields::from([("_id".to_owned(), LogicalType::Nothing)]);
        let error = rtdb_fold_persisted::history::TableSchema::default().declare(&fields).unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::SCHEMA_KEY);
        assert_eq!(record_plain_refusal(&error).unwrap(), Outcome::Refused { error });
    }

    const TEST_KEY_LEDGER: [u8; 17] = [0, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1];

    fn test_key() -> rtdb_value::retry_identity::RetryIdentity {
        rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap()
    }

    fn record(effects: Vec<Effect>, metadata: Metadata) -> ResolvedTransact {
        let request = GuardedWrite {
            key: test_key(), require: Vec::new(), window: Window::default(), guards: Vec::new(), then: Effects::default(),
            otherwise: Effects::default(), requires: Vec::new(), adapter: None, request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None,
            anchor: Place::Home,
        };
        let request = RecordedRequest::refused(&request).unwrap();
        ResolvedTransact {
            fingerprint: [9; 32],
            receipt: Receipt {
                key: test_key(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30),
                outcome: Outcome::Otherwise { failed: vec![0, 2] }, replayed: false, erasure: Some(Timestamp(40)), adapter: None,
                reservation_guard: None, admission: None, decision: None,
                cancelled_deadlines: Vec::new(),
            },
            metadata, effects, receipt_units: Default::default(), ended_labels: Default::default(), held_losses: Default::default(), dated_units: Vec::new(), receipt_namespace: Some([1; 32]), admitted_at: Timestamp(20), census_moment: Timestamp(30),
            request: Some(request), adapter_frame: None, write_admission: None, reaction_retirements: None, opened: Default::default(), appended: None,
        }
    }

    fn first_mint(
        unit: UnitDigest, founder: DatabaseId, window: std::num::NonZeroU64,
    ) -> rtdb_typed::erase::dated_work::OpenedDatedWork<'static> {
        use rtdb_typed::erase::dated_work::{OpenedDatedWork, RequestExpiry, RequestIdentity, UnitEvidence};

        OpenedDatedWork {
            request: RequestExpiry {
                identity: RequestIdentity {
                    database: DatabaseId([7; 16]), namespace: Some([1; 32]), key: &TEST_KEY_LEDGER, fingerprint: [9; 32],
                },
                founder, issued_at: Timestamp(19), expires_at: Timestamp(42),
                lifetime_at_issuance_micros: std::num::NonZeroU64::new(23).unwrap(),
            },
            witnessed_lower: Some(Timestamp(29)),
            mint_window_micros: Some(window),
            units: std::collections::BTreeMap::from([(unit, UnitEvidence::FirstMint {
                predecessor: Basis::new([7; 16], 2),
            })]),
        }
    }

    #[test]
    fn a_dated_unit_keeps_its_ordered_stamp_and_fixed_expiry_in_the_transaction_batch() {
        use std::num::NonZeroU64;
        use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader};
        use rtdb_log::segment_log::commitment::OpeningPurpose;
        use rtdb_value::coord::WriterEpoch;
        use rtdb_value::list_value::ListValue;
        use crate::log_entry::{OpenedBody, agrees_with_header};

        let unit_bytes = b"unit-incarnation".to_vec();
        let units = ListValue::try_from_cells([Ok(Value::Binary(unit_bytes.clone()))].into_iter()).unwrap();
        let effect = Effect::Put {
            table: TableRef::new("public", "docs"),
            valid: Interval::ALL,
            cells: StructFields::from([(rtdb_typed::model::UNITS.to_owned(), Value::List(units))]),
        };
        let unit = UnitDigest::of(&unit_bytes);
        let mut tx = record(vec![effect], Metadata::default());
        let founder = DatabaseId([6; 16]);
        tx.admitted_at = Timestamp(17);
        tx.census_moment = Timestamp(99);
        assert_eq!(
            tx.admit_dated_work(founder, first_mint(unit, founder, NonZeroU64::new(25).unwrap())).unwrap(),
            Timestamp(42),
        );
        assert!(tx.admit_dated_work(founder, first_mint(unit, founder, NonZeroU64::new(100).unwrap())).is_err());
        let record = TransactionRecord::Tx(tx);
        let entry = record.entry(&MetadataSections::default()).unwrap();
        let Some(EntryBatch::Application(opened)) = EntryBatch::read(&entry).unwrap() else {
            panic!("expected application batch");
        };
        let [admission] = opened.dated_units() else { panic!("expected one admission"); };
        assert_eq!(admission.unit(), unit);
        assert_eq!(admission.founder(), founder);
        assert_eq!(admission.origin().basis, Basis::new([7; 16], 3));
        assert_eq!(admission.origin().system_time, Timestamp(30));
        assert_eq!(admission.expires_at(), Timestamp(55));

        let body = OpenedBody::Sections(entry);
        let header = ContinuingHeader {
            segment: logkeeper_contract::SegmentId(0),
            idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(Timestamp(30)),
            coordinates: FrameCoordinates::aligned(1),
            digest: [3; 32],
            commitment: None,
        };
        let agrees = |database, position, header| agrees_with_header(
            uuid::Uuid::from_bytes(database), position, WriterEpoch(2), &body,
            &FrameHeader::Continuing(header), OpeningPurpose::OrderedReplay, || unreachable!(), |_| unreachable!(),
        );
        assert!(agrees([7; 16], 2, header.clone()).unwrap());
        assert!(agrees([8; 16], 2, header.clone()).is_err());
        assert!(agrees([7; 16], 3, header.clone()).is_err());
        assert!(!agrees([7; 16], 2, ContinuingHeader { time: ContinuingTime::Committed(Timestamp(31)), ..header }).unwrap());

        let bytes = record.encode().unwrap();
        let mutations: [fn(&mut proto::TransactionRecord); 5] = [
            |wire: &mut proto::TransactionRecord| wire.dated_units[0].founder_database_id = vec![0; 16],
            |wire: &mut proto::TransactionRecord| wire.dated_units[0].mint_micros = Some(99),
            |wire: &mut proto::TransactionRecord| wire.dated_units[0].expires_micros = Some(30),
            |wire: &mut proto::TransactionRecord| wire.dated_units[0].unit_digest = vec![3; 32],
            |wire: &mut proto::TransactionRecord| wire.dated_units.push(wire.dated_units[0].clone()),
        ];
        for mutate in mutations {
            let mut wire = proto::TransactionRecord::decode(bytes.as_ref()).unwrap();
            mutate(&mut wire);
            assert!(TransactionRecord::decode(&wire.encode_to_vec()).is_err());
        }
    }

    #[tokio::test]
    async fn a_dated_unit_cannot_be_sealed_in_an_untimed_restore_frame() {
        use std::num::NonZeroU64;
        use crate::log_entry::RecordLog;
        use logkeeper_contract::Lsn;
        use rtdb_format::log_record::ContinuingRecord;
        use rtdb_history::{frame_header::FrameCoordinates, lineage::Restored};
        use rtdb_log::segment_log::{Entry, SegmentLog};
        use rtdb_value::{coord::WriterEpoch, list_value::ListValue, schema::Framed};

        let unit = b"unit-incarnation".to_vec();
        let units = ListValue::try_from_cells([Ok(Value::Binary(unit.clone()))].into_iter()).unwrap();
        let mut tx = record(vec![Effect::Put {
            table: TableRef::new("public", "docs"), valid: Interval::ALL,
            cells: StructFields::from([(rtdb_typed::model::UNITS.to_owned(), Value::List(units))]),
        }], Metadata::default());
        let founder = DatabaseId([6; 16]);
        tx.admit_dated_work(founder, first_mint(UnitDigest::of(&unit), founder, NonZeroU64::MIN)).unwrap();
        let batch = TransactionRecord::Tx(tx).entry(&MetadataSections::default()).unwrap();
        let restore = Framed::encode(&Restored {
            cap: 10, marker_commit_micros: 30, position: LogVersion(1), at: rtdb_value::coord::Lsn(2),
            root: [1; 32], kept: None, scope_change: None, previous_marker: None,
        }).unwrap();
        let sections = rtdb_history::Entry::new(batch.sections().iter().cloned().chain([restore]).collect()).unwrap();
        let mut entry = Entry {
            epoch: WriterEpoch(2), record: ContinuingRecord::Beacon, sections,
            witnessed: Vec::new(), fork: None, coordinates: FrameCoordinates::default(),
        };
        let log = SegmentLog::aligned(uuid::Uuid::from_bytes([7; 16]), logkeeper_contract::Replication::Standard);
        let error = log.encode(Lsn(2), FrameCoordinates::aligned(1), &mut entry).await.unwrap_err();
        assert_eq!(error.code, crate::errors::INVALID_RESOLVED_TRANSACTION);
    }

    fn every_effect() -> Vec<Effect> {
        let table = TableRef::new("public", "docs");
        let valid = Interval::new(Timestamp(1), Timestamp(9)).unwrap();
        vec![
            Effect::Put { table: table.clone(), valid, cells: StructFields::from([("_id".to_owned(), Value::I64(1)), ("n".to_owned(), Value::Utf8("x".into()))]) },
            Effect::Delete { table: table.clone(), id: EntityId::String("a".into()), valid, units: [b"unit/removal".to_vec()].into() },
            Effect::Erase { table: table.clone(), id: EntityId::Uuid([4; 16]) },
            Effect::CountGroup {
                group: rtdb_fold_persisted::history::CountedGroup { table: table.clone(), constraint: "c".into(), epoch: 2, group: [5; 32] },
                count: rtdb_fold_persisted::history::GroupCount::from_steps(vec![(Timestamp::MIN, 2), (Timestamp(7), -1)]).unwrap(),
            },
            Effect::EraseIid { table: table.clone(), id: EntityId::Integer(3), iid: Iid([6; 16]) },
            Effect::EraseVersions {
                table: table.clone(), id: EntityId::Integer(-3), iid: Iid([7; 16]),
                versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(4), version: 0, ordinal: 1 }],
                ends_visible: true,
                kept_counts: Default::default(),
            },
            Effect::Place { table: table.clone(), placement: PlacementClass::Group { name: "g".into(), column: "tenant".into() } },
            Effect::DeletePlaced { table: table.clone(), id: EntityId::Binary(vec![1]), iid: Iid([8; 16]), valid: Interval::ALL, units: [b"unit/removal".to_vec()].into() },
            Effect::CensusIndex { table, rows: vec![(Iid([9; 16]), vec![(valid, 24)])] },
            Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[0xaa; 32], [0xbb; 32]], part: 0, more: false },
            Effect::RowsOwed { subjects: 7 },
            Effect::HeldCopies { unit: [4; 32], step: HeldCopiesStep::Written { copies: 3 } },
        ]
    }

    #[test]
    fn lineage_attach_round_trips_and_refuses_a_malformed_witness() {
        use rtdb_typed::erase::binding::{AdoptionWitness, BoundUnit, LineageAttach};

        let unit = BoundUnit::new_dated(55, 10_000, [8; 10]).unwrap();
        let marks = [(DatabaseId([1; 16]), LogVersion(9))].into();
        let descendant = DatabaseId([2; 16]);
        for witness in [AdoptionWitness::Birth(marks), AdoptionWitness::Probe(Default::default())] {
            let verdict = Effect::LineageAttach(LineageAttach { unit, descendant, witness });
            let encoded = effect(&verdict);
            assert_eq!(effect_of(encoded.clone()).unwrap(), verdict);
            let mut undated = encoded.clone();
            let Some(proto::effect::Kind::LineageAttach(attach)) = undated.kind.as_mut() else { unreachable!() };
            attach.unit.as_mut().unwrap()[8..16].copy_from_slice(b"RTDBIND1");
            assert!(effect_of(undated).is_err());
            let mut invalid = encoded;
            let Some(proto::effect::Kind::LineageAttach(attach)) = invalid.kind.as_mut() else { unreachable!() };
            attach.route = 0;
            assert!(effect_of(invalid).is_err());
        }
        let mut duplicate = effect(&Effect::LineageAttach(LineageAttach {
            unit, descendant, witness: AdoptionWitness::Probe([(descendant, LogVersion(10))].into()),
        }));
        let Some(proto::effect::Kind::LineageAttach(attach)) = duplicate.kind.as_mut() else { unreachable!() };
        attach.marks.push(attach.marks[0].clone());
        assert!(effect_of(duplicate).is_err());
    }

    #[test]
    fn ordered_binding_share_codec_binds_point_verdict_and_carrier_cell() {
        use rtdb_typed::erase::binding::{BindingDecision, BindingPoint, BoundUnit};
        use rtdb_value::cell::Cell;
        let point = BindingPoint { cell: 0x3000_0000_0000_0000, subject: [42; 32] };
        let created = BindingDecision::Create(BoundUnit::new_dated(point.cell, 0, [3; 10]).unwrap());
        let effects = vec![
            Effect::BindingPremise { carrier: Cell::At(0x4000_0000_0000_0002), point, decision: created, adopted_from: None },
            Effect::BindingPremise { carrier: Cell::Home, point, decision: BindingDecision::Existing(created.unit()),
                adopted_from: Some(rtdb_value::coord::DatabaseId([19; 16])) },
        ];
        let tx = record(effects.clone(), Metadata::default());
        let bytes = TransactionRecord::Tx(tx).encode().unwrap();
        let TransactionRecord::Tx(reopened) = TransactionRecord::decode(&bytes).unwrap();
        assert_eq!(reopened.effects(), effects.as_slice());

        let mut malformed = effect(&effects[0]);
        let Some(proto::effect::Kind::BindingPremise(premise)) = &mut malformed.kind else { panic!("expected a premise"); };
        premise.binding_cell = Some(point.cell + 1);
        assert!(effect_of(malformed).is_err());
    }

    #[test]
    fn a_record_or_receipt_behind_a_zero_byte_is_refused() {
        use super::super::receipts::StoredReceipt;

        let tx = record(Vec::new(), Metadata::default());
        let row = StoredReceipt::of(&tx).unwrap().encode().unwrap();
        let bytes = TransactionRecord::Tx(tx.clone()).encode().unwrap();
        for lead in [&[0u8][..], &[0, 0], &[0, 3, 0xff, 2, 3]] {
            assert!(TransactionRecord::decode(&[lead, &bytes].concat()).is_err());
            assert!(StoredReceipt::decode(&[lead, &row].concat(), tx.anchor()).is_err());
        }
        assert!(TransactionRecord::decode(&[]).is_err());
        assert!(StoredReceipt::decode(&[], tx.anchor()).is_err());
    }

    #[test]
    fn distinct_native_admission_samples_can_encode_the_same_receipt_row() -> Result<()> {
        use super::super::receipts::StoredReceipt;

        let encode = |sample| -> Result<_> {
            let mut tx = record(Vec::new(), Metadata::default());
            tx.receipt.basis = Basis::new([7; 16], 5);
            tx.receipt.system_time = Timestamp(120);
            tx.receipt.outcome = Outcome::Then;
            tx.receipt.erasure = None;
            tx.census_moment = Timestamp(120);
            tx.admitted_at = sample;
            let bytes = TransactionRecord::Tx(tx).encode()?;
            let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&bytes)?;
            assert_eq!(decoded.admitted_at, sample);
            let row = StoredReceipt::of(&decoded)?.encode()?;
            Ok((bytes, row))
        };
        let (early, first) = encode(Timestamp(90))?;
        let (late, second) = encode(Timestamp(100))?;
        assert_ne!(early, late);
        assert_eq!(first, second);
        Ok(())
    }

    #[test]
    fn native_receipt_bytes_do_not_determine_ordered_effects() -> Result<()> {
        use super::super::receipts::StoredReceipt;

        let encode = |effects: Vec<Effect>| -> Result<_> {
            let mut tx = record(effects.clone(), Metadata::default());
            tx.receipt.outcome = Outcome::Then;
            tx.receipt.erasure = None;
            let bytes = TransactionRecord::Tx(tx).encode()?;
            let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&bytes)?;
            assert_eq!(decoded.effects(), effects.as_slice());
            let row = StoredReceipt::of(&decoded)?.encode()?;
            Ok((bytes, row))
        };
        let put = |id| Effect::Put {
            table: TableRef::new("public", "docs"),
            valid: Interval::ALL,
            cells: StructFields::from([("_id".to_owned(), Value::I64(id))]),
        };
        let (forward, first) = encode(vec![put(1), put(2)])?;
        let (reverse, second) = encode(vec![put(2), put(1)])?;
        assert_ne!(forward, reverse);
        assert_eq!(first, second);
        Ok(())
    }

    /// The effects that `check_carried` counts as always readable, each with the values a stricter decoder would refuse.
    #[test]
    fn an_effect_without_cells_reads_back_as_it_was_written() {
        let table = TableRef::new("", "a b");
        let empty = Interval::new(Timestamp(5), Timestamp(5)).unwrap();
        let ids = [
            EntityId::Keyword(rtdb_value::id::Keyword::from_name(":in progress")), EntityId::String(String::new()),
            EntityId::Integer(i64::MIN), EntityId::Uuid([0; 16]), EntityId::Binary(Vec::new()),
        ];
        let units = std::collections::BTreeSet::from([Vec::new(), vec![1]]);
        let mut effects = vec![
            Effect::FamilyErase { issuer: [0; 16], position: u64::MAX, units: Vec::new(), part: 0, more: true },
            Effect::HeldCopies { unit: [0; 32], step: HeldCopiesStep::Finished { copies: 0 } },
            Effect::HeldCopies { unit: [9; 32], step: HeldCopiesStep::Removed { part: 0, more: false } },
            Effect::HeldCopies { unit: [9; 32], step: HeldCopiesStep::Removed { part: u64::MAX, more: true } },
            Effect::RowsOwed { subjects: 0 },
            Effect::RowsOwed { subjects: u64::MAX },
            Effect::FamilyErase { issuer: [1; 16], position: 0, units: vec![[2; 32], [2; 32]], part: u64::MAX, more: false },
            Effect::CensusIndex { table: table.clone(), rows: Vec::new() },
            Effect::CensusIndex { table: table.clone(), rows: vec![(Iid([3; 16]), Vec::new()), (Iid([3; 16]), vec![(empty, 0), (Interval::ALL, u64::MAX)])] },
        ];
        effects.extend([
            PlacementClass::Home, PlacementClass::PlaceBy { column: String::new() },
            PlacementClass::Group { name: String::new(), column: "c".into() },
        ].map(|placement| Effect::Place { table: table.clone(), placement }));
        for id in ids {
            effects.push(Effect::Delete { table: table.clone(), id: id.clone(), valid: empty, units: units.clone() });
            effects.push(Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: Iid([4; 16]), valid: Interval::ALL, units: Default::default() });
            effects.push(Effect::EraseIid { table: table.clone(), id: id.clone(), iid: Iid([5; 16]) });
            effects.push(Effect::Erase { table: table.clone(), id });
        }
        for carried in effects {
            assert_eq!(effect_of(effect(&carried)).unwrap(), carried);
        }
    }

    #[test]
    fn an_aligned_record_round_trips_its_effects_receipt_and_admission() {
        let mut tx = record(every_effect(), Metadata::default());
        tx.census_moment = Timestamp(35);
        let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(tx.clone()).encode().unwrap()).unwrap();
        assert_eq!(decoded.effects(), tx.effects());
        assert_eq!(decoded.receipt(), tx.receipt());
        assert_eq!(decoded.admission(), tx.admission());
        assert_eq!(decoded.census_moment(), Timestamp(35));
        assert_ne!(decoded.census_moment(), decoded.receipt().system_time);
        assert_eq!(decoded.receipt_namespace(), tx.receipt_namespace());
        assert_eq!(decoded.recorded_request(), tx.recorded_request());
        assert!(decoded.metadata().is_empty());
    }

    #[test]
    fn a_record_carried_whole_keeps_its_definitions() {
        let mut metadata = Metadata::default();
        metadata.define(TableRef::new("public", "docs"), BranchTable { erasable: true, ..BranchTable::default() });
        let tx = record(Vec::new(), metadata.clone());
        let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(tx).encode().unwrap()).unwrap();
        assert_eq!(decoded.metadata(), &metadata);
    }

    #[test]
    fn a_record_cannot_replace_its_fingerprint_or_receipt_after_the_body() {
        let bytes = TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap();
        let schema = proto::TransactionRecord::decode(bytes.clone()).unwrap();
        assert_eq!(schema.encode_to_vec().as_slice(), bytes.as_ref());
        for extra in [[10, 0], [18, 0]] {
            let mut repeated = bytes.to_vec();
            repeated.extend_from_slice(&extra);
            assert_eq!(TransactionRecord::decode(&repeated).unwrap_err().code,
                crate::errors::INVALID_FAMILY_RECORD);
        }
    }

    #[test]
    fn a_record_without_its_request_or_binding_another_key_is_refused() {
        let unrequested = ResolvedTransact { request: None, ..record(Vec::new(), Metadata::default()) };
        assert_eq!(TransactionRecord::Tx(unrequested).encode().unwrap_err().code.name, "rtdb.tx/record-encoding");

        let mut rekeyed = record(Vec::new(), Metadata::default());
        rekeyed.receipt.key = rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap();
        let bytes = TransactionRecord::Tx(rekeyed).encode().unwrap();
        assert_eq!(TransactionRecord::decode(&bytes).unwrap_err().code.name, "rtdb/invalid-resolved-transaction");

        let mut message = proto::TransactionRecord::decode(TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap()).unwrap();
        message.recorded_request = None;
        assert_eq!(TransactionRecord::decode(&message.encode_to_vec()).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
    }

    #[test]
    fn a_record_whose_list_of_an_erase_got_lost_is_refused() {
        let table = TableRef::new("app", "t");
        let effects = vec![
            Effect::EraseVersions {
                table: table.clone(), id: EntityId::Integer(1), iid: Iid([8; 16]),
                versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(20), version: 0, ordinal: 1 }], ends_visible: true,
                kept_counts: Default::default(),
            },
            Effect::Delete { table, id: EntityId::Integer(2), valid: Interval::ALL, units: [b"unit/removal".to_vec()].into() },
            Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[0xaa; 32]], part: 0, more: true },
        ];
        let read = |lose: fn(&mut proto::effect::Kind)| {
            effects.iter().cloned().map(|sent| {
                let mut wire = effect(&sent);
                lose(wire.kind.as_mut().unwrap());
                effect_of(wire).is_ok()
            }).collect::<Vec<_>>()
        };
        use proto::effect::Kind;
        assert_eq!(read(|_| ()), [true; 3]);
        assert_eq!(read(|kind| match kind {
            Kind::EraseVersions(erase) => erase.versions.clear(),
            Kind::Delete(delete) => delete.units.clear(),
            Kind::FamilyErase(family) => family.units.clear(),
            _ => unreachable!(),
        }), [false; 3]);
        assert_eq!(read(|kind| match kind {
            Kind::EraseVersions(erase) => erase.versions_count = None,
            Kind::Delete(delete) => delete.units_count = None,
            Kind::FamilyErase(family) => family.more = None,
            _ => unreachable!(),
        }), [false; 3]);
    }

    #[test]
    fn a_record_whose_receipt_carries_adapter_evidence_is_refused() {
        let mut message = proto::TransactionRecord::decode(TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap()).unwrap();
        let evidence = Evidence::Refused(Refusal::KeyConflict);
        message.receipt.as_mut().unwrap().adapter = Some(super::evidence(&evidence).unwrap());
        assert_eq!(TransactionRecord::decode(&message.encode_to_vec()).unwrap_err().code.name, "rtdb/invalid-resolved-transaction");
    }

    #[test]
    fn an_ordinary_receipt_round_trips_the_deadline_its_delete_cancelled() {
        let mut stored = record(Vec::new(), Metadata::default()).receipt;
        stored.cancelled_deadlines.push(rtdb_typed::submit::CancelledDeadline {
            address: RowDeadlineAddress { key: Key { table: TableRef::new("app", "t"), bytes: Bytes::from_static(b"gone") }, role: "owner".into() },
            armed: rtdb_history::row_deadline::Armed { at_micros: 7, event_id: uuid::Uuid::from_u128(6) },
        });
        check_owner_writers(&stored);
        stored.cancelled_deadlines.push(rtdb_typed::submit::CancelledDeadline {
            address: RowDeadlineAddress { key: Key { table: TableRef::new("app", "t"), bytes: Bytes::from_static(b"also-gone") }, role: "owner".into() },
            armed: rtdb_history::row_deadline::Armed { at_micros: 8, event_id: uuid::Uuid::from_u128(7) },
        });
        check_owner_writers(&stored);
        assert_eq!(receipt_of(&receipt(&stored).unwrap().encode_to_vec()).unwrap(), stored);
    }

    #[test]
    fn a_receipt_round_trips_its_recorded_adapter_evidence_and_refuses_an_unrecorded_answer() {
        let original = record(Vec::new(), Metadata::default()).receipt;
        let applied = Evidence::Applied {
            head: super::evidence_head(original.timed_cut()),
            branch: Branch::Primary, batch_digest: [3; 32],
            adds: vec![AddResult { mutation_ordinal: 1, effective_delta: -4 }],
            condition_adds: vec![AddResult { mutation_ordinal: 0, effective_delta: 2 }],
            row_deadlines: vec![RowDeadlineEdited {
                mutation_ordinal: 2,
                address: RowDeadlineAddress { key: Key { table: TableRef::new("app", "t"), bytes: Bytes::from_static(b"row") }, role: "expiry".into() },
                armed: Some(rtdb_history::row_deadline::Armed { at_micros: 9, event_id: uuid::Uuid::from_u128(5) }),
                minimum_arm: Some(rtdb_typed::submit::DeadlineMinimumArm::CommitRelative),
            }],
            cancelled: vec![rtdb_typed::submit::RowDeadlineCancelled {
                mutation_ordinal: 1,
                address: RowDeadlineAddress { key: Key { table: TableRef::new("app", "t"), bytes: Bytes::from_static(b"gone") }, role: "owner".into() },
                armed: rtdb_history::row_deadline::Armed { at_micros: 7, event_id: uuid::Uuid::from_u128(6) },
            }],
            erasures: vec![[1; 16]],
            fit_denials: Vec::new(),
            fences: Vec::new(),
        };
        let conditional_denial = Evidence::Applied {
            head: super::evidence_head(original.timed_cut()),
            branch: Branch::Alternative, batch_digest: [4; 32],
            adds: Vec::new(), condition_adds: Vec::new(), row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: Vec::new(),
            fit_denials: vec![rtdb_typed::submit::BoundGroup {
                table: rtdb_typed::model::TableName::new("app", "t").unwrap(),
                index: "ceiling".into(), scope: Vec::new(),
            }],
            fences: Vec::new(),
        };
        for adapter in [
            applied, conditional_denial,
            Evidence::Refused(Refusal::OutsideWindow(rtdb_typed::submit::WindowSide::Early)),
            Evidence::Refused(Refusal::OutsideWindow(rtdb_typed::submit::WindowSide::Late)),
            Evidence::Refused(Refusal::ClockExhausted),
        ] {
            let outcome = match &adapter {
                Evidence::Refused(cause) => Outcome::Refused { error: super::adapter_resolve::recorded_refusal(cause) },
                _ => Outcome::Then,
            };
            let stored = Receipt { outcome, adapter: Some(adapter), ..record(Vec::new(), Metadata::default()).receipt };
            check_owner_writers(&stored);
            let mut contradictory = receipt(&stored).unwrap();
            contradictory.outcome = Some(super::outcome(&Outcome::Otherwise { failed: vec![0] }).unwrap());
            assert!(receipt_of(&contradictory.encode_to_vec()).is_err());
            if matches!(stored.adapter, Some(Evidence::Applied { .. })) {
                let mut changed = stored.clone();
                changed.system_time = Timestamp(31);
                assert!(receipt(&changed).is_err());
            } else {
                let mut changed = stored.clone();
                let Outcome::Refused { error } = &mut changed.outcome else { panic!("expected refusal") };
                error.kind = invalid_record().kind;
                assert!(check_adapter_receipt(&changed).unwrap_err().prior_use_unknown());
                assert!(receipt_writer(&changed, true).is_err());
            }
            assert_eq!(receipt_of(&receipt(&stored).unwrap().encode_to_vec()).unwrap(), stored);
        }
        assert!(evidence(&Evidence::Unrecorded(Refusal::KeyConflict)).is_err(), "an unrecorded refusal is never stored");
    }

    #[test]
    fn a_refusal_that_no_submission_records_has_no_receipt() {
        for cause in [
            Refusal::BasisRetired { guard: 1, floor: LogVersion(4) },
            Refusal::Erased { mutation: 2, unit: b"subject".to_vec() },
            Refusal::GenerationBelowFloor {
                mutation: 2, protection: [8; 32], generation: u64::MAX,
                floor: rtdb_typed::generation_floor::GenerationFloor::Exhausted,
            },
            Refusal::Expired { mutation: 2 },
            Refusal::RowAbsent { mutation: 3 },
            Refusal::IndexBuilding { mutation: 1, coverage: SectionCoverage { held: 2, missing: 1, owners: 2 } }.at(SubmitSite::Alternative),
            Refusal::StageHeld { mutation: 1, owner: b"owner".to_vec() },
            Refusal::UnknownTable { table: rtdb_typed::model::TableName::new("app", "t").unwrap() },
            Refusal::IncompatibleDefinition { mutation: 2, table: rtdb_typed::model::TableName::new("app", "t").unwrap() },
        ] {
            assert_eq!(adapter_refusal_of(adapter_refusal(&cause).unwrap()).unwrap(), cause);
            let clock = super::adapter_resolve::recorded_refusal(&Refusal::ClockExhausted);
            let stored = Receipt {
                outcome: Outcome::Refused { error: clock }, adapter: Some(Evidence::Refused(cause)),
                ..record(Vec::new(), Metadata::default()).receipt
            };
            assert!(check_adapter_receipt(&stored).unwrap_err().prior_use_unknown());
        }
    }

    #[test]
    fn an_erase_by_unit_names_its_units_by_digest() {
        use {rtdb_value::unit_digest::UnitDigest, crate::{erased_units::{marker_id, marker_table}, record_effect::closed_by}};
        let marker = |unit: &[u8]| Effect::Put {
            table: marker_table(), valid: Interval::ALL, cells: StructFields::from([("_id".to_owned(), marker_id(unit).as_value())]),
        };
        let erase = record(vec![marker(b"a"), marker(b"b")], Metadata::default());
        assert_eq!(closed_by(erase.effects()), vec![UnitDigest::of(b"a"), UnitDigest::of(b"b")]);

        let docs = Effect::Put {
            table: TableRef::new("public", "docs"), valid: Interval::ALL, cells: StructFields::from([("_id".to_owned(), Value::I64(1))]),
        };
        let write = record(vec![docs], Metadata::default());
        assert!(closed_by(write.effects()).is_empty());
    }

    /// SHARD-v2 R44: a kept count's event round-trips with its expiry evidence, and an event whose carried identity is not the
    /// digest of the event it names (a forged or tampered field) is refused before it reaches any settle-once ledger.
    #[test]
    fn a_kept_event_round_trips_and_a_forged_identity_is_refused() {
        let table = TableRef::new("app", "rows");
        let key = rtdb_value::place::row_key(b"eu", b"r1");
        let event = rtdb_index::kept_total::KeptEvent {
            database: [7; 16], ended_at: 3, owner: 1, table: table.clone(), generation: 2, projection: [4; 32], place: b"eu".to_vec(),
            version: rtdb_index::projection::VersionId { iid: [6; 16], system_from: 20, version: 0, ordinal: 1 }, deadline: Some(90),
        };
        let mut group = rtdb_value::index_key::ordered_place(b"eu");
        assert!(rtdb_value::index_key::ordered_field(&rtdb_value::index_key::FieldValue::Int64(8), &mut group));
        let group = rtdb_index::kept_total::KeptGroup::new(group, vec![-9]).unwrap();
        let erase = Effect::EraseVersions {
            table: table.clone(), id: EntityId::Binary(key), iid: Iid([6; 16]),
            versions: vec![rtdb_fold_core::erasure::EraseMark { time: Timestamp(20), version: 0, ordinal: 1 }], ends_visible: true,
            kept_counts: std::collections::BTreeSet::from([crate::record_effect::KeptCount {
                index: "total".into(), projection: [4; 32], event: Some(event.clone()), group: Some(group),
            }]),
        };
        assert_eq!(effect_of(effect(&erase)).unwrap(), erase);

        let mut missing_source = effect(&erase);
        let Some(proto::effect::Kind::EraseVersions(carried)) = missing_source.kind.as_mut() else { panic!("an erase by versions") };
        carried.kept_counts[0].event = None;
        assert!(effect_of(missing_source).is_err());

        let mut forged = effect(&erase);
        let Some(proto::effect::Kind::EraseVersions(carried)) = forged.kind.as_mut() else { panic!("an erase by versions") };
        carried.kept_counts[0].event.as_mut().unwrap().generation = 3;
        let refused = effect_of(forged).unwrap_err();
        assert_eq!(refused.code, crate::errors::KEPT_EVENT_FORGED);
    }



    #[test]
    fn a_carried_payload_with_retired_routed_receipts_refuses_before_replay() {
        use rtdb_fold_persisted::sections::{RowAddress, RowAddresses};
        use rtdb_value::schema::Schema;

        let mut payload = TransactionRecord::Tx(record(Vec::new(), Metadata::default())).carried_payload().unwrap();
        let TransactionRecord::Tx(plain) = TransactionRecord::from_carried(payload.as_ref()).unwrap();
        assert!(plain.row_addresses().is_none());

        let address = |cell| RowAddress { table: rtdb_value::id::TableRef::new("public", "docs"), cell, owner: 1, governed: false };
        let addresses = RowAddresses::from_writer([7; 16], rtdb_value::coord::Version(3), vec![
            (address(rtdb_value::cell::Cell::At(1)), [1; 32]), (address(rtdb_value::cell::Cell::At(2)), [2; 32]),
        ]).unwrap();
        let mut record = proto::TransactionRecord::decode(payload.payload.as_slice()).unwrap();
        record.row_addresses = Some(proto::OwnerSection {
            family: Some(RowAddresses::NAME.to_owned()),
            schema: Some(RowAddresses::ID.0.to_vec()),
            body: Some(addresses.encode().unwrap()),
        });
        payload.payload = record.encode_to_vec();
        let refused = TransactionRecord::from_carried(payload.as_ref()).err().unwrap();
        assert_eq!(refused.code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
    }
}

#[cfg(test)]
mod retired_wire {
    use super::*;

    #[test]
    fn a_frozen_placed_effect_is_refused_before_replay() {
        let wire = proto::TransactionRecord {
            effects: vec![proto::Effect { kind: Some(proto::effect::Kind::Anchor(Default::default())) }],
            ..Default::default()
        };
        let refused = TransactionRecord::decode(
            &wire.encode_to_vec(),
        ).err().unwrap();
        assert_eq!(refused.code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
    }

    #[test]
    fn retired_anchor_and_hold_receipt_namespaces_are_refused_without_placed_effects() {
        for namespace in [crate::anchors::anchor_namespace(), crate::hold_copies::hold_copy_namespace()] {
            let wire = proto::TransactionRecord {
                receipt_namespace: Some(namespace.to_vec()),
                ..Default::default()
            };
            let refusal = TransactionRecord::decode(
                &wire.encode_to_vec(),
            ).err().unwrap();
            assert_eq!(refusal.code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        }
    }
}
