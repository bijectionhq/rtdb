//! A transaction's record and receipt as the tx outcome/retry family's protobuf messages (Pass B §3.3, I04-05).
//!
//! A record's bytes are its `rtdb.tx.TransactionRecord` message, which its entry's `TxBatch` section embeds and a
//! cross-shard share carries whole; a receipt row's body is its `rtdb.tx.StoredReceipt` message. Neither carries a
//! version byte: the family's schema identity is the `TxBatch` section's derived `SchemaId`, which a leader admits
//! through `SchemaAdmitted` before it writes the family.

use prost::Message;
use rtdb_format::log_record::RecordFacts;
use rtdb_value::{coord::{DatabaseId, LogCut, LogId, Version as LogVersion}, id::Iid};

use {
    rtdb_index::lifecycle::{SectionCoverage, StageLease},
    rtdb_typed::submit::{Evidence, Head, Refusal, SubmitSite, WindowSide},
    crate::family::{self, array, cut, cut_of, entity_id, entity_id_of, fields, fields_of, iid_of, index, interval, interval_of, placement, placement_of, proto, required, table_of, table_ref, timestamp_of, typed::{add_result, add_result_of, branch, branch_of, cancelled_deadline, cancelled_deadline_of, row_deadline, row_deadline_cancelled, row_deadline_cancelled_of, row_deadline_of}},
};

use super::*;

impl TransactionRecord {
    /// The record's `rtdb.tx.TransactionRecord` message. An admitted transaction needs its canonical request, and its
    /// receipt carries no adapter evidence: the submit frame the record carries restores it.
    pub fn encode(&self) -> Result<Bytes> {
        let Self::Tx(tx) = self;
        if tx.write_admission.is_some() {
            return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "A committed admission requires its authenticated owner section"));
        }
        encode_tx(tx, true).map(Bytes::from)
    }

    /// The record [`TransactionRecord::encode`] encoded, its adapter evidence restored from the submit frame it carries,
    /// refusing one whose canonical request does not bind its receipt's key and admission time.
    pub fn decode(bytes: &[u8], facts: &dyn RecordFacts) -> Result<Self> {
        let (extension, bytes) = split_extension(bytes, facts)?;
        let message: proto::TransactionRecord = family::decode(bytes)?;
        use proto::effect::Kind;
        if message.text_erase.is_some() || message.row_addresses.is_some()
            || message.receipt_namespace.as_deref() == Some(crate::anchors::anchor_namespace().as_slice())
            || message.receipt_namespace.as_deref() == Some(crate::hold_copies::hold_copy_namespace().as_slice())
            || message.effects.iter().any(|effect| matches!(effect.kind, Some(Kind::Anchor(_) | Kind::Marker(_) | Kind::Closure(_))))
        {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        if message.authority.is_some() {
            return Err(invalid_record());
        }
        let metadata = message.metadata.map(Metadata::of_message).transpose()?.unwrap_or_default();
        let mut receipt = receipt_of(message.receipt)?;
        receipt.extension = extension;
        if receipt.adapter.is_some() {
            return Err(invalid_record());
        }
        if let Some(frame) = &message.adapter_frame {
            let evidence = crate::adapter::SubmitFrame::decode(frame)?.evidence(rtdb_typed::submit::batch_digest(frame));
            receipt.adapter = Some(evidence);
        }
        let dated_units = message.dated_units.into_iter()
            .map(|unit| dated_work::unit_from_message(unit, &receipt)).collect::<Result<_>>()?;
        // One encoding per set: strictly ascending, so every replica's receipt row and fold digest agree.
        if !message.receipt_units.windows(2).all(|pair| pair[0] < pair[1]) {
            return Err(invalid_record());
        }
        let receipt_units = message.receipt_units.into_iter().collect();
        let tx = ResolvedTransact {
            fingerprint: array(required(message.fingerprint, "a record's fingerprint")?, "fingerprint")?,
            receipt,
            metadata,
            dated_units,
            receipt_units,
            effects: message.effects.into_iter().map(effect_of).collect::<Result<_>>()?,
            write_admission: None,
            reaction_retirements: None,
            receipt_namespace: message.receipt_namespace.map(|namespace| array(namespace, "receipt namespace")).transpose()?,
            admitted_at: timestamp_of(message.admitted_at, "a record's admission time")?,
            census_moment: timestamp_of(message.commit_ts, "a record's census moment")?,
            request: Some(CanonicalRequest(required(message.request, "a record's canonical request")?)),
            adapter_frame: message.adapter_frame,
            receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None,
            appended: None,
        };
        tx.validate_admission()?;
        tx.check_unit_mints(tx.dated_units())?;
        Ok(Self::Tx(tx))
    }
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
        if self.receipt_namespace == Some(crate::request::resolution_namespace()) {
            return super::decide::resolve::validate_admission(self);
        }
        if self.receipt_namespace == Some(crate::typed::routers::router_namespace()) {
            return super::decide::router::validate_admission(self);
        }
        if self.receipt_namespace == Some(crate::anchors::anchor_namespace()) {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        if self.receipt_namespace == Some(crate::hold_copies::hold_copy_namespace()) {
            return Err(rtdb_format::log_record::extension_unsupported());
        }
        if let Some(request) = &self.request {
            // The request's key alone: `RequestKey` names `GuardedWrite.key`'s field and skips every other.
            let key = proto::RequestKey::decode(request.payload()?).ok().and_then(|fields| fields.key).ok_or_else(invalid_record)?;
            let time_matches = match &self.adapter_frame {
                Some(bytes) => {
                    let frame = crate::adapter::SubmitFrame::decode(bytes)?;
                    frame.observed() == self.admitted_at && frame.head().time == Some(self.receipt.system_time)
                }
                None => self.admitted_at <= self.receipt.system_time,
            };
            if key.as_slice() != self.receipt.key.as_bytes() || !time_matches {
                return Err(invalid_record());
            }
        }
        Ok(())
    }
}

// A placed Xact share or its receipt may carry this envelope. Zero cannot start a protobuf
// message, so ordinary transactions and the TxBatch schema keep their existing bytes.
const XACT_RECEIPT: &[u8] = b"\0rtdb/xact-receipt/v1\0";

pub(super) fn with_extension(receipt: &Receipt, encoded: Vec<u8>) -> Vec<u8> {
    let Some(extension) = &receipt.extension else { return encoded };
    let mut bytes = XACT_RECEIPT.to_vec();
    bytes.extend(extension);
    bytes.extend(encoded);
    bytes
}

pub(super) fn split_extension<'a>(bytes: &'a [u8], facts: &dyn RecordFacts) -> Result<(Option<Vec<u8>>, &'a [u8])> {
    let Some(bytes) = bytes.strip_prefix(XACT_RECEIPT) else { return Ok((None, bytes)) };
    let end = facts.receipt_extension_len(bytes)?;
    let (extension, body) = bytes.split_at_checked(end).ok_or_else(invalid_record)?;
    Ok((Some(extension.to_vec()), body))
}

/// Encodes `tx` for an entry's `TxBatch` payload without cloning `tx` or `tx.receipt`:
/// owner sections carry metadata, write admission, and reaction retirements outside the batch.
pub(super) fn encode_for_entry(tx: &ResolvedTransact) -> Result<Vec<u8>> {
    encode_tx(tx, false)
}

fn encode_tx(tx: &ResolvedTransact, include_metadata: bool) -> Result<Vec<u8>> {
    let Some(request) = &tx.request else {
        return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "An admitted transaction needs its canonical request"));
    };
    tx.check_unit_mints(tx.dated_units())?;
    let message = proto::TransactionRecord {
        fingerprint: Some(tx.fingerprint.to_vec()),
        receipt: Some(receipt_with_adapter(&tx.receipt, false)?),
        metadata: if include_metadata { tx.metadata.message()? } else { None },
        effects: tx.effects.iter().map(effect).collect(),
        receipt_namespace: tx.receipt_namespace.map(|namespace| namespace.to_vec()),
        admitted_at: Some(tx.admitted_at.0),
        // Field 7 retains its original descriptor name and schema identity.
        commit_ts: Some(tx.census_moment.0),
        request: Some(request.as_bytes().to_vec()),
        adapter_frame: tx.adapter_frame.clone(),
        text_erase: None,
        row_addresses: None,
        authority: None,
        dated_units: tx.dated_units().iter().map(dated_work::unit_message).collect(),
        receipt_units: tx.receipt_units.iter().cloned().collect(),
    };
    Ok(with_extension(&tx.receipt, message.encode_to_vec()))
}

/// `receipt` as the family carries it, its adapter evidence included where it has some.
pub(super) fn receipt(receipt: &Receipt) -> Result<proto::Receipt> {
    receipt_with_adapter(receipt, true)
}

fn receipt_with_adapter(receipt: &Receipt, include_adapter: bool) -> Result<proto::Receipt> {
    Ok(proto::Receipt {
        key: Some(receipt.key.as_bytes().to_vec()),
        basis: Some(cut(receipt.basis)),
        system_time: Some(receipt.system_time.0),
        outcome: Some(outcome(&receipt.outcome)?),
        replayed: Some(receipt.replayed),
        erasure: receipt.erasure.map(|time| time.0),
        adapter: if include_adapter { receipt.adapter.as_ref().map(evidence).transpose()? } else { None },
        cancelled_deadlines: receipt.cancelled_deadlines.iter().map(cancelled_deadline).collect(),
    })
}

/// The receipt [`receipt`] carried.
pub(super) fn receipt_of(receipt: Option<proto::Receipt>) -> Result<Receipt> {
    let receipt = required(receipt, "a receipt")?;
    let basis = cut_of(receipt.basis)?;
    let system_time = timestamp_of(receipt.system_time, "a receipt's system time")?;
    let head = evidence_head(basis, system_time);
    Ok(Receipt {
        key: rtdb_value::retry_identity::RetryIdentity::decode_ledger_bytes(&required(receipt.key, "a receipt's key")?)
            .map_err(|_| crate::errors::invalid_record())?,
        basis,
        system_time,
        outcome: outcome_of(receipt.outcome)?,
        replayed: required(receipt.replayed, "whether a receipt was replayed")?,
        erasure: receipt.erasure.map(Timestamp),
        adapter: receipt.adapter.map(|evidence| evidence_of(evidence, head)).transpose()?,
        reservation_guard: None,
        extension: None, admission: None,
        cancelled_deadlines: receipt.cancelled_deadlines.into_iter().map(cancelled_deadline_of).collect::<Result<_>>()?,
    })
}

const REFUSAL_CODES: &[(proto::RecordedRefusalCode, rtdb_value::error::Code)] = &[
    (proto::RecordedRefusalCode::WindowExpired, crate::errors::WINDOW_EXPIRED),
    (proto::RecordedRefusalCode::KeyExpired, crate::errors::KEY_EXPIRED),
    (proto::RecordedRefusalCode::KeyWindowTooLong, crate::errors::KEY_WINDOW_TOO_LONG),
    (proto::RecordedRefusalCode::InvalidWindow, crate::errors::INVALID_WINDOW),
    (proto::RecordedRefusalCode::InvalidRequirement, crate::errors::INVALID_REQUIREMENT),
    (proto::RecordedRefusalCode::RequirementFailed, crate::errors::REQUIREMENT_FAILED),
    (proto::RecordedRefusalCode::WrittenBasis, crate::errors::WRITTEN_BASIS),
    (proto::RecordedRefusalCode::FeatureRequired, crate::errors::FEATURE_REQUIRED),
    (proto::RecordedRefusalCode::UnknownIndex, crate::errors::UNKNOWN_INDEX),
    (proto::RecordedRefusalCode::UnknownTable, crate::errors::UNKNOWN_TABLE),
    (proto::RecordedRefusalCode::AlreadyPresent, crate::errors::ALREADY_PRESENT),
    (proto::RecordedRefusalCode::ConstraintExists, crate::errors::CONSTRAINT_EXISTS),
    (proto::RecordedRefusalCode::EmptyValidTime, crate::errors::EMPTY_VALID_TIME),
    (proto::RecordedRefusalCode::IndexExists, crate::errors::INDEX_EXISTS),
    (proto::RecordedRefusalCode::IndexInUse, crate::errors::INDEX_IN_USE),
    (proto::RecordedRefusalCode::IndexKey, crate::errors::INDEX_KEY),
    (proto::RecordedRefusalCode::InvalidConstraint, crate::errors::INVALID_CONSTRAINT),
    (proto::RecordedRefusalCode::InvalidIndex, crate::errors::INVALID_INDEX),
    (proto::RecordedRefusalCode::InvalidTable, crate::errors::INVALID_TABLE),
    (proto::RecordedRefusalCode::InvalidTtl, crate::errors::INVALID_TTL),
    (proto::RecordedRefusalCode::InvalidValidTime, crate::errors::INVALID_VALID_TIME),
    (proto::RecordedRefusalCode::LabelledTime, crate::errors::LABELLED_TIME),
    (proto::RecordedRefusalCode::MixedVisibilityLabels, crate::errors::MIXED_VISIBILITY_LABELS),
    (proto::RecordedRefusalCode::SchemaHistory, crate::errors::SCHEMA_HISTORY),
    (proto::RecordedRefusalCode::SystemTable, crate::errors::SYSTEM_TABLE),
    (proto::RecordedRefusalCode::VisibilityColumnRequired, crate::errors::VISIBILITY_COLUMN_REQUIRED),
    (proto::RecordedRefusalCode::VisibilityDeclaration, crate::errors::VISIBILITY_DECLARATION),
    (proto::RecordedRefusalCode::VisibilityLabel, crate::errors::VISIBILITY_LABEL),
    (proto::RecordedRefusalCode::WriteScope, crate::errors::WRITE_SCOPE),
    (proto::RecordedRefusalCode::ClockRefused, crate::errors::CLOCK_REFUSED),
    (proto::RecordedRefusalCode::PlacementImmutable, rtdb_catalog::errors::PLACEMENT_IMMUTABLE),
    (proto::RecordedRefusalCode::PlacementLocality, rtdb_fold_persisted::errors::PLACEMENT_LOCALITY),
    (proto::RecordedRefusalCode::ReservedField, rtdb_fold_persisted::errors::RESERVED_FIELD),
    (proto::RecordedRefusalCode::FencesUnenrolled, rtdb_typed::errors::FENCES_UNENROLLED),
    (proto::RecordedRefusalCode::FencesUnconfirmed, rtdb_typed::errors::FENCES_UNCONFIRMED),
    (proto::RecordedRefusalCode::Fenced, rtdb_typed::errors::FENCED),
    (proto::RecordedRefusalCode::SchemaKey, rtdb_fold_persisted::errors::SCHEMA_KEY),
    (proto::RecordedRefusalCode::SchemaKeyChange, rtdb_fold_persisted::errors::SCHEMA_KEY_CHANGE),
    (proto::RecordedRefusalCode::SchemaType, rtdb_fold_persisted::errors::SCHEMA_TYPE),
    (proto::RecordedRefusalCode::SchemaTypeChange, rtdb_fold_persisted::errors::SCHEMA_TYPE_CHANGE),
    (proto::RecordedRefusalCode::UndeclaredColumn, rtdb_fold_persisted::errors::UNDECLARED_COLUMN),
];

fn encode_refusal(error: &Anomaly) -> Result<proto::RecordedRefusal> {
    let code = REFUSAL_CODES.iter().find(|(_, code)| *code == error.code).map(|(wire, _)| *wire)
        .or_else(|| {
            (error.erased_unit().is_some() && error.code.name == rtdb_value::error::ERASED_UNIT)
                .then_some(proto::RecordedRefusalCode::ErasedUnit)
        })
        .or_else(|| (error.is_caller_error() && error.code == error.kind.code()).then_some(proto::RecordedRefusalCode::Kind));
    let code = code.filter(|_| !error.prior_use_unknown())
        .ok_or_else(|| Anomaly::from_code(crate::errors::RECORD_ENCODING, "Only a definite recorded refusal may enter a receipt"))?;
    let details = serde_json::to_vec(error)
        .map_err(|error| Anomaly::from_code(crate::errors::RECORD_ENCODING, error.to_string()))?;
    Ok(proto::RecordedRefusal { code: Some(code as i32), details: Some(details) })
}

fn decode_refusal(wire: proto::RecordedRefusal) -> Result<Anomaly> {
    let wire_code = proto::RecordedRefusalCode::try_from(required(wire.code, "a recorded refusal's code")?)
        .map_err(|_| invalid_record())?;
    let mut error: Anomaly = serde_json::from_slice(&required(wire.details, "a recorded refusal's details")?)
        .map_err(|_| invalid_record())?;
    if error.prior_use_unknown() {
        return Err(invalid_record());
    }
    if wire_code == proto::RecordedRefusalCode::Kind && error.is_caller_error() {
        return Ok(error);
    }
    if wire_code == proto::RecordedRefusalCode::ErasedUnit && error.erased_unit().is_some() {
        error.code = rtdb_value::error::Code::new(rtdb_value::error::ERASED_UNIT, error.kind.clone());
        return Ok(error);
    }
    let (_, code) = REFUSAL_CODES.iter().find(|(kind, code)| *kind == wire_code && code.kind == error.kind)
        .ok_or_else(invalid_record)?;
    error.code = code.clone();
    Ok(error)
}

pub(super) fn record_plain_refusal(error: &Anomaly) -> Result<Outcome> {
    Ok(Outcome::Refused { error: decode_refusal(encode_refusal(error)?)? })
}

fn outcome(outcome: &Outcome) -> Result<proto::Outcome> {
    use proto::outcome::Kind;
    let kind = match outcome {
        Outcome::Then => Kind::Then(proto::Empty {}),
        Outcome::Otherwise { failed } => Kind::Otherwise(proto::outcome::Otherwise {
            failed: failed.iter().map(|&guard| guard as u64).collect(),
        }),
        Outcome::Refused { error } => Kind::RecordedRefusal(encode_refusal(error)?),
    };
    Ok(proto::Outcome { kind: Some(kind) })
}

fn outcome_of(outcome: Option<proto::Outcome>) -> Result<Outcome> {
    use proto::outcome::Kind;
    Ok(match required(required(outcome, "an outcome")?.kind, "an outcome's kind")? {
        Kind::Then(_) => Outcome::Then,
        Kind::Otherwise(otherwise) => Outcome::Otherwise {
            failed: otherwise.failed.into_iter().map(|guard| index(guard, "failed guard")).collect::<Result<_>>()?,
        },
        Kind::RecordedRefusal(refused) => Outcome::Refused { error: decode_refusal(refused)? },
        Kind::Refused(error) => Outcome::Refused {
            error: serde_json::from_slice(&error).map_err(|error| family::invalid(error.to_string()))?,
        },
    })
}

/// Recorded adapter evidence. A validation and an unrecorded refusal answer at the head and are never stored, and a
/// regressed history is never recorded: each is refused.
fn evidence(evidence: &Evidence) -> Result<proto::AdapterEvidence> {
    use proto::adapter_evidence::Kind;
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
    Ok(proto::AdapterEvidence { kind: Some(kind) })
}

fn evidence_head(basis: rtdb_value::coord::Cut, system_time: Timestamp) -> Head {
    Head {
        cut: LogCut { log: LogId::of(DatabaseId(basis.database_id())), through: LogVersion(basis.position()) },
        time: Some(system_time),
    }
}

fn evidence_of(evidence: proto::AdapterEvidence, head: Head) -> Result<Evidence> {
    use proto::adapter_evidence::Kind;
    Ok(match required(evidence.kind, "adapter evidence's kind")? {
        Kind::Applied(applied) => Evidence::Applied {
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
        },
        Kind::Refused(refusal) => Evidence::Refused(adapter_refusal_of(refusal)?),
    })
}

fn submit_site(site: SubmitSite) -> i32 {
    (match site {
        SubmitSite::Condition => proto::SubmitSite::Condition,
        SubmitSite::Primary => proto::SubmitSite::Primary,
        SubmitSite::Alternative => proto::SubmitSite::Alternative,
    }) as i32
}

fn submit_site_of(site: i32) -> Result<SubmitSite> {
    match proto::SubmitSite::try_from(site) {
        Ok(proto::SubmitSite::Condition) => Ok(SubmitSite::Condition),
        Ok(proto::SubmitSite::Primary) => Ok(SubmitSite::Primary),
        Ok(proto::SubmitSite::Alternative) => Ok(SubmitSite::Alternative),
        _ => Err(family::invalid("A refusal names an invalid submission site")),
    }
}

pub(crate) fn adapter_refusal(refusal: &Refusal) -> Result<proto::AdapterRefusal> {
    use family::typed::table;
    use proto::adapter_refusal::{CapacityExceeded, GuardVersion, IncompatibleDefinition, IndexBuilding, Kind, StageHeld};
    let guard_version = |guard: usize, version: LogVersion| GuardVersion { guard: Some(guard as u64), version: Some(version.0) };
    let (site, cause) = refusal.site_and_cause();
    let kind = match *cause {
        Refusal::OutsideWindow(side) => Kind::OutsideWindow((match side {
            WindowSide::Early => proto::WindowSide::Early,
            WindowSide::Late => proto::WindowSide::Late,
        }) as i32),
        Refusal::NotAfterPredecessor { predecessor } => Kind::NotAfterPredecessor(predecessor.0),
        Refusal::LeadsTooFar => Kind::LeadsTooFar(proto::Empty {}),
        Refusal::ClockExhausted => Kind::ClockExhausted(proto::Empty {}),
        Refusal::BasisRetired { guard, floor } => Kind::BasisRetired(guard_version(guard, floor)),
        Refusal::BasisAfterPredecessor { guard, predecessor } => Kind::BasisAfterPredecessor(guard_version(guard, predecessor)),
        Refusal::AssertFailed { guard } => Kind::AssertFailed(guard as u64),
        Refusal::CounterBound { mutation } => Kind::CounterBound(mutation as u64),
        Refusal::CounterType { mutation } => Kind::CounterType(mutation as u64),
        Refusal::Expired { mutation } => Kind::Expired(mutation as u64),
        Refusal::IndexBuilding { mutation, coverage } => Kind::IndexBuilding(IndexBuilding {
            mutation: Some(mutation as u64), held: Some(coverage.held), missing: Some(coverage.missing), owners: Some(coverage.owners),
        }),
        Refusal::StageHeld { mutation, ref owner } => Kind::StageHeld(StageHeld {
            mutation: Some(mutation as u64), owner: Some(owner.clone()),
        }),
        Refusal::RowDeadline { mutation } => Kind::RowDeadline(mutation as u64),
        Refusal::RowAbsent { mutation } => Kind::RowAbsent(mutation as u64),
        Refusal::UnknownTable { table: ref name } => Kind::UnknownTable(table(name)),
        Refusal::InvalidMutation { mutation } => Kind::InvalidMutation(mutation as u64),
        Refusal::IncompatibleDefinition { mutation, table: ref name } => Kind::IncompatibleDefinition(IncompatibleDefinition {
            mutation: Some(mutation as u64), table: Some(table(name)),
        }),
        Refusal::RetryUnverifiable { position } => Kind::RetryUnverifiable(position.0),
        Refusal::KeyConflict => Kind::KeyConflict(proto::Empty {}),
        Refusal::KeyExpired => Kind::KeyExpired(proto::Empty {}),
        Refusal::InvalidKey => Kind::InvalidKey(proto::Empty {}),
        Refusal::ReservationDeferred { until } => return Err(super::reservation_deferred(until)),
        Refusal::EvidenceUnavailable => Kind::EvidenceUnavailable(proto::Empty {}),
        Refusal::GenerationBelowFloor { mutation, protection, generation, floor } => {
            use rtdb_typed::generation_floor::GenerationFloor;
            Kind::GenerationBelowFloor(proto::adapter_refusal::GenerationBelowFloor {
                mutation: Some(mutation as u64), protection: Some(protection.to_vec()), generation: Some(generation),
                minimum: match floor {
                    GenerationFloor::AtLeast(minimum) => Some(minimum),
                    GenerationFloor::Exhausted => None,
                },
            })
        }
        Refusal::Erased { mutation, ref unit } => Kind::Erased(proto::adapter_refusal::Erased { mutation: Some(mutation as u64), unit: Some(unit.clone()) }),
        Refusal::Fence(cause) => Kind::Fence(family::fences::refusal(cause)),
        Refusal::Duplicate { table: ref name, ref index, mutation } => Kind::Duplicate(proto::adapter_refusal::Duplicate {
            table: Some(table(name)), index: Some(index.clone()), mutation: mutation.map(|ordinal| ordinal as u64),
        }),
        Refusal::CapacityExceeded(ref capacity) => Kind::CapacityExceeded(
            capacity.disclosure.as_ref().map_or_else(CapacityExceeded::default, |disclosure| CapacityExceeded {
                table: Some(table(&disclosure.table)),
                index: Some(disclosure.index.clone()),
                scope: disclosure.scope.iter().map(family::typed::value).collect(),
                full: Some(disclosure.full),
                contributing_mutation_indices: disclosure.contributors.mutations.iter().copied().collect(),
                contributing_condition_add_indices: disclosure.contributors.condition_adds.iter().copied().collect(),
                first_crossing: disclosure.first_crossing.map(|crossing| proto::adapter_refusal::capacity_exceeded::Crossing {
                    mutation_index: crossing.mutation_index,
                    headroom: crossing.headroom,
                    site: submit_site(crossing.site),
                }),
                exact_bound: disclosure.exact_bound,
            }),
        ),
        Refusal::HistoryRegressed { .. } | Refusal::ProtectedRowUnreadable | Refusal::InvalidReadWitness | Refusal::ErasedAggregateField
        | Refusal::BoundUnread { .. } | Refusal::UniqueUnread(_) | Refusal::ScopedHoldersUnread(_) | Refusal::ScopedEvidenceMoved | Refusal::ArmObservationsUnread(_) | Refusal::HoldDestinationsUnread(_)
        | Refusal::ConstraintAboveWriter | Refusal::Reaction(_) | Refusal::IncarnationChanged | Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. }
        | Refusal::Unauthorized | Refusal::Unsupported { .. } | Refusal::BindingClosed { .. } | Refusal::BindingConflict { .. } | Refusal::BindingProposalExpired { .. }
        | Refusal::BindingUnread { .. } | Refusal::BindingParked | Refusal::DescendantBindingUnread { .. } | Refusal::BindingProbeRetired
        | Refusal::UnitIdTooShort => {
            return Err(Anomaly::from_code(crate::errors::RECORD_ENCODING, "An admission refusal is answered without a record"));
        }
        Refusal::At { .. } => return Err(family::invalid("A refusal has more than one submission site")),
    };
    let site = site.map(submit_site);
    Ok(proto::AdapterRefusal { kind: Some(kind), site })
}

pub(crate) fn adapter_refusal_of(refusal: proto::AdapterRefusal) -> Result<Refusal> {
    use family::typed::table_name_of;
    use proto::adapter_refusal::Kind;
    let guard = |version: proto::adapter_refusal::GuardVersion| -> Result<(usize, LogVersion)> {
        Ok((index(required(version.guard, "a refused guard")?, "refused guard")?, LogVersion(required(version.version, "a refused guard's version")?)))
    };
    let cause = match required(refusal.kind, "a refusal's kind")? {
        Kind::OutsideWindow(side) => Refusal::OutsideWindow(match proto::WindowSide::try_from(side) {
            Ok(proto::WindowSide::Early) => WindowSide::Early,
            Ok(proto::WindowSide::Late) => WindowSide::Late,
            Ok(proto::WindowSide::Unspecified) | Err(_) => return Err(family::invalid("A tx outcome record names no window side")),
        }),
        Kind::NotAfterPredecessor(predecessor) => Refusal::NotAfterPredecessor { predecessor: Timestamp(predecessor) },
        Kind::LeadsTooFar(_) => Refusal::LeadsTooFar,
        Kind::ClockExhausted(_) => Refusal::ClockExhausted,
        Kind::BasisRetired(version) => { let (guard, floor) = guard(version)?; Refusal::BasisRetired { guard, floor } }
        Kind::BasisAfterPredecessor(version) => {
            let (guard, predecessor) = guard(version)?;
            Refusal::BasisAfterPredecessor { guard, predecessor }
        }
        Kind::AssertFailed(guard) => Refusal::AssertFailed { guard: index(guard, "failed assertion")? },
        Kind::CounterBound(mutation) => Refusal::CounterBound { mutation: index(mutation, "refused mutation")? },
        Kind::CounterType(mutation) => Refusal::CounterType { mutation: index(mutation, "refused mutation")? },
        Kind::Expired(mutation) => Refusal::Expired { mutation: index(mutation, "refused mutation")? },
        Kind::IndexBuilding(building) => Refusal::IndexBuilding {
            mutation: index(required(building.mutation, "a building index's mutation")?, "refused mutation")?,
            coverage: SectionCoverage {
                held: required(building.held, "held sections")?,
                missing: required(building.missing, "missing sections")?,
                owners: required(building.owners, "section owners")?,
            },
        },
        Kind::StageHeld(held) => {
            let owner = required(held.owner, "a held stage's owner")?;
            if owner.len() > StageLease::MAX_OWNER_BYTES {
                return Err(family::invalid("A held stage's owner exceeds the lease owner limit"));
            }
            Refusal::StageHeld { mutation: index(required(held.mutation, "a held stage's mutation")?, "refused mutation")?, owner }
        }
        Kind::RowDeadline(mutation) => Refusal::RowDeadline { mutation: index(mutation, "refused mutation")? },
        Kind::RowAbsent(mutation) => Refusal::RowAbsent { mutation: index(mutation, "refused mutation")? },
        Kind::UnknownTable(table) => Refusal::UnknownTable { table: table_name_of(Some(table))? },
        Kind::InvalidMutation(mutation) => Refusal::InvalidMutation { mutation: index(mutation, "refused mutation")? },
        Kind::IncompatibleDefinition(incompatible) => Refusal::IncompatibleDefinition {
            mutation: index(required(incompatible.mutation, "an incompatible definition's mutation")?, "refused mutation")?,
            table: table_name_of(incompatible.table)?,
        },
        Kind::RetryUnverifiable(position) => Refusal::RetryUnverifiable { position: LogVersion(position) },
        Kind::KeyConflict(_) => Refusal::KeyConflict,
        Kind::KeyExpired(_) => Refusal::KeyExpired,
        Kind::InvalidKey(_) => Refusal::InvalidKey,
        Kind::Fence(cause) => Refusal::Fence(family::fences::refusal_of(cause)?),
        Kind::EvidenceUnavailable(_) => Refusal::EvidenceUnavailable,
        Kind::Duplicate(duplicate) => Refusal::Duplicate {
            table: table_name_of(duplicate.table)?,
            index: required(duplicate.index, "a duplicate index's name")?,
            mutation: duplicate.mutation.map(|ordinal| index(ordinal, "refused mutation")).transpose()?,
        },
        Kind::CapacityExceeded(capacity) => {
            use rtdb_typed::submit::{BoundContributors, BoundCrossing, Capacity, CapacityDisclosure};
            let disclosure = match capacity.full {
                Some(full) if capacity.contributing_mutation_indices.windows(2).all(|pair| pair[0] < pair[1])
                    && capacity.contributing_condition_add_indices.windows(2).all(|pair| pair[0] < pair[1]) => Some(CapacityDisclosure {
                        table: table_name_of(capacity.table)?,
                        index: required(capacity.index, "a refused bound's index")?,
                        scope: capacity.scope.into_iter().map(|value| family::typed::value_of(Some(value))).collect::<Result<_>>()?,
                        full,
                        exact_bound: capacity.exact_bound,
                        contributors: BoundContributors {
                            mutations: capacity.contributing_mutation_indices.into_iter().collect(),
                            condition_adds: capacity.contributing_condition_add_indices.into_iter().collect(),
                        },
                        first_crossing: capacity.first_crossing.map(|crossing| {
                            Ok::<_, Anomaly>(BoundCrossing {
                                site: submit_site_of(crossing.site)?,
                                mutation_index: crossing.mutation_index,
                                headroom: crossing.headroom,
                            })
                        }).transpose()?,
                    }),
                None if capacity == proto::adapter_refusal::CapacityExceeded::default() => None,
                _ => return Err(family::invalid("Invalid capacity disclosure")),
            };
            Refusal::CapacityExceeded(Box::new(Capacity { disclosure }))
        }
        Kind::GenerationBelowFloor(denied) => Refusal::GenerationBelowFloor {
            mutation: index(required(denied.mutation, "a generation refusal's mutation index")?, "refused mutation")?,
            protection: array(required(denied.protection, "a generation refusal's protection")?, "wrapping protection")?,
            generation: required(denied.generation, "the refused generation")?,
            floor: denied.minimum.map_or(rtdb_typed::generation_floor::GenerationFloor::Exhausted, rtdb_typed::generation_floor::GenerationFloor::AtLeast),
        },
        Kind::Erased(erased) => Refusal::Erased {
            mutation: index(required(erased.mutation, "an erased unit's mutation")?, "refused mutation")?,
            unit: required(erased.unit, "an erased unit")?,
        },
    };
    let site = refusal.site.map(submit_site_of).transpose()?;
    Ok(if let Some(site) = site { cause.at(site) } else { cause })
}

fn iid(iid: &Iid) -> Option<Vec<u8>> { Some(iid.0.to_vec()) }

/// A kept count's event as the family carries it (SHARD-v2 R44): the fields the erase and the count do not give, and its digest.
fn kept_event(event: &rtdb_index::kept_total::KeptEvent) -> proto::effect::erase_versions::kept_count::Event {
    use proto::effect::erase_versions::kept_count::{Event, event::Deadline};
    Event {
        database: event.database.to_vec(), ended_at: event.ended_at, owner: event.owner, generation: event.generation,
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
        database: array(event.database, "kept event database")?, ended_at: event.ended_at, owner: event.owner, table: table.clone(),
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





/// `effect` as the family carries it.
pub(super) fn effect(effect: &Effect) -> proto::Effect {
    use proto::effect::{self as message, Kind};
    let kind = match effect {
        Effect::Put { table, valid, cells } => Kind::Put(message::Put {
            table: Some(table_ref(table)), valid: Some(interval(*valid)), cells: Some(fields(cells)),
        }),
        Effect::Delete { table, id, valid, units } => Kind::Delete(message::Delete {
            table: Some(table_ref(table)), id: Some(entity_id(id)), valid: Some(interval(*valid)), units: family::typed::set(units),
        }),
        Effect::Erase { table, id } => Kind::Erase(message::Erase { table: Some(table_ref(table)), id: Some(entity_id(id)) }),
        Effect::CountGroup { group, count } => Kind::CountGroup(message::CountGroup {
            group: Some(proto::CountedGroup {
                table: Some(table_ref(&group.table)), constraint: Some(group.constraint.clone()), epoch: Some(group.epoch),
                group: Some(group.group.to_vec()),
            }),
            count: count.steps().iter().map(|(time, step)| proto::CountStep { time: Some(time.0), step: Some(*step) }).collect(),
        }),
        Effect::EraseIid { table, id, iid: erased } => Kind::EraseIid(message::EraseIid {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(erased),
        }),
        Effect::EraseVersions { table, id, iid: erased, versions, ends_visible, kept_counts } => Kind::EraseVersions(message::EraseVersions {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(erased),
            versions: versions.iter().map(|mark| proto::EraseMark { time: Some(mark.time.0), ordinal: Some(mark.ordinal), version: Some(mark.version) }).collect(),
            ends_visible: Some(*ends_visible),
            kept_counts: kept_counts.iter().map(|count| message::erase_versions::KeptCount {
                index: Some(count.index.clone()), projection: Some(count.projection.to_vec()),
                event: count.event.as_ref().map(kept_event),
                group: count.group.as_ref().map(family::typed::kept_group),
            }).collect(),
        }),
        Effect::Place { table, placement: class } => Kind::Place(message::Place { table: Some(table_ref(table)), placement: Some(placement(class)) }),
        Effect::DeletePlaced { table, id, iid: placed, valid, units } => Kind::DeletePlaced(message::DeletePlaced {
            table: Some(table_ref(table)), id: Some(entity_id(id)), iid: iid(placed), valid: Some(interval(*valid)), units: family::typed::set(units),
        }),
        Effect::FamilyErase { issuer, position, units } => Kind::FamilyErase(message::FamilyErase {
            issuer: Some(issuer.to_vec()), position: Some(*position), units: units.iter().map(|unit| unit.to_vec()).collect(),
        }),
        Effect::BindingPremise { carrier, point, decision, adopted_from } => Kind::BindingPremise(message::BindingPremise {
            binding_cell: Some(point.cell),
            subject: Some(point.subject.to_vec()),
            unit: Some(decision.unit().bytes()),
            created: Some(matches!(decision, rtdb_typed::erase::binding::BindingDecision::Create(_))),
            carrier_cell: match carrier { rtdb_value::cell::Cell::Home => None, rtdb_value::cell::Cell::At(cell) => Some(*cell) },
            adopted_from: adopted_from.map(|id| id.0.to_vec()),
        }),
        Effect::LineageAttach(attach) => {
            use message::lineage_attach::{LedgerMark, Route};
            use rtdb_typed::erase::binding::AdoptionWitness;

            let (route, basis) = match &attach.witness {
                AdoptionWitness::Birth(basis) => (Route::Birth, basis),
                AdoptionWitness::Probe(basis) => (Route::Probe, basis),
            };
            Kind::LineageAttach(message::LineageAttach {
                unit: Some(attach.unit.bytes()),
                descendant: Some(attach.descendant.0.to_vec()),
                route: route.into(),
                marks: basis.iter().map(|(issuer, mark)| LedgerMark {
                    ledger: Some(issuer.0.to_vec()),
                    partition: Some(0),
                    mark: Some(mark.0),
                }).collect(),
            })
        }
        Effect::FoldExpired { table, place, projection, events } =>
            Kind::FoldedExpiry(family::typed::folded_expiry(table, place, projection, events)),
        Effect::CensusIndex { table, rows } => Kind::CensusIndex(message::CensusIndex {
            table: Some(table_ref(table)),
            rows: rows.iter().map(|(row, slices)| proto::CensusRow {
                iid: iid(row),
                slices: slices.iter().map(|(valid, bytes)| proto::CensusSlice { valid: Some(interval(*valid)), bytes: Some(*bytes) }).collect(),
            }).collect(),
        }),
    };
    proto::Effect { kind: Some(kind) }
}

/// The effect [`effect`] carried.
pub(super) fn effect_of(effect: proto::Effect) -> Result<Effect> {
    use proto::effect::Kind;
    Ok(match required(effect.kind, "an effect's kind")? {
        Kind::Put(put) => Effect::Put { table: table_of(put.table)?, valid: interval_of(put.valid)?, cells: fields_of(put.cells)? },
        Kind::Delete(delete) => Effect::Delete {
            table: table_of(delete.table)?, id: entity_id_of(delete.id)?, valid: interval_of(delete.valid)?, units: family::typed::set_of(delete.units, "a delete's units")?,
        },
        Kind::Erase(erase) => Effect::Erase { table: table_of(erase.table)?, id: entity_id_of(erase.id)? },
        Kind::CountGroup(count) => {
            let group = required(count.group, "a counted group")?;
            Effect::CountGroup {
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
            }
        }
        Kind::EraseIid(erase) => Effect::EraseIid { table: table_of(erase.table)?, id: entity_id_of(erase.id)?, iid: iid_of(erase.iid)? },
        Kind::EraseVersions(erase) => {
            let (table, id, iid) = (table_of(erase.table)?, entity_id_of(erase.id)?, iid_of(erase.iid)?);
            let kept_counts = erase.kept_counts.into_iter().map(|count| {
                let projection = array(required(count.projection, "a kept count's projection")?, "kept count projection")?;
                let event = count.event.map(|event| kept_event_of(event, &table, &id, iid, projection)).transpose()?;
                let group = count.group.map(|group| {
                    let source = event.as_ref().ok_or_else(|| super::db_writer::kept_event_forged("A kept group needs its exact event"))?;
                    family::typed::kept_group_of(group, &source.place)
                }).transpose()?;
                Ok(crate::record_effect::KeptCount { index: required(count.index, "a kept count's index name")?, projection, event, group })
            }).collect::<Result<_>>()?;
            Effect::EraseVersions {
                table, id, iid,
                versions: erase.versions.into_iter().map(|mark| Ok(rtdb_fold_core::erasure::EraseMark {
                    time: timestamp_of(mark.time, "an erased version's time")?, version: required(mark.version, "an erased version's transaction")?, ordinal: required(mark.ordinal, "an erased version's ordinal")?,
                })).collect::<Result<_>>()?,
                ends_visible: required(erase.ends_visible, "whether an erase ends its row's visible version")?,
                kept_counts,
            }
        }
        Kind::Place(place) => Effect::Place { table: table_of(place.table)?, placement: placement_of(place.placement)? },
        Kind::FamilyErase(family) => Effect::FamilyErase {
            issuer: array(required(family.issuer, "a family erase's issuer")?, "family erase issuer")?,
            position: required(family.position, "a family erase's position")?,
            units: family.units.into_iter().map(|unit| array(unit, "family erase unit")).collect::<Result<_>>()?,
        },
        Kind::Anchor(_) | Kind::Marker(_) | Kind::Closure(_) => return Err(rtdb_format::log_record::extension_unsupported()),
        Kind::BindingPremise(premise) => {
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
            Effect::BindingPremise { carrier: premise.carrier_cell.map_or(Cell::Home, Cell::At), point, decision, adopted_from }
        }
        Kind::LineageAttach(attach) => {
            use proto::effect::lineage_attach::Route;
            use rtdb_typed::erase::binding::{AdoptionWitness, BoundUnit, LineageAttach};
            use rtdb_value::coord::{DatabaseId, Version};

            let unit = attach.unit.as_deref().and_then(BoundUnit::from_bytes).ok_or_else(invalid_record)?;
            let descendant = DatabaseId(array(required(attach.descendant, "the attaching descendant")?, "attaching descendant")?);
            let mut basis = std::collections::BTreeMap::new();
            for mark in attach.marks {
                let issuer = DatabaseId(array(required(mark.ledger, "a lineage ledger")?, "lineage ledger")?);
                let through = Version(required(mark.mark, "the lineage mark")?);
                if mark.partition != Some(0) || basis.insert(issuer, through).is_some() {
                    return Err(invalid_record());
                }
            }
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
        Kind::DeletePlaced(delete) => Effect::DeletePlaced {
            table: table_of(delete.table)?, id: entity_id_of(delete.id)?, iid: iid_of(delete.iid)?, valid: interval_of(delete.valid)?, units: family::typed::set_of(delete.units, "a delete's units")?,
        },
        Kind::CensusIndex(census) => Effect::CensusIndex {
            table: table_of(census.table)?,
            rows: census.rows.into_iter().map(|row| Ok((
                iid_of(row.iid)?,
                row.slices.into_iter()
                    .map(|slice| Ok((interval_of(slice.valid)?, required(slice.bytes, "a census slice's bytes")?)))
                    .collect::<Result<_>>()?,
            ))).collect::<Result<_>>()?,
        },
    })
}

#[cfg(test)]
mod tests {
    use rtdb_value::{id::PlacementClass, unit_digest::UnitDigest};

    use super::*;
    use rtdb_typed::submit::{AddResult, Branch, Key, RowDeadlineAddress, RowDeadlineEdited};

    #[test]
    fn every_declared_receipted_refusal_preserves_its_code_and_context() {
        let codes = REFUSAL_CODES.iter().map(|(_, code)| code.clone())
            .chain([rtdb_value::error::ConflictKind::Conflict, rtdb_value::error::ConflictKind::ReactionSourcesRetired]
                .map(|kind| rtdb_value::error::Kind::Conflict(kind).code()));
        for code in codes {
            let error = Anomaly::from_code(code, "a definite refusal").with_context("before", 12.into());
            let original = Outcome::Refused { error: error.clone() };
            let stored = outcome(&original).unwrap();
            assert!(matches!(stored.kind, Some(proto::outcome::Kind::RecordedRefusal(_))));
            assert_eq!(outcome_of(Some(stored)).unwrap(), original);
            assert!(encode_refusal(&error.with_prior_use_unknown()).is_err());
        }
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
        }.canonical_request().unwrap();
        ResolvedTransact {
            fingerprint: [9; 32],
            receipt: Receipt {
                key: test_key(), basis: Basis::new([7; 16], 3), system_time: Timestamp(30),
                outcome: Outcome::Otherwise { failed: vec![0, 2] }, replayed: false, erasure: Some(Timestamp(40)), adapter: None,
                reservation_guard: None, extension: None, admission: None,
                cancelled_deadlines: Vec::new(),
            },
            metadata, effects, receipt_units: Default::default(), dated_units: Vec::new(), receipt_namespace: Some([1; 32]), admitted_at: Timestamp(20), census_moment: Timestamp(30),
            request: Some(request), adapter_frame: None, write_admission: None, receipt_elsewhere: false, reaction_retirements: None, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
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
        use rtdb_format::log_record::AlignedRecordFacts;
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
        let Some(EntryBatch::Application(opened)) = EntryBatch::read(&entry, &AlignedRecordFacts).unwrap() else {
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
        let mutations: [fn(&mut proto::TransactionRecord); 4] = [
            |wire: &mut proto::TransactionRecord| wire.dated_units[0].mint_micros = Some(99),
            |wire: &mut proto::TransactionRecord| wire.dated_units[0].expires_micros = Some(30),
            |wire: &mut proto::TransactionRecord| wire.dated_units[0].unit_digest = vec![3; 32],
            |wire: &mut proto::TransactionRecord| wire.dated_units.push(wire.dated_units[0].clone()),
        ];
        for mutate in mutations {
            let mut wire = proto::TransactionRecord::decode(bytes.as_ref()).unwrap();
            mutate(&mut wire);
            assert!(TransactionRecord::decode(&wire.encode_to_vec(), &AlignedRecordFacts).is_err());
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
        }).unwrap().into_untyped();
        let sections = rtdb_history::Entry::new(batch.sections().iter().cloned().chain([restore]).collect()).unwrap();
        let mut entry = Entry {
            epoch: WriterEpoch(2), record: ContinuingRecord::Beacon, sections,
            witnessed: Vec::new(), fork: None, coordinates: FrameCoordinates::default(),
        };
        let log = SegmentLog::new(uuid::Uuid::from_bytes([7; 16]));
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
            Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[0xaa; 32], [0xbb; 32]] },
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
        let TransactionRecord::Tx(reopened) = TransactionRecord::decode(&bytes, &rtdb_format::log_record::AlignedRecordFacts).unwrap();
        assert_eq!(reopened.effects(), effects.as_slice());

        let mut malformed = effect(&effects[0]);
        let Some(proto::effect::Kind::BindingPremise(premise)) = &mut malformed.kind else { panic!("expected a premise"); };
        premise.binding_cell = Some(point.cell + 1);
        assert!(effect_of(malformed).is_err());
    }

    #[test]
    fn placed_extension_survives_share_and_retained_receipt_encoding() {
        use rtdb_format::log_record::{AlignedRecordFacts, Record, RecordProjection, extension_unsupported};

        const OPENING: &[u8] = &[0xff, 0x02, 0x03];
        struct InstalledFacts;
        impl RecordFacts for InstalledFacts {
            fn require_extension(&self) -> Result<()> {
                Ok(())
            }


            fn project_extension(&self, _: &Record) -> Result<RecordProjection> {
                Err(extension_unsupported())
            }
            fn receipt_extension_len(&self, bytes: &[u8]) -> Result<usize> {
                assert!(bytes.starts_with(OPENING));
                Ok(OPENING.len())
            }
            fn validate_receipt_extension(&self, bytes: &[u8], basis: u64) -> Result<()> {
                if bytes != OPENING || basis != 3 {
                    return Err(invalid_record());
                }
                Ok(())
            }
        }

        let mut tx = record(Vec::new(), Metadata::default());
        let ordinary = TransactionRecord::Tx(tx.clone()).encode().unwrap();
        assert!(!ordinary.starts_with(XACT_RECEIPT));
        tx.receipt.extension = Some(OPENING.to_vec());
        let bytes = TransactionRecord::Tx(tx.clone()).encode().unwrap();
        assert_eq!(&bytes[XACT_RECEIPT.len() + OPENING.len()..], ordinary.as_ref());
        assert_eq!(TransactionRecord::decode(&bytes, &AlignedRecordFacts).unwrap_err().code,
            rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        let TransactionRecord::Tx(replayed) = TransactionRecord::decode(&bytes, &InstalledFacts).unwrap();
        assert_eq!(replayed.receipt.extension, tx.receipt.extension);

        use super::super::receipts::StoredReceipt;
        let mut retained = StoredReceipt::of(tx.receipt.clone(), &tx).unwrap();
        let row = retained.encode().unwrap();
        assert_eq!(StoredReceipt::decode(&row, tx.anchor(), &AlignedRecordFacts).unwrap_err().code,
            rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        assert_eq!(StoredReceipt::decode(&row, tx.anchor(), &InstalledFacts).unwrap().receipt.extension, tx.receipt.extension);
        retained.receipt.basis = Basis::new([7; 16], 4);
        assert_eq!(StoredReceipt::decode(&retained.encode().unwrap(), tx.anchor(), &InstalledFacts).unwrap_err().code, invalid_record().code);
    }

    #[test]
    fn an_aligned_record_round_trips_its_effects_receipt_and_admission() {
        let mut tx = record(every_effect(), Metadata::default());
        tx.census_moment = Timestamp(35);
        let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(tx.clone()).encode().unwrap(), &rtdb_format::log_record::AlignedRecordFacts).unwrap();
        assert_eq!(decoded.effects(), tx.effects());
        assert_eq!(decoded.receipt(), tx.receipt());
        assert_eq!(decoded.admission(), tx.admission());
        assert_eq!(decoded.census_moment(), Timestamp(35));
        assert_ne!(decoded.census_moment(), decoded.receipt().system_time);
        assert_eq!(decoded.receipt_namespace(), tx.receipt_namespace());
        assert_eq!(decoded.canonical_request(), tx.canonical_request());
        assert!(decoded.metadata().is_empty());
    }

    #[test]
    fn a_record_carried_whole_keeps_its_definitions() {
        let mut metadata = Metadata::default();
        metadata.define(TableRef::new("public", "docs"), BranchTable { erasable: true, ..BranchTable::default() });
        let tx = record(Vec::new(), metadata.clone());
        let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&TransactionRecord::Tx(tx).encode().unwrap(), &rtdb_format::log_record::AlignedRecordFacts).unwrap();
        assert_eq!(decoded.metadata(), &metadata);
    }

    #[test]
    fn a_record_without_its_request_or_binding_another_key_is_refused() {
        let unrequested = ResolvedTransact { request: None, ..record(Vec::new(), Metadata::default()) };
        assert_eq!(TransactionRecord::Tx(unrequested).encode().unwrap_err().code.name, "rtdb.tx/record-encoding");

        let mut rekeyed = record(Vec::new(), Metadata::default());
        rekeyed.receipt.key = rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap();
        let bytes = TransactionRecord::Tx(rekeyed).encode().unwrap();
        assert_eq!(TransactionRecord::decode(&bytes, &rtdb_format::log_record::AlignedRecordFacts).unwrap_err().code.name, "rtdb/invalid-resolved-transaction");

        let mut message = proto::TransactionRecord::decode(TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap()).unwrap();
        message.request = None;
        assert_eq!(TransactionRecord::decode(&message.encode_to_vec(), &rtdb_format::log_record::AlignedRecordFacts).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
    }

    #[test]
    fn a_record_whose_receipt_carries_adapter_evidence_is_refused() {
        let mut message = proto::TransactionRecord::decode(TransactionRecord::Tx(record(Vec::new(), Metadata::default())).encode().unwrap()).unwrap();
        let evidence = Evidence::Refused(Refusal::KeyConflict);
        message.receipt.as_mut().unwrap().adapter = Some(super::evidence(&evidence).unwrap());
        assert_eq!(TransactionRecord::decode(&message.encode_to_vec(), &rtdb_format::log_record::AlignedRecordFacts).unwrap_err().code.name, "rtdb/invalid-resolved-transaction");
    }

    #[test]
    fn an_ordinary_receipt_round_trips_the_deadline_its_delete_cancelled() {
        let mut stored = record(Vec::new(), Metadata::default()).receipt;
        stored.cancelled_deadlines.push(rtdb_typed::submit::CancelledDeadline {
            address: RowDeadlineAddress { key: Key { table: TableRef::new("app", "t"), bytes: Bytes::from_static(b"gone") }, role: "owner".into() },
            armed: rtdb_history::row_deadline::Armed { at_micros: 7, event_id: uuid::Uuid::from_u128(6) },
        });
        assert_eq!(receipt_of(Some(receipt(&stored).unwrap())).unwrap(), stored);
    }

    #[test]
    fn a_receipt_round_trips_its_recorded_adapter_evidence_and_refuses_an_unrecorded_answer() {
        let original = record(Vec::new(), Metadata::default()).receipt;
        let applied = Evidence::Applied {
            head: super::evidence_head(original.basis, original.system_time),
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
            head: super::evidence_head(original.basis, original.system_time),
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
            Evidence::Refused(Refusal::BasisRetired { guard: 1, floor: LogVersion(4) }),
            Evidence::Refused(Refusal::Erased { mutation: 2, unit: b"subject".to_vec() }),
            Evidence::Refused(Refusal::GenerationBelowFloor {
                mutation: 2, protection: [8; 32], generation: u64::MAX,
                floor: rtdb_typed::generation_floor::GenerationFloor::Exhausted,
            }),
            Evidence::Refused(Refusal::Expired { mutation: 2 }),
            Evidence::Refused(Refusal::RowAbsent { mutation: 3 }),
            Evidence::Refused(Refusal::IndexBuilding {
                mutation: 1, coverage: SectionCoverage { held: 2, missing: 1, owners: 2 },
            }.at(SubmitSite::Alternative)),
            Evidence::Refused(Refusal::StageHeld { mutation: 1, owner: b"owner".to_vec() }),
            Evidence::Refused(Refusal::UnknownTable { table: rtdb_typed::model::TableName::new("app", "t").unwrap() }),
            Evidence::Refused(Refusal::IncompatibleDefinition {
                mutation: 2, table: rtdb_typed::model::TableName::new("app", "t").unwrap(),
            }),
        ] {
            let stored = Receipt { adapter: Some(adapter), ..record(Vec::new(), Metadata::default()).receipt };
            assert_eq!(receipt_of(Some(receipt(&stored).unwrap())).unwrap(), stored);
        }
        assert!(evidence(&Evidence::Unrecorded(Refusal::KeyConflict)).is_err(), "an unrecorded refusal is never stored");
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
    fn an_encoded_owner_share_with_retired_routed_receipts_refuses_before_replay() {
        use rtdb_fold_persisted::sections::{RowAddress, RowAddresses};
        use rtdb_value::schema::Schema;

        let mut payload = TransactionRecord::Tx(record(Vec::new(), Metadata::default())).carried_payload().unwrap();
        let facts = &rtdb_format::log_record::AlignedRecordFacts;
        let TransactionRecord::Tx(plain) = crate::log_entry::share_transaction(payload.as_ref(), facts).unwrap();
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
        let refused = crate::log_entry::share_transaction(payload.as_ref(), facts).err().unwrap();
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
            &wire.encode_to_vec(), &rtdb_format::log_record::AlignedRecordFacts,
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
                &wire.encode_to_vec(), &rtdb_format::log_record::AlignedRecordFacts,
            ).err().unwrap();
            assert_eq!(refusal.code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        }
    }
}
