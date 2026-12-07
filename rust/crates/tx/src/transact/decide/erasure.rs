//! Pure erasure dispatch bridge between [`crate::decide`] and [`rtdb_reclaim::erase::decide`].

use rtdb_reclaim::erase::{
    decide::{EraseForm, ErasureDecision, ErasureRequest, PendingEraseState, decide_erasure as reclaim_decide},
    receipt::settle_pending,
};
use rtdb_value::coord::Version;

use crate::request::erasure_fingerprint;

use super::*;

const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.erasure-request.v1\0";

#[derive(Serialize, Deserialize)]
struct ErasureAdmission {
    key: Vec<u8>,
    fingerprint: [u8; 32],
}

pub(in crate::transact) fn is_admission(request: &CanonicalRequest) -> bool {
    request.as_bytes().starts_with(ADMISSION_DOMAIN)
}

pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let payload = tx
        .request
        .as_ref()
        .and_then(|request| request.as_bytes().strip_prefix(ADMISSION_DOMAIN))
        .ok_or_else(invalid_record)?;
    let admitted: ErasureAdmission = encoding::decode(payload).map_err(|_| invalid_record())?;
    if tx.receipt_namespace.is_some()
        || tx.receipt.key != admitted.key
        || tx.fingerprint != admitted.fingerprint
        || tx.before.is_some()
        || tx.timed_store.is_some()
        || tx.receipt.decision_clock.is_some()
        || tx.workload.is_some()
        || tx.workload_digest.is_some()
        || tx.receipt.store_reading.is_some()
        || tx.adapter_frame.is_some()
        || tx.admitted_at > tx.receipt.system_time
    {
        return Err(invalid_record());
    }
    Ok(())
}

pub(crate) fn retry_receipt(
    view: &View<'_>,
    request: &ErasureRequest,
    pending_erasure: Option<Basis>,
) -> Result<Option<Receipt>> {
    validate_key(&request.key)?;
    let Some(stored) = view.receipt(None, &request.key)? else {
        return Ok(None);
    };
    stored.require_comparable_body()?;
    let fingerprint = erasure_fingerprint(request)?;
    if stored.workload.is_some()
        || stored.receipt.decision_clock.is_some()
        || stored.fingerprint != fingerprint
    {
        return Err(conflicting_key());
    }
    let mut receipt = stored.receipt;
    let meta = view.meta();
    receipt.erasure = settle_pending(receipt.erasure, receipt.basis, pending_erasure, |at| meta.erase_by(at));
    Ok(Some(replay(&receipt)))
}

pub(crate) fn decide_erasure(
    view: &View<'_>,
    pending_erasure: Option<Basis>,
    request: &ErasureRequest,
    frame: Frame,
    now: Timestamp,
) -> Result<Decision> {
    if let Some(receipt) = retry_receipt(view, request, pending_erasure)? {
        return Ok(Decision::Answer(receipt));
    }
    view.settlement.require_ready()?;
    let position = frame.position.0;
    if position <= view.cut.basis.position() {
        return Err(Anomaly::fault("rtdb/transaction-order", "The append must follow the applied prefix"));
    }
    let time = frame
        .time
        .ok_or_else(invalid_record)?
        .map_err(crate::system_time::time_refusal)?;
    let commit_ts = frame.commit_ts.ok_or_else(invalid_record)?;
    let cut = Cut {
        basis: Basis::new(view.cut.basis.database_id(), position),
        system_time: time,
    };
    let table = request.table();
    let (table_known, table_erasable) = match view.meta().definition(table, view.meta().head().basis) {
        Some(definition) => (true, definition.erasable),
        None if view.head.snapshot.tables().contains(table) => (true, false),
        None => (false, false),
    };
    let state = PendingEraseState {
        pending_erasure: pending_erasure.map(|basis| Version(basis.position())),
        table_known,
        table_erasable,
    };
    let (outcome, effects) = match reclaim_decide(state, request) {
        ErasureDecision::PendingErasure { .. } => {
            return Err(Anomaly::new(
                AnomalyCategory::Busy,
                "rtdb/erasure-pending",
                "An earlier erase is waiting to arm its receipt",
            ));
        }
        ErasureDecision::Refuse(error) => (Outcome::Refused { error }, Vec::new()),
        ErasureDecision::Apply(form) => {
            let op = form_op(&form, request.permit_digest);
            let mut candidate = Candidate::new(view, cut, None)?;
            match candidate
                .execute(std::slice::from_ref(&op), &request.key)
                .and_then(|()| candidate.check_constraints())
            {
                Ok(()) => (Outcome::Then, candidate.into_effects()),
                Err(error) if error.code == db_writer::NEED_READS => return Err(error),
                Err(error) if error.is_caller_error() => (Outcome::Refused { error }, Vec::new()),
                Err(error) => return Err(error),
            }
        }
    };
    let fingerprint = erasure_fingerprint(request)?;
    let receipt = Receipt {
        key: request.key.clone(),
        basis: cut.basis,
        system_time: cut.system_time,
        outcome,
        replayed: false,
        erasure: effects.iter().any(Effect::is_erase).then_some(Erasure::Pending),
        decision_clock: None,
        store_reading: None,
        adapter: None,
    };
    let admission = ErasureAdmission {
        key: request.key.clone(),
        fingerprint,
    };
    let encoded = encoding::encode(&admission)
        .map_err(|error| Anomaly::fault("rtdb/transaction-encoding", error.to_string()))?;
    let canonical = CanonicalRequest([ADMISSION_DOMAIN, &encoded].concat());
    let tx = ResolvedTransact {
        fingerprint,
        receipt,
        effects,
        before: None,
        receipt_namespace: None,
        admitted_at: now,
        commit_ts,
        workload: None,
        workload_digest: None,
        request: Some(canonical),
        timed_store: None,
        adapter_frame: None,
        receipt_elsewhere: false,
    };
    Ok(Decision::Append { position, tx, cut })
}

fn form_op(form: &EraseForm, permit_digest: Option<[u8; 32]>) -> Op {
    match form {
        EraseForm::Entities { table, ids } => Op::Erase {
            table: table.clone(),
            ids: ids.clone(),
            permit_digest,
        },
        EraseForm::Placed { table, rows } => Op::ErasePlaced {
            table: table.clone(),
            rows: rows
                .iter()
                .map(|row| PlacedEntity {
                    id: row.id.clone(),
                    locality: row.locality.clone(),
                })
                .collect(),
            permit_digest,
        },
        EraseForm::Iids { table, iids } => Op::EraseIids {
            table: table.clone(),
            iids: iids.clone(),
        },
        EraseForm::Scope { table } => Op::EraseScope {
            table: table.clone(),
            permit_digest,
        },
    }
}
