use crate::{
    external_source::{SourceWrite, source_not_running},
    request::{SourceRetry, SourceStep},
};
use rtdb_fold_persisted::meta::source_rebound;

use super::*;

const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.source-step.v1\0";

#[derive(Serialize, Deserialize)]
struct SourceAdmission {
    key: Vec<u8>,
    fingerprint: [u8; 32],
}

pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let source_namespace = Some(crate::request::receipt_namespace());
    let payload = tx.request.as_ref().and_then(|request| request.as_bytes().strip_prefix(ADMISSION_DOMAIN))
        .ok_or_else(invalid_record)?;
    let admitted: SourceAdmission = encoding::decode(payload).map_err(|_| invalid_record())?;
    if tx.receipt_namespace != source_namespace || tx.receipt.key != admitted.key
        || tx.fingerprint != admitted.fingerprint || tx.before.is_some() || tx.timed_store.is_some()
        || tx.receipt.decision_clock.is_some() || tx.workload.is_some() || tx.workload_digest.is_some()
        || tx.receipt.erasure.is_some() || tx.receipt.store_reading.is_some() || tx.adapter_frame.is_some()
        || tx.admitted_at > tx.receipt.system_time
    {
        return Err(invalid_record());
    }
    Ok(())
}

pub(in crate::transact) fn decide_source(
    view: &View<'_>, step: &SourceStep, retry: &SourceRetry, frame: Frame, now: Timestamp,
) -> Result<Decision> {
    if let Some(receipt) = retry_receipt(view, retry)? {
        return Ok(Decision::Answer(receipt));
    }
    view.settlement.require_ready()?;
    let position = frame.position.0;
    let time = frame.time.ok_or_else(invalid_record)?.map_err(crate::system_time::time_refusal)?;
    let commit_ts = frame.commit_ts.ok_or_else(invalid_record)?;
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: time };
    let (outcome, effects) = match effects(view, step, cut, &retry.key.key) {
        Ok(effects) => (Outcome::Then, effects),
        Err(error) if error.code == db_writer::NEED_READS => return Err(error),
        Err(error) if error.is_caller_error() => (Outcome::Refused { error }, Vec::new()),
        Err(error) => return Err(error),
    };
    let receipt = Receipt {
        key: retry.key.key.clone(), basis: cut.basis, system_time: cut.system_time,
        outcome, replayed: false, erasure: None, decision_clock: None, store_reading: None, adapter: None,
    };
    let admission = SourceAdmission { key: retry.key.key.clone(), fingerprint: retry.fingerprint };
    let encoded = encoding::encode(&admission)
        .map_err(|error| Anomaly::fault("rtdb/transaction-encoding", error.to_string()))?;
    let request = CanonicalRequest([ADMISSION_DOMAIN, &encoded].concat());
    let tx = ResolvedTransact {
        fingerprint: retry.fingerprint, receipt, effects, before: None, receipt_namespace: retry.key.namespace,
        admitted_at: now, commit_ts, workload: None, workload_digest: None, request: Some(request), timed_store: None,
        adapter_frame: None, receipt_elsewhere: false,
    };
    Ok(Decision::Append { position, tx, cut })
}

pub(in crate::transact) fn retry_receipt(view: &View<'_>, retry: &SourceRetry) -> Result<Option<Receipt>> {
    let Some(stored) = view.receipt(retry.key.namespace, &retry.key.key)? else { return Ok(None); };
    stored.require_comparable_body()?;
    if stored.fingerprint != retry.fingerprint {
        return Err(conflicting_key());
    }
    Ok(Some(replay(&stored.receipt)))
}

fn effects(view: &View<'_>, step: &SourceStep, cut: Cut, key: &[u8]) -> Result<Vec<Effect>> {
    let mut candidate = Candidate::new(view, cut, None)?;
    let effect = match step {
        SourceStep::Bind { binding, cursor, .. } =>
            FoldMetaEffect::BindSource { binding: binding.clone(), cursor: cursor.clone() },
        SourceStep::Unbind { .. } => FoldMetaEffect::UnbindSource,
        SourceStep::Restart { bound_at, snapshot_until } => {
            let running = view.meta().running_source().ok_or_else(source_not_running)?;
            if running.bound_at != *bound_at {
                return Err(source_rebound());
            }
            let binding = rtdb_format::source::SourceBinding { snapshot_until: snapshot_until.clone(), ..running.clone() };
            FoldMetaEffect::BindSource { binding, cursor: None }
        }
        SourceStep::Ingest(ingest) => {
            let writes = ingest.rows.iter().map(ingest_op).collect::<Result<Vec<_>>>()?;
            candidate.execute(&writes, key)?;
            candidate.check_constraints()?;
            FoldMetaEffect::AdvanceSource {
                bound_at: ingest.bound_at, end: ingest.end.clone(), reinstated: ingest.reinstated.clone(),
            }
        }
    };
    candidate.push_meta(effect)?;
    Ok(candidate.into_effects())
}

fn ingest_op(write: &SourceWrite) -> Result<Op> {
    fn valid(from: Timestamp, to: Option<Timestamp>) -> Result<Option<ValidTime>> {
        Ok(Some(ValidTime::Literal(Interval::new(from, to.unwrap_or(Timestamp::MAX))?)))
    }
    Ok(match write {
        SourceWrite::Put { table, id, doc, valid_from, valid_to } => Op::Put {
            table: table.clone(),
            rows: vec![Row {
                id: id.clone(), valid: valid(*valid_from, *valid_to)?, custody_group: None,
                protected_columns: Vec::new(), custody_payload: None,
                cells: doc.iter().map(|(name, value)| (name.to_owned(), Cell::Value(value.clone()))).collect(),
            }],
            if_absent: false,
        },
        SourceWrite::Delete { table, id, valid_from, valid_to } => Op::Delete {
            table: table.clone(), ids: vec![id.clone()], valid: valid(*valid_from, *valid_to)?,
        },
    })
}
