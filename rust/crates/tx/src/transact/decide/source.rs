use prost::Message as _;

use crate::{
    family::proto,
    ingest::{SourceWrite, source_not_running},
    request::{SourceRetry, SourceStep},
};
use rtdb_source_state::register::{SourceSection, rebound as source_rebound};

use super::*;

/// A source step's canonical request is this tag, then its `rtdb.tx.SourceAdmission` message: its receipt key and retry
/// fingerprint. 0xff names wire type 7, which no protobuf key takes, so no client's canonical request begins with it.
const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.source-step.v1\0";

pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let source_namespace = Some(crate::request::receipt_namespace());
    let payload = tx
        .request
        .as_ref()
        .and_then(|request| request.as_bytes().strip_prefix(ADMISSION_DOMAIN))
        .ok_or_else(invalid_record)?;
    let admitted = proto::SourceAdmission::decode(payload).map_err(|_| invalid_record())?;
    if tx.receipt_namespace != source_namespace
        || admitted.key.as_deref() != Some(tx.receipt.key.as_slice())
        || admitted.fingerprint.as_deref() != Some(tx.fingerprint.as_slice())
        || tx.receipt.erasure.is_some()
        || tx.adapter_frame.is_some()
        || tx.admitted_at > tx.receipt.system_time
    {
        return Err(invalid_record());
    }
    Ok(())
}

pub(crate) fn decide_source(
    view: &View<'_>,
    step: &SourceStep,
    retry: &SourceRetry,
    frame: Frame,
    now: Timestamp,
) -> Result<Decision> {
    if let Some(receipt) = retry_receipt(view, retry)? {
        return Ok(Decision::Answer(receipt));
    }
    let position = frame.position.0;
    let time = frame.time.ok_or_else(invalid_record)?.map_err(crate::system_time::time_refusal)?;
    let commit_ts = frame.commit_ts.ok_or_else(invalid_record)?;
    let cut = Cut {
        basis: Basis::new(view.cut.basis.database_id(), position),
        system_time: time,
    };
    let (outcome, Decided { metadata, effects }) = match decided(view, step, cut) {
        Ok(decided) => (Outcome::Then, decided),
        Err(error) if db_writer::needs_reads(&error) => return Err(error),
        Err(error) if error.is_caller_error() => (Outcome::Refused { error }, Decided::default()),
        Err(error) => return Err(error),
    };
    let receipt = Receipt {
        key: retry.key.key.clone(),
        basis: cut.basis,
        system_time: cut.system_time,
        outcome,
        replayed: false,
        erasure: None,
        adapter: None,
        reservation_guard: None, xact_opening: None,
        cancelled_deadlines: Vec::new(),
        not_after: None,
    };
    let encoded = proto::SourceAdmission {
        key: Some(retry.key.key.clone()),
        fingerprint: Some(retry.fingerprint.to_vec()),
    }.encode_to_vec();
    let request = CanonicalRequest([ADMISSION_DOMAIN, &encoded].concat());
    let tx = ResolvedTransact {
        fingerprint: retry.fingerprint,
        receipt,
        metadata,
        effects,
        receipt_namespace: retry.key.namespace,
        admitted_at: now,
        commit_ts,
        request: Some(request),
        adapter_frame: None,
        receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None,
        appended: None,
    };
    Ok(Decision::Append { position, tx, cut })
}

pub(in crate::transact) fn retry_receipt(view: &View<'_>, retry: &SourceRetry) -> Result<Option<Receipt>> {
    let Some(stored) = view.receipt(retry.key.namespace, &retry.key.key)? else {
        return Ok(None);
    };
    stored.require_comparable_body()?;
    if stored.fingerprint != retry.fingerprint {
        return Err(crate::ledger::conflicting_key_with(&stored.receipt));
    }
    Ok(Some(replay(&stored.receipt)))
}

/// The source step `step` decides at `cut`, with the rows an ingest writes: a binding names its owner, which must be the
/// database whose log takes the step, as every later step of the binding is judged against that log's own database.
fn decided(view: &View<'_>, step: &SourceStep, cut: Cut) -> Result<Decided> {
    let mut candidate = Candidate::new(view, cut, None)?;
    let section = match step {
        SourceStep::Bind {
            owner,
            kind,
            settings,
            credential,
            decode_env,
            mapper,
            refusal_policy,
            cursor,
            frontier,
            upstream,
            from_start,
            ..
        } => {
            if *owner != cut.basis.database_id() {
                return Err(rtdb_source_state::register::not_owner());
            }
            SourceSection::Bind {
                kind: *kind,
                settings: settings.clone(),
                credential: credential.clone(),
                decode_env: decode_env.clone(),
                mapper: mapper.clone(),
                refusal_policy: *refusal_policy,
                cursor: cursor.clone(),
                frontier: frontier.clone(),
                upstream: upstream.clone(),
                from_start: *from_start,
            }
        }
        SourceStep::Unbind { .. } => SourceSection::Unbind,
        SourceStep::Restart { bound_at } => {
            let running = view.meta().running_source().ok_or_else(source_not_running)?;
            if running.bound_at != *bound_at {
                return Err(source_rebound());
            }
            // M9 restart: rebinds from-start (unfixed frontier, new lease generation superseding
            // the previous lease into pending_releases).
            SourceSection::Bind {
                kind: running.kind,
                settings: running.settings.clone(),
                credential: running.credential.clone(),
                decode_env: running.decode_env.clone(),
                mapper: running.mapper.clone(),
                refusal_policy: running.refusal_policy,
                cursor: None,
                frontier: None,
                upstream: None,
                from_start: true,
            }
        }
        SourceStep::Halt { bound_at, reason } => SourceSection::Halt {
            bound_at: *bound_at,
            reason: reason.clone(),
        },
        SourceStep::LeaseReleased { generation } => SourceSection::LeaseReleased {
            generation: *generation,
        },
        SourceStep::Ingest(ingest) => {
            let writes = ingest.rows.iter().map(ingest_effect).collect::<Result<Vec<_>>>()?;
            let visibility = rtdb_value::labels::DecisionVisibility::unrestricted();
            candidate.execute(&Effects::rows(writes), &visibility)?;
            candidate.check_constraints(&visibility)?;
            SourceSection::Advance {
                bound_at: ingest.bound_at,
                end: ingest.end.clone(),
                frontier_fixed: ingest.frontier_fixed.clone(),
                reinstated: ingest.reinstated.clone(),
            }
        }
    };
    candidate.step_source(section)?;
    Ok(candidate.into_decided())
}

fn ingest_effect(write: &SourceWrite) -> Result<RowEffect> {
    fn valid(from: Timestamp, to: Option<Timestamp>) -> Result<Option<ValidTime>> {
        Ok(Some(ValidTime::Literal(Interval::new(from, to.unwrap_or(Timestamp::MAX))?)))
    }
    Ok(match write {
        SourceWrite::Put {
            table,
            id,
            doc,
            valid_from,
            valid_to,
        } => RowEffect::Put {
            table: table.clone(),
            rows: vec![Row {
                id: id.clone(),
                valid: valid(*valid_from, *valid_to)?,
                cells: doc
                    .iter()
                    .map(|(name, value)| (name.to_owned(), Cell::Value(value.clone())))
                    .collect(),
            }],
            if_absent: false,
        },
        SourceWrite::Delete {
            table,
            id,
            valid_from,
            valid_to,
        } => RowEffect::Delete {
            table: table.clone(),
            ids: vec![id.clone()],
            valid: valid(*valid_from, *valid_to)?,
        },
    })
}
