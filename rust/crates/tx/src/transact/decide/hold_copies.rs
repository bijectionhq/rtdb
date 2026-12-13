//! Decides a legal hold's pre-copy (§2.10-H.15.7, [`crate::hold_copies::HoldCopyCommit`]): the `sys.held` copies its batch names,
//! each the copy the erase's own decision would write, lowered as a typed put with its index entries, and the registration of
//! its units at its source row's cell. It closes nothing and erases nothing.

use prost::Message as _;

use crate::{family::proto, hold_copies::{HoldCopyCommit, hold_copy_namespace}};

use super::*;

/// A pre-copy's canonical request is this tag, then its `RequestKey`. 0xff names wire type 7, which no protobuf key takes, so
/// no client's canonical request begins with it.
const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.hold-copies.v1\0";

/// The checks a follower makes of a pre-copy's record: its key is its fingerprint, it carries the key alone as its request, no
/// metadata, no erasure and no adapter frame, and only `sys.held` puts with their index entries, their units' registrations and
/// markers, and the tallies those puts move.
pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let payload = tx.request.as_ref().and_then(|request| request.as_bytes().strip_prefix(ADMISSION_DOMAIN))
        .ok_or_else(invalid_record)?;
    let key = proto::RequestKey::decode(payload).map_err(|_| invalid_record())?.key;
    if key.as_deref() != Some(tx.receipt.key.as_slice()) || tx.receipt.key.as_slice() != tx.fingerprint.as_slice()
        || tx.receipt_namespace != Some(hold_copy_namespace())
        || tx.adapter_frame.is_some() || tx.receipt.erasure.is_some() || tx.admitted_at > tx.receipt.system_time
        || !tx.metadata.is_empty() || !matches!(tx.receipt.outcome, Outcome::Then)
        || !tx.effects.iter().all(|effect| match effect {
            Effect::Put { table, .. } => crate::typed::hold_places::is_legal_hold_storage(table),
            Effect::Anchor { change, .. } => matches!(change, rtdb_fold_persisted::history::AnchorChange::Register { .. }),
            Effect::Marker { .. } | Effect::CountGroup { .. } | Effect::CensusIndex { .. } => true,
            _ => false,
        })
    {
        return Err(invalid_record());
    }
    Ok(())
}

/// Decides `commit` at `frame`: a retry answers the receipt its first decision wrote; otherwise every copy of its batch is put
/// at its source row's cell, its units registered there. The run's own freeze admits the registration of a unit it froze (H.19
/// U10): a pre-copy is the run's own write. A batch whose copies the G9 filter all removed still records its receipt.
pub(crate) fn decide_hold_copies(view: &View<'_>, commit: &HoldCopyCommit, frame: Frame, now: Timestamp) -> Result<Decision> {
    let key = commit.retry();
    if let Some(receipt) = super::router::retry_receipt(view, &key)? { return Ok(Decision::Answer(receipt)); }
    let time = frame.time.ok_or_else(invalid_record)?.map_err(crate::system_time::time_refusal)?;
    let commit_ts = frame.commit_ts.ok_or_else(invalid_record)?;
    let at = frame.position;
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), at.0), system_time: time };
    let mut candidate = Candidate::new(view, cut, None)?;
    candidate.admit_own_freeze(commit.plan(), commit.attempt());
    let ops = super::super::adapter_resolve::erasure::hold_copy_ops(view, commit, at.0, time)?;
    candidate.execute_adapter(&ops, &key.key, None)?;
    let Decided { metadata, effects } = candidate.into_decided();
    if !metadata.is_empty() {
        return Err(invalid_record());
    }
    let fingerprint = key.key.as_slice().try_into().map_err(|_| invalid_record())?;
    let canonical = proto::RequestKey { key: Some(key.key.clone()) }.encode_to_vec();
    let receipt = Receipt {
        key: key.key, basis: cut.basis, system_time: time, outcome: Outcome::Then, replayed: false,
        erasure: None, adapter: None, reservation_guard: None, extension: None, cancelled_deadlines: Vec::new(), not_after: None,
    };
    let tx = ResolvedTransact {
        fingerprint, receipt, metadata, effects, receipt_namespace: Some(hold_copy_namespace()),
        admitted_at: now, commit_ts, request: Some(CanonicalRequest([ADMISSION_DOMAIN, &canonical].concat())),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    Ok(Decision::Append { position: at.0, tx, cut, escrow_bounds: Default::default() })
}
