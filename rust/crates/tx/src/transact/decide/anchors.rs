//! Decides a change of the anchor table (SHARD-v2 §5.1 K4, R56, [`crate::anchors::AnchorCommit`]) over each unit's anchor
//! read at the decision's predecessor, and records it as an ordinary transaction of [`Effect::Anchor`]s, which each anchor's
//! owner keeps and folds.

use prost::Message as _;
use rtdb_fold_persisted::history::{AnchorAttempt, AnchorChange, AnchorRefusal, UnitAnchor, path_refusal};
use rtdb_value::unit_digest::UnitAnchorKey;

use crate::{anchors::{AnchorCommit, StageBindingLocation, StageBindings, anchor_namespace}, family::proto};

use super::*;

const ADMISSION_DOMAIN: &[u8] = b"\xffrtdb.anchor-commit.v1\0";
const INSTALL_DOMAIN: &[u8] = b"\xffrtdb.stage-install.v1\0";

/// Checks a record of the anchor namespace as its decision made it: its key is its fingerprint, it carries the key alone as its
/// request, no metadata and no erasure, and only anchor changes.
pub(in crate::transact) fn validate_admission(tx: &ResolvedTransact) -> Result<()> {
    let request = tx.request.as_ref().ok_or_else(invalid_record)?.as_bytes();
    let (payload, install) = match request.strip_prefix(INSTALL_DOMAIN) {
        Some(payload) => (payload, true),
        None => (request.strip_prefix(ADMISSION_DOMAIN).ok_or_else(invalid_record)?, false),
    };
    let key = proto::RequestKey::decode(payload).map_err(|_| invalid_record())?.key;
    let mut metadata = tx.metadata.clone();
    if install {
        metadata.set_staging(None);
        if !tx.effects.is_empty() { return Err(invalid_record()); }
    }
    if key.as_deref() != Some(tx.receipt.key.as_slice()) || tx.receipt.key.as_slice() != tx.fingerprint.as_slice()
        || tx.adapter_frame.is_some() || tx.receipt.erasure.is_some() || tx.admitted_at > tx.receipt.system_time
        || !metadata.is_empty() || !matches!(tx.receipt.outcome, Outcome::Then)
        || !tx.effects.iter().all(|effect| matches!(effect, Effect::Anchor { .. } | Effect::Marker { .. }))
    {
        return Err(invalid_record());
    }
    Ok(())
}

/// Decides `commit` at `frame` (K4): a retry answers the receipt its first decision wrote; otherwise each unit's anchor, read at
/// the predecessor, takes the change it admits.
///
/// - A freeze leaves a closed unit as it is (it erased already), and leaves the same attempt idempotent.
///   A later attempt by the same coordinator may replace its old freeze for the plan.
///   Other standing freezes refuse [`rtdb_fold_persisted::errors::UNIT_ERASING`].
/// - A clear clears only the named attempt's freeze, and only one that stands since before its bound.
/// - A compaction compacts only an uncompacted anchor still closed by the erase whose purge receipt authorized it.
///
/// - The first split's scan registers each (unit, cell) it found in home's files and staged parts, as an attach does
///   ([`registration_effects`]), and records the marker of each at home in the same record.
/// - A Stage's attach registers each (unit, cell) of the part it precedes the same way, each marker at its cell's owner, and
///   refuses a closed unit `Erased` (R37, K3).
///
/// A change that changes no anchor still records its receipt, so its retry answers it.
pub(crate) fn decide_anchors(view: &View<'_>, commit: &AnchorCommit, frame: Frame, now: Timestamp) -> Result<Decision> {
    if let Some(bindings) = commit.stage_bindings() {
        require_stage_bindings_open(view, bindings)?;
    }
    let key = commit.retry();
    if let Some(receipt) = super::router::retry_receipt(view, &key)? { return Ok(Decision::Answer(receipt)); }
    let time = frame.time.ok_or_else(invalid_record)?.map_err(crate::system_time::time_refusal)?;
    let mut effects = Vec::new();
    if let Some(attaches) = commit.attaches() {
        registration_effects(view, attaches, !commit.is_first_split_scan(), &mut effects)?;
    }
    for unit in commit.units().iter().filter(|_| commit.attaches().is_none() && !matches!(commit, AnchorCommit::InstallStage(_))) {
        let anchor = view.reads.anchor(unit)?.unwrap_or_default();
        let change = match commit {
            AnchorCommit::Freeze { plan, attempt, .. } => {
                let digest = unit.digest().0;
                if anchor.closed.is_some() || view.head.snapshot().lineage_erasures().closes_on_member(&digest)
                    || view.meta().shard_placement().is_unit_erased(&digest)
                    || anchor.frozen_under(plan, *attempt)
                {
                    None
                } else {
                    if anchor.erasing.is_some_and(|erasing| erasing.plan != *plan
                        || !erasing.attempt.is_some_and(|old| attempt.supersedes(old)))
                    {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::UNIT_ERASING,
                            "The anchor is frozen under another erase attempt"));
                    }
                    Some(AnchorChange::Erasing { plan: *plan, since_micros: time.0, attempt: AnchorAttempt::Known(*attempt) })
                }
            }
            AnchorCommit::Clear { plan, attempt, before, .. } => anchor.erasing
                .filter(|erasing| erasing.plan == *plan && erasing.attempt == *attempt
                    && erasing.since_micros < before.0 && anchor.closed.is_none())
                .map(|_| AnchorChange::Clear { plan: *plan, attempt: attempt.map_or(AnchorAttempt::Attemptless, AnchorAttempt::Known) }),
            AnchorCommit::Compact { erase, .. } => (anchor.closed == Some(*erase) && !anchor.compacted).then_some(AnchorChange::Compact),
            AnchorCommit::FirstSplitScan { .. } | AnchorCommit::Stage { .. } | AnchorCommit::InstallStage(_) => None,
        };
        if let Some(change) = change {
            effects.push(Effect::Anchor { unit: *unit, change });
        }
    }
    let commit_ts = frame.commit_ts.ok_or_else(invalid_record)?;
    let at = frame.position;
    let fingerprint = key.key.as_slice().try_into().map_err(|_| invalid_record())?;
    let canonical = proto::RequestKey { key: Some(key.key.clone()) }.encode_to_vec();
    let domain = if matches!(commit, AnchorCommit::InstallStage(_)) { INSTALL_DOMAIN } else { ADMISSION_DOMAIN };
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), at.0), system_time: time };
    let receipt = Receipt {
        key: key.key, basis: cut.basis, system_time: time, outcome: Outcome::Then, replayed: false,
        erasure: None, adapter: None, reservation_guard: None, extension: None, cancelled_deadlines: Vec::new(), not_after: None,
    };
    let tx = ResolvedTransact {
        fingerprint, receipt, metadata: Metadata::default(), effects, receipt_namespace: Some(anchor_namespace()),
        admitted_at: now, commit_ts, request: Some(CanonicalRequest([domain, &canonical].concat())),
        adapter_frame: None, escrow_issuer: None, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: None, appended: None,
    };
    Ok(Decision::Append { position: at.0, tx, cut, escrow_bounds: Default::default() })
}

/// The longest anchor path a registration reads: a unit and the ancestors its parent links name.
const MAX_ANCHOR_PATH: usize = 64;

fn anchor_path(view: &View<'_>, key: &UnitAnchorKey) -> Result<Vec<Option<UnitAnchor>>> {
    let anchor = view.reads.anchor(key)?;
    let mut next = anchor.as_ref().and_then(|anchor| anchor.parent);
    let mut path = vec![anchor];
    while let Some(ancestor) = next {
        if path.len() >= MAX_ANCHOR_PATH {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ANCHOR_INVALID, "A unit's anchor path is longer than any attach reads"));
        }
        let anchor = view.reads.anchor(&ancestor)?;
        next = anchor.as_ref().and_then(|anchor| anchor.parent);
        path.push(anchor);
    }
    Ok(path)
}

fn require_stage_bindings_open(view: &View<'_>, bindings: &StageBindings) -> Result<()> {
    let mut closed: Option<StageBindingLocation> = None;
    for (unit, location) in bindings {
        let digest = unit.digest().0;
        let masked = view.head.snapshot().lineage_erasures().closes(&digest) || view.meta().shard_placement().is_unit_erased(&digest);
        if !masked {
            let path = anchor_path(view, unit)?;
            match path_refusal(path.iter().map(Option::as_ref)) {
                Some(AnchorRefusal::Erasing) => return Err(crate::errors::binding_replan()),
                Some(AnchorRefusal::Closed) => {}
                None => continue,
            }
        }
        closed = Some(closed.map_or(*location, |old| old.min(*location)));
    }
    closed.map_or(Ok(()), |location| Err(crate::errors::staged_binding_closed(location)))
}

/// The effects registering `attaches` (SHARD-v2 §5.1 K3, X12): for each (unit, cell) not yet marked at this owner, a marker
/// at the cell and, where the unit's anchor does not name the cell's place yet, its registration, in the one record. A unit whose
/// anchor path holds a closed anchor is skipped, since a closed unit takes no registration and the fingerprint sets remove its
/// rows (K11); one whose path holds a freeze refuses [`rtdb_fold_persisted::errors::UNIT_ERASING`] for the whole step, so a
/// registration never lands under a freeze (K2) and the scan asks again once the erase closed or cleared it. A Stage's attach
/// (`closed_refuses`) refuses a closed path `Erased` instead, naming the unit by digest, as a write's attach refuses it: its part
/// must not land (K2, R37).
fn registration_effects(view: &View<'_>, attaches: &[crate::anchors::Attach], closed_refuses: bool, effects: &mut Vec<Effect>) -> Result<()> {
    use rtdb_fold_persisted::history::registered_place;
    let mut registered = std::collections::BTreeSet::new();
    let mut marked = std::collections::BTreeSet::new();
    for attach in attaches {
        let digest = attach.unit.digest().0;
        if !closed_refuses && (view.head.snapshot().lineage_erasures().closes(&digest)
            || view.meta().shard_placement().is_unit_erased(&digest))
        {
            continue;
        }
        let path = anchor_path(view, &attach.unit)?;
        match path_refusal(path.iter().map(Option::as_ref)) {
            Some(AnchorRefusal::Closed) if closed_refuses => return Err(Anomaly::erased(digest.to_vec())),
            Some(AnchorRefusal::Closed) => continue,
            Some(AnchorRefusal::Erasing) => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::UNIT_ERASING,
                "A unit an erase froze registers no place until the erase closes it or its freeze is cleared")),
            None => {}
        }
        if !marked.insert((attach.unit, attach.cell)) || view.reads.marked(&digest, attach.cell)? {
            continue;
        }
        let place = registered_place(attach.cell);
        if !path[0].as_ref().is_some_and(|anchor| anchor.places.contains(&place)) && registered.insert((attach.unit, place)) {
            effects.push(Effect::Anchor { unit: attach.unit, change: AnchorChange::Register { place } });
        }
        effects.push(Effect::Marker { unit: digest, cell: attach.cell });
    }
    Ok(())
}
