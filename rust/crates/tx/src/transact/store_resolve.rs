//! `rtdb.store.v1.Append`, resolved at the ordering point (`dev/doc/ordered-bytes-store.adoc`).
//!
//! Reads and the append window are judged against the writer's unmodified sample, the value
//! recorded as `source_log_time`. SQL system time still follows XTDB's strictly increasing
//! projection. A time outside the window records nothing, so a retry gets a fresh clock
//! judgement.
//!
//! Every other outcome is a receipt under the request's key, so a retry returns the first one: a
//! commit with its stamp `{ micros: time, version: position }`, a conflict, or a write-free
//! append's validation. A validation is recorded at its own position with no effects; that
//! position is the version it validated its reads through.

use rtdb_fold_persisted::meta::FoldMetaView;
use super::candidate::Candidate;
use super::decide::Decision;
use rtdb_value::coord::TimedCut as Cut;
use super::state::View;
use super::*;

/// A Store append at the ordering point: the request and its append, the request's identity, the position it would
/// take with the writer's clock sample `now` there, its timing evidence, and the derive work it may spend.
pub(super) struct StoreResolve<'a> {
    pub(super) request: &'a Transact,
    pub(super) append: &'a StoreAppend,
    pub(super) fingerprint: [u8; 32],
    pub(super) canonical_request: CanonicalRequest,
    pub(super) position: u64,
    /// The time the grant assigned against the database-wide predecessor at the writer's sample (SHARD-v1 §5); `None`
    /// where no grant assigned one.
    pub(super) time: Option<crate::transact::GrantedTime>,
    pub(super) commit_ts: Option<Timestamp>,
    pub(super) now: Timestamp,
    pub(super) timed_store: Option<TimedStoreEvidence>,
    pub(super) derive_work_capacity: u64,
}

pub(super) fn resolve_store(view: &View<'_>, resolve: StoreResolve<'_>, claims: &dyn ClaimVerifier) -> Result<Decision> {
    let StoreResolve { request, append, fingerprint, canonical_request, position, time, commit_ts, now, timed_store, derive_work_capacity } = resolve;
    let meta = view.meta();
    let store = &view.reads.store(meta, view.cut);
    let (guards, writer) = match request.guards.split_last() {
        Some((Guard::StoreWriterGeneration { database_id, fence, generation, claim }, guards)) =>
            (guards, Some((*database_id, *fence, *generation, *claim))),
        Some((Guard::StoreWriter { database_id, fence }, guards)) => (guards, Some((*database_id, *fence, 0, [0; 16]))),
        _ => (request.guards.as_slice(), None),
    };
    let (read_guards, retained_basis) = match guards.split_last() {
        Some((Guard::RetainedStoreBasis { basis }, reads)) => (reads, Some(*basis)),
        _ => (guards, None),
    };
    if !request.otherwise.is_empty() || !request.requires.is_empty() || !request.require.is_empty()
        || request.window != Window::default() || request.custody_request_digest.is_some()
        || !read_guards.iter().all(|guard| matches!(guard, Guard::Unwritten { .. }))
    {
        return Err(store_append_shape());
    }
    meta.require_store_writer(writer)?;
    let generation_writer = writer.is_some_and(|(_, _, generation, _)| generation > 0);
    let close_batch = request.store_close_batch();
    if let Some(closes) = close_batch {
        if !generation_writer || timed_store.is_some() {
            return Err(store_append_shape());
        }
        closes.check()?;
    }
    let epoch_seeds = request.readmission_epoch_seeds();
    if let Some(seeds) = epoch_seeds {
        if writer.is_some() || timed_store.is_some() {
            return Err(store_append_shape());
        }
        seeds.check_append(append, read_guards)?;
    }
    let presence_fold = if address_close::presence_fold::requested(append) {
        if !generation_writer || timed_store.is_some()
            || close_batch.is_some() || epoch_seeds.is_some() || !append.bounds.is_empty()
            || !append.derives.is_empty() || append.alternative.is_some()
        {
            return Err(store_append_shape());
        }
        Some(address_close::presence_fold::Fold::open(&append.writes[0])?)
    } else { None };
    let epoch_backfill = if address_close::backfill::requested(append) {
        if !generation_writer || timed_store.is_some()
            || close_batch.is_some() || epoch_seeds.is_some() || !append.bounds.is_empty()
            || append.alternative.is_some() || append.writes.iter().any(|write| is_contribution_key(&write.key))
        {
            return Err(store_append_shape());
        }
        Some(address_close::backfill::Backfill::open(append)?)
    } else { None };
    let custody_observation = address_close::scan::has_custody_observation(append);
    let settlement = if custody_observation || address_close::settlement::has_settlement(append) {
        let [write] = append.writes.as_slice() else { return Err(store_append_shape()); };
        let Some((original, _, generation, _)) = writer else { return Err(store_append_shape()); };
        if generation == 0 || close_batch.is_some() || epoch_seeds.is_some() || timed_store.is_some()
            || !append.bounds.is_empty() || !append.derives.is_empty() || append.alternative.is_some()
        {
            return Err(store_append_shape());
        }
        if custody_observation {
            address_close::scan::check_custody_observation(write, original, read_guards)?;
            None
        } else {
            Some(address_close::settlement::Settlement::admit(write, original, read_guards, false)?)
        }
    } else { None };
    if append.writes.iter().chain(append.alternative.iter().flat_map(|denial| &denial.writes))
        .any(|write| is_contribution_key(&write.key)) && !generation_writer
    {
        return Err(store_append_shape());
    }
    let Window { not_before, before } = append.window;
    if not_before.zip(before).is_some_and(|(start, end)| start >= end) {
        return Err(Anomaly::incorrect("rtdb.store/empty-window", "The store append's window is empty"));
    }
    let first_ordinary_write = usize::from(presence_fold.is_some() || epoch_backfill.is_some());
    if append.writes[first_ordinary_write..].iter().chain(append.alternative.iter().flat_map(|denial| &denial.writes))
        .any(|write| owns_address_key(&write.key))
        || append.bounds.iter().any(|bound| owns_address_key(&bound.key) || is_contribution_key(&bound.key))
    {
        return Err(Anomaly::incorrect("rtdb.store/address-close-overlap", "An ordinary write overlaps receiver-owned address state"));
    }
    check_placeholders(&append.writes)?;
    address_close::check_contribution_writes(&append.writes)?;
    check_bounds(&append.bounds)?;
    let decoded_derives = check_derives(&append.derives, &append.writes)?;
    let empty_claims = BTreeSet::new();
    let denial_derives = append.alternative.as_ref().map(|denial| {
        let selected_claims = match &denial.check {
            StoreDenialCheck::Claims(claims) if !claims.is_empty() => claims,
            StoreDenialCheck::Bound(ordinal) if *ordinal < append.bounds.len() => &empty_claims,
            StoreDenialCheck::BoundGroup if store_bound_group::valid(&append.bounds) => &empty_claims,
            _ => return Err(store_append_shape()),
        };
        if denial.writes.is_empty() || timed_store.is_some() {
            return Err(store_append_shape());
        }
        check_placeholders(&denial.writes)?;
        address_close::check_contribution_writes(&denial.writes)?;
        if denial.writes.iter().any(address_close::marker::is_epoch_presence) { return Err(store_append_shape()); }
        check_denial_derives(&decoded_derives, selected_claims, &denial.derives, &denial.writes)
    }).transpose()?;
    let head = view.cut;
    let mutates = !append.writes.is_empty() || !append.bounds.is_empty() || !decoded_derives.is_empty()
        || close_batch.is_some() || epoch_seeds.is_some();
    let receipt = |basis: Basis, system_time: Timestamp, outcome: Outcome| Receipt {
        key: request.key.clone(), basis, system_time, outcome, replayed: false, erasure: None, decision_clock: None, store_reading: Some(now), adapter: None,
    };

    let last_sql_time = (head.basis.position() > 0).then_some(head.system_time.0);
    let sample = now;
    let last_reading = meta.last_store_reading().map(|reading| reading.0);
    if last_reading.is_some_and(|last| sample.0 < last) {
        return Err(store_time_order());
    }
    let guard_time = sample;
    if let Some(basis) = retained_basis {
        meta.check_retained_store_basis(basis)?;
    }
    let mut failed = Vec::new();
    for (i, guard) in read_guards.iter().enumerate() {
        if !guard.evaluate(view, guard_time, claims)? { failed.push(i); }
    }

    let clock_verdict = if failed.is_empty() {
        match store_clock::judge_store_clock(
            head.basis.position(), last_reading, sample.0, not_before.map(|t| t.0), before.map(|t| t.0), !mutates,
        ) {
            store_judge::Admitted::Regressed => return Err(store_time_order()),
            store_judge::Admitted::Outside(store_judge::Side::Early) => {
                return Err(Anomaly::new(AnomalyCategory::Busy, STORE_OUTSIDE_EARLY, "The store append's window has not opened")
                    .with_context("retry_after_micros", not_before.unwrap_or(sample).0.saturating_sub(sample.0).into()));
            }
            store_judge::Admitted::Outside(store_judge::Side::Late) => {
                return Err(Anomaly::new(AnomalyCategory::Conflict, STORE_OUTSIDE_LATE, "The store append's window has closed"));
            }
            store_judge::Admitted::Exhausted => {
                return Err(Anomaly::fault("rtdb/transaction-order", "The store version space is exhausted"));
            }
            store_judge::Admitted::Validated(version) => store_apply::ClockVerdict::Validated { version },
            store_judge::Admitted::Committed { micros, version } => store_apply::ClockVerdict::Committed { micros, version },
        }
    } else {
        store_apply::ClockVerdict::Committed { micros: sample.0, version: position }
    };

    let grouped = append.alternative.as_ref().is_some_and(|denial| denial.check == StoreDenialCheck::BoundGroup);
    // Ordinary bounded-counter ops are judged against the store at the ordering point, after
    // read guards and window checks. Concurrent Bounds on one key never conflict.
    let mut failed_bound: Option<usize> = None;
    let mut bound_updates: BTreeMap<Vec<u8>, i64> = BTreeMap::new();
    if !grouped && failed.is_empty() && !append.bounds.is_empty() {
        for (idx, bound) in append.bounds.iter().enumerate() {
            store.require_closure_ready_for_key(&bound.key)?;
            let current = match bound_updates.get(&bound.key) {
                Some(&value) => value,
                None => decode_bound_value(store.store_value(&bound.key)?.as_deref())?,
            };
            match current.checked_add(bound.delta) {
                Some(next) if next >= bound.min && next <= bound.max => {
                    bound_updates.insert(bound.key.clone(), next);
                }
                _ => {
                    failed_bound = Some(idx);
                    break;
                }
            }
        }
    }

    if position <= head.basis.position() {
        return Err(Anomaly::fault("rtdb/transaction-order", "The append must follow the applied prefix"));
    }
    // Derived writes resolve against the prior state after reads, window and bounds are judged
    // and before plain writes (T3). Their unique claims are judged once they all apply, on their
    // filled keys (Bijection T7-4).
    let stamp = StoreStamp { micros: sample.0, version: position };
    let mut failed_claim: Option<usize> = None;
    let mut selected_denial = append.alternative.as_ref().is_some_and(|denial| {
        matches!(&denial.check, StoreDenialCheck::Bound(ordinal) if failed_bound == Some(*ordinal))
    });
    let admitted_backfill_path = if failed.is_empty() && let Some(backfill) = &epoch_backfill {
        Some(backfill.admit(store, &append.writes[1])?)
    } else { None };
    let has_derives = !decoded_derives.is_empty()
        || denial_derives.as_deref().is_some_and(|derives| !derives.is_empty());
    let mut marker_publications = address_close::marker::MarkerPublications::prepare(&append.writes, &decoded_derives);
    let epoch_presence_owners = marker_publications.epoch_presence_owners(&append.writes, &decoded_derives)?;
    let mut epoch_presence_writes = Vec::new();
    let mut derive_work = if has_derives
        && (selected_denial || (mutates && failed.is_empty() && failed_bound.is_none()))
    {
        Some(DeriveWorkBudget::admit_with_capacity(
            decoded_derives.iter().chain(denial_derives.iter().flatten()), derive_work_capacity,
        )?)
    } else {
        None
    };
    let mut derived = if mutates && failed.is_empty() && failed_bound.is_none() {
        if let Some(work) = derive_work.as_mut() {
            store.require_store_claims_ready(&decoded_derives)?;
            let derived = resolve_derives_capturing(store, &decoded_derives, stamp, work,
                &epoch_presence_owners, admitted_backfill_path, &mut epoch_presence_writes,
                |derive, previous, ordinal, emitted| marker_publications.capture(derive, previous, ordinal, emitted, stamp))?;
            let has_selected_claims = matches!(
                append.alternative.as_ref().map(|denial| &denial.check),
                Some(StoreDenialCheck::Claims(_)),
            );
            let selected = |key: &[u8]| append.alternative.as_ref().is_some_and(|denial| {
                matches!(&denial.check, StoreDenialCheck::Claims(claims) if claims.contains(key))
            });
            failed_claim = claim_refused(store, &decoded_derives, &derived, stamp, |key| !selected(key), work)?;
            if failed_claim.is_none() && has_selected_claims {
                selected_denial = claim_refused(store, &decoded_derives, &derived, stamp, selected, work)?.is_some();
            }
            derived
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };
    let mut stamped_group = None;
    if grouped && failed.is_empty() && failed_claim.is_none() {
        // Both plans resolve before the counters are judged; neither a derivation failure nor
        // an ordinary claim observes their state.
        let denial = append.alternative.as_ref().expect("A grouped check has a denial");
        let mut denial_epoch_writes = Vec::new();
        let denial_plan = match derive_work.as_mut() {
            Some(work) => resolve_derives_with_maintenance(
                store, denial_derives.as_deref().expect("A grouped check has a denial plan"), stamp, work,
                &mut denial_epoch_writes,
            )?,
            None => Vec::new(),
        };
        let primary = stamp_writes(&append.writes, stamp)?;
        let alternative = stamp_writes(&denial.writes, stamp)?;
        if close_batch.is_some() {
            let counters: BTreeSet<_> = append.bounds.iter().map(|bound| bound.key.as_slice()).collect();
            let arm_overlaps_group = |ordinary: &[(Vec<u8>, Option<Vec<u8>>)], derived: &[(Vec<u8>, Option<Vec<u8>>)]| {
                ordinary.iter().chain(derived).any(|(key, _)| counters.contains(key.as_slice()))
            };
            if !store_apply::admits_grouped_close_arms(
                arm_overlaps_group(&primary, &derived), arm_overlaps_group(&alternative, &denial_plan),
            ) {
                return Err(Anomaly::incorrect(
                    "rtdb.store/grouped-close-counter", "Both arms of an ordered close must leave its grouped counters to the budget check",
                ));
            }
        }
        let (fits, updates) = store_bound_group::evaluate(&append.bounds, |key| {
            store.require_closure_ready_for_key(key)?;
            decode_bound_value(store.store_value(key)?.as_deref())
        })?;
        selected_denial = !fits;
        if fits {
            bound_updates = updates;
            stamped_group = Some(primary);
        } else {
            derived = denial_plan;
            epoch_presence_writes = denial_epoch_writes;
            stamped_group = Some(alternative);
        }
    } else if !store_apply::should_apply_primary_bounds(selected_denial) {
        epoch_presence_writes.clear();
        if let Some(work) = derive_work.as_mut() {
            derived = resolve_derives_with_maintenance(
                store, denial_derives.as_deref().expect("A selected denial has a plan"), stamp, work,
                &mut epoch_presence_writes,
            )?;
        } else {
            derived.clear();
        }
        bound_updates.clear();
    }
    let apply_decision = store_apply::decide_store_apply(store_apply::StoreApplyInput {
        writer_ok: true,
        first_failed_read: failed.first().copied(),
        clock: clock_verdict,
        head_version: head.basis.position(),
        position,
        mutates,
        failed_bound, failed_claim, selected_denial,
    });
    if timed_store.is_some_and(|timing| !store_apply::timed_store_may_publish(
        matches!(apply_decision, store_apply::StoreApplyDecision::ApplyPrimary { .. }), sample.0, timing.before.0,
    )) {
        return Err(timed_store_refused());
    }
    let system_time = crate::system_time::automatic_time(last_sql_time, sample.0)
        .filter(|&time| time < i64::MAX).map(Timestamp)
        .ok_or_else(|| crate::system_time::time_refusal(crate::system_time::TimeRefusal::Exhausted))?;
    // The grant's time is this rule's: its floor is the sample and its predecessor the database-wide one, which at
    // N = 1 is `last_sql_time` (SHARD-v1 §5). At N > 1 it is at or above this shard's.
    let system_time = match time {
        Some(granted) => granted.map_err(crate::system_time::time_refusal)?,
        None => system_time,
    };
    // A timed Store effect is a before-T write: pending until its terminal, which the writer decides on the `hi` the
    // keepers witnessed at the effect's own append, so its receipt takes the terminal's position.
    let receipt_position = if timed_store.is_some() {
        position.checked_add(1).ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "The timed Store effect has no terminal position"))?
    } else {
        position
    };
    let cut = Cut { basis: Basis::new(head.basis.database_id(), receipt_position), system_time };
    let commit_ts = commit_ts.unwrap_or_else(|| cut.system_time.max(view.meta().census_fold().moment_time()));
    let record_decision = |outcome, effects| Decision::Append {
        position,
        tx: ResolvedTransact {
            fingerprint, receipt: receipt(cut.basis, cut.system_time, outcome), effects,
            before: timed_store.map(|timing| timing.before),
            receipt_namespace: None, admitted_at: sample, commit_ts, workload: None, workload_digest: None,
            request: Some(canonical_request), timed_store, adapter_frame: None, receipt_elsewhere: false,
        },
        cut,
    };
    let (outcome, effects) = match apply_decision {
        store_apply::StoreApplyDecision::RecordConflict { .. } => (Outcome::Otherwise { failed }, Vec::new()),
        store_apply::StoreApplyDecision::RecordBoundRefusal { bound: bound_idx } => {
            let error = Anomaly::new(AnomalyCategory::Conflict, STORE_BOUND, "A store bound check failed")
                .with_context("bound", (bound_idx as u64).into());
            (Outcome::Refused { error }, Vec::new())
        }
        store_apply::StoreApplyDecision::RecordClaimRefusal { derive: derive_idx } => {
            let error = Anomaly::new(AnomalyCategory::Conflict, STORE_CLAIM, "A derive's unique claim counted a second claimant")
                .with_context("derive", (derive_idx as u64).into());
            (Outcome::Refused { error }, Vec::new())
        }
        store_apply::StoreApplyDecision::ApplyPrimary { .. }
        | store_apply::StoreApplyDecision::ApplyDenialAlternative { .. } => {
            let is_denial = matches!(apply_decision, store_apply::StoreApplyDecision::ApplyDenialAlternative { .. });
            let writes = if is_denial {
                &append.alternative.as_ref().expect("A selected denial has writes").writes
            } else {
                &append.writes[first_ordinary_write..]
            };
            let stamped = match stamped_group {
                Some(stamped) => stamped,
                None => stamp_writes(writes, stamp)?,
            };
            if custody_observation && store.store_value(&append.writes[0].key)?.is_some() {
                return Err(store_append_shape());
            }
            if derived.iter().any(|(key, _)| is_contribution_key(key))
                || bound_updates.keys().any(|key| is_contribution_key(key))
                || writes.iter().zip(&stamped).any(|(write, (key, _))| {
                    is_contribution_key(&write.key) != is_contribution_key(key)
                })
            {
                return Err(Anomaly::incorrect("rtdb.store/closure-contribution", "An ordinary effect cannot replace closure inventory"));
            }
            let ordinary_writes = || derived.iter().chain(&stamped).map(|(key, _)| key.as_slice())
                .chain(bound_updates.keys().map(Vec::as_slice));
            if ordinary_writes().any(|key| owns_address_key(key)
                || (!custody_observation && address_close::scan::is_custody_observation_key(key))
                || (settlement.is_none() && address_close::settlement::is_settlement_key(key)))
            {
                return Err(Anomaly::incorrect("rtdb.store/address-close-overlap", "An ordinary write overlaps receiver-owned address state"));
            }
            let address_writes = if store_apply::should_stage_primary_closes(&apply_decision) && let Some(closes) = close_batch {
                match address_close::stage(store, closes, stamp, ordinary_writes())? {
                    address_close::ClosePlan::Writes(writes) => writes,
                    address_close::ClosePlan::ClosedByOwnErasure => {
                        let error = Anomaly::new(AnomalyCategory::Conflict, STORE_CLOSED_BY_OWN_ERASURE,
                            "The ordered close would erase a dependency of this append");
                        return Ok(record_decision(Outcome::Refused { error }, Vec::new()));
                    }
                }
            } else {
                Vec::new()
            };
            let seed_writes = match epoch_seeds {
                Some(seeds) => seeds.stage(store, &stamped)?,
                None => Vec::new(),
            };
            let marker_writes = if is_denial { Vec::new() }
                else { marker_publications.writes(&derived, &stamped, &bound_updates, stamp, head.basis.database_id())? };
            let settlement_writes = settlement.as_ref().map(|settlement| settlement.stage(view))
                .transpose()?.unwrap_or_default();
            let presence_writes = match presence_fold {
                Some(fold) => fold.stage(store, stamp, &stamped)?,
                None => Vec::new(),
            };
            if epoch_backfill.is_some() {
                address_close::backfill::Backfill::binds(&epoch_presence_writes, &derived, &stamped, &append.writes[1])?;
            }
            if !epoch_presence_writes.is_empty() {
                if !generation_writer { return Err(store_append_shape()); }
                let event_owners = address_close::marker::retire_event_owners(store, &stamped, &epoch_presence_writes)?;
                epoch_presence_writes.extend(event_owners);
            }
            let bound_writes = bound_updates.into_iter().map(|(key, next)| (key, Some(next.to_be_bytes().to_vec())));
            let ops = store_ops(derived.into_iter().chain(stamped).chain(bound_writes).chain(address_writes)
                .chain(seed_writes).chain(marker_writes).chain(settlement_writes).chain(presence_writes)
                .chain(epoch_presence_writes));
            let mut then = Candidate::new(view, cut, None)?;
            then.execute(&ops, &request.key)?;
            then.check_constraints()?;
            (if is_denial { Outcome::StoreDenied } else { Outcome::Then }, then.into_effects())
        }
        // A validation: its receipt, and nothing else, at its own position.
        store_apply::StoreApplyDecision::RecordValidation { .. } => (Outcome::Then, Vec::new()),
        _ => return Err(Anomaly::fault("rtdb/transaction-order", "Inconsistent store append resolution")),
    };
    if timed_store.is_some() && effects.is_empty() { return Err(timed_store_refused()); }
    Ok(record_decision(outcome, effects))
}

/// Byte writes as store-table operations. Consecutive puts and deletes keep their order, so a
/// later write of a key wins.
pub(super) fn store_ops(writes: impl IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>) -> Vec<Op> {
    let mut ops: Vec<Op> = Vec::new();
    for (key, value) in writes {
        let id = EntityId::Binary(key);
        match (value, ops.last_mut()) {
            (Some(value), Some(Op::Put { rows, .. })) => rows.push(store_row(id, value)),
            (Some(value), _) => ops.push(Op::Put { table: store_table(), rows: vec![store_row(id, value)], if_absent: false }),
            (None, Some(Op::Delete { ids, .. })) => ids.push(id),
            (None, _) => ops.push(Op::Delete { table: store_table(), ids: vec![id], valid: None }),
        }
    }
    ops
}

/// One store entry: its key as a binary id and its value in the `v` cell.
pub(super) fn store_row(id: EntityId, value: Vec<u8>) -> Row {
    Row {
        id, valid: None,
        cells: StructFields::from_iter([(VALUE_COLUMN.to_owned(), Cell::Value(Value::Binary(value)))]),
        custody_group: None, protected_columns: Vec::new(), custody_payload: None,
    }
}
