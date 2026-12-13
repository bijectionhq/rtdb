//! Order a typed submission against its predecessor and interpret its verdict.

use super::*;

/// An answer that records nothing: a replay, a validation or an unrecorded refusal, at the decision's head.
pub(in crate::transact) fn answer(key: &[u8], cut: Cut, evidence: Evidence) -> Receipt {
    let outcome = match &evidence {
        Evidence::Unrecorded(cause) if matches!(cause.site_and_cause().1, Refusal::IndexBuilding { .. }) =>
            Outcome::Refused { error: index_building() },
        _ => Outcome::Then,
    };
    Receipt {
        key: key.to_vec(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, extension: None, cancelled_deadlines: Vec::new(), not_after: None,
    }
}

pub(in crate::transact) struct AdapterResolve<'a> {
    pub(in crate::transact) request: &'a GuardedWrite,
    pub(in crate::transact) principal: &'a [u8; 32],
    pub(in crate::transact) submit: &'a adapter::Submit,
    pub(in crate::transact) stored: Option<&'a StoredReceipt>,
    pub(in crate::transact) position: u64,
    /// The time the grant of `position` assigned; `None` where no grant assigned one, and the observed time assigns it here.
    pub(in crate::transact) time: Option<GrantedTime>,
    pub(in crate::transact) commit_ts: Option<Timestamp>,
    pub(in crate::transact) witnessed_lower: Option<Timestamp>,
    pub(in crate::transact) now: Timestamp,
    pub(in crate::transact) canonical_request: CanonicalRequest,
    pub(in crate::transact) receipt_retention: std::time::Duration,
    /// Locates a typed row's place name under its table, as a hold's source place is checked (SHARD-v2 R33).
    pub(in crate::transact) typed_places: crate::typed::placer::TypedPlaces,
    /// The shard deciding a single shard's write, which moves no bound row another shard holds (SHARD-v2 R59).
    pub(in crate::transact) single_shard: Option<rtdb_format::log_record::shard::ShardId>,
    pub(in crate::transact) binding_xact: Option<crate::decide::BindingXact<'a>>,
    pub(in crate::transact) counter_epoch: Option<rtdb_value::coord::WriterEpoch>,
    pub(in crate::transact) answer_replays: Option<&'a super::super::answer_replay::AnswerReplays>,
    pub(in crate::transact) committed_fence_head: Option<&'a rtdb_fold_persisted::history::DbHead>,
    pub(in crate::transact) scoped_attempt: Option<rtdb_format::log_record::shard::FreezeAttempt>,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned. A revocation refusal carrying fresh trust rows also records at that position.
pub(in crate::transact) fn resolve_adapter(view: &View<'_>, input: AdapterResolve<'_>) -> Result<Decision> {
    let AdapterResolve { request, principal, submit, stored, position, time, commit_ts, witnessed_lower, now, receipt_retention, typed_places, single_shard, binding_xact, counter_epoch, answer_replays, committed_fence_head, scoped_attempt, .. } = input;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    if let Some(stored) = stored {
        return retry_adapter(view.cut, view.meta(), request, stored, receipt_retention).map(Decision::Answer);
    }
    let trust_edit = adapter.observed_revocations.as_deref()
        .map(|observed| view.meta().principal_revocations().delta(observed))
        .transpose()?.flatten();
    let effective = trust_edit.as_ref()
        .map(|edit| view.meta().with_trust_revocations(edit, Version(position)))
        .transpose()?;
    let revocations = effective.as_ref().unwrap_or_else(|| view.meta()).principal_revocations();
    if revoked_action(revocations, principal, submit, &adapter.fences) {
        if let Some(edit) = trust_edit {
            return record_revoked(view, input, adapter, edit);
        }
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(
            Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized),
        ))));
    }
    let operator_seal = match submit.escrow_operator_action() {
        Some(adapter::Mutation::Fence(rtdb_typed::fence::FenceWrite::OperatorSeal { namespace }))
            if *principal == rtdb_typed::escrow::OPERATOR_PRINCIPAL
                && adapter.visibility.bound_authority() == rtdb_value::labels::BoundAuthority::EscrowOperator
                && adapter.fences.claims.is_empty() =>
        {
            let Some(revocation) = revocations.get(&namespace.0) else {
                return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(
                    Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized),
                ))));
            };
            Some((*namespace, revocation.clone()))
        }
        _ => None,
    };
    request.admit_fresh_escrow_issue()?;
    let escrow_issuer = adapter.escrow_issuer.as_ref().and_then(|opening| opening.authority().term())
        .filter(|term| term.database == view.cut.basis.database_id()
            && counter_epoch.is_some_and(|epoch| term.writer_epoch.get() == epoch.0))
        .map(|term| term.principal);
    let names_wrong_issuer = submit.external_escrow().is_some_and(|order| {
        use rtdb_typed::{escrow::Action, fence::FenceNamespace};

        let request = order.movement().request;
        match request.action {
            Action::Issue { fence, .. } => request.account.issuer != *principal
                || fence.namespace != FenceNamespace::of_principal(*principal),
            Action::SettleCapacity { .. } => request.account.issuer != *principal,
            Action::Redeem { .. } | Action::Release(_) | Action::AbandonCharge(_) => false,
        }
    });
    if request.requires_escrow_issuer() && (escrow_issuer != Some(*principal) || names_wrong_issuer) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(
            Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized),
        ))));
    }
    if view.meta().shard_placement().version() != 0
        && submit.external_escrow().is_some_and(|order| matches!(order.movement().request.action,
            rtdb_typed::escrow::Action::Issue { .. } | rtdb_typed::escrow::Action::Redeem { .. }))
    {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(
            Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Fenced),
        ))));
    }
    let fence_gate = super::super::FenceGate::for_predecessor(view.meta(), adapter.fence_gate);
    if let Err(refusal) = fence_gate.require_incarnation(adapter.fences.expected_incarnation) {
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    if super::fence_refunds::redeem_is_terminal(view, submit, &adapter.fences)? {
        let refusal = Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Fenced);
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    if let Some(fence) = fence_gate.unready(view.meta(), &adapter.fences.claims)? {
        let refusal = Refusal::Fence(rtdb_typed::fence::FenceRefusal::FencesUnenrolled { fence });
        return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
    }
    // A publication settles its staged parts: at its one owner by `publication_settlement`, or, across the owners of a database
    // of shards, by each owner's edit, which the shard runtime judges at that owner and installs in its share (SHARD-v2 R37).
    if adapter.publication_manifest.is_some() && adapter.publication_settlement.is_none() && adapter.owner_settlements.is_none() {
        return Err(invalid_record());
    }
    if let Some(live_until) = adapter.publication_live_until
        && commit_ts.is_none_or(|at| at >= live_until)
    {
        return Err(Anomaly::from_code(
            rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::PublicationMoved).code(),
            "A staged leg is no longer live at the Publish grant",
        ));
    }
    if let Some(settlement) = &adapter.publication_settlement
        && view.meta().staging_root() != &settlement.predecessor
    {
        return Err(Anomaly::from_code(
            rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::Conflict).code(),
            "The staged-publication directory moved during preparation",
        ));
    }
    let visibility = &adapter.visibility;
    if submit.sets_global() && *visibility.read_scope() != rtdb_value::labels::ReaderScope::Unrestricted {
        return Err(Anomaly::from_code(crate::errors::GLOBAL_WRITE_SCOPE, "Setting a named global requires unrestricted database authority"));
    }
    if submit.explicitly_raises_generation_floor() && *visibility.read_scope() != rtdb_value::labels::ReaderScope::Unrestricted {
        let kind = rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied);
        return Err(Anomaly::from_code(kind.code(), "Raising a generation floor requires unrestricted database authority"));
    }
    if submit.all_ops().any(|op| matches!(op, adapter::Mutation::SettleOwnerCounter(_)))
        && (!visibility.is_unrestricted() || adapter.publication_manifest.is_some()
            || adapter.fences.expected_incarnation.is_none())
    {
        return Err(Anomaly::from_code(
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(),
            "Owner counter settlement requires unrestricted authority and the current incarnation",
        ));
    }
    let assign = |previous| match time {
        Some(Ok(granted)) => Ok(granted),
        Some(Err(refusal)) => Err(refusal.into()),
        None => crate::system_time::assign(None, previous, crate::system_time::TimeReq::Observed(now.0))
            .map(Timestamp)
            .map_err(Refusal::from),
    };
    let assigned = assign(head(view).time.map(|time| time.0)).ok();
    let mut predecessor = ViewPredecessor::read(view, request.key.clone(), adapter, assigned, typed_places, answer_replays)?;
    predecessor.escrow_issuer = escrow_issuer;
    predecessor.revocations = revocations.clone();
    let binding_commit = commit_ts.unwrap_or_else(|| {
        assigned.unwrap_or(view.cut.system_time).max(view.meta().census_fold().moment_time())
    });
    // Retirement sets a lower mint bound for proposals. Every create needs the keeper witness.
    predecessor.binding_time = rtdb_typed::erase::binding::BindingTime::new(witnessed_lower,
        adapter.binding_retirement.map(|windows| (binding_commit, windows.w_floor, windows.skew_ceil)));
    predecessor.global_through = Version(position.saturating_sub(1));
    let binding_locator = crate::typed::placer::Locator::new(view.head, typed_places);
    let fingerprint = |submit: &adapter::Submit| crate::adapter::ordered_fingerprint(adapter, submit);
    // A batch whose bounds need rows the judge has not read re-plans at the same view (SHARD-v2 R59): the block, then the parent,
    // then every other block for a reclaim at one cut, each judged over the whole batch again, so a commit-time refusal is the
    // serial one. A row this view cannot reach lies at another shard, whose writer the decision must take part in.
    let folding = *principal == rtdb_typed::submit::SYSTEM_PRINCIPAL
        && matches!(submit.system_move(), Some(rtdb_typed::submit::SystemOrigin::Fold { .. }));
    let resolved = loop {
        match SubmitJudge::judge_at_with_fences(&predecessor, visibility, *principal, submit, now, fingerprint, assign,
            Some(Version(position)), adapter.work.as_ref(), || fence_gate.judge(view.meta(), &adapter.fences.claims)) {
            Err(Refusal::ArmObservationsUnread(branch)) => {
                if let Some(replays) = answer_replays { replays.require_arm(branch)?; }
                predecessor.read_guards(adapter, submit.arm_observations(branch), assigned, answer_replays, BTreeSet::new())?;
                predecessor.observed_arm = Some(branch);
            }
            Err(Refusal::BindingUnread { binding, carrier, branch }) =>
                predecessor.read_unit_binding(&binding, &carrier, &binding_locator, position, assigned.ok_or_else(invalid_record)?,
                    single_shard, binding_xact, submit.selected_ops(branch).ok_or_else(invalid_record)?, visibility)?,
            Err(Refusal::BoundUnread { keys }) => {
                if !predecessor.read_bound_rows(view, keys, folding)? {
                    return Err(Anomaly::from_code(crate::errors::BOUND_ELSEWHERE, "A spend of an escrowed bound needs a row another shard holds"));
                }
            }
            Err(Refusal::UniqueUnread(reads)) => {
                let counts = all_read(reads.into_iter().map(|read| {
                    let table = read.table.table_ref();
                    let generation = view.meta().table(&table).ok_or_else(invalid_record)?.generation;
                    let range = rtdb_fold_persisted::persisted::CountRange::OrderedPrefix {
                        identity: read.projection, generation, prefix: read.prefix.clone(), at: read.time, sliced: read.sliced,
                    };
                    // The placed reader checks the Coverage owners tile the predecessor before adopting the count.
                    let coverage = view.reads.coverage(&table, read.projection, generation);
                    let count = view.reads.count(ReadKey::Count { table: table.clone(), range });
                    if !coverage?.complete() {
                        return Err(rtdb_fold_persisted::index::section_missing(&table));
                    }
                    Ok((read, count?))
                }))?;
                predecessor.unique_counts.extend(counts);
            }
            resolved => break resolved,
        }
    };
    let resolution = match resolved {
        Ok(resolution) => resolution,
        Err(Refusal::DescendantBindingUnread { bindings, branch }) => {
            use rtdb_typed::erase::binding::AdoptionRefusal;

            let descendant = bindings.first().and_then(|binding| binding.intent.descendant()).ok_or_else(invalid_record)?;
            let evidence = predecessor.binding_adoption().ok_or_else(invalid_record)?;
            let pending = submit.selected_ops(branch).ok_or_else(invalid_record)?.iter().filter_map(|op| match op {
                adapter::Mutation::PutBound { bindings, .. } => Some(bindings),
                _ => None,
            }).flatten().filter(|binding| {
                binding.intent.descendant() == Some(descendant)
                    && visibility.admits_write_label(&binding.place)
                    && matches!(evidence.witness(binding, binding.intent.unit(), descendant), Err(AdoptionRefusal::ProbeRequired))
            }).cloned().collect::<BTreeSet<_>>();
            let refusal = Refusal::DescendantBindingUnread { bindings: pending.into_iter().collect(), branch };
            return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Unrecorded(refusal))));
        }
        Err(Refusal::BindingParked) => return Err(crate::errors::binding_replan()),
        Err(Refusal::ProtectedRowUnreadable) => return Err(rtdb_value::labels::ProtectedRowUnreadable.into()),
        Err(refusal) => {
            let reservation_guard = match &refusal {
                Refusal::AssertFailed { guard } => submit.all_guards().nth(*guard).cloned(),
                _ => None,
            };
            let receipt = answer(&request.key, view.cut, Evidence::Unrecorded(refusal));
            return Ok(Decision::Answer(Receipt { reservation_guard, ..receipt }));
        }
    };
    let mut escrow_bounds = BTreeSet::new();
    let mut batch = match resolution {
        Resolution::Replay(_) => return Err(invalid_record()),
        Resolution::Validated { head, branch } if adapter.publication_settlement.is_none() && adapter.owner_settlements.is_none() => {
            return Ok(Decision::Answer(answer(&request.key, view.cut, Evidence::Validated { head, branch, fences: None })));
        }
        Resolution::Validated { head, branch } => SubmitFrame::validated_publication(
            head, Version(position), assigned.ok_or_else(invalid_record)?, now, adapter, branch,
        )?,
        Resolution::Append(batch) => {
            escrow_bounds = escrow_append_bounds(view.meta(), submit, &batch)?;
            let batch = batch.at_log_position(Version(position)).ok_or_else(||
                Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The adapter batch must follow the applied prefix"))?;
            SubmitFrame::from_batch(batch).with_publication_manifest(adapter.publication_manifest)
        }
    };
    let fence_edits = if let BatchOutcome::Writes { branch, .. } = batch.outcome() {
        let selected = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
        let operations = super::super::fences::selected_fence_operations(selected);
        let namespace = rtdb_typed::fence::FenceNamespace::of_principal(*principal);
        let incarnation = view.meta().fence_incarnation();
        if let Some((namespace, _)) = &operator_seal {
            let edits = rtdb_fold_persisted::history::FenceEdits::new(*namespace, incarnation, operations)
                .ok_or_else(invalid_record)?;
            let folded = edits.fold(view.meta().fence_floors(), Version(position))?;
            Some((edits, folded))
        } else {
            super::super::fences::prepare_fence_edits(view.meta(), namespace, incarnation, operations,
                adapter.fence_admission.as_ref(), Version(position))?
        }
    } else {
        None
    };
    let fence_edits = if let Some((edits, folded)) = fence_edits {
        if !folded.changed && submit.fence_only() && adapter.fences.claims.is_empty()
            && adapter.publication_manifest.is_none()
        {
            let (committed, states) = super::super::fences::committed_fence_noop(&edits, committed_fence_head, Version(position))?;
            let head = Head {
                cut: LogCut { log: LogId::of(committed.basis.database), through: committed.basis.version() },
                time: Some(committed.system_time),
            };
            return Ok(Decision::Answer(answer(&request.key, committed, Evidence::Validated {
                head, branch: adapter::Branch::Primary, fences: Some(states),
            })));
        }
        if folded.changed {
            super::fence_refunds::refund(view, &edits, &folded.register, batch.fence_end_writes().ok_or_else(invalid_record)?)?;
        }
        batch.set_fences(folded.states);
        Some(edits)
    } else {
        None
    };
    let operator_rows = match (operator_seal, batch.escrow()) {
        (Some((_, row)), _) => vec![row],
        (None, Some(rtdb_typed::escrow::Receipt::Abandoned { .. })) => {
            let order = submit.external_escrow().ok_or_else(invalid_record)?;
            let movement = order.movement();
            let rtdb_typed::escrow::Action::AbandonCharge(reference) = movement.request.action else {
                return Err(invalid_record());
            };
            let (_, selected) = super::fence_refunds::open_abandonment(view, movement, reference, revocations)?;
            selected
        }
        (None, _) => Vec::new(),
    };
    let operator_evidence = rtdb_fold_persisted::history::TrustRevocations::new(operator_rows)?;
    let frame = batch.encode()?;
    let escrow_issuer = if escrow_issuer == Some(*principal) && batch.escrow().is_some() {
        adapter.escrow_issuer.clone()
    } else {
        None
    };
    let evidence = SubmitFrame::decode(&frame)?.evidence(adapter::batch_digest(&frame));
    // The tables the head places by their keys' places; a table this batch defines placed is placed from its define on.
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: batch.time() };
    let (outcome, Decided { mut metadata, effects }) = match batch.outcome() {
        BatchOutcome::Writes { branch, writes, bindings, .. } => {
            let mut then = Candidate::new(view, cut, None)?;
            then.use_binding_verdicts(bindings);
            let closed = closed_units(submit, *branch)?;
            then.execute_adapter(&lower(writes, &closed, position, cut.system_time, &placed)?, &request.key, scoped_attempt)
                .map_err(|error| {
                    let resolved = error.erased_unit().is_some_and(|unit| {
                        bindings.iter().any(|verdict| verdict.verdict.unit().bytes() == unit)
                    });
                    match (resolved, binding_xact.is_some() || single_shard.is_some()) {
                        (true, true) => {
                            let digest = rtdb_value::unit_digest::UnitDigest::of(error.erased_unit().expect("checked above"));
                            crate::errors::binding_closure(&digest.0)
                        }
                        (true, false) => crate::errors::binding_replan(),
                        (false, _) => error,
                    }
                })?;
            then.record_binding_premises(bindings, binding_xact.map(|xact| xact.coordinator).or(single_shard))?;
            then.check_constraints(visibility)?;
            let mut decided = then.into_decided();
            // A hold is ordered by the decision of the owner of its source place at the grant (SHARD-v2 R33). An erase is a
            // global record, which only home decides (V6'), so it holds exactly the copies lying at home's own places.
            crate::typed::hold_places::require_owned_holds(
                &decided.effects, view.meta().shard_placement(), Version(position),
                &crate::typed::placer::Locator::new(view.head, typed_places), rtdb_format::log_record::shard::ShardId::HOME,
            )?;
            let selected = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
            decided.metadata.set_globals(writes);
            if let Some(decision) = counter_decision(selected, witnessed_lower)? {
                use rtdb_fold_persisted::history::OwnerCounterEdit;
                use rtdb_typed::owner_counter::Tenure;
                let owner = binding_xact.map(|xact| xact.coordinator).or(single_shard)
                    .unwrap_or(rtdb_format::log_record::shard::ShardId::HOME);
                let epoch = counter_epoch.filter(|epoch| epoch.0 != 0).ok_or_else(invalid_record)?;
                let tenure = Tenure { database: cut.basis.database, owner: owner.0, epoch: epoch.0 };
                let edit = OwnerCounterEdit { tenure, decision };
                view.meta().check_owner_counter_edit(&edit, cut.system_time)?;
                decided.metadata.set_owner_counter_edit(Some(edit));
            }
            decided.metadata.set_generation_floors(rtdb_typed::generation_floor::GenerationFloors::of_arm(selected));
            if let Some(edits) = fence_edits {
                decided.metadata = decided.metadata.with_fence_edits(edits);
            }
            let digests = closed.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect();
            decided.effects.extend(super::super::decide::router::erase_models(view, &digests, Version(position))?);
            decided.metadata.set_custody_edep(adapter.custody_edep, &decided.effects);
            if let Some(settlement) = &adapter.publication_settlement {
                decided.metadata.settle_staging(settlement.clone());
            }
            (Outcome::Then, decided)
        }
        BatchOutcome::Refused(cause) => {
            let effects = reclaim_effects(batch.reclaimed_bounds(), cut)?;
            (Outcome::Refused { error: recorded_refusal(cause) }, Decided { effects, ..Decided::default() })
        }
    };
    metadata.set_trust_revocations(trust_edit);
    metadata.set_operator_revocations(operator_evidence);
    // A movement whose escrow rows span owners is replanned as an Xact.
    // Definitions already fold globally and delete each owner's ended blocks there.
    if let Some(own) = single_shard {
        let defines = !metadata.defines().is_empty();
        let moving = effects.iter().filter(|effect| {
            !defines || crate::typed::bound_places::definition_delete(view.head, effect).is_none()
        });
        let elsewhere = crate::typed::bound_places::bound_shards(moving, view.head, own);
        if let Some(shard) = elsewhere.first() {
            let code = if defines && !crate::typed::spread::can_commit_global(submit) {
                crate::errors::GLOBAL_MIXED
            } else {
                crate::errors::BOUND_ELSEWHERE
            };
            return Err(Anomaly::from_code(code, "A spend of an escrowed bound moves a row another shard holds")
                .with_context("shard", shard.0.into()));
        }
    }
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), reservation_guard: None, extension: None, cancelled_deadlines: Vec::new(), not_after: None,
    };
    let commit_ts = commit_ts.unwrap_or_else(|| cut.system_time.max(view.meta().census_fold().moment_time()));
    Ok(Decision::Append {
        position,
        tx: ResolvedTransact {
            fingerprint: *batch.fingerprint(), receipt, metadata, effects, receipt_namespace: None, admitted_at: now, commit_ts,
            request: Some(input.canonical_request),
            adapter_frame: Some(frame), escrow_issuer, receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: single_shard, appended: None,
        },
        cut,
        escrow_bounds,
    })
}

fn record_revoked(
    view: &View<'_>, input: AdapterResolve<'_>, adapter: &AdapterSubmission,
    edit: rtdb_fold_persisted::history::TrustRevocations,
) -> Result<Decision> {
    let AdapterResolve { request, position, time, now, commit_ts, canonical_request, single_shard, .. } = input;
    let predecessor = head(view);
    let time = time.unwrap_or_else(|| crate::system_time::assign(
        None, predecessor.time.map(|previous| previous.0), crate::system_time::TimeReq::Observed(now.0),
    ).map(Timestamp)).unwrap_or(view.cut.system_time);
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: time };
    let frame = SubmitFrame::revoked(predecessor, Version(position), time, now, adapter)?;
    let fingerprint = *frame.fingerprint();
    let cause = Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized);
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time,
        outcome: Outcome::Refused { error: recorded_refusal(&cause) }, replayed: false,
        erasure: None, adapter: Some(Evidence::Refused(cause)), reservation_guard: None, extension: None,
        cancelled_deadlines: Vec::new(), not_after: None,
    };
    let mut metadata = Metadata::default();
    metadata.set_trust_revocations(Some(edit));
    let commit_ts = commit_ts.unwrap_or_else(|| cut.system_time.max(view.meta().census_fold().moment_time()));
    Ok(Decision::Append {
        position,
        cut,
        tx: ResolvedTransact {
            fingerprint, receipt, metadata, effects: Vec::new(), receipt_namespace: None, admitted_at: now, commit_ts,
            request: Some(canonical_request), adapter_frame: Some(frame.encode()?), escrow_issuer: None,
            receipt_elsewhere: false, foreign_deadlines: Default::default(), kept_owner: single_shard, appended: None,
        },
        escrow_bounds: BTreeSet::new(),
    })
}

fn escrow_append_bounds(
    predecessor: &DbHead, submit: &adapter::Submit, batch: &rtdb_typed::judge::PreparedBatch,
) -> Result<BTreeSet<rtdb_log::head_annex::EscrowBound>> {
    use rtdb_typed::escrow::{Order, Receipt};

    match (batch.escrow(), submit.external_escrow()) {
        (Some(Receipt::Issued { .. } | Receipt::Abandoned { .. }), Some(Order::Standalone(movement)))
        | (Some(Receipt::Redeemed { .. }), Some(Order::Reservation { movement, .. }))
        | (Some(Receipt::Released { .. }), Some(Order::Release { movement, .. })) => {
            let parent = movement.bound.bound_key();
            std::iter::once(&parent).chain(batch.escrow_installation()).map(|key| {
                let declaration = predecessor.table(&key.table.table_ref()).ok_or_else(invalid_record)?;
                // The annex reserves zero. The first table generation in the catalog is zero.
                let generation = declaration.generation.checked_add(1).and_then(std::num::NonZeroU64::new).ok_or_else(invalid_record)?;
                rtdb_log::head_annex::EscrowBound::new(key.canonical_bytes().into_boxed_slice(), generation).ok_or_else(invalid_record)
            }).collect()
        }
        _ => Ok(BTreeSet::new()),
    }
}

/// All principal-bearing arms use the same effective trust fold.
pub(super) fn revoked_action(
    revocations: &rtdb_fold_persisted::history::PrincipalRevocationCheckpoint,
    principal: &[u8; 32], submit: &adapter::Submit, fences: &super::super::FencePremises,
) -> bool {
    use rtdb_typed::escrow::Action;
    let escrow_actor = submit.external_escrow().is_some() && *principal != adapter::SWEEP_PRINCIPAL;
    let namespace_actor = submit.has_fence_writes() || !fences.claims.is_empty();
    (escrow_actor || namespace_actor) && revocations.get(principal).is_some()
        || submit.all_ops().any(|op| matches!(op, adapter::Mutation::ExternalEscrow(movement)
            if matches!(movement.request.action, Action::Issue { holder, .. } if revocations.get(&holder).is_some())))
}

pub(super) fn counter_decision(
    ops: &[adapter::Mutation], witnessed_lo: Option<Timestamp>,
) -> Result<Option<rtdb_fold_persisted::history::CounterDecision>> {
    use rtdb_fold_persisted::history::CounterDecision;
    if let [adapter::Mutation::SettleOwnerCounter(settlement)] = ops {
        let witnessed_lo = witnessed_lo.ok_or_else(clock_refused)?;
        return Ok(Some(CounterDecision::Settle { settlement: settlement.clone(), witnessed_lo }));
    }
    let adds = ops.iter().filter_map(|op| match op {
        adapter::Mutation::AddOwnerCounter(add) => Some(add.clone()),
        _ => None,
    }).collect::<Vec<_>>();
    Ok((!adds.is_empty()).then_some(CounterDecision::Add(adds)))
}

fn clock_refused() -> Anomaly {
    Anomaly::from_code(crate::errors::CLOCK_REFUSED, "The submission's requested time cannot be assigned")
}

pub(super) fn recorded_refusal(cause: &Refusal) -> Anomaly {
    match cause {
        Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized) => Anomaly::from_code(
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(),
            "A principal of the escrow action has been terminally revoked",
        ),
        Refusal::Fence(cause) => cause.anomaly(),
        cause if cause.bound_denial().is_some() => Anomaly::capacity_exceeded(),
        _ => clock_refused(),
    }
}

fn index_building() -> Anomaly {
    Anomaly::from_code(crate::errors::INDEX_BUILDING, "A define names an index its table stages that is still being backfilled")
}
