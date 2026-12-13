//! Validate a resolved record against its authenticated typed submit frame.

use super::*;
use rtdb_value::coord::WriterEpoch;

impl TransactionRecord {
    /// Check the recorded issuer against the authenticated log coordinates of the original decision.
    pub(crate) fn check_escrow_replay_scope(&self, log: Option<(&str, WriterEpoch)>) -> Result<()> {
        let Self::Tx(tx) = self;
        if let Some(opening) = &tx.escrow_issuer {
            check_issuer_scope(opening.authority(), log)?;
        }
        if let Some((cell, _)) = log
            && tx.metadata.trust_revocations().is_some_and(|edit| edit.rows()[0].cell() != cell)
        {
            return Err(invalid_record());
        }
        Ok(())
    }
}

fn check_issuer_scope(
    authority: &crate::founder_authority::FounderAuthority,
    log: Option<(&str, WriterEpoch)>,
) -> Result<()> {
    let (cell, epoch) = log.ok_or_else(invalid_record)?;
    if cell != authority.cell().as_str()
        || !authority.term().is_some_and(|term| term.writer_epoch.get() == epoch.0)
    {
        return Err(invalid_record());
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn recorded_issuer_opening_requires_the_log_cell_and_writer_epoch() {
    use crate::founder_authority::FounderAuthority;

    let authority = FounderAuthority::birth("blue".to_owned().try_into().unwrap(), [1; 16], Some([2; 32])).unwrap();
    assert!(check_issuer_scope(&authority, Some(("blue", WriterEpoch(1)))).is_ok());
    for log in [Some(("green", WriterEpoch(1))), Some(("blue", WriterEpoch(2))), None] {
        assert_eq!(check_issuer_scope(&authority, log).unwrap_err().code, invalid_record().code);
    }
}

/// The checks a follower makes of an adapter record against the submit frame it carries, with no prior rows: the
/// frame decodes and binds the request, the receipt is the frame's, and the record writes exactly the frame's keys.
/// A record without a frame carries no adapter receipt.
pub(in crate::transact) fn check_record(
    tx: &ResolvedTransact, view: &rtdb_fold_persisted::head::HeadState, head: Cut, runtime: &dyn super::super::ReceiptReplay,
) -> Result<()> {
    let meta = &view.meta;
    let route = runtime.route(view, &tx.receipt, tx.anchor())?;
    let Some(frame_bytes) = &tx.adapter_frame else {
        return if tx.receipt.adapter.is_some() || tx.escrow_issuer.is_some() || tx.metadata.trust_revocations().is_some() || tx.metadata.operator_revocations().is_some() || tx.metadata.staging().is_some() || tx.metadata.generation_floors().is_some()
            || tx.metadata.fence_edits().is_some() || tx.metadata.sets_globals() || tx.metadata.owner_counter_edit().is_some()
            || tx.effects.iter().any(|effect| matches!(effect, Effect::LineageAttach(_)))
        { Err(invalid_record()) } else { Ok(()) };
    };
    let request = tx.request.as_ref().ok_or_else(invalid_record)?.decode().map_err(|_| invalid_record())?;
    let (principal, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
    let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
    let trust = tx.metadata.trust_revocations();
    if trust.is_some() && !submit.needs_fresh_revocations() {
        return Err(invalid_record());
    }
    let effective = trust.map(|rows| meta.with_trust_revocations(rows, tx.receipt.basis.version())).transpose()?;
    let revocations = effective.as_ref().map_or_else(|| meta.principal_revocations(), |head| head.principal_revocations());
    if tx.metadata.operator_revocations().is_some_and(|evidence| {
        !submit.needs_fresh_revocations() || evidence.rows().iter().any(|row| revocations.get(&row.principal()) != Some(row))
    }) {
        return Err(invalid_record());
    }
    let revoked = super::judgment::revoked_action(revocations, principal, submit, &adapter.fences);
    if matches!(tx.receipt.outcome, Outcome::Then) && revoked {
        return Err(invalid_record());
    }
    let operator = submit.escrow_operator_action();
    let operator_rows = tx.metadata.operator_revocations().map(|edit| edit.rows());
    if (*principal == rtdb_typed::escrow::OPERATOR_PRINCIPAL) != operator.is_some()
        || submit.names_escrow_operator_action() != operator.is_some()
        || operator.is_none() && operator_rows.is_some()
        || operator.is_some() && (!adapter.fences.claims.is_empty() || adapter.publication_manifest.is_some())
    {
        return Err(invalid_record());
    }
    let manifest = adapter.publication_manifest;
    let frame = SubmitFrame::decode(frame_bytes)?;
    let receipt = &tx.receipt;
    let applied = frame.head();
    let db_log = LogId::of(head.basis.database);
    let predecessor = receipt.basis.position().checked_sub(1).ok_or_else(invalid_record)?;
    let escrow_order = submit.external_escrow();
    use rtdb_typed::escrow::Action;
    let action = escrow_order.as_ref().map(|order| order.movement().request.action);
    let issuer_movement = frame.escrow().is_some() && matches!(action, Some(Action::Issue { .. } | Action::SettleCapacity { .. }));
    match &tx.escrow_issuer {
        Some(opening) => {
            let authority = opening.authority();
            if !(issuer_movement || frame.escrow().is_some() && matches!(action, Some(Action::Release(_))))
                || authority.founder() != meta.lineage_id().0
                || !authority.term().is_some_and(|term| term.database == receipt.basis.database_id()
                    && term.principal == *principal)
            {
                return Err(invalid_record());
            }
        }
        None if issuer_movement => return Err(invalid_record()),
        None => {}
    }
    let escrow_share = route.coordinator.is_some() && escrow_order.is_some();
    let global_share = tx.carries_r114_global() && request.anchor.is_home();
    let routed = route.coordinator.filter(|_| global_share || escrow_share || submit.binding_points().next().is_some());
    let partial = routed.is_some();
    let local_predecessor = routed.is_none_or(|coordinator| tx.kept_owner == Some(coordinator));

    if predecessor < head.basis.position()
        || request.key != crate::adapter::submission_key(principal, &submit.retry_key, manifest) || receipt.key != request.key
        || frame.publication_manifest() != manifest
        || tx.metadata.staging().is_some_and(|edit| manifest.is_none() || edit.next.charged_bytes() >= edit.predecessor.charged_bytes())
        || ((manifest.is_some() || submit.has_fence_writes() || !adapter.fences.is_empty()
            || submit.names_external_escrow().is_some() || submit.binding_points().next().is_some() || adapter.custody_edep.is_some()
            || submit.fit_condition().is_some()
            || [adapter::Branch::Primary, adapter::Branch::Alternative].into_iter()
                .flat_map(|branch| submit.selected_adds(branch)).any(|add| !add.bound_debits.is_empty())
            || submit.all_ops().filter_map(adapter::Mutation::bound_debits).any(|debits| !debits.is_empty())
            || submit.all_ops().any(|op| matches!(op, adapter::Mutation::AddOwnerCounter(_) | adapter::Mutation::SettleOwnerCounter(_))))
            && crate::adapter::ordered_fingerprint(adapter, submit)
                .map(|digest| adapter.visibility.bind_submit_fingerprint(digest)).ok().as_ref() != Some(&tx.fingerprint))
        || frame.principal() != principal || frame.retry_key() != submit.retry_key.as_slice()
        || frame.fingerprint() != &tx.fingerprint
        || frame.predecessor().cut != (LogCut { log: db_log, through: Version(predecessor) })
        || (local_predecessor && frame.predecessor().time != (head.basis.position() > 0).then_some(head.system_time))
        || frame.predecessor().time.is_some_and(|time| time > receipt.system_time)
        || applied.cut.through.0 != receipt.basis.position() || applied.time != Some(receipt.system_time)
        || receipt.adapter != Some(frame.evidence(adapter::batch_digest(frame_bytes)))
        || tx.receipt_namespace.is_some()
        || receipt.erasure.is_some()
    {
        return Err(invalid_record());
    }
    if submit.names_sweep().is_some() && (
        *principal != adapter::SWEEP_PRINCIPAL
        || !submit.sweep_entries().is_some_and(|entries| entries.iter().all(|entry| entry.expires <= receipt.system_time.0))
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, .. })
    ) {
        return Err(invalid_record());
    }
    if submit.names_index_expiry().is_some() && (
        *principal != adapter::SWEEP_PRINCIPAL
        || !submit.index_stage_expiry().is_some_and(|expiry| expiry.expires_at_micros <= receipt.system_time.0)
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, writes, .. }
            if matches!(writes.as_slice(), [adapter::Write::Define {
                def, lineage: adapter::Lineage::Evolves { adds, staged, .. }, visibility: None, ..
            }] if adds.is_empty() && submit.index_stage_expiry().is_some_and(|expiry|
                expiry.table == def.table && staged.iter().all(|stage| stage.index.name != expiry.name))))
    ) {
        return Err(invalid_record());
    }
    let due = if *principal == adapter::SWEEP_PRINCIPAL && escrow_order.is_some() {
        let deadline = submit.escrow_due_deadline().ok_or_else(invalid_record)?;
        if !runtime.prepared(view) { return Err(invalid_record()); }
        Some(deadline)
    } else {
        None
    };
    // A system `Xact` (SHARD-v2 R59) is the shard runtime's, under its own receipt scope, and writes the escrow's rows alone.
    let system = submit.names_system().is_some() || *principal == adapter::SYSTEM_PRINCIPAL;
    if system && (
        *principal != adapter::SYSTEM_PRINCIPAL
        || submit.system_move().is_none()
        || !matches!(frame.outcome(), BatchOutcome::Writes { writes, .. } if writes.iter().all(|write| match write {
            adapter::Write::Put { table, .. } | adapter::Write::Delete { table, .. } => rtdb_typed::bound::is_bound_table(table),
            _ => false,
        }))
    ) {
        return Err(invalid_record());
    }
    match frame.outcome() {
        BatchOutcome::Writes { branch, writes, adds: added, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => {
            let cut = Cut { basis: receipt.basis, system_time: receipt.system_time };
            let escrow = escrow_order.is_some();
            match (escrow_order, frame.escrow()) {
                (Some(order), Some(result)) if *branch == adapter::Branch::Primary
                    && escrow_matches(&order, result, writes, cut, principal, tx.escrow_issuer.is_some(), due, &adapter.fences) => {}
                (Some(rtdb_typed::escrow::Order::Reservation { fit, .. }), None)
                    if *branch == adapter::Branch::Alternative && !fit_denials.is_empty()
                        && writes.iter().all(|write| bound_write(write, &fit.bound_key().id())) => {}
                (None, None) if submit.names_external_escrow().is_none() => {}
                _ => return Err(invalid_record()),
            }
            if let Some(fit) = submit.fit_condition().filter(|_| *branch == adapter::Branch::Alternative) {
                let denied = fit_denials.iter().map(adapter::BoundGroup::bound_key).collect::<BTreeSet<_>>();
                let in_request_order = fit.groups().filter(|group| denied.contains(&group.bound_key()));
                if fit_denials.is_empty() || !in_request_order.eq(fit_denials)
                {
                    return Err(invalid_record());
                }
            } else if !fit_denials.is_empty() {
                return Err(invalid_record());
            }
            // One owner's share of a publication settled across the owners of a database of shards settles that owner's edit,
            // or none where the owner holds no part (SHARD-v2 R37); a record a log holds whole always settles one.
            let share_settles_none = manifest.is_some() && tx.kept_owner.is_some();
            if manifest.is_some() != tx.metadata.staging().is_some() && !share_settles_none { return Err(invalid_record()); }
            let page = submit.sweep_entries();
            let ops = match branch {
                adapter::Branch::Primary => submit.ops.as_slice(),
                adapter::Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_record)?.on_false,
            };
            check_binding_writes(ops, writes, &tx.effects, receipt.basis.version(), view, runtime, partial,
                tx.kept_owner.filter(|_| partial))?;
            let operations = super::super::fences::selected_fence_operations(ops);
            let namespace = match operator {
                Some(adapter::Mutation::Fence(rtdb_typed::fence::FenceWrite::OperatorSeal { namespace })) => {
                    let row = revocations.get(&namespace.0).ok_or_else(invalid_record)?;
                    if operator_rows != Some(std::slice::from_ref(row)) { return Err(invalid_record()); }
                    *namespace
                }
                Some(adapter::Mutation::ExternalEscrow(_)) if operator_rows.is_none() => return Err(invalid_record()),
                _ => rtdb_typed::fence::FenceNamespace::of_principal(*principal),
            };
            match (tx.metadata.fence_edits(), frame.fences()) {
                (Some(edits), Some(states)) if !operations.is_empty()
                    && edits.operations() == operations.as_slice()
                    && edits.namespace() == namespace
                    && edits.incarnation() == meta.fence_incarnation() =>
                {
                    let folded = edits.fold(meta.fence_floors(), receipt.basis.version())?;
                    if folded.states != states {
                        return Err(invalid_record());
                    }
                    super::fence_refunds::check_writes(meta.fence_floors(), &folded.register, edits, writes, submit.fence_only())?;
                }
                (None, None) if operations.is_empty() => {}
                _ => return Err(invalid_record()),
            }
            if operations.is_empty() && !matches!(action, Some(Action::Issue { .. }))
                && writes.iter().any(|write| match write {
                    adapter::Write::Put { table, .. } | adapter::Write::Delete { table, .. } => rtdb_typed::bound::is_fence_blocks_table(table),
                    _ => false,
                })
            {
                return Err(invalid_record());
            }
            if tx.metadata.generation_floors().is_some()
                || ops.iter().any(|op| matches!(op, adapter::Mutation::RaiseGenerationFloor { .. }))
            {
                let expected = rtdb_typed::generation_floor::GenerationFloors::of_arm(ops);
                if tx.metadata.generation_floors() != (!expected.is_empty()).then_some(&expected) {
                    return Err(invalid_record());
                }
            }
            let mut ended_rows = BTreeSet::new();
            let mut erased_versions = BTreeSet::new();
            if writes.iter().any(|write| matches!(write, adapter::Write::FoldExpired { .. })) {
                for write in writes {
                    match write {
                        adapter::Write::Put { table, row } => { ended_rows.insert((table, row.key())); }
                        adapter::Write::Delete { table, key, .. } => { ended_rows.insert((table, key.clone())); }
                        adapter::Write::Erase { table, key, versions, ends_visible: true, .. } => {
                            erased_versions.extend(versions.iter().map(|version| ((table, key.clone()), *version)));
                        }
                        _ => {}
                    }
                }
            }
            for write in writes {
                let allowed = match (page, write) {
                    (_, adapter::Write::FoldExpired { table, events, .. }) => {
                        !events.is_empty() && events.iter().all(|event| {
                            let row = (table, event.key.clone());
                            let version = VersionAt { system_from: Timestamp(event.version.system_from), version: event.version.version, ordinal: event.version.ordinal };
                            event.deadline <= receipt.system_time.0 && (ended_rows.contains(&row) || erased_versions.contains(&(row, version)))
                        })
                    }
                    (Some(entries), adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::All }) => {
                        entries.iter().any(|entry| entry.table == *table && entry.key == *key)
                    }
                    (Some(entries), adapter::Write::EndExpiries { table, key, expiries }) => {
                        expiries.iter().all(|&expires| entries.iter().any(|entry|
                            entry.table == *table && entry.key == *key && entry.expires == expires))
                    }
                    (None, adapter::Write::EndExpiries { .. } | adapter::Write::Delete { valid: adapter::DeleteValidTime::All, .. })
                    | (Some(_), _) => false,
                    (None, adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::Interval(valid) }) => {
                        ops.iter().any(|op| match op {
                            adapter::Mutation::Retract { table: target, place, id, from, to } => target == table
                                && rtdb_value::place::row_key(place, id) == *key
                                && adapter::Instant::retract_interval(*from, *to, receipt.system_time)
                                    .is_some_and(|requested| requested.intersection(*valid) == Some(*valid)),
                            _ => false,
                        })
                    }
                    (None, _) => true,
                };
                if !allowed { return Err(invalid_record()); }
            }
            let condition = submit.selected_adds(*branch);
            if !condition_adds.is_empty() && (condition_adds.len() != condition.len()
                || condition_adds.iter().zip(condition).any(|(result, spec)| result.effective_delta != spec.delta))
            {
                return Err(invalid_record());
            }
            let mut adds = added.iter();
            let mut erased = erasures.iter();
            let mut deadlines = row_deadlines.iter();
            for (ordinal, op) in ops.iter().enumerate() {
                if let adapter::Mutation::Add(spec) = op {
                    let add = adds.next().ok_or_else(invalid_record)?;
                    let refuses = spec.overflow == rtdb_index::total::Overflow::Refuse;
                    if add.mutation_ordinal as usize != ordinal
                        || !(spec.delta.min(0)..=spec.delta.max(0)).contains(&add.effective_delta)
                        || refuses && add.effective_delta != spec.delta
                    {
                        return Err(invalid_record());
                    }
                }
                if matches!(op, adapter::Mutation::Erase(_))
                    && erased.next() != Some(&adapter::erasure_id(applied.cut.through, u32::try_from(ordinal).map_err(|_| invalid_record())?))
                {
                    return Err(invalid_record());
                }
                if let adapter::Mutation::RowDeadline(edit) = op {
                    let expected = rtdb_typed::judge::row_deadline_receipt(edit, ordinal, frame.fingerprint(), receipt.system_time, applied.cut.through)
                        .map_err(|_| invalid_record())?;
                    if deadlines.next() != Some(&expected) { return Err(invalid_record()); }
                }
            }
            if adds.next().is_some() || erased.next().is_some() || deadlines.next().is_some() {
                return Err(invalid_record());
            }
            use rtdb_fold_persisted::history::CounterDecision;
            let owner = request.owner_counter_settlement().map_or_else(
                || route.coordinator.unwrap_or(route.anchor_owner),
                |settlement| rtdb_format::log_record::shard::ShardId(settlement.serving_owner),
            );
            let edit = tx.metadata.owner_counter_edit();
            if tx.kept_owner() == owner {
                let lo = edit.and_then(|edit| match &edit.decision {
                    CounterDecision::Settle { witnessed_lo, .. } => Some(*witnessed_lo),
                    CounterDecision::Add(_) => None,
                }).filter(|lo| *lo <= receipt.system_time);
                let expected = super::judgment::counter_decision(ops, lo)?;
                if edit.map(|edit| &edit.decision) != expected.as_ref() {
                    return Err(invalid_record());
                }
                if let Some(edit) = edit {
                    if edit.tenure.owner != owner.0 || edit.tenure.database != receipt.basis.database {
                        return Err(invalid_record());
                    }
                    meta.check_owner_counter_edit(edit, receipt.system_time)?;
                }
            } else if edit.is_some() {
                return Err(invalid_record());
            }
            let declared: BTreeMap<_, _> = ops.iter().filter_map(|op| match op {
                adapter::Mutation::SetGlobal { key, value_digest } => Some((key.clone(), *value_digest)),
                _ => None,
            }).collect();
            let mut applied_globals = super::super::Metadata::default();
            applied_globals.set_globals(writes);
            if applied_globals.globals() != tx.metadata.globals()
                || applied_globals.globals().map(|changes| &changes.0) != (!declared.is_empty()).then_some(&declared)
            {
                return Err(invalid_record());
            }
            // Each cancelled deadline's row is one the frame's writes remove: deleted, its visible version erased, or its
            // table dropped.
            let removes = |table: &TableRef, key: &[u8]| writes.iter().any(|write| match write {
                adapter::Write::Delete { valid, .. } if !valid.at(receipt.system_time.0).contains(receipt.system_time.0) => false,
                adapter::Write::Delete { table: removed, key: row, .. } | adapter::Write::Erase { table: removed, key: row, ends_visible: true, .. } =>
                    removed.table_ref() == *table && row.as_slice() == key,
                adapter::Write::Drop(dropped) => dropped.table_ref() == *table,
                adapter::Write::Erase { ends_visible: false, .. } | adapter::Write::Put { .. }
                | adapter::Write::Define { .. } | adapter::Write::EndExpiries { .. } | adapter::Write::FoldExpired { .. } | adapter::Write::SetGlobal { .. } => false,
            });
            if !cancelled.iter().all(|ended| removes(&ended.address.key.table, &ended.address.key.bytes)) {
                return Err(invalid_record());
            }
            for write in writes {
                if let adapter::Write::Define { def, uncovered_fields, .. } = write
                    && (!global_share || !partial || tx.kept_owner == Some(rtdb_format::log_record::shard::ShardId::HOME))
                {
                    let id = cells::definition_id(&def.table);
                    let ground = tx.effects.iter().find_map(|effect| match effect {
                        Effect::Put { table, cells, .. } if *table == crate::typed::cells::definitions()
                            && matches!(cells.get("_id"), Some(Value::Binary(key)) if *key == id) => Some(cells),
                        _ => None,
                    }).ok_or_else(invalid_record)?;
                    let stored = cells::decode_definition(ground)?;
                    if &stored.uncovered_fields != uncovered_fields { return Err(invalid_record()); }
                }
                if let adapter::Write::Define { def, visibility: Some(expected), .. } = write {
                    let table = def.table.table_ref();
                    let actual = tx.metadata.defines().iter().rev().find(|(defined, _)| *defined == table)
                        .and_then(|(_, definition)| definition.visibility.as_ref());
                    if actual != Some(expected) { return Err(invalid_record()); }
                }
            }
            // Match deletes over their exact valid-time interval as well as their keys.
            let from_commit = rtdb_value::time::Interval::new(receipt.system_time, Timestamp::MAX)?;
            let closed = closed_units(&submit, *branch)?;
            let escrow_blocks = (escrow_share || (global_share && partial))
                .then(|| rtdb_typed::bound::bound_blocks_table().table.table_ref());
            let share_placements = tx.declared_placements();
            let owns = |table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>| -> Result<bool> {
                let Some(owner) = tx.kept_owner.filter(|_| partial) else { return Ok(true); };
                let snapshot = view.snapshot();
                let class = share_placements.get(table).unwrap_or_else(|| snapshot.placement(table));
                if escrow_blocks.as_ref() == Some(table) {
                    use rtdb_format::log_record::shard::ShardId;
                    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
                    let holder = rtdb_typed::bound::block_owner_of_key(key).and_then(|owner| u32::try_from(owner).ok())
                        .ok_or_else(invalid_record)?;
                    return Ok(runtime.block_holder(view, ShardId(holder)) == owner);
                }
                let cell = super::super::row_cell(snapshot.lineage_keys(), table, class, id, cells)?;
                Ok(runtime.owner(view, cell) == owner)
            };
            if escrow || tx.metadata.fence_edits().is_some() {
                for write in writes {
                    let adapter::Write::Put { table, row } = write else { continue; };
                    if !escrow && !rtdb_typed::bound::is_bound_table(table) { continue; }
                    let cells = cells::cells(row)?;
                    let id = entity_id(&row.key());
                    let required = !(escrow_share && tx.kept_owner.is_none()) && owns(&table.table_ref(), &id, Some(&cells))?;
                    check_escrow_put(table, row, cells, &tx.effects, cut, required)?;
                }
            }
            let placed = |table: &TableRef| partial && share_placements.get(table)
                .unwrap_or_else(|| view.snapshot().placement(table)).placed_by_key_place();
            let lowered = lower(writes, &closed, applied.cut.through.0, receipt.system_time, &placed)?;
            let mut written = BTreeSet::new();
            for op in lowered {
                match op {
                    LoweredOp::Row(RowEffect::Put { table, rows, .. }) => {
                        for row in rows {
                            let cells = row.cells.into_iter().filter_map(|(name, cell)| match cell {
                                Cell::Value(value) => Some((name, value)),
                                Cell::TxTime | Cell::TxBasis => None,
                            }).collect();
                            if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 0u8, None));
                            }
                        }
                    }
                    LoweredOp::CloseUnits(units) => {
                        written.extend(units.iter().map(|unit| (erased_units::marker_table(), erased_units::marker_id(unit), 0, None)));
                    }
                    LoweredOp::Row(RowEffect::Delete { table, ids, valid }) => {
                        let span = replay_delete_span(valid, from_commit)?;
                        for id in ids {
                            if owns(&table, &id, None)? {
                                written.insert((table.clone(), id, 1, Some(span)));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::DeletePlaced { table, rows, valid }) => {
                        let span = replay_delete_span(valid, from_commit)?;
                        for row in rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 1, Some(span)));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::Erase { table, ids, .. }) => {
                        for id in ids {
                            if owns(&table, &id, None)? {
                                written.insert((table.clone(), id, 2, None));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::ErasePlaced { table, rows, .. }) => {
                        for row in rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 2, None));
                            }
                        }
                    }
                    LoweredOp::EraseVersions { table, id, .. } if owns(&table, &id, None)? => {
                        written.insert((table, id, 2, None));
                    }
                    _ => {}
                }
            }
            let effected = tx.effects.iter().filter(|effect| !effect.is_tally() && !matches!(effect,
                Effect::Place { .. } | Effect::Marker { .. } | Effect::BindingPremise { .. } | Effect::LineageAttach(_)
                | Effect::Anchor { change: rtdb_fold_persisted::history::AnchorChange::Register { .. }, .. }
            )).map(|effect| match effect {
                Effect::Put { table, cells, .. } => match cells.get("_id") {
                    Some(Value::Binary(key)) => Ok((table.clone(), entity_id(key), 0, None)),
                    _ => Err(invalid_record()),
                },
                Effect::Delete { table, id, valid } | Effect::DeletePlaced { table, id, valid, .. } => {
                    Ok((table.clone(), id.clone(), 1, Some((valid.lower(), valid.upper()))))
                }
                Effect::Erase { table, id } | Effect::EraseIid { table, id, .. } | Effect::EraseVersions { table, id, .. } => {
                    Ok((table.clone(), id.clone(), 2, None))
                }
                _ => Err(invalid_record()),
            }).collect::<Result<BTreeSet<_>>>()?;
            let folded = writes.iter().filter_map(|write| {
                let adapter::Write::FoldExpired { table, place, projection, events } = write else { return None; };
                let events: BTreeSet<_> = events.iter().filter(|event| {
                    let Some(owner) = tx.kept_owner.filter(|_| escrow_share) else { return true; };
                    let cell = if view.snapshot().placement(&table.table_ref()).is_home() {
                        rtdb_value::cell::Cell::Home
                    } else {
                        rtdb_value::cell::Cell::At(rtdb_value::id::Iid(event.version.iid).cell())
                    };
                    runtime.owner(view, cell) == owner
                }).cloned().collect();
                (!events.is_empty()).then_some((table, place, projection, events))
            }).collect::<Vec<_>>();
            let applied_folds = tx.effects.iter().filter_map(|effect| match effect {
                Effect::FoldExpired { table, place, projection, events } => Some((table, place, projection, events.clone())),
                _ => None,
            }).collect::<Vec<_>>();
            let folds_match = if escrow_share && tx.kept_owner.is_none() {
                applied_folds.iter().all(|(table, place, projection, events)| folded.iter().any(|(t, p, k, allowed)|
                    (t, p, k) == (table, place, projection) && events.is_subset(allowed)))
            } else {
                folded == applied_folds
            };
            // The placements a record declares are the frame's defines': a table placed by its key's place, and each of its
            // index tables, and no other.
            let declared: BTreeMap<TableRef, rtdb_value::id::PlacementClass> = writes.iter().filter_map(|write| match write {
                adapter::Write::Define { def, .. } => def.place_by.as_ref().map(|_| def),
                _ => None,
            }).flat_map(|def| {
                std::iter::once(def.table.table_ref()).chain(Index::ALL.map(|kind| kind.of(&def.table)))
                    .map(|table| (table, rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() })).collect::<Vec<_>>()
            }).collect();
            let effects_match = if partial && tx.kept_owner.is_none() {
                // A handoff can retain a subset of a previously authenticated owner share.
                effected.is_subset(&written)
            } else {
                written == effected
            };
            if receipt.outcome != Outcome::Then || !effects_match || !folds_match
                || tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class))
            {
                return Err(invalid_record());
            }
        }
        BatchOutcome::Refused(cause) => {
            let metadata_valid = match cause {
                Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized) =>
                    trust.is_some() && revoked && tx.metadata.is_empty_except_trust_revocations(),
                _ => tx.metadata.is_empty(),
            };
            let mut effects = reclaim_effects(frame.reclaimed_bounds(), Cut { basis: receipt.basis, system_time: receipt.system_time })?;
            if let Some(shard) = tx.kept_owner {
                effects.retain(|effect| crate::typed::bound_places::effect_owner(view, effect) == Some(shard));
            }
            if !matches!(&receipt.outcome, Outcome::Refused { error } if error.code == recorded_refusal(cause).code)
                || tx.effects != effects || !metadata_valid
            {
                return Err(invalid_record());
            }
            if let Refusal::Fence(cause) = cause
                && !adapter.fences.claims.iter().any(|claim| claim.fence == cause.fence())
            {
                return Err(invalid_record());
            }
            if let Some((branch, disclosure)) = cause.bound_denial() {
                check_bound_crossing(submit, branch, disclosure)?;
            }
        }

    }
    Ok(())
}

fn check_bound_crossing(
    submit: &adapter::Submit, branch: adapter::Branch, disclosure: &adapter::CapacityDisclosure,
) -> Result<()> {
    use adapter::{BoundDisposition, Mutation, SubmitSite};
    let ops = submit.selected_ops(branch).ok_or_else(invalid_record)?;
    let adds = submit.selected_adds(branch);
    let group = adapter::BoundGroup {
        table: disclosure.table.clone(),
        index: disclosure.index.clone(),
        scope: disclosure.scope.clone(),
    };
    let crossing = disclosure.first_crossing.ok_or_else(invalid_record)?;
    let index = crossing.mutation_index as usize;
    let (debits, contributes) = match crossing.site {
        SubmitSite::Condition => (
            adds.get(index).map(|add| &add.bound_debits),
            disclosure.contributors.condition_adds.contains(&crossing.mutation_index),
        ),
        site if site == SubmitSite::from(branch) => (
            ops.get(index).and_then(Mutation::bound_debits),
            disclosure.contributors.mutations.contains(&crossing.mutation_index),
        ),
        _ => return Err(invalid_record()),
    };
    if !contributes
        || !debits.is_some_and(|debits| debits.entries().iter().any(|debit| {
            debit.group == group && debit.disposition == BoundDisposition::Refuse
        }))
        || disclosure.full != (crossing.headroom == 0)
        || disclosure.contributors.mutations.iter().any(|&index| index as usize >= ops.len())
        || disclosure.contributors.condition_adds.iter().any(|&index| index as usize >= adds.len())
    {
        return Err(invalid_record());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adapter::{Alternative, BoundContributors, BoundCrossing, BoundDebit, BoundDebits, BoundDisposition,
        BoundedAdd, BoundedAddGroup, Branch, CapacityDisclosure, Condition, Mutation, SubmitSite};

    #[test]
    fn a_crossing_requires_a_refusable_group_at_its_exact_site() {
        let group = adapter::BoundGroup {
            table: TableName::new("app", "stock").unwrap(), index: "item_count".into(), scope: Vec::new(),
        };
        let add = |group: adapter::BoundGroup, disposition| BoundedAdd {
            table: group.table.clone(), place: vec![1], id: vec![2], column: "units".into(), delta: 1,
            min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse,
            expires: None, units_on_create: BTreeSet::new(),
            bound_debits: BoundDebits::new(vec![BoundDebit { group, disposition }]).unwrap(),
        };
        let submit = adapter::Submit {
            database_id: [1; 32], retry_key: vec![2; 16], guards: Vec::new(),
            ops: vec![Mutation::Add(add(group.clone(), BoundDisposition::OweDebt))],
            alternative: Some(Alternative {
                condition: Condition::Adds(BoundedAddGroup::new(vec![add(group.clone(), BoundDisposition::Refuse)]).unwrap()),
                on_false: Vec::new(),
            }),
            within: None,
        };
        let disclosure = CapacityDisclosure {
            table: group.table, index: group.index, scope: group.scope, full: true,
            contributors: BoundContributors { mutations: BTreeSet::from([0]), condition_adds: BTreeSet::from([0]) },
            first_crossing: Some(BoundCrossing { site: SubmitSite::Condition, mutation_index: 0, headroom: 0 }),
            exact_bound: false,
        };
        assert!(check_bound_crossing(&submit, Branch::Primary, &disclosure).is_ok());
        for site in [SubmitSite::Primary, SubmitSite::Alternative] {
            let mut changed = disclosure.clone();
            changed.first_crossing.as_mut().unwrap().site = site;
            assert!(check_bound_crossing(&submit, Branch::Primary, &changed).is_err());
        }
        let mut missing = disclosure.clone();
        missing.contributors.condition_adds.clear();
        assert!(check_bound_crossing(&submit, Branch::Primary, &missing).is_err());
        let mut wrong = disclosure;
        wrong.index = "another_total".into();
        assert!(check_bound_crossing(&submit, Branch::Primary, &wrong).is_err());
    }
}

fn replay_delete_span(valid: Option<ValidTime>, from_commit: rtdb_value::time::Interval) -> Result<(Timestamp, Timestamp)> {
    let interval = match valid {
        Some(ValidTime::Literal(interval)) => interval,
        None => from_commit,
        Some(_) => return Err(invalid_record()),
    };
    Ok((interval.lower(), interval.upper()))
}

fn check_binding_writes(
    ops: &[adapter::Mutation], writes: &[adapter::Write], effects: &[Effect], position: Version,
    head: &rtdb_fold_persisted::head::HeadState, runtime: &dyn super::super::ReceiptReplay, partial: bool,
    owner: Option<rtdb_format::log_record::shard::ShardId>,
) -> Result<()> {
    use rtdb_typed::erase::binding::{self, BindingDecision, BoundUnit};
    let table = binding::table();
    let attachments = binding::attachment_table();
    let refs = || ops.iter().filter_map(|op| match op {
        adapter::Mutation::PutBound { bindings, .. } => Some(bindings),
        _ => None,
    }).flatten();
    let mut created = BTreeMap::new();
    for write in writes {
        let adapter::Write::Put { table: target, row } = write else { continue; };
        if *target != table { continue; }
        let Some(typed::Value::Binary(bytes)) = row.columns.get(binding::UNIT) else { return Err(invalid_record()); };
        let unit = BoundUnit::from_bytes(bytes).ok_or_else(invalid_record)?;
        let key = row.key();
        let named = ops.iter().find_map(|op| match op {
            adapter::Mutation::PutBound { bindings, .. } =>
                bindings.iter().find(|binding| matches!(binding.intent, binding::BindingIntent::Propose(_) | binding::BindingIntent::Adopt { .. })
                    && binding.intent.unit() == unit && binding.key() == key),
            _ => None,
        }).ok_or_else(invalid_record)?;
        let position = i64::try_from(position.0).map_err(|_| invalid_record())?;
        if *row != named.live_row(unit, position) || created.insert(key.clone(), unit).is_some() {
            return Err(invalid_record());
        }
        let stored = effects.iter().find_map(|effect| match effect {
            Effect::Put { table: target, cells, .. } if *target == table.table_ref()
                && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key) => Some(cells),
            _ => None,
        });
        let Some(stored) = stored else {
            if partial { continue; }
            return Err(invalid_record());
        };
        if !matches!(stored.get(binding::UNIT), Some(Value::Binary(value)) if *value == unit.bytes())
            || !matches!(stored.get(binding::SUBJECT), Some(Value::Binary(value)) if value.as_slice() == named.subject.as_slice())
            || !matches!(stored.get(binding::ISSUED), Some(Value::I64(value)) if *value == position)
            || erased_units::row_units(stored.get(typed::UNITS)) != vec![unit.bytes()]
        {
            return Err(invalid_record());
        }
    }
    let mut attached = BTreeSet::new();
    let mut removed = BTreeSet::new();
    for write in writes {
        match write {
            adapter::Write::Put { table, row } if *table == attachments => {
                let key = row.key();
                let issued = i64::try_from(position.0).map_err(|_| invalid_record())?;
                if !attached.insert(key.clone()) || !refs().any(|binding| {
                    matches!(binding.intent, binding::BindingIntent::Attach { descendant, .. }
                        if *row == binding.attachment_row(descendant, issued))
                }) {
                    return Err(invalid_record());
                }
                let physical = cells::cells(row)?;
                let put = effects.iter().find_map(|effect| match effect {
                    Effect::Put { table, cells, .. } if *table == attachments.table_ref()
                        && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key) => Some(cells),
                    _ => None,
                });
                if put.is_none_or(|cells| physical.iter().any(|(name, value)| cells.get(name) != Some(value)))
                    && (!partial || put.is_some())
                {
                    return Err(invalid_record());
                }
            }
            adapter::Write::Delete { table, key, valid } if *table == attachments => {
                if *valid != adapter::DeleteValidTime::All || !removed.insert(key)
                    || !refs().any(|binding| matches!(binding.intent, binding::BindingIntent::Adopt { .. })
                        && binding.attachment_key() == *key
                        && created.get(&binding.key()) == Some(&binding.intent.unit()))
                {
                    return Err(invalid_record());
                }
            }
            _ => {}
        }
    }
    let expected: BTreeSet<_> = refs().filter_map(|binding| match binding.intent {
        binding::BindingIntent::Attach { unit, descendant } if owner.is_none_or(|owner| {
            runtime.owner(head, unit.anchor().cell()) == owner
        }) => Some((unit, descendant)),
        _ => None,
    }).collect();
    let mut recorded = BTreeSet::new();
    for effect in effects {
        if let Effect::LineageAttach(attach) = effect
            && (!expected.contains(&(attach.unit, attach.descendant)) || !recorded.insert((attach.unit, attach.descendant)))
        {
            return Err(invalid_record());
        }
    }
    if recorded != expected { return Err(invalid_record()); }
    for op in ops {
        let adapter::Mutation::PutBound { table, row, bindings } = op else { continue; };
        let key = rtdb_value::place::row_key(&row.place, &row.id);
        let has_attachment = writes.iter().any(|write| match write {
            adapter::Write::Put { table: target, row: applied } if target == table && applied.key() == key => {
                let effect_units = effects.iter().find_map(|effect| match effect {
                    Effect::Put { table: target, cells, .. } if *target == table.table_ref()
                        && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key) =>
                            Some(erased_units::row_units(cells.get(typed::UNITS))),
                    _ => None,
                });
                let expected: BTreeSet<_> = row.units.iter().cloned()
                    .chain(bindings.iter().map(|binding| binding.intent.unit().bytes())).collect();
                let effect_has_units = effect_units.map_or(partial, |units| units.into_iter().eq(applied.units.iter().cloned()));
                effect_has_units && !bindings.is_empty() && applied.units == expected
            }
            _ => false,
        });
        if !has_attachment { return Err(invalid_record()); }
        let carrier_table = table.table_ref();
        let carrier_present = effects.iter().any(|effect| matches!(effect, Effect::Put { table, cells, .. }
            if *table == carrier_table && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key)));
        if carrier_present {
            let carrier = crate::typed::placer::declared_cell(head, &carrier_table, &key);
            for binding in bindings {
                let binding::BindingIntent::Adopt { descendant, unit } = binding.intent else { continue; };
                let point = binding.point(unit.anchor().cell_number());
                if !effects.iter().any(|effect| matches!(effect,
                    Effect::BindingPremise { carrier: owner, point: held, decision, adopted_from: Some(from) }
                    if *owner == carrier && *held == point && decision.unit() == unit && *from == descendant))
                {
                    return Err(invalid_record());
                }
            }
        }
    }
    for effect in effects {
        let Effect::BindingPremise { carrier, point, decision, adopted_from } = effect else { continue; };
        let unit = decision.unit();
        let named = ops.iter().any(|op| {
            let adapter::Mutation::PutBound { table, row, bindings } = op else { return false; };
            let table = table.table_ref();
            let key = rtdb_value::place::row_key(&row.place, &row.id);
            crate::typed::placer::declared_cell(head, &table, &key) == *carrier
                && bindings.iter().any(|binding| {
                    !binding.intent.attach_only()
                        && binding.point(unit.anchor().cell_number()) == *point && binding.intent.unit() == unit
                        && binding.intent.descendant() == *adopted_from
                        && (!matches!(decision, BindingDecision::Create(_)) || created.get(&binding.key()) == Some(&unit))
                })
                && effects.iter().any(|effect| matches!(effect, Effect::Put { table: target, cells, .. }
                    if *target == table && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key)))
        });
        if !named { return Err(invalid_record()); }
    }
    Ok(())
}

fn escrow_matches(
    order: &rtdb_typed::escrow::Order<'_>, result: rtdb_typed::escrow::Receipt,
    writes: &[adapter::Write], cut: Cut, principal: &[u8; 32],
    current_issuer: bool, due: Option<Timestamp>, fences: &super::super::FencePremises,
) -> bool {
    use rtdb_budget::escrow::tenure::ChargeState;
    use rtdb_typed::{bound, escrow::{Action, Order, Receipt}};
    let movement = order.movement();
    let Some((adapter::Write::Put { table, row }, other)) = writes.split_last() else { return false };
    let key = movement.bound.bound_key();
    let Some(parent) = bound::read_parent(row) else { return false };
    if *table != bound::bounds_table().table || row.key() != key.parent_key()
        || bound::read_parent_key(row).as_ref() != Some(&key)
        || !parent.accounts().is_some_and(|accounts| accounts.conserved())
    {
        return false;
    }
    let selected = movement.selected_owner(&fences.claims, fences.expected_incarnation)
        .map(|owner| movement.key_for_owner(owner));
    match *order {
        Order::Standalone(movement) if matches!(movement.request.action, Action::Issue { .. }) => {
            if !matches!((other, selected.as_ref()), ([adapter::Write::Put { table, row }], Some(block))
                if bound::is_fence_blocks_table(table) && row == &bound::fence_block_row(block, &key))
            {
                return false;
            }
        }
        Order::Standalone(movement) if matches!(movement.request.action, Action::SettleCapacity { .. }) => {
            if !other.iter().all(|write| match write {
                adapter::Write::Put { table, row } => *table == bound::bound_blocks_table().table
                    && bound_write(write, &key.id())
                    && bound::read_block(row).is_some_and(|block| block.headroom == 0 && block.lease_until == i64::MIN),
                adapter::Write::Delete { .. } => bound_write(write, &key.id()),
                _ => false,
            }) {
                return false;
            }
        }
        Order::Standalone(movement) if matches!(movement.request.action, Action::AbandonCharge(_)) => {
            if !matches!(other, [adapter::Write::Put { table, row }]
                if *table == bound::bound_blocks_table().table && row.key() == key.block_key(0)
                    && bound_write(&other[0], &key.id()))
            {
                return false;
            }
        }
        Order::Standalone(_) if !other.is_empty() => return false,
        Order::Standalone(_) => {}
        Order::Reservation { table, row, fit, .. } => {
            let Some((adapter::Write::Put { table: actual_table, row: actual }, fit_writes)) = other.split_first() else {
                return false;
            };
            let expected = rtdb_typed::judge::escrow_reservation_row(row, cut.system_time, cut.basis.version());
            if actual_table != table || actual != &expected || !actual.live_at(cut.system_time.0)
                || !fit_writes.iter().all(|write| bound_write(write, &fit.bound_key().id()))
            {
                return false;
            }
            let Action::Redeem { reservation, .. } = movement.request.action else { return false };
            let Some(deadline) = actual.expires else { return false };
            let address = rtdb_typed::escrow::reservation_address(table, &actual.key());
            let binding = selected.as_ref().and_then(|block| parent.external.charge(block, reservation))
                .and_then(|charge| charge.reservation);
            if reservation != address || binding != Some(rtdb_typed::escrow::Reservation {
                address, created_at: cut.system_time.0, deadline, installation_bound: fit.bound_key().id(),
            }) {
                return false;
            }
        }
        Order::Release { table, place, id, .. } => {
            let Action::Release(reference) = movement.request.action else { return false };
            let Some(binding) = parent.external.charge(&movement.key_for_owner(reference.owner()), reference.reservation)
                .and_then(|charge| charge.reservation)
                else { return false };
            if due.is_some_and(|deadline| deadline.0 != binding.deadline || deadline > cut.system_time) { return false; }
            let key = rtdb_value::place::row_key(place, id);
            if binding.address != rtdb_typed::escrow::reservation_address(table, &key) { return false; }
            let remaining = match other.split_first() {
                Some((adapter::Write::Delete { table: actual, key: deleted, valid: adapter::DeleteValidTime::FromCommit }, rest))
                    if actual == table && deleted == &key => rest,
                None if cut.system_time.0 >= binding.deadline => &[],
                _ => return false,
            };
            if !remaining.iter().all(|write| match write {
                adapter::Write::FoldExpired { table: folded, events, .. } => folded == table && events.iter()
                    .all(|event| event.key == key && event.deadline == binding.deadline && event.version.system_from == binding.created_at),
                _ => bound_write(write, &binding.installation_bound),
            }) {
                return false;
            }
        }
    }
    let issuer = *principal == movement.request.account.issuer;
    match (movement.request.action, result) {
        (Action::Issue { units, holder, .. }, Receipt::Issued { units: issued }) =>
            issuer && units == issued && selected.as_ref().is_some_and(|key| parent.external.block(key)
                .is_some_and(|block| block.remaining == units && block.grant.holder == holder && &block.grant.block == key)),
        (Action::Redeem { reservation, units, .. }, Receipt::Redeemed { reservation: redeemed, units: charged }) =>
            reservation == redeemed && units == charged && selected.as_ref().is_some_and(|key|
                parent.external.block(key).is_some_and(|block| block.grant.holder == *principal)
                    && parent.external.charge(key, reservation).is_some_and(|charge|
                        charge.holder == *principal && charge.units == units && charge.state == ChargeState::Held
                            && charge.reservation.is_some() == matches!(order, Order::Reservation { .. }))),
        (Action::Release(reference), Receipt::Released { reservation, returned }) => {
            let block_key = movement.key_for_owner(reference.owner());
            reference.reservation == reservation && parent.external.charge(&block_key, reservation).is_some_and(|charge| {
                let authority = current_issuer || due.is_some() || (charge.holder == *principal
                    && parent.external.block(&block_key).is_some_and(|block| {
                        block.grant.block == block_key && block.grant.holder == *principal
                    }));
                authority && matches!(charge.state, ChargeState::Released { at } if at <= cut.system_time.0
                    && (returned == 0 || (returned == charge.units && at == cut.system_time.0)))
            })
        }
        (Action::AbandonCharge(reference), Receipt::Abandoned { reservation, units }) => {
            *principal == rtdb_typed::escrow::OPERATOR_PRINCIPAL && reference.reservation == reservation
                && parent.external.charge(&movement.key_for_owner(reference.owner()), reservation).is_some_and(|charge| {
                    charge.units == units && charge.reservation.is_none()
                        && charge.state == (ChargeState::Abandoned { at: cut.system_time.0 })
                })
        }
        (Action::SettleCapacity { units }, Receipt::CapacitySettled { fits }) => {
            use rtdb_budget::escrow::bound::Mode;
            issuer && units != 0 && fits == (units <= parent.free)
                && (fits || !parent.external.has_due_reservations(cut.system_time.0))
                && (parent.mode == Mode::Exact || fits && parent.mode == Mode::Lending)
        }
        _ => false,
    }
}

/// Checks the payload of a frame put where its owner keeps it, including a subset carried by adoption.
pub(super) fn check_escrow_put(
    table: &TableName, row: &typed::Row, mut expected: StructFields<Value>, effects: &[Effect], cut: Cut, required: bool,
) -> Result<()> {
    let id = entity_id(&row.key()).as_value();
    expected.insert("_id".to_owned(), id.clone());
    expected.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    let table = table.table_ref();
    let mut puts = effects.iter().filter(|effect| matches!(effect, Effect::Put { table: target, cells, .. }
        if *target == table && cells.get("_id") == Some(&id)));
    match (puts.next(), puts.next()) {
        (None, None) if !required => Ok(()),
        (Some(Effect::Put { valid, cells, .. }), None)
            if valid.lower() == cut.system_time && valid.upper() == Timestamp::MAX && *cells == expected => Ok(()),
        _ => Err(invalid_record()),
    }
}

fn bound_write(write: &adapter::Write, id: &[u8; 32]) -> bool {
    use rtdb_typed::bound;
    match write {
        adapter::Write::Put { table, row } if *table == bound::bounds_table().table =>
            row.key() == bound::parent_key_of(id) && bound::read_parent_key(row).is_some_and(|key| key.id() == *id)
                && bound::read_parent(row).is_some_and(|parent| parent.accounts().is_some_and(|accounts| accounts.conserved())),
        adapter::Write::Put { table, row } if *table == bound::bound_blocks_table().table =>
            bound::block_bound(row) == Some(*id) && bound::block_owner(row).is_some_and(|owner| row.key() == bound::block_key_of(id, owner))
                && bound::read_block(row).is_some(),
        adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::FromCommit }
            if *table == bound::bound_blocks_table().table =>
            bound::block_owner_of_key(key).is_some_and(|owner| *key == bound::block_key_of(id, owner)),
        _ => false,
    }
}
