//! Validate a resolved record against its authenticated typed submit frame.

use rtdb_value::{coord::HOME_OWNER, id::{Iid, PlacementClass}};
use rtdb_value::retry_identity::same_slot;
use super::*;

use crate::transact::erasure_ids as erasures;

/// The checks a follower makes of an adapter record against the submit frame it carries, with no prior rows: the
/// frame decodes and binds the request, the receipt is the frame's, and a whole record repeats every lowered storage definition and row effect in order.
/// A record without a frame carries no adapter receipt.
pub(in crate::transact) fn check_record(
    tx: &ResolvedTransact, view: &rtdb_fold_persisted::head::HeadState, order: crate::model::RecordOrder,
    runtime: &dyn super::super::ReceiptReplay,
) -> Result<()> {
    let head = order.head();
    let meta = &view.meta;
    let route = runtime.route(view, &tx.receipt, tx.anchor())?;
    let (Some(frame), Some(frame_bytes)) = (tx.submit_frame()?, &tx.adapter_frame) else {
        if tx.receipt.sources_retired() {
            let request = tx.decoded_request()?;
            check_typed_identity(tx, request, head)?;
            // No bound was judged, so no arm is kept.
            if request.submission().is_none_or(|submission| submission.answered != Answered::Refused) { return Err(invalid_record()); }
        }
        return if tx.receipt.adapter.is_some() || (tx.staging_settlement().is_some() && !tx.has_erasure_staging_release())
            || tx.metadata.generation_floors().is_some()
            || tx.metadata.fence_edits().is_some() || tx.metadata.sets_globals() || tx.metadata.owner_counter_edit().is_some()
            || !tx.held_losses.is_empty()
            || tx.effects.iter().any(|effect| matches!(effect, Effect::LineageAttach(_)))
        { Err(invalid_record()) } else { Ok(()) };
    };
    let request = tx.decoded_request().map_err(|_| invalid_record())?;
    check_typed_identity(tx, request, head)?;
    let adapter = request.submission().ok_or_else(invalid_record)?;
    let (principal, submit) = (&adapter.principal, &adapter.submit);
    // The record keeps the arm its own frame says was applied or full, and no other.
    if adapter.answered != Answered::of(frame.outcome()) {
        return Err(invalid_record());
    }
    if matches!(tx.receipt.outcome, Outcome::Then)
        && super::judgment::revoked_action(meta.principal_revocations(), principal, adapter.writes_fence(), &adapter.fences)
    {
        return Err(invalid_record());
    }
    let manifest = adapter.publication_manifest;
    frame.check_metadata_digest(tx.metadata.submit_digest()?)?;
    let receipt = &tx.receipt;
    crate::transact::outcome::check_adapter_receipt(receipt)?;
    let applied = frame.head();
    let global_share = tx.carries_r114_global() && request.anchor().is_home();
    let routed = route.coordinator.filter(|_| global_share || adapter.names_binding);
    let partial = routed.is_some();
    let local_predecessor = routed.is_none_or(|coordinator| tx.kept_owner == Some(coordinator));

    if !frame.matches_order(&order, local_predecessor)
        || frame.publication_manifest() != manifest
        || tx.staging_settlement().is_some_and(|edit| {
            edit.decision_time().is_some() || edit.next.charged_bytes() >= edit.predecessor.charged_bytes()
                || (manifest.is_none() && !tx.has_erasure_staging_release())
        })
        || frame.principal() != principal || frame.retry_key() != &submit.retry_key
        || frame.fingerprint() != &tx.fingerprint
        || receipt.adapter != Some(frame.evidence(adapter::batch_digest(frame_bytes)))
    {
        return Err(invalid_record());
    }
    if submit.names_sweep().is_some() && (
        *principal != adapter::SWEEP_PRINCIPAL
        || !adapter.sole().and_then(adapter::Submit::sweep_entries).is_some_and(|entries| entries.iter().all(|entry| entry.expires <= receipt.system_time.0))
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, .. })
    ) {
        return Err(invalid_record());
    }
    if submit.names_bound_reclaim().is_some() && (
        *principal != adapter::SWEEP_PRINCIPAL || adapter.sole().and_then(adapter::Submit::bound_reclaim).is_none()
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, .. })
    ) {
        return Err(invalid_record());
    }
    if submit.names_bound_seed().is_some() && (
        *principal != adapter::SWEEP_PRINCIPAL
        || !matches!((adapter.sole().and_then(adapter::Submit::bound_seed), frame.outcome()), (Some(page), BatchOutcome::Writes { branch: adapter::Branch::Primary, writes, .. })
            if seeds_only(page, writes))
    ) {
        return Err(invalid_record());
    }
    if submit.names_index_expiry().is_some() && (
        *principal != adapter::SWEEP_PRINCIPAL
        || !adapter.sole().and_then(adapter::Submit::index_stage_expiry).is_some_and(|expiry| {
            !rtdb_index::lifecycle::stage_live_at(receipt.system_time.0, expiry.expires_at_micros)
        })
        || !matches!(frame.outcome(), BatchOutcome::Writes { branch: adapter::Branch::Primary, writes, .. }
            if matches!(writes.as_slice(), [adapter::Write::Define {
                def, lineage: adapter::Lineage::Evolves { adds, staged, .. }, visibility: None, ..
            }, ends @ ..] if adds.is_empty() && ends.iter().all(|write| matches!(write, adapter::Write::Put { table, .. }
                if *table == rtdb_typed::bound::bound_ends_table().table)) && adapter.sole().and_then(adapter::Submit::index_stage_expiry).is_some_and(|expiry|
                expiry.table == def.table && staged.iter().all(|stage| stage.index.name != expiry.name))))
    ) {
        return Err(invalid_record());
    }
    match frame.outcome() {
        BatchOutcome::Writes { branch, writes, adds: added, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => {
            let cut = receipt.timed_cut();
            if let Some(fit) = adapter.fit() {
                if !fit.admits_denials(fit_denials) {
                    return Err(invalid_record());
                }
            } else if !fit_denials.is_empty() {
                return Err(invalid_record());
            }
            // One owner's share of a publication settled across the owners of a database of shards settles that owner's edit,
            // or none where the owner holds no part (SHARD-v2 R37); a record a log holds whole always settles one.
            let share_settles_none = manifest.is_some() && tx.kept_owner.is_some();
            if manifest.is_some() && tx.staging_settlement().is_none() && !share_settles_none {
                return Err(invalid_record());
            }
            let page = adapter.sole().and_then(adapter::Submit::sweep_entries);
            if let Some(entries) = page { check_sweep(entries, writes)?; }
            if let Some(rows) = adapter.sole().and_then(adapter::Submit::bound_reclaim) { check_bound_reclaim(rows, writes)?; }
            let ops = adapter.applied_ops(*branch).ok_or_else(invalid_record)?;
            frame.check_empty_order(adapter)?;
            check_binding_writes(ops, writes, &tx.effects, receipt.basis.version(), view, runtime, partial,
                tx.kept_owner.filter(|_| partial))?;
            let operations = super::super::fences::selected_fence_operations(ops);
            let namespace = adapter.fence_namespace();
            match (tx.metadata.fence_edits(), frame.fences()) {
                (Some(edits), Some(states)) if !operations.is_empty()
                    && edits.operations() == operations.as_slice()
                    && Some(edits.namespace()) == namespace
                    && edits.incarnation() == meta.fence_incarnation() =>
                {
                    let folded = edits.fold(meta.fence_floors(), receipt.basis.version())?;
                    if folded.states != states {
                        return Err(invalid_record());
                    }
                    if adapter.sole().is_some_and(adapter::Submit::fence_only) && !writes.is_empty() {
                        return Err(invalid_record());
                    }
                }
                (None, None) if operations.is_empty() => {}
                _ => return Err(invalid_record()),
            }
            tx.metadata.check_generation_floors(ops)?;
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
                    (Some(_), adapter::Write::Delete { .. } | adapter::Write::EndExpiries { .. }) => true,
                    (None, adapter::Write::EndExpiries { .. }) | (Some(_), _) => false,
                    (None, adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::All, units }) => {
                        // The deciding view chooses the all-time span for a non-temporal table.
                        // Attachment adoption was already checked by check_binding_writes.
                        (*table == rtdb_typed::erase::binding::attachment_table() && units.is_empty())
                            || (!rtdb_typed::erase::binding::is_system_table(table)
                                && ops.iter().any(|op| matches!(op, adapter::Mutation::Delete { table: target, place, id, units: carried }
                                    if target == table && rtdb_value::place::row_key(place, id) == *key && carried == units)))
                    }
                    (None, adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::Interval(valid), units }) => {
                        ops.iter().any(|op| match op {
                            adapter::Mutation::Retract { table: target, place, id, from, to, units: carried } => target == table && carried == units
                                && rtdb_value::place::row_key(place, id) == *key
                                && adapter::Instant::retract_interval(*from, *to, receipt.system_time)
                                    .is_some_and(|requested| requested.intersection(*valid) == Some(*valid)),
                            _ => false,
                        })
                    }
                    // The deciding view chooses the span from the commit for a valid-time table. A bound block's end is the
                    // judge's own and carries no unit.
                    (None, adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::FromCommit, units }) => {
                        units.is_empty() || ops.iter().any(|op| matches!(op, adapter::Mutation::Delete { table: target, place, id, units: carried }
                            if target == table && rtdb_value::place::row_key(place, id) == *key && carried == units))
                    }
                    (None, _) => true,
                };
                if !allowed { return Err(invalid_record()); }
            }
            check_condition_adds(adapter.condition_adds(), condition_adds, writes, receipt.system_time)?;
            let mut adds = added.iter();
            let mut erased = erasures.as_slice();
            let mut losses = tx.held_losses.iter();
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
                if let adapter::Mutation::Erase(erase) = op {
                    erased = erasures::take(erased, applied.cut.through, ordinal).ok_or_else(invalid_record)?;
                    let (at, lost) = losses.next().ok_or_else(invalid_record)?;
                    // Only the erase's own hold can miss a copy, since no other hold of a version is asked for one.
                    if *at as usize != ordinal || lost.lines().iter().any(|line| line.kind == rtdb_typed::held_losses::LossKind::NotCopied
                        && erase.hold.as_ref().is_none_or(|hold| hold.id != line.hold.as_bytes()))
                    {
                        return Err(invalid_record());
                    }
                }
                if let adapter::Mutation::RowDeadline(edit) = op {
                    let expected = rtdb_typed::judge::row_deadline_receipt(edit, ordinal, frame.fingerprint(), receipt.system_time, applied.cut.through)
                        .map_err(|_| invalid_record())?;
                    if deadlines.next() != Some(&expected) { return Err(invalid_record()); }
                }
            }
            if adds.next().is_some() || !erased.is_empty() || losses.next().is_some() || deadlines.next().is_some() {
                return Err(invalid_record());
            }
            use rtdb_fold_persisted::history::CounterDecision;
            let owner = submit.owner_counter_settlement().filter(|_| !adapter.has_alternative()).map_or_else(
                || route.coordinator.unwrap_or(route.anchor_owner),
                |settlement| settlement.serving_owner,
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
                    if edit.tenure.owner != owner || edit.tenure.database != receipt.basis.database {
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
            applied_globals.set_instant_series(receipt.basis.version(), writes);
            let requested = ops.iter().filter_map(|op| match op {
                adapter::Mutation::InstantSeries(edit) => Some(edit.at_commit(receipt.system_time.0)),
                _ => None,
            });
            if !applied_globals.same_instant_series(&tx.metadata)
                || !requested.eq(tx.metadata.instant_edits().iter().cloned().map(Some))
            {
                return Err(invalid_record());
            }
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
                | adapter::Write::Define { .. } | adapter::Write::EndExpiries { .. } | adapter::Write::FoldExpired { .. } | adapter::Write::SetGlobal { .. } | adapter::Write::InstantSeries(_) => false,
            });
            if !cancelled.iter().all(|ended| removes(&ended.address.key.table, &ended.address.key.bytes)) {
                return Err(invalid_record());
            }
            for write in writes {
                if let adapter::Write::Define { def, uncovered_fields, .. } = write
                    && (!global_share || !partial || tx.kept_owner == Some(HOME_OWNER))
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
            let closed = closed_units(ops);
            let bound_blocks = (global_share && partial)
                .then(|| rtdb_typed::bound::bound_blocks_table().table.table_ref());
            let share_placements = tx.declared_placements();
            let owns = |table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>| -> Result<bool> {
                let Some(owner) = tx.kept_owner.filter(|_| partial) else { return Ok(true); };
                let snapshot = view.snapshot();
                let class = share_placements.get(table).unwrap_or_else(|| snapshot.placement(table));
                if bound_blocks.as_ref() == Some(table) {
                    let EntityId::Binary(key) = id else { return Err(invalid_record()); };
                    let holder = rtdb_typed::bound::block_owner_of_key(key).and_then(|owner| u32::try_from(owner).ok())
                        .ok_or_else(invalid_record)?;
                    return Ok(runtime.block_holder(view, holder) == owner);
                }
                let cell = super::super::row_cell(snapshot.lineage_keys(), table, class, id, cells)?;
                Ok(runtime.owner(view, cell) == owner)
            };
            if tx.metadata.fence_edits().is_some() {
                for write in writes {
                    let adapter::Write::Put { table, row } = write else { continue; };
                    if !rtdb_typed::bound::is_bound_table(table) { continue; }
                    let cells = cells::cells(row)?;
                    let id = entity_id(&row.key());
                    let required = owns(&table.table_ref(), &id, Some(&cells))?;
                    check_bound_put(table, row, cells, &tx.effects, cut, required)?;
                }
            }
            let placed = |table: &TableRef| {
                let prior = view.snapshot().placement(table);
                let class = if partial { share_placements.get(table).unwrap_or(prior) } else { prior };
                class.placed_by_key_place()
            };
            let lowered = lower(writes, &closed, applied.cut.through.0, receipt.system_time, &placed)?;
            // Candidate::write may split a lowered put at the inherited table TTL.
            let ordered_row = |effect: &Effect| matches!(effect,
                Effect::Place { .. } | Effect::Put { .. } | Effect::Delete { .. } | Effect::DeletePlaced { .. }
                | Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. });
            let mut rows = tx.effects.iter().filter(|effect| ordered_row(effect));
            let next_put = |actual: Option<&Effect>, table: &TableRef, id: &EntityId, valid, mut cells: StructFields<Value>| -> Result<()> {
                cells.insert("_id".into(), id.as_value());
                cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
                if actual != Some(&Effect::Put { table: table.clone(), valid, cells }) {
                    return Err(invalid_record());
                }
                Ok(())
            };
            let mut written = BTreeSet::new();
            // The units each deleted row and span carries, which its effect must repeat.
            let mut removals = BTreeSet::new();
            let mut declared = BTreeMap::<TableRef, PlacementClass>::new();
            let mut definitions = tx.metadata.defines().iter();
            let mut storage = BTreeMap::<TableRef, BranchTable>::new();
            for op in lowered {
                let current = |table: &TableRef| storage.get(table).or_else(|| meta.definition(table, cut.basis));
                if !partial {
                    let edit = match &op {
                        LoweredOp::TypedStorage { table, columns, domain } => Some((table,
                            super::super::candidate::typed_storage(current(table).cloned().unwrap_or_default(), columns, domain.clone())
                                .map_err(|_| invalid_record())?)),
                        LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Drop }) => Some((table,
                            super::super::candidate::dropped_storage(current(table).cloned().unwrap_or_default(), cut.basis.position()))),
                        LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Visibility(label) })
                            if Visibility::builtin(table).is_none() => {
                            let mut definition = current(table).cloned().ok_or_else(invalid_record)?;
                            definition.visibility = Some(label.clone());
                            Some((table, definition))
                        }
                        _ => None,
                    };
                    if let Some((table, definition)) = edit {
                        if !definitions.next().is_some_and(|(name, actual)| name == table && actual == &definition) {
                            return Err(invalid_record());
                        }
                        storage.insert(table.clone(), definition);
                        continue;
                    }
                }
                let snapshot = view.snapshot();
                let delete_iid = |table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>| -> Result<Option<Iid>> {
                    let class = declared.get(table).unwrap_or_else(|| snapshot.placement(table));
                    if class.column().is_none_or(|column| column == "_id") { return Ok(None); }
                    rtdb_fold_persisted::live::row_iid(snapshot.lineage_keys(), table, class, id, cells)
                        .map(Some).map_err(|_| invalid_record())
                };
                match op {
                    LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(class) }) => {
                        let prior = declared.get(&table).unwrap_or_else(|| snapshot.placement(&table));
                        if !partial && prior != &class {
                            if !prior.is_home() || class.is_home()
                                || rows.next() != Some(&Effect::Place { table: table.clone(), placement: class.clone() })
                            {
                                return Err(invalid_record());
                            }
                        }
                        if !class.is_home() { declared.insert(table, class); }
                    }
                    LoweredOp::Put { table, id, cells, valid } => {
                        if !partial {
                            // A drop followed by a fresh declaration resets even an inherited TTL.
                            let expires = current(&table).and_then(|def| def.ttl_micros)
                                .map(|ttl| super::super::candidate::expiry(cut.system_time, ttl)).transpose()
                                .map_err(|_| invalid_record())?;
                            let interval = replay_interval(valid, from_commit)?;
                            if interval.is_empty() { return Err(invalid_record()); }
                            let (live, expired) = super::super::candidate::put_intervals(interval, expires)?;
                            let tail = expired.map(|span| delete_iid(&table, &id, Some(&cells)).map(|iid| (span, iid))).transpose()?;
                            if let Some(span) = live { next_put(rows.next(), &table, &id, span, cells)?; }
                            if let Some((span, iid)) = tail {
                                check_delete(rows.next(), &table, &id, iid, span, &BTreeSet::new())?;
                            }
                        } else if owns(&table, &id, Some(&cells))? {
                            written.insert((table, id, 0u8, None));
                        }
                    }
                    LoweredOp::CloseUnits(units) if !partial => {
                        for unit in units {
                            next_put(rows.next(), &erased_units::marker_table(), &erased_units::marker_id(&unit),
                                rtdb_value::time::Interval::ALL, StructFields::default())?;
                        }
                    }
                    LoweredOp::CloseUnits(units) => {
                        written.extend(units.iter().map(|unit| (erased_units::marker_table(), erased_units::marker_id(unit), 0, None)));
                    }
                    LoweredOp::Delete { table, id, locality, valid, units } => {
                        let interval = replay_interval(valid, from_commit)?;
                        let span = (interval.lower(), interval.upper());
                        let cells = locality.map(|locality| StructFields::from([(typed::PLACE.to_owned(), locality.as_value())]));
                        if !partial {
                            let iid = delete_iid(&table, &id, cells.as_ref())?;
                            check_delete(rows.next(), &table, &id, iid, interval, &units)?;
                        } else if owns(&table, &id, cells.as_ref())? {
                            written.insert((table.clone(), id.clone(), 1, Some(span)));
                            if !units.is_empty() { removals.insert((table, id, span, units)); }
                        }
                    }
                    LoweredOp::Row(RowEffect::Delete { table, ids, valid }) => {
                        let interval = replay_interval(valid, from_commit)?;
                        let span = (interval.lower(), interval.upper());
                        for id in ids {
                            if !partial {
                                let iid = delete_iid(&table, &id, None)?;
                                check_delete(rows.next(), &table, &id, iid, interval, &BTreeSet::new())?;
                            } else if owns(&table, &id, None)? {
                                written.insert((table.clone(), id, 1, Some(span)));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::DeletePlaced { table, rows: placed_rows, valid }) => {
                        let interval = replay_interval(valid, from_commit)?;
                        let span = (interval.lower(), interval.upper());
                        for row in placed_rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            if !partial {
                                let iid = delete_iid(&table, &row.id, Some(&cells))?;
                                check_delete(rows.next(), &table, &row.id, iid, interval, &BTreeSet::new())?;
                            } else if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 1, Some(span)));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::Erase { table, ids, .. }) => {
                        for id in ids {
                            if !partial {
                                if rows.next() != Some(&Effect::Erase { table: table.clone(), id }) {
                                    return Err(invalid_record());
                                }
                            } else if owns(&table, &id, None)? {
                                written.insert((table.clone(), id, 2, None));
                            }
                        }
                    }
                    LoweredOp::Row(RowEffect::ErasePlaced { table, rows: placed_rows, .. }) => {
                        for row in placed_rows {
                            let cells = StructFields::from([(typed::PLACE.to_owned(), row.locality.as_value())]);
                            if !partial {
                                let iid = delete_iid(&table, &row.id, Some(&cells))?.ok_or_else(invalid_record)?;
                                if rows.next() != Some(&Effect::EraseIid { table: table.clone(), id: row.id, iid }) {
                                    return Err(invalid_record());
                                }
                            } else if owns(&table, &row.id, Some(&cells))? {
                                written.insert((table.clone(), row.id, 2, None));
                            }
                        }
                    }
                    LoweredOp::EraseVersions { table, id, versions, ends_visible, .. } if !partial => {
                        let EntityId::Binary(key) = &id else { return Err(invalid_record()); };
                        let class = declared.get(&table).unwrap_or_else(|| snapshot.placement(&table));
                        let iid = crate::typed::placer::row_iid(snapshot.lineage_keys(), class, &table, key)
                            .map_err(|_| invalid_record())?;
                        if !matches!(rows.next(), Some(Effect::EraseVersions {
                            table: actual, id: address, iid: routed, versions: marks, ends_visible: ends, ..
                        }) if actual == &table && address == &id && *routed == iid && marks == &versions && *ends == ends_visible) {
                            return Err(invalid_record());
                        }
                    }
                    LoweredOp::EraseVersions { table, id, .. } if owns(&table, &id, None)? => {
                        written.insert((table, id, 2, None));
                    }
                    _ => {}
                }
            }
            if !partial && (rows.next().is_some() || definitions.next().is_some()) { return Err(invalid_record()); }
            // An erase that leaves rows to later records names only those that the batch changes in another way too.
            if tx.effects.iter().any(|effect| matches!(effect, Effect::RowsOwed { .. }))
                && (partial || closed.is_empty() || !rtdb_typed::erase::parts::names_only_changed(writes))
            {
                return Err(invalid_record());
            }
            let effected = tx.effects.iter().filter(|effect| (partial || !ordered_row(effect))
                && !effect.is_tally() && !matches!(effect,
                Effect::Place { .. } | Effect::BindingPremise { .. } | Effect::LineageAttach(_) | Effect::RowsOwed { .. }
            )).map(|effect| match effect {
                Effect::Put { table, cells, .. } => match cells.get("_id") {
                    Some(Value::Binary(key)) => Ok((table.clone(), entity_id(key), 0, None)),
                    _ => Err(invalid_record()),
                },
                Effect::Delete { table, id, valid, .. } | Effect::DeletePlaced { table, id, valid, .. } => {
                    Ok((table.clone(), id.clone(), 1, Some((valid.lower(), valid.upper()))))
                }
                Effect::Erase { table, id } | Effect::EraseIid { table, id, .. } | Effect::EraseVersions { table, id, .. } => {
                    Ok((table.clone(), id.clone(), 2, None))
                }
                _ => Err(invalid_record()),
            }).collect::<Result<BTreeSet<_>>>()?;
            let removed = tx.effects.iter().filter(|_| partial).filter_map(|effect| match effect {
                Effect::Delete { table, id, valid, units } | Effect::DeletePlaced { table, id, valid, units, .. } if !units.is_empty() =>
                    Some((table.clone(), id.clone(), (valid.lower(), valid.upper()), units.clone())),
                _ => None,
            }).collect::<BTreeSet<_>>();
            let folded = writes.iter().filter_map(|write| {
                let adapter::Write::FoldExpired { table, place, projection, events } = write else { return None; };
                let events = events.clone();
                (!events.is_empty()).then_some((table, place, projection, events))
            }).collect::<Vec<_>>();
            let applied_folds = tx.effects.iter().filter_map(|effect| match effect {
                Effect::FoldExpired { table, place, projection, events } => Some((table, place, projection, events.clone())),
                _ => None,
            }).collect::<Vec<_>>();
            let effects_match = if partial && tx.kept_owner.is_none() {
                // A handoff can retain a subset of a previously authenticated owner share.
                effected.is_subset(&written) && removed.is_subset(&removals)
            } else {
                written == effected && removed == removals
            };
            if !effects_match || folded != applied_folds
                || tx.declared_placements().iter().any(|(table, class)| declared.get(table) != Some(class))
            {
                return Err(invalid_record());
            }
        }
        BatchOutcome::Refused(cause) => {
            let mut effects = reclaim_effects(frame.reclaimed_bounds(), receipt.timed_cut())?;
            if let Some(shard) = tx.kept_owner {
                effects.retain(|effect| crate::typed::bound_places::effect_owner(view, effect) == Some(shard));
            }
            if tx.effects != effects || !tx.metadata.is_empty() || !tx.held_losses.is_empty()
            {
                return Err(invalid_record());
            }
            if let Refusal::Fence(cause) = cause
                && !adapter.fences.claims.iter().any(|claim| claim.fence == cause.fence())
            {
                return Err(invalid_record());
            }
            if let Some((branch, disclosure)) = cause.bound_denial() {
                check_bound_crossing(adapter.kept_ops(), adapter.condition_adds(), branch, disclosure)?;
            }
        }

    }
    Ok(())
}

/// Frame decoding checks the contiguous result ordinals. Bind every one to
/// the selected request and the corresponding put before any arm edits.
/// A follower has no opening row with which to rejudge the condition.
fn check_condition_adds(
    condition: &[adapter::BoundedAdd], results: &[adapter::AddResult], writes: &[adapter::Write], time: Timestamp,
) -> Result<()> {
    if condition.len() != results.len() || writes.len() < condition.len() { return Err(invalid_record()); }
    for ((add, result), write) in condition.iter().zip(results).zip(writes) {
        let adapter::Write::Put { table, row } = write else { return Err(invalid_record()) };
        let Some(typed::Value::Int64(next)) = row.columns.get(&add.column) else { return Err(invalid_record()) };
        if result.effective_delta != add.delta || table != &add.table || row.place != add.place || row.id != add.id
            || !row.live_at(time.0) || !(add.min..=add.max).contains(next) || next.checked_sub(add.delta).is_none()
        {
            return Err(invalid_record());
        }
    }
    Ok(())
}

/// A stale page may skip a row or end a subset of its expiry postings.
/// Deleting the row consumes the complete nominated group, in page order.
fn check_sweep(entries: &[adapter::ExpiryEntry], writes: &[adapter::Write]) -> Result<()> {
    let mut pending = writes.iter().peekable();
    for group in entries.chunk_by(|a, b| a.table == b.table && a.key == b.key) {
        let first = &group[0];
        let delete = pending.next_if(|write| matches!(write,
            adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::All, units }
                if table == &first.table && key == &first.key && units.is_empty())).is_some();
        let Some(adapter::Write::EndExpiries { expiries, .. }) = pending.next_if(|write| matches!(write,
            adapter::Write::EndExpiries { table, key, .. } if table == &first.table && key == &first.key))
        else {
            if delete { return Err(invalid_record()); }
            continue;
        };
        if expiries.is_empty() || (delete && expiries.len() != group.len())
            || expiries.iter().any(|expiry| group.binary_search_by_key(expiry, |entry| entry.expires).is_err())
        {
            return Err(invalid_record());
        }
    }
    if pending.any(|write| !matches!(write, adapter::Write::FoldExpired { .. })) { return Err(invalid_record()); }
    Ok(())
}

/// A reclamation deletes only rows its page nominated, in the page's order. The page kept the others.
fn check_bound_reclaim(rows: &[adapter::LedgerRow], writes: &[adapter::Write]) -> Result<()> {
    let mut nominated = rows.iter();
    let exact = writes.iter().all(|write| matches!(write,
        adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::All, units }
            if units.is_empty() && nominated.any(|row| row.table == *table && row.key == *key)));
    if exact { Ok(()) } else { Err(invalid_record()) }
}

/// A seeding page advances its own seed to where it read and otherwise moves only the ledger.
fn seeds_only(page: &adapter::BoundSeedPage, writes: &[adapter::Write]) -> bool {
    use rtdb_typed::bound::{SeedRow, bound_seeds_table, is_bound_table};
    let seeds = bound_seeds_table().table;
    let [adapter::Write::Put { table, row }, moved @ ..] = writes else { return false };
    *table == seeds
        && SeedRow::read(row).is_some_and(|seed| seed.table == page.table && seed.index == page.index && seed.generation == page.generation
            && seed.whole == page.through.is_none() && seed.reached == page.through.clone().or_else(|| page.after.clone()))
        && moved.iter().all(|write| matches!(write, adapter::Write::Put { table, .. } | adapter::Write::Delete { table, .. }
            if is_bound_table(table) && *table != seeds))
}

fn check_bound_crossing(
    ops: &[adapter::Mutation], adds: &[adapter::BoundedAdd], branch: adapter::Branch, disclosure: &adapter::CapacityDisclosure,
) -> Result<()> {
    use adapter::{BoundDisposition, Mutation, SubmitSite};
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
    fn replay_needs_each_condition_occurrence_even_when_the_net_is_zero() {
        let table = TableName::new("app", "stock").unwrap();
        let add = |id, delta| BoundedAdd {
            table: table.clone(), place: vec![1], id: vec![id], column: "units".into(), delta,
            min: 0, max: 10, overflow: rtdb_index::total::Overflow::Refuse, expires: Some(12),
            units_on_create: BTreeSet::new(), bound_debits: BoundDebits::default(), bindings: Vec::new(),
        };
        let put = |id| adapter::Write::Put { table: table.clone(), row: typed::Row {
            place: vec![1], id: vec![id], units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS,
            expires: Some(12), columns: [("units".into(), typed::Value::Int64(2))].into(),
        }};
        let condition = [add(1, 1), add(2, 0), add(3, -1)];
        let results = [
            adapter::AddResult { mutation_ordinal: 0, effective_delta: 1 },
            adapter::AddResult { mutation_ordinal: 1, effective_delta: 0 },
            adapter::AddResult { mutation_ordinal: 2, effective_delta: -1 },
        ];
        let writes = [put(1), put(2), put(3)];
        assert!(check_condition_adds(&condition, &results, &writes, Timestamp(11)).is_ok());
        assert!(check_condition_adds(&condition, &[], &writes, Timestamp(11)).is_err());
        assert!(check_condition_adds(&condition, &results, &writes[..2], Timestamp(11)).is_err());
        assert!(check_condition_adds(&condition, &results, &[put(1), put(3), put(2)], Timestamp(11)).is_err());
        assert!(check_condition_adds(&condition, &results, &writes, Timestamp(12)).is_err());
        assert!(check_condition_adds(&[], &[], &[], Timestamp(11)).is_ok());
        assert!(check_condition_adds(&[], &results, &writes, Timestamp(11)).is_err());
    }

    #[test]
    fn sweep_cannot_omit_or_duplicate_the_ends_of_a_deleted_row() {
        let table = TableName::new("app", "stock").unwrap();
        let key = rtdb_value::place::row_key(b"place", b"id");
        let page = [1, 2].map(|expires| adapter::ExpiryEntry { table: table.clone(), key: key.clone(), expires });
        let delete = adapter::Write::Delete {
            table: table.clone(), key: key.clone(), valid: adapter::DeleteValidTime::All, units: BTreeSet::new(),
        };
        let end = |expiries| adapter::Write::EndExpiries { table: table.clone(), key: key.clone(), expiries };
        assert!(check_sweep(&page, &[]).is_ok());
        assert!(check_sweep(&page, &[end([1].into())]).is_ok());
        assert!(check_sweep(&page, &[delete.clone(), end([1, 2].into())]).is_ok());
        assert!(check_sweep(&page, &[delete.clone()]).is_err());
        assert!(check_sweep(&page, &[delete, end([2].into())]).is_err());
        assert!(check_sweep(&page, &[end([1].into()), end([1].into())]).is_err());
    }

    #[test]
    fn redeclaration_after_drop_does_not_inherit_the_old_ttl() {
        use super::super::super::candidate::{dropped_storage, typed_storage};
        let prior = BranchTable { ttl_micros: Some(5), ..BranchTable::default() };
        let evolved = typed_storage(prior, &StructFields::new(), None).unwrap();
        assert_eq!(evolved.ttl_micros, Some(5));
        let fresh = typed_storage(dropped_storage(evolved, 9), &StructFields::new(), None).unwrap();
        assert_eq!(fresh.generation, 9);
        assert_eq!(fresh.ttl_micros, None);
        assert!(!fresh.dropped);
    }

    #[test]
    fn a_placed_delete_must_address_the_derived_row() {
        let table = TableRef::new("app", "stock");
        let id = entity_id(b"row");
        let units = BTreeSet::new();
        let iid = Iid([1; 16]);
        let placed = Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid, valid: Interval::ALL, units: units.clone() };
        let check = |expected| check_delete(Some(&placed), &table, &id, expected, Interval::ALL, &units);
        assert!(check(Some(iid)).is_ok());
        assert!(check(Some(Iid([2; 16]))).is_err());
        assert!(check(None).is_err());
        let ordinary = Effect::Delete { table: table.clone(), id: id.clone(), valid: Interval::ALL, units: units.clone() };
        assert!(check_delete(Some(&ordinary), &table, &id, Some(iid), Interval::ALL, &units).is_err());
    }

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
            bindings: Vec::new(),
        };
        let submit = adapter::Submit {
            fence_lineage: None, blinding: None,
            database_id: [1; 32], retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(), guards: Vec::new(),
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
        assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &disclosure).is_ok());
        for site in [SubmitSite::Primary, SubmitSite::Alternative] {
            let mut changed = disclosure.clone();
            changed.first_crossing.as_mut().unwrap().site = site;
            assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &changed).is_err());
        }
        let mut missing = disclosure.clone();
        missing.contributors.condition_adds.clear();
        assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &missing).is_err());
        let mut wrong = disclosure;
        wrong.index = "another_total".into();
        assert!(check_bound_crossing(&submit.ops, submit.selected_adds(Branch::Primary), Branch::Primary, &wrong).is_err());
    }
}

fn check_delete(
    actual: Option<&Effect>, table: &TableRef, id: &EntityId, expected: Option<Iid>, span: Interval, units: &BTreeSet<Vec<u8>>,
) -> Result<()> {
    let (target, key, address, valid, carried) = match actual {
        Some(Effect::Delete { table, id, valid, units }) => (table, id, None, valid, units),
        Some(Effect::DeletePlaced { table, id, iid, valid, units }) => (table, id, Some(*iid), valid, units),
        _ => return Err(invalid_record()),
    };
    if target != table || key != id || address != expected || *valid != span || carried != units {
        return Err(invalid_record());
    }
    Ok(())
}

fn replay_interval(valid: Option<ValidTime>, from_commit: rtdb_value::time::Interval) -> Result<rtdb_value::time::Interval> {
    match valid {
        Some(ValidTime::Literal(interval)) => Ok(interval),
        None => Ok(from_commit),
        Some(_) => Err(invalid_record()),
    }
}

fn check_binding_writes(
    ops: &[adapter::Mutation], writes: &[adapter::Write], effects: &[Effect], position: Version,
    head: &rtdb_fold_persisted::head::HeadState, runtime: &dyn super::super::ReceiptReplay, partial: bool,
    owner: Option<u32>,
) -> Result<()> {
    use rtdb_typed::erase::binding::{self, BindingDecision, BoundUnit};
    let table = binding::table();
    let attachments = binding::attachment_table();
    let refs = || ops.iter().flat_map(adapter::Mutation::binding_refs);
    // Each carrier of bindings: a bound put names its exact units, and a bound add only the units it binds, since a
    // live counter keeps its own.
    let carriers = || ops.iter().filter_map(|op| match op {
        adapter::Mutation::PutBound { table, row, bindings } =>
            Some((table, rtdb_value::place::row_key(&row.place, &row.id), bindings, Some(&row.units))),
        adapter::Mutation::Add(add) if !add.bindings.is_empty() =>
            Some((&add.table, rtdb_value::place::row_key(&add.place, &add.id), &add.bindings, None)),
        _ => None,
    });
    let mut created = BTreeMap::new();
    for write in writes {
        let adapter::Write::Put { table: target, row } = write else { continue; };
        if *target != table { continue; }
        let Some(typed::Value::Binary(bytes)) = row.columns.get(binding::UNIT) else { return Err(invalid_record()); };
        let unit = BoundUnit::from_bytes(bytes).ok_or_else(invalid_record)?;
        let key = row.key();
        let named = refs().find(|binding| matches!(binding.intent, binding::BindingIntent::Propose(_) | binding::BindingIntent::Adopt { .. })
            && binding.intent.unit() == unit && binding.key() == key).ok_or_else(invalid_record)?;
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
            adapter::Write::Delete { table, key, valid, units } if *table == attachments => {
                if !units.is_empty() || *valid != adapter::DeleteValidTime::All || !removed.insert(key)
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
    for (table, key, bindings, units) in carriers() {
        let has_attachment = writes.iter().any(|write| match write {
            adapter::Write::Put { table: target, row: applied } if target == table && applied.key() == key => {
                let effect_units = effects.iter().find_map(|effect| match effect {
                    Effect::Put { table: target, cells, .. } if *target == table.table_ref()
                        && matches!(cells.get("_id"), Some(Value::Binary(id)) if *id == key) =>
                            Some(erased_units::row_units(cells.get(typed::UNITS))),
                    _ => None,
                });
                let bound: BTreeSet<_> = bindings.iter().map(|binding| binding.intent.unit().bytes()).collect();
                let carried = match units {
                    Some(units) => applied.units == units.iter().cloned().chain(bound).collect::<BTreeSet<_>>(),
                    None => bound.is_subset(&applied.units),
                };
                let effect_has_units = effect_units.map_or(partial, |units| units.into_iter().eq(applied.units.iter().cloned()));
                effect_has_units && !bindings.is_empty() && carried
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
        let named = carriers().any(|(table, key, bindings, _)| {
            let table = table.table_ref();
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

/// Checks the payload of a frame put where its owner keeps it, including a subset carried by adoption.
pub(super) fn check_bound_put(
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

/// A firing refusal has no SubmitFrame, but what its record keeps of the request still binds its slot and digest.
fn check_typed_identity(tx: &ResolvedTransact, request: &Recorded, head: Cut) -> Result<()> {
    let submission = request.submission().ok_or_else(invalid_record)?;
    if super::receipt_admission::check_seat(head, &submission.principal, &submission.submit, &request.key).is_err()
        || !same_slot(request.key.as_bytes(), None, tx.receipt.key.as_bytes(), tx.receipt_namespace)
        || crate::adapter::recorded_fingerprint(submission, request.custody_edep(), request.client_admission_digest())? != tx.fingerprint
    {
        return Err(invalid_record());
    }
    Ok(())
}
