//! Read selection and the typed predecessor supplied to the judge.

use super::*;

/// The reads a first resolve round of a typed submission makes beyond its receipt: the definition registry, each row
/// it writes or adds to, the rows each `absent` guard that pins no `_id` seeks at its places, the change index entries
/// of each `unchanged` guard's places after its basis, and that basis's batch time. Only a guard selecting every place,
/// which admission grants the writer epoch alone, seeks a whole table or its whole change index.
/// What these reads reveal (a family's member places, the rows a change, unit or expiry entry names, the tables an
/// erase reaches) the next round reads.
pub(in crate::transact) fn read_keys(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &dyn Fn(&TableRef) -> rtdb_value::id::PlacementClass, request: &super::super::AdapterSubmission,
    meta: &rtdb_fold_persisted::history::DbHead, keys: &mut BTreeSet<ReadKey>,
) {
    let submit = &request.submit;
    let typed_point = |table: &TableRef, key: &[u8]| {
        let placement = class(table);
        if let Some(namespace) = meta.index().tenancy_namespace(table, meta.head().basis)
            && let Ok((iid, _)) = crate::typed::placer::sliced_address(lineage_keys, &placement, namespace, table, key)
        {
            return ReadKey::Point { table: table.clone(), iid };
        }
        typed_point(lineage_keys, &placement, table, key)
    };
    if let Some(expiry) = submit.index_stage_expiry() {
        keys.insert(point(lineage_keys, &cells::definitions(), &entity_id(&cells::definition_id(&expiry.table))));
        return;
    }
    keys.insert(whole_table(&cells::definitions()));
    for (table, key) in submit.rows() {
        keys.insert(typed_point(&table.table_ref(), &key));
    }
    for unit in submit.put_units() {
        keys.insert(point(lineage_keys, &erased_units::marker_table(), &erased_units::marker_id(&unit)));
    }
    // Every parent of a table a definition names, at the owners of the bound place (R59 and R87 §2.7.1).
    for table in rtdb_typed::bound::defined_tables(submit) {
        keys.insert(range(&rtdb_typed::bound::bounds_table().table.table_ref(), rtdb_typed::bound::parents_range(&table)));
    }
    for (table, key) in submit.removable() {
        keys.extend(deadline_ranges(&table.table_ref(), key.as_deref()).into_iter().map(|range| ReadKey::Seek {
            table: rtdb_fold_persisted::row_deadlines::row_deadlines_table(), lo: range.0, hi: range.1,
        }));
    }
    for guard in submit.selection_guards() {
        if guard.indexed_basis().is_some() { continue; }
        match guard {
            adapter::Guard::Absent { predicate } => match predicate.pinned_keys() {
                Some(pinned) => keys.extend(pinned.iter().map(|key| typed_point(&predicate.table.table_ref(), key))),
                None if request.staged_absent.contains_key(predicate) => {
                    let (through, _) = request.staged_absent[predicate];
                    keys.extend(change_keys(predicate, through));
                    keys.insert(ReadKey::BatchTime { pos: through });
                }
                None => keys.extend(sought_keys(predicate)),
            },
            adapter::Guard::Unchanged { predicate, since } => {
                let after = request.staged_unchanged.get(&(predicate.clone(), *since)).map_or(*since, |(through, _)| *through);
                keys.extend(change_keys(predicate, after));
                keys.insert(ReadKey::BatchTime { pos: *since });
            }
            adapter::Guard::Witnessed { .. } | adapter::Guard::Answer { .. } | adapter::Guard::Global { .. } => {}
        }
    }
}

fn range(table: &TableRef, (lo, hi): KeyRange) -> ReadKey {
    ReadKey::Seek { table: table.clone(), lo, hi }
}

/// How an `absent` guard that pins no `_id` seeks its rows.
pub(super) enum GuardSeek {
    /// The `units` entries of the unit its filter requires, at every place.
    Units(Vec<u8>),
    /// The expiry index, at each place and family, where its filter bounds `_expires` above.
    Expires(Option<i64>, i64),
    /// The rows at its places ([`PlaceSeeks`]), the whole table where it selects every place.
    Places,
}

impl GuardSeek {
    pub(super) fn of(predicate: &Predicate) -> Self {
        let filter = predicate.filter.as_ref();
        if let Some(unit) = filter.and_then(index::sought_unit) {
            return Self::Units(unit);
        }
        match filter.and_then(index::expiry_range) {
            Some((from, to)) if !predicate.every_place() => Self::Expires(from, to),
            _ => Self::Places,
        }
    }
}

/// The first seeks of an `absent` guard's rows ([`GuardSeek`]): the required unit's entries; the expiry index at each
/// place and family; or each explicit place's rows and each family's member places, or the whole table.
pub(super) fn sought_keys(predicate: &Predicate) -> Vec<ReadKey> {
    let name = &predicate.table;
    match GuardSeek::of(predicate) {
        GuardSeek::Units(unit) => vec![range(&Index::Units.of(name), index::unit_entries(&unit))],
        GuardSeek::Expires(from, to) => {
            let expires = Index::Expires.of(name);
            predicate.places.iter().map(|place| range(&expires, index::expiring_at(place, from, Some(to))))
                .chain(predicate.families.iter().map(|family| range(&expires, index::family_entries(family))))
                .collect()
        }
        GuardSeek::Places => {
            let table = name.table_ref();
            let seeks = PlaceSeeks::of(predicate);
            let places = Index::Places.of(name);
            seeks.row_ranges(std::iter::empty()).into_iter().map(|rows| range(&table, rows))
                .chain(seeks.family_ranges().into_iter().map(|family| range(&places, family)))
                .collect()
        }
    }
}

/// The change index entries of a predicate's places after `since` ([`PlaceSeeks::change_ranges`]): each explicit
/// place's from `since + 1`, each family's whole and, for every place, the whole index, the entries at or below `since`
/// dropped once read.
pub(super) fn change_keys(predicate: &Predicate, since: u64) -> Vec<ReadKey> {
    let changes = Index::Changes.of(&predicate.table);
    PlaceSeeks::of(predicate).change_ranges(since).into_iter().map(|entries| range(&changes, entries)).collect()
}

/// The adapter's view of the decision's head.
pub(super) fn head(view: &View<'_>) -> Head {
    let position = view.cut.basis.position();
    Head {
        cut: LogCut { log: LogId::of(view.cut.basis.database), through: Version(position) },
        time: (position > 0).then_some(view.cut.system_time),
    }
}

/// The predecessor a submission resolves against, read once from the prefetched view: the definitions, the visible
/// versions of every row it names, the rows each `absent` guard seeks at its places, the changes at each `unchanged`
/// guard's places, the versions its erases reach, whether an erase closed each unit a row it puts or reads carries,
/// and its receipt.
pub(super) struct ViewPredecessor<'view, 'reads> {
    view: &'view View<'reads>,
    generation_floors: rtdb_typed::generation_floor::GenerationFloors,
    pub(super) global_through: Version,
    pub(super) observed_arm: Option<adapter::Branch>,
    family_erasures: std::sync::Arc<rtdb_fold_core::erasure::LineageErasures>,
    head: Head,
    key: Vec<u8>,
    publication_manifest: Option<[u8; 32]>,
    receipt: Option<RetainedReceipt>,
    escrow_retry_floor: Option<i64>,
    definitions: BTreeMap<TableName, Defined>,
    reaction_keys: BTreeMap<TableName, Vec<rtdb_typed::changes::DeclaredReactionKey>>,
    label_columns: BTreeMap<TableName, String>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    bindings: BTreeMap<(rtdb_typed::erase::binding::BindingRef, adapter::Key), rtdb_typed::erase::binding::BindingEvidence>,
    pub(super) binding_time: rtdb_typed::erase::binding::BindingTime,
    binding_adoption: Option<std::sync::Arc<rtdb_typed::erase::binding::AdoptionEvidence>>,
    expiry_versions: BTreeMap<(TableName, Vec<u8>), rtdb_index::projection::VersionId>,
    pub(super) unique_counts: BTreeMap<UniqueRead, u64>,
    sought: BTreeMap<Predicate, Vec<typed::Row>>,
    changes: BTreeMap<(Predicate, Version), std::result::Result<TableChanges, ChangeError>>,
    indexed_guards: BTreeMap<(Predicate, Option<Version>), std::result::Result<IndexedGuardSelection, IndexedGuardError>>,
    witnesses: BTreeMap<Vec<u8>, WitnessCheck>,
    answers: BTreeMap<(Vec<u8>, [u8; 32]), WitnessCheck>,
    unit_versions: Vec<UnitVersion>,
    hold_family: Option<std::sync::Arc<[adapter::FamilyHoldVersion]>>,
    /// Each unit read, with whether an erase at or before the head closed it.
    erased: BTreeMap<Vec<u8>, bool>,
    /// Coverage at the decision basis for each new projection a define names.
    coverage: BTreeMap<(TableName, [u8; 32]), SectionCoverage>,
    /// The row deadlines armed at the head on each row a branch may remove (by key) and each table it may drop (no
    /// key): the deadlines a removal cancels.
    deadlines: BTreeMap<(TableName, Option<Vec<u8>>), Vec<HeldDeadline>>,
    has_open_ancestor: bool,
    /// Where a row's spend of an escrowed bound is charged (SHARD-v2 R59): `None` while no shard owns a placed range, when every
    /// row spends `Home`'s block.
    bound_owners: Option<BoundOwners>,
}

/// The owner of a typed row's cell at the head: the shard whose block of a bound the row spends.
struct BoundOwners {
    locator: crate::typed::placer::Locator,
    placement: rtdb_fold_persisted::history::ShardPlacement,
}

impl<'view, 'reads> ViewPredecessor<'view, 'reads> {
    pub(super) fn read(
        view: &'view View<'reads>, key: Vec<u8>, request: &super::super::AdapterSubmission, stored: Option<&StoredReceipt>,
        retention: std::time::Duration, assigned: Option<Timestamp>, typed_places: crate::typed::placer::TypedPlaces,
        answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
    ) -> Result<Self> {
        let submit = &request.submit;
        let head = head(view);
        let retention = adapter_receipt_retention(retention, view.meta().readable_window());
        let receipt = receipt_admission::read(view, stored, head.cut.log, retention)?;
        let mut predecessor = Self {
            view,
            generation_floors: view.meta().generation_floors().clone(),
            global_through: head.cut.through, observed_arm: None,
            family_erasures: view.head.snapshot().lineage_erasures().clone(),
            head, key, publication_manifest: request.publication_manifest, receipt,
            escrow_retry_floor: view.meta().witnessed_lo().map(|lo| {
                lo.0.saturating_sub(i64::try_from(retention.as_micros()).unwrap_or(i64::MAX))
            }),
            definitions: BTreeMap::new(), reaction_keys: BTreeMap::new(), label_columns: BTreeMap::new(), rows: BTreeMap::new(), expiry_versions: BTreeMap::new(),
            bindings: BTreeMap::new(),
            binding_time: Default::default(),
            binding_adoption: request.binding_adoption.clone(),
            unique_counts: BTreeMap::new(), sought: BTreeMap::new(),
            changes: BTreeMap::new(), indexed_guards: BTreeMap::new(), witnesses: BTreeMap::new(), answers: BTreeMap::new(), unit_versions: Vec::new(), erased: BTreeMap::new(),
            hold_family: request.hold_family.clone(),
            coverage: BTreeMap::new(), deadlines: BTreeMap::new(),
            has_open_ancestor: !view.meta().ancestors().is_empty() && !request.closed_ancestors,
            bound_owners: view.meta().shard_placement().has_placed_owners().then(|| BoundOwners {
                locator: crate::typed::placer::Locator::new(view.head, typed_places),
                placement: view.meta().shard_placement().clone(),
            }),
        };
        if predecessor.receipt.is_some() {
            return Ok(predecessor);
        }
        if let Some(expiry) = submit.index_stage_expiry() {
            let registry = cells::definitions();
            let id = entity_id(&cells::definition_id(&expiry.table));
            let iid = view.reads.entity_iid(&registry, &id)?;
            let events = unmasked(view, &registry, view.reads.point(&registry, iid)?);
            if let Some(StoredOperation::Put(stored)) = events.into_iter().next().map(|event| event.operation) {
                let defined = cells::decode_definition(&stored)?;
                if defined.def.table != expiry.table { return Err(invalid_record()); }
                predecessor.definitions.insert(expiry.table.clone(), defined);
            }
            return Ok(predecessor);
        }
        predecessor.definitions = definitions(view)?;
        if let Some(keys) = view.reads.reaction_keys() {
            predecessor.reaction_keys = keys.bind(|table| predecessor.definitions.get(table).map(|defined| &defined.def))?;
        }
        let Some(assigned) = assigned else { return Ok(predecessor) };
        if submit.fit_condition().is_some() {
            if rtdb_typed::bound::require_fit_clearance(submit, &request.visibility, &predecessor, assigned.0).is_err() {
                return Ok(predecessor);
            }
        }
        let assigned = Some(assigned).filter(|time| submit.within.is_none_or(|within| within.judge(*time).is_ok()));
        predecessor.label_columns = predecessor.definitions.keys().filter_map(|table| {
            let visibility = view.meta().visibility(&table.table_ref())?;
            Some((table.clone(), visibility.column.clone()))
        }).collect();
        predecessor.coverage = definition_coverage(view, &predecessor.definitions, submit)?;
        predecessor.read_guards(request, submit.selection_guards(), assigned, answer_replays, submit.rows())?;
        if let (Some(at), Some(rtdb_typed::escrow::Order::Release { table, place, id, .. })) = (assigned, submit.external_escrow()) {
            let key = rtdb_value::place::row_key(place, id);
            if predecessor.rows.get(&(table.clone(), key.clone())).is_some_and(|rows| rows.iter().any(|row| row.valid.contains(at.0))) {
                let table_ref = table.table_ref();
                let iid = view.reads.entity_iid(&table_ref, &entity_id(&key))?;
                let events = unmasked(view, &table_ref, view.reads.point(&table_ref, iid)?);
                let event = events.iter().find(|event| matches!(event.operation, StoredOperation::Erase) || event.valid_time.contains(at))
                    .filter(|event| matches!(event.operation, StoredOperation::Put(_))).ok_or_else(invalid_record)?;
                predecessor.expiry_versions.insert((table.clone(), key), expiry_event_version(event));
            }
        }
        // The parents of every bound of a table a definition names, read whole: the judge deletes those the definition ends, and every
        // block they list, in the same commit (SHARD-v2 R59).
        let parents = predecessor.definitions.get(&rtdb_typed::bound::bounds_table().table).ok_or_else(invalid_record)?;
        let parents_table = parents.def.table.table_ref();
        let bounded = rtdb_typed::bound::defined_tables(submit).into_iter()
            .filter(|table| predecessor.definitions.get(table).is_some_and(|defined| rtdb_typed::bound::bounded(&defined.def).next().is_some()));
        let sought = all_read(bounded.map(|table| {
            let predicate = rtdb_typed::bound::parents_of(&table);
            let mut rows = Vec::new();
            for (id, events) in seeks(view, &parents_table, [rtdb_typed::bound::parents_range(&table)])?.into_iter().flatten() {
                rows.extend(cells::visible_rows(parents, id, unmasked(view, &parents_table, events).iter())?);
            }
            Ok((predicate, rows))
        }))?;
        predecessor.sought.extend(sought);
        if submit.erases() {
            predecessor.unit_versions = erasure::unit_versions(view, &predecessor.definitions, &submit.erased_units())?;
            for version in &predecessor.unit_versions {
                let key = (version.table.clone(), version.row.key());
                if !predecessor.rows.contains_key(&key) {
                    let def = &predecessor.definitions[&version.table];
                    let rows = entity_rows(view, def, &key.1)?;
                    predecessor.rows.insert(key, rows);
                }
            }
        }
        let erased_rows = predecessor.unit_versions.iter().map(|version| (version.table.clone(), Some(version.row.key())));
        let removable: BTreeSet<_> = submit.removable().into_iter().chain(erased_rows)
            .filter(|(table, _)| predecessor.definitions.contains_key(table)).collect();
        let held = all_read(removable.into_iter().map(|(table, key)| {
            let held = held_deadlines(view, &table.table_ref(), key.as_deref())?;
            Ok(((table, key), held))
        }))?;
        predecessor.deadlines.extend(held);
        let read_units = predecessor.rows.values().flatten().flat_map(|row| row.units.iter().cloned());
        let held_generations = predecessor.unit_versions.iter()
            .chain(predecessor.hold_family.iter().flat_map(|versions| versions.iter().map(|version| &version.source)))
            .filter(|version| !version.table.is_legal_hold())
            .flat_map(|version| version.row.units.iter())
            .filter(|unit| rtdb_value::unit_digest::GenerationUnit::from_unit(unit).is_some()).cloned();
        for unit in submit.put_units().into_iter().chain(read_units).chain(held_generations) {
            if !predecessor.erased.contains_key(&unit) {
                let closed = erased_unit(view, &unit)?;
                predecessor.erased.insert(unit, closed);
            }
        }
        Ok(predecessor)
    }

    pub(super) fn read_guards<'guard>(
        &mut self, request: &super::super::AdapterSubmission, guards: impl IntoIterator<Item = &'guard adapter::Guard>,
        assigned: Option<Timestamp>, answer_replays: Option<&super::super::answer_replay::AnswerReplays>,
        mut ids: BTreeSet<(TableName, Vec<u8>)>,
    ) -> Result<()> {
        let view = self.view;
        for guard in guards {
            if let adapter::Guard::Answer { sealed, recipe } = guard {
                let key = (sealed.clone(), rtdb_typed::recorded_answer::recipe_digest(recipe));
                if self.answers.contains_key(&key) { continue; }
                let result = match (assigned, request.answers.get(&key)) {
                    // Judged over every owner's part at the ordered predecessor, as a placed database's writer collected them
                    // (SHARD-v2 R38): the witness's verdict is theirs, and an answer a changed witness flags is re-evaluated
                    // exactly over every owner's rows and signed kept-count partials.
                    (Some(time), Some(Ok(answer))) => answer_changed(
                        view, &self.definitions, answer, request.visibility.read_scope(), time,
                        request.owner_judgments.get(sealed).copied(), request.owner_kept.as_ref().map(|kept| kept.0.as_ref()),
                        answer_replays.map(|replays| (replays, &key)),
                    )?,
                    (Some(_), Some(Err(error))) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    _ => WitnessCheck::Invalid,
                };
                self.answers.insert(key, result);
                continue;
            }
            if let adapter::Guard::Witnessed { sealed } = guard {
                if self.witnesses.contains_key(sealed) { continue; }
                let result = match request.witnesses.get(sealed) {
                    // Judged over every owner's part at the ordered predecessor, as a placed database's writer collected them (SHARD-v2 R43).
                    Some(Ok(_)) if request.owner_judgments.contains_key(sealed) => match request.owner_judgments[sealed] {
                        super::super::OwnerJudgment::Invalid => WitnessCheck::Invalid,
                        super::super::OwnerJudgment::Checked { first, expiry } => WitnessCheck::Checked { first, expiry },
                    },
                    Some(Ok(witness)) => witnessed_changes(view, &self.definitions, witness, request.visibility.read_scope(), false)?,
                    Some(Err(error)) if !error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        return Err(error.clone()),
                    _ => WitnessCheck::Invalid,
                };
                self.witnesses.insert(sealed.clone(), result);
                continue;
            }
            let Some(predicate) = guard.predicate() else { continue; };
            let Some(def) = self.definitions.get(&predicate.table) else { continue };
            let predicate = if let Some((predicate, since)) = guard.indexed_basis() {
                if assigned.is_none() || predicate.check_read(&def.def).is_err() { continue; }
                let key = (predicate.clone(), since);
                if let std::collections::btree_map::Entry::Vacant(slot) = self.indexed_guards.entry(key.clone()) {
                    slot.insert(indexed_guard_selection(
                        view, &self.definitions, predicate, since, request.visibility.read_scope(),
                        request.owner_indexed_guards.get(&key),
                    )?);
                }
                let Some(data) = self.indexed_guards[&key].as_ref().ok().and_then(|selection| selection.data.as_ref()) else { continue; };
                data
            } else { predicate };
            match guard {
                adapter::Guard::Absent { .. } => match predicate.pinned_keys() {
                    Some(pinned) => ids.extend(pinned.into_iter().map(|key| (predicate.table.clone(), key))),
                    None => if !self.sought.contains_key(predicate) {
                        let rows = match staged_absence_rows(view, def, predicate, request.staged_absent.get(predicate))? {
                            Some(rows) => rows,
                            None => sought_rows(view, def, predicate)?,
                        };
                        self.sought.insert(predicate.clone(), rows);
                    },
                },
                adapter::Guard::Unchanged { since, .. } => {
                    let since = Version(*since);
                    if !self.changes.contains_key(&(predicate.clone(), since)) {
                        let prefix = request.staged_unchanged.get(&(predicate.clone(), since.0));
                        let changes = if since > self.head.cut.through { Err(ChangeError::Unavailable) }
                            else { staged_place_changes(view, def, predicate, since, prefix)? };
                        self.changes.insert((predicate.clone(), since), changes);
                    }
                }
                adapter::Guard::Witnessed { .. } | adapter::Guard::Answer { .. } | adapter::Guard::Global { .. } => unreachable!("sealed guards handled above"),
            }
        }
        for (table, id) in ids {
            if self.rows.contains_key(&(table.clone(), id.clone())) { continue; }
            let Some(def) = self.definitions.get(&table) else { continue };
            let rows = entity_rows(view, def, &id)?;
            if let Some(time) = assigned
                && rtdb_typed::index_projection::expiry_fold_projections(def, time.0).next().is_some()
                && rows.iter().any(|row| row.valid.contains(time.0) && !row.live_at(time.0))
            {
                let event = expired_event(view, &table.table_ref(), &id, time)?.ok_or_else(invalid_record)?;
                self.expiry_versions.insert((table.clone(), id.clone()), event.version);
            }
            self.rows.insert((table, id), rows);
        }
        Ok(())
    }

    fn now(&self) -> i64 { self.head.time.map_or(i64::MIN, |time| time.0) }

    fn steady_binding(
        &self, point: rtdb_typed::erase::binding::BindingPoint, carrier: rtdb_value::cell::Cell,
        proposed: rtdb_typed::erase::binding::BoundUnit, before: u64,
        coordinator: rtdb_format::log_record::shard::ShardId,
    ) -> Result<bool> {
        let placement = self.view.meta().shard_placement();
        if self.view.head.snapshot().lineage_erasures().closes(&proposed.anchor().digest().0) {
            return Ok(false);
        }
        let premise = if placement.owner_at(carrier, before)?.shard == coordinator {
            placement.unit_scopes().binding_at(&point, carrier.place())
        } else {
            self.view.reads.binding_premise(point, carrier)?
        };
        Ok(premise == Some(proposed))
    }

    /// Collect every missing W role of this selected arm in one replan, including composite carriers.
    fn binding_roles(
        &self, ops: &[adapter::Mutation], visibility: &DecisionVisibility,
        locator: &crate::typed::placer::Locator, before: u64,
        coordinator: rtdb_format::log_record::shard::ShardId,
    ) -> Result<BTreeSet<rtdb_format::log_record::shard::ShardId>> {
        use rtdb_typed::erase::binding;
        use rtdb_value::cell::Cell;

        let placement = self.view.meta().shard_placement();
        let table = binding::table().table_ref();
        let mut roles = BTreeSet::new();
        for op in ops {
            let adapter::Mutation::PutBound { table: target, row, bindings } = op else { continue; };
            let carrier = locator.cell(&target.table_ref(), &rtdb_value::place::row_key(&row.place, &row.id));
            for binding in bindings.iter().filter(|binding| visibility.admits_write_label(&binding.place)) {
                let Cell::At(cell) = locator.cell(&table, &binding.key()) else { continue; };
                let point = binding.point(cell);
                let unit = binding.intent.unit();
                let attachment = binding::attachment_table().table_ref();
                let needs_attachment = binding.intent.descendant().is_some() && self.view.meta().table(&attachment).is_some();
                if unit.anchor().cell_number() == cell
                    && (needs_attachment || !self.steady_binding(point, carrier, unit, before, coordinator)?)
                {
                    roles.insert(placement.owner_at(carrier, before)?.shard);
                    roles.insert(placement.owner_at(Cell::At(cell), before)?.shard);
                    roles.insert(placement.unit_anchor_owner_at(unit.anchor(), before)?.shard);
                    if needs_attachment {
                        let cell = locator.cell(&attachment, &binding.attachment_key());
                        roles.insert(placement.owner_at(cell, before)?.shard);
                    }
                }
            }
        }
        Ok(roles)
    }

    pub(super) fn read_unit_binding(
        &mut self, binding: &rtdb_typed::erase::binding::BindingRef, carrier: &adapter::Key,
        locator: &crate::typed::placer::Locator, position: u64, time: Timestamp,
        deciding_owner: Option<rtdb_format::log_record::shard::ShardId>, xact: Option<crate::decide::BindingXact<'_>>,
        selected: &[adapter::Mutation], visibility: &DecisionVisibility,
    ) -> Result<()> {
        use rtdb_format::log_record::shard::ShardId;
        use rtdb_typed::erase::binding::{self, BindingEvidence, BindingState};
        use rtdb_value::cell::Cell;

        let table = binding::table();
        let table_ref = table.table_ref();
        let key = binding.key();
        let Cell::At(cell) = locator.cell(&table_ref, &key) else { return Err(invalid_record()); };
        let placement = self.view.meta().shard_placement();
        let point = binding.point(cell);
        let proposed = binding.intent.unit();
        let carrier_cell = locator.cell(&carrier.table, &carrier.bytes);
        let before = position.saturating_sub(1);
        let coordinator = xact.map(|xact| xact.coordinator).or(deciding_owner).unwrap_or(ShardId::HOME);
        if proposed.anchor().cell_number() != cell {
            // The common judge checks the complete proposal before it can create or use this point.
            self.bindings.insert((binding.clone(), carrier.clone()), BindingEvidence::Vacant { point });
            return Ok(());
        }
        let attachment_table = binding::attachment_table();
        let attachment = binding.intent.descendant().and_then(|_| self.definitions.get(&attachment_table))
            .map(|def| (def, binding.attachment_key()));
        if attachment.is_none()
            && placement.registers_units() && self.view.meta().table(&carrier.table).is_some()
            && self.steady_binding(point, carrier_cell, proposed, before, coordinator)?
        {
            let evidence = if placement.unit_anchor_owner_at(proposed.anchor(), before)?.shard == coordinator {
                match binding_unit_state(self.view, proposed)? {
                    BindingUnitStatus::Open => BindingEvidence::Live { point, unit: proposed },
                    BindingUnitStatus::Freezing => BindingEvidence::Freezing,
                    BindingUnitStatus::Closed => BindingEvidence::Closed,
                }
            } else {
                BindingEvidence::Live { point, unit: proposed }
            };
            if matches!(evidence, BindingEvidence::Live { .. }) { self.erased.insert(proposed.bytes(), false); }
            self.bindings.insert((binding.clone(), carrier.clone()), evidence);
            return Ok(());
        }

        let owner = placement.owner_at(Cell::At(cell), before)?.shard;
        let anchor = placement.unit_anchor_owner_at(proposed.anchor(), before)?.shard;
        let carrier_owner = placement.owner_at(carrier_cell, before)?.shard;
        let attachment_owner = attachment.as_ref().map(|(_, key)| {
            let cell = locator.cell(&attachment_table.table_ref(), key);
            placement.owner_at(cell, before).map(|owner| owner.shard)
        }).transpose()?;
        if [owner, anchor, carrier_owner].into_iter().chain(attachment_owner).any(|shard| {
            shard != coordinator && xact.is_none_or(|xact| !xact.participants.contains(&shard))
        }) {
            let roles = self.binding_roles(selected, visibility, locator, before, coordinator)?;
            let roles: Vec<_> = roles.into_iter().map(|shard| shard.0).collect();
            return Err(Anomaly::from_code(crate::errors::BINDING_PARTICIPANTS, "An ordered binding needs a fresh participant grant")
                .with_context("participants", roles.into()));
        }

        if let Some((def, key)) = attachment {
            let rows = entity_rows(self.view, def, &key)?;
            self.rows.insert((attachment_table, key), rows);
        }
        let def = self.definitions.get(&table).ok_or_else(invalid_record)?;
        let rows = entity_rows(self.view, def, &key)?;
        let state = unit_binding_state(self.view, &rows, time, Some(point))?;
        let current = match state {
            BindingState::Vacant => BindingEvidence::Vacant { point },
            BindingState::Live(unit) => BindingEvidence::Live { point, unit },
            BindingState::Freezing => BindingEvidence::Freezing,
            BindingState::Closed => BindingEvidence::Closed,
        };
        let evidence = if matches!(state, BindingState::Vacant | BindingState::Live(_)) && state != BindingState::Live(proposed) {
            match binding_unit_state(self.view, proposed)? {
                BindingUnitStatus::Open => current,
                BindingUnitStatus::Freezing => BindingEvidence::Freezing,
                BindingUnitStatus::Closed => BindingEvidence::Closed,
            }
        } else {
            current
        };
        if matches!(evidence, BindingEvidence::Live { .. } | BindingEvidence::Vacant { .. }) {
            self.erased.insert(proposed.bytes(), false);
        }
        let rows = if state == BindingState::Vacant { Vec::new() } else { rows };
        self.rows.insert((table, key), rows);
        self.bindings.insert((binding.clone(), carrier.clone()), evidence);
        Ok(())
    }

    /// Reads the bound rows the judge asked for ([`Refusal::BoundUnread`]) at the same view, every one in this round, so the next
    /// judgement runs over them. `false` where it read nothing new: a row that lies at another shard and that this view cannot reach.
    pub(super) fn read_bound_rows(&mut self, view: &View<'_>, keys: Vec<(TableName, Vec<u8>)>, folding: bool) -> Result<bool> {
        use rtdb_format::log_record::shard::ShardId;
        use rtdb_typed::bound;

        let fresh: Vec<(TableName, Vec<u8>)> = keys.into_iter().filter(|key| !self.rows.contains_key(key)).collect();
        if fresh.is_empty() {
            return Ok(false);
        }
        let read = all_read(fresh.into_iter().map(|(table, key)| {
            let defined = self.definitions.get(&table).ok_or_else(invalid_record)?;
            if !folding && table == bound::bounds_table().table {
                let cell = crate::typed::placer::declared_cell(view.head, &table.table_ref(), &key);
                if view.head.catalog().pending_merges().values().any(|moved| moved.holds(cell)) {
                    return Err(Anomaly::from_code(crate::errors::MERGE_FOLDING, "The bound parent is still being adopted by home"));
                }
            }
            let rows = entity_rows(view, defined, &key)?;
            if !folding && table == bound::bounds_table().table
                && rows.iter().filter_map(bound::read_parent).any(|parent| {
                    parent.owners().filter_map(|owner| u32::try_from(owner).ok()).any(|owner| {
                        crate::typed::bound_places::folding_owner(view.meta().shard_placement(), ShardId(owner))
                    })
                })
            {
                return Err(Anomaly::from_code(crate::errors::MERGE_FOLDING, "The bound still lists a merging giver's escrow block"));
            }
            Ok(((table, key), rows))
        }))?;
        self.rows.extend(read);
        Ok(true)
    }
}

impl rtdb_typed::erase::ErasedUnits for ViewPredecessor<'_, '_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> {
        self.erased.get(unit).copied().ok_or_else(super::super::db_writer::need_reads)
    }
}

/// Whether an erase at or before the view's head closed `unit`: an erase ledger of the fork family names it, a shard's
/// ledger holds it, or its marker row holds a version.
pub(in crate::transact) fn erased_unit(view: &View<'_>, unit: &[u8]) -> Result<bool> {
    let digest = rtdb_value::unit_digest::UnitDigest::of(unit).0;
    if view.head.snapshot().lineage_erasures().closes(&digest) || view.meta().shard_placement().is_unit_erased(&digest) {
        return Ok(true);
    }
    Ok(view.reads.history(&erased_units::marker_table(), &erased_units::marker_id(unit))?.iter().any(|version| version.cells.is_some()))
}

impl Predecessor for ViewPredecessor<'_, '_> {
    fn arm_observations_loaded(&self, branch: adapter::Branch) -> bool { self.observed_arm == Some(branch) }

    fn binding_time(&self) -> rtdb_typed::erase::binding::BindingTime { self.binding_time }
    fn binding_adoption(&self) -> Option<&rtdb_typed::erase::binding::AdoptionEvidence> { self.binding_adoption.as_deref() }

    fn unit_binding(&self, binding: &rtdb_typed::erase::binding::BindingRef, carrier: &adapter::Key)
        -> std::result::Result<rtdb_typed::erase::binding::BindingEvidence, Refusal>
    {
        let key = (binding.clone(), carrier.clone());
        self.bindings.get(&key).copied().ok_or(Refusal::BindingUnread { binding: key.0, carrier: key.1, branch: adapter::Branch::Primary })
    }

    fn global_generation(&self, record: &rtdb_typed::submit::GlobalRef) -> Option<Version> {
        self.view.meta().global_generation_at(record, self.global_through)
    }

    fn global_guard_ordinal(&self, index: usize) -> Option<usize> {
        // The deciding view judges the assembled Submit, including all manifest parts at Publish.
        Some(index)
    }


    fn escrow_incarnation(&self) -> Option<[u8; 32]> {
        let mut bytes = [0; 32];
        bytes[..24].copy_from_slice(&self.view.meta().fence_incarnation().bytes());
        Some(bytes)
    }

    fn escrow_retry_floor(&self) -> Option<i64> { self.escrow_retry_floor }

    fn admits_escrow_due(&self) -> bool { !self.view.meta().shard_placement().is_absent() }

    fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed::generation_floor::GenerationFloor {
        self.generation_floors.get(protection).including_purge(self.family_erasures.purged_generation(protection))
    }

    fn head(&self) -> Head {
        self.head
    }

    fn label_column(&self, table: &TableName) -> Option<&str> {
        self.label_columns.get(table).map(String::as_str)
    }

    fn receipt(&self, principal: &[u8; 32], key: &[u8]) -> std::result::Result<Option<RetainedReceipt>, Refusal> {
        if crate::adapter::submission_key(principal, key, self.publication_manifest) != self.key {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(self.receipt.clone())
    }

    fn definition(&self, table: &TableName) -> std::result::Result<Option<&Defined>, Refusal> {
        Ok(self.definitions.get(table))
    }

    fn declared_reaction_keys(&self, table: &TableName) -> &[rtdb_typed::changes::DeclaredReactionKey] {
        self.reaction_keys.get(table).map_or(&[], Vec::as_slice)
    }

    fn row(&self, table: &TableName, id: &[u8]) -> std::result::Result<Option<typed::Row>, Refusal> {
        let now = self.now();
        Ok(self.versions(table, id)?.iter().find(|row| row.valid.contains(now)).cloned())
    }

    fn versions(&self, table: &TableName, id: &[u8]) -> std::result::Result<Cow<'_, [typed::Row]>, Refusal> {
        if !self.definitions.contains_key(table) { return Ok(Cow::Borrowed(&[])); }
        self.rows.get(&(table.clone(), id.to_vec())).map(|rows| Cow::Borrowed(rows.as_slice())).ok_or(Refusal::EvidenceUnavailable)
    }

    fn expiry_version(&self, table: &TableName, key: &[u8], _: i64) -> std::result::Result<rtdb_index::projection::VersionId, Refusal> {
        self.expiry_versions.get(&(table.clone(), key.to_vec())).copied().ok_or(Refusal::EvidenceUnavailable)
    }

    fn unique_holders(&self, read: &UniqueRead) -> std::result::Result<u64, Refusal> {
        self.unique_counts.get(read).copied().ok_or_else(|| Refusal::UniqueUnread(BTreeSet::from([read.clone()])))
    }

    fn visible(&self, table: &TableName, predicate: &Predicate) -> std::result::Result<Vec<Cow<'_, typed::Row>>, Refusal> {
        match predicate.pinned_keys() {
            Some(_) if !self.definitions.contains_key(table) => Ok(Vec::new()),
            Some(keys) => {
                let mut rows = Vec::new();
                for key in keys {
                    let versions = self.rows.get(&(table.clone(), key)).ok_or(Refusal::EvidenceUnavailable)?;
                    rows.extend(versions.iter().map(Cow::Borrowed));
                }
                Ok(rows)
            }
            None => self.sought.get(predicate).map(|rows| rows.iter().map(Cow::Borrowed).collect()).ok_or(Refusal::EvidenceUnavailable),
        }
    }

    fn bound_group_clears(
        &self, key: &rtdb_typed::bound::BoundKey, token: rtdb_value::labels::ReaderScopeToken, at: Timestamp,
    ) -> std::result::Result<bool, Refusal> {
        let unavailable = |_| Refusal::EvidenceUnavailable;
        let table = key.table.table_ref();
        let generation = self.view.meta().table(&table).ok_or(Refusal::EvidenceUnavailable)?.generation;
        let defined = self.definitions.get(&key.table).ok_or(Refusal::EvidenceUnavailable)?;
        let identity = rtdb_typed::index_projection::clearance_identity(&defined.def, &key.index).ok_or(Refusal::EvidenceUnavailable)?;
        let coverage = self.view.reads.coverage(&table, identity, generation);
        let support = self.view.reads.clearance(&table, CountRange::TotalClearance {
            identity, generation, scope: key.scope.clone(), token: token.0, at,
        });
        if !coverage.map_err(unavailable)?.complete() { return Err(Refusal::EvidenceUnavailable); }
        Ok(support.map_err(unavailable)?.clears())
    }

    fn changes(&self, predicate: &Predicate, after: Version) -> std::result::Result<&TableChanges, ChangeError> {
        match self.changes.get(&(predicate.clone(), after)) {
            Some(Ok(changes)) => Ok(changes),
            Some(Err(error)) => Err(*error),
            None => Err(ChangeError::Unavailable),
        }
    }

    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> std::result::Result<&IndexedGuardSelection, IndexedGuardError> {
        self.indexed_guards.get(&(predicate.clone(), since)).ok_or(IndexedGuardError::History(ChangeError::Unavailable))?
            .as_ref().map_err(|error| *error)
    }

    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> std::result::Result<Option<Version>, Refusal> {
        match self.witnesses.get(sealed).ok_or(Refusal::InvalidReadWitness)? {
            WitnessCheck::Invalid => Err(Refusal::InvalidReadWitness),
            WitnessCheck::Checked { first, expiry } =>
                Ok(first.or_else(|| expiry.filter(|expiry| *expiry <= time).map(|_| self.head.cut.through))),
        }
    }

    fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], _: Timestamp) -> std::result::Result<Option<Version>, Refusal> {
        match self.answers.get(&(sealed.to_vec(), rtdb_typed::recorded_answer::recipe_digest(recipe))) {
            Some(WitnessCheck::Checked { first, .. }) => Ok(*first),
            Some(WitnessCheck::Invalid) | None => Err(Refusal::InvalidReadWitness),
        }
    }

    fn unit_versions(&self) -> std::result::Result<&[UnitVersion], Refusal> {
        Ok(&self.unit_versions)
    }

    fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> std::result::Result<Vec<adapter::FamilyHoldVersion>, Refusal> {
        let versions = self.hold_family.as_deref().ok_or(Refusal::EvidenceUnavailable)?;
        let issuer = self.view.cut.basis.database_id();
        let local: BTreeMap<_, _> = self.unit_versions.iter().map(|version| {
            ((version.table.clone(), version.row.key(), version.version), &version.row)
        }).collect();
        let mut seen = BTreeMap::new();
        let mut selected = Vec::new();
        for version in versions.iter().filter(|version| !version.source.row.units.is_disjoint(units)) {
            let key = (version.source.table.clone(), version.source.row.key(), version.source.version);
            let image = (&version.source.row, version.label_column.as_deref());
            if version.database.0 == issuer && let Some(local) = local.get(&key) {
                if (*local, self.label_column(&version.source.table)) != image {
                    return Err(Refusal::EvidenceUnavailable);
                }
                // §2.10-H.15.7: a pre-copied version that is also the issuer's own is judged here once, and copied by neither path.
                if version.presence != adapter::CopyPresence::Absent && seen.insert((version.database.0, key), image).is_none() {
                    selected.push(adapter::FamilyHoldVersion { presence: adapter::CopyPresence::PresentLocal, ..version.clone() });
                }
                continue;
            }
            if let Some(prior) = seen.insert((version.database.0, key), image) {
                if prior != image { return Err(Refusal::EvidenceUnavailable); }
            } else {
                selected.push(version.clone());
            }
        }
        Ok(selected)
    }

    fn has_open_ancestor(&self) -> bool { self.has_open_ancestor }

    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> std::result::Result<SectionCoverage, Refusal> {
        self.coverage.get(&(table.clone(), *identity)).copied().ok_or(Refusal::EvidenceUnavailable)
    }

    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> std::result::Result<Vec<HeldDeadline>, Refusal> {
        if !self.definitions.contains_key(table) { return Ok(Vec::new()); }
        self.deadlines.get(&(table.clone(), key.map(<[u8]>::to_vec))).cloned().ok_or(Refusal::EvidenceUnavailable)
    }

    fn bound_owner(&self, table: &TableName, key: &[u8]) -> u64 {
        self.bound_owners.as_ref().map_or(u64::from(rtdb_format::log_record::shard::ShardId::HOME.0), |owners| {
            u64::from(owners.placement.owner(owners.locator.cell(&table.table_ref(), key)).shard.0)
        })
    }
}

/// Reads coverage at the decision basis for the new projections of either definition arm.
fn definition_coverage(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, submit: &adapter::Submit,
) -> Result<BTreeMap<(TableName, [u8; 32]), SectionCoverage>> {
    let time = view.cut.system_time;
    let mut keys = BTreeSet::new();
    for target in submit.definitions() {
        let table = &target.table;
        let Some(defined) = definitions.get(table) else { continue };
        let Ok(next) = target.evolution(&defined.def) else { continue };
        let generation = view.meta().definition_at(&table.table_ref(), time).map_or(0, |definition| definition.generation);
        keys.extend(rtdb_typed::index_projection::unmaintained(&next, &defined.def)
            .map(|(_, identity)| (table, identity, generation)));
    }
    let answers = all_read(keys.into_iter().map(|(table, identity, generation)| {
        let coverage = view.reads.coverage(&table.table_ref(), identity, generation)?;
        Ok(((table.clone(), identity), SectionCoverage {
            held: coverage.held, missing: coverage.missing, owners: coverage.owners,
        }))
    }))?;
    Ok(answers.into_iter().collect())
}

/// Every typed table's definition at the head, `sys.held` and the escrowed bounds' tables (SHARD-v2 R59) included.
pub(in crate::transact) fn definitions(view: &View<'_>) -> Result<BTreeMap<TableName, Defined>> {
    definitions_at(view, view.cut)
}

pub(super) fn definitions_at(view: &View<'_>, cut: Cut) -> Result<BTreeMap<TableName, Defined>> {
    let registry = cells::definitions();
    let mut definitions: BTreeMap<TableName, Defined> = [typed::legal_hold_definition(), rtdb_typed::bound::bounds_table(), rtdb_typed::bound::bound_blocks_table()]
        .into_iter().map(|def| (def.table.clone(), Defined::fresh(def))).collect();
    for (_, events) in view.reads.range(&registry, &[], &[])? {
        let Some(StoredOperation::Put(stored)) = unmasked(view, &registry, events).into_iter()
            .find(|event| cut == view.cut || !event_after(event, cut)).map(|event| event.operation) else { continue };
        let defined = cells::decode_definition(&stored)?;
        definitions.insert(defined.def.table.clone(), defined);
    }
    Ok(definitions)
}
