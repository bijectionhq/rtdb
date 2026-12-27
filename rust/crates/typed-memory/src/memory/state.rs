//! Applies an ordered typed decision to one retained in-memory state.

use super::*;

#[path = "state_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod state_step;

/// Only checked ledger mutations reach the irreversible purge phase.
pub(super) struct LedgerChange<'a> {
    table: &'a TableName,
    key: Vec<u8>,
    operation: EventOperation,
    valid: ValidTime,
}

fn inherited_table(name: &TableName, table: &Table, filter: &ForkScopeFilter) -> Table {
    let table_ref = name.table_ref();
    let mut next = table.clone();
    let mut rows = RowMap::default();
    let mut place_directory = imbl::OrdMap::new();
    let mut version_keys = imbl::OrdMap::new();
    for (key, events) in table.rows.iter() {
        if filter.contains(&table_ref, key) {
            if let Some((place, _)) = rtdb_value::place::split_key(key) {
                place_directory.entry(rtdb_typed::seek::places_key(place))
                    .or_insert_with(|| place.to_vec());
            }
            for (index, event) in events.iter().enumerate() {
                version_keys.insert(event.version, (key.clone(), index));
            }
            rows.insert(key.clone(), events.clone());
        }
    }
    next.rows = rows;
    next.place_directory = place_directory;
    next.version_keys = version_keys;
    next.unit_keys = table.unit_keys.iter()
        .filter(|entry| rtdb_typed::seek::unit_row(entry).is_some_and(|key| filter.contains(&table_ref, &key)))
        .cloned()
        .collect();
    next.stats = stats::TableStats::rebuild(&next, &BTreeSet::new());
    next
}

impl State {
    pub(super) fn inherit(&mut self, filter: &ForkScopeFilter) -> Result<()> {
        let mut tables = imbl::OrdMap::new();
        for (name, table) in self.tables.iter() {
            let next = inherited_table(name, table, filter);
            tables.insert(name.clone(), Arc::new(next));
        }
        self.tables = tables;
        self.instant_series = self.instant_series.iter()
            .filter(|((table, place, id), _)| filter.admits(&table.table_ref(), place, id))
            .map(|(key, timeline)| (key.clone(), Arc::clone(timeline))).collect();
        let versions: BTreeSet<_> = self.events().map(|event| event.version).collect();
        self.sections = self.sections.iter().filter_map(|(key, section)| {
            let kept = section.retaining(|entry| versions.contains(&entry.version));
            let empty = kept.is_empty();
            state_step::keep_bucket(key, kept, empty).map(|(key, bucket)| (key.clone(), bucket))
        }).collect();
        self.deadlines.retain(|row, _| {
            let wakeup = rtdb_typed::submit::wakeup_lane::WakeupLaneAddress::parts(&row.row_key).is_some();
            state_step::deadline_stays(wakeup, !wakeup && filter.contains(&row.table, &row.row_key))
        });
        self.inherit_expiries(filter);
        Arc::make_mut(&mut self.carries).inherit(filter)
    }

    fn inherit_expiries(&mut self, filter: &ForkScopeFilter) {
        self.expiries = self.expiries.iter().filter(|(_, table, key)| filter.contains(&table.table_ref(), key)).cloned().collect();
        self.expiries_by_table = self.expiries_by_table.iter().filter_map(|(table, entries)| {
            let table_ref = table.table_ref();
            let kept: imbl::OrdSet<_> = entries.iter().filter(|(_, key)| filter.contains(&table_ref, key)).cloned().collect();
            let empty = kept.is_empty();
            state_step::keep_bucket(table, kept, empty).map(|(key, bucket)| (key.clone(), bucket))
        }).collect();
    }

    /// Takes from `head` each table that survives a restore, as the restore finds it: those of the database itself
    /// ([`rtdb_value::id::survives_restore`]) and those declared exempt. The receipts lie outside the state.
    pub(super) fn keep_surviving(&mut self, head: &State) {
        let mut kept = head.exempt_tables();
        kept.extend(head.tables.keys().map(TableName::table_ref).filter(rtdb_value::id::survives_restore));
        if kept.is_empty() { return; }
        for (name, table) in head.tables.iter().filter(|(name, _)| kept.contains(&name.table_ref())) {
            self.tables.insert(name.clone(), Arc::clone(table));
        }
        self.sections = self.sections.iter().filter(|(key, _)| state_step::keep_section(kept.contains(&key.table), false))
            .chain(head.sections.iter().filter(|(key, _)| state_step::keep_section(kept.contains(&key.table), true)))
            .map(|(key, section)| (key.clone(), section.clone())).collect();
    }

    /// Takes the carries of the exempt tables of `head` from `carries`, which holds every erase that `head` owes.
    pub(super) fn keep_exempt_carries(&mut self, head: &State, carries: &CarryBook) {
        let exempt = head.exempt_tables();
        if !exempt.is_empty() { Arc::make_mut(&mut self.carries).replace_from(carries, &exempt); }
    }

    pub(super) fn has_exempt_tables(&self) -> bool { self.tables.values().any(|table| table.def.def.rewind_exempt) }

    /// The tables whose rows a restore keeps by their declaration.
    fn exempt_tables(&self) -> BTreeSet<rtdb_value::id::TableRef> {
        self.tables.iter().filter(|(_, table)| table.def.def.rewind_exempt).map(|(name, _)| name.table_ref()).collect()
    }

    /// Whether `name` was declared exempt from restores, or `None` where nothing declared it. A drop keeps the answer.
    fn rewind_exempt(&self, name: &TableName) -> Option<bool> {
        self.tables.get(name).map(|table| table.def.def.rewind_exempt)
            .or_else(|| self.dropped.get(name).map(|table| table.rewind_exempt))
    }

    /// Refuses a restore to `cap` below the newest definition or drop of an exempt table, as the hosted catalog does.
    pub(super) fn require_exempt_defined_by(&self, cap: u64) -> Result<()> {
        let live = self.tables.iter().filter(|(_, table)| table.def.def.rewind_exempt).map(|(name, table)| (name, table.defined_at));
        let dropped = self.dropped.iter().filter(|(_, table)| table.rewind_exempt).map(|(name, table)| (name, table.at));
        let Some((name, at)) = live.chain(dropped).find(|(_, at)| at.0 > cap) else { return Ok(()) };
        Err(Anomaly::from_code(rtdb_history::errors::RESTORE_EXEMPT_DEFINITION,
            "The cut lies below the newest definition of a table whose rows a restore keeps")
            .with_context("table", name.table_ref().to_string().into())
            .with_context("cap-position", cap.into())
            .with_context("defined-at", at.0.into()))
    }

    /// Leaves the exempt tables without a row and with their definitions, as a branch is born with them.
    pub(super) fn empty_exempt_tables(&mut self) {
        let exempt = self.exempt_tables();
        self.tables = self.tables.iter().map(|(name, table)| {
            let table = if table.def.def.rewind_exempt {
                Arc::new(Table::new(table.def.clone(), table.defined_at, table.visibility.clone(), table.generation))
            } else { Arc::clone(table) };
            (name.clone(), table)
        }).collect();
        self.sections = self.sections.iter().filter(|(key, _)| !exempt.contains(&key.table))
            .map(|(key, section)| (key.clone(), section.clone())).collect();
        Arc::make_mut(&mut self.carries).forget(&exempt);
    }

    pub(super) fn events(&self) -> impl Iterator<Item = &Event> {
        self.tables.values().flat_map(|table| table.rows.values().flat_map(EventList::iter))
    }

    pub(super) fn erased_events<'a>(&'a self, units: &'a BTreeSet<KeyId>) -> impl Iterator<Item = &'a Event> {
        self.tables.values().flat_map(move |table| table.erased_unit_events(units))
    }

    /// Refuses the table whose definition declares another visibility or another placement than the table has or had when
    /// it was dropped, says otherwise whether a restore keeps the rows, or declares a first visibility over rows. The hosted catalog refuses the same declarations.
    pub(super) fn admit_declarations(&self, writes: &[Write], erased: &BTreeSet<KeyId>) -> Result<(), TableName> {
        let (mut dropped, mut put) = (BTreeSet::<&TableName>::new(), BTreeSet::<&TableName>::new());
        let mut placed = BTreeSet::<&TableName>::new();
        let mut exempt = BTreeMap::<&TableName, bool>::new();
        for write in writes {
            if let Write::Define { def, .. } = write {
                let held = *exempt.entry(&def.table).or_insert_with(|| self.rewind_exempt(&def.table).unwrap_or(def.rewind_exempt));
                if held != def.rewind_exempt { return Err(def.table.clone()); }
                self.admit_placement(&def.table, def.place_by.is_some(), &mut placed)?;
            }
            match write {
                Write::Drop(table) => { dropped.insert(table); }
                Write::Put { table, .. } => { put.insert(table); }
                Write::Define { def, visibility: Some(visibility), .. } => {
                    self.admit_visibility(
                        &def.table, visibility, put.contains(&def.table), dropped.contains(&def.table), erased,
                    )?;
                }
                Write::Define { visibility: None, .. } | Write::Delete { .. } | Write::Erase { .. } | Write::EndExpiries { .. }
                | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) => {}
            }
        }
        Ok(())
    }

    fn admit_placement<'a>(&self, name: &'a TableName, places: bool, placed: &mut BTreeSet<&'a TableName>) -> Result<(), TableName> {
        let live = self.tables.get(name).map(|table| table.def.def.place_by.is_some());
        let held = state_step::placement(live, self.dropped.get(name).map(|table| table.placed));
        if !memory_step::placement_admitted(placed.contains(name), held, places) {
            return Err(name.clone());
        }
        if places { placed.insert(name); }
        Ok(())
    }

    fn admit_visibility(
        &self, name: &TableName, visibility: &ScopeTagColumn, put: bool, dropped: bool, erased: &BTreeSet<KeyId>,
    ) -> Result<(), TableName> {
        let stored = self.tables.get(name);
        let declared = state_step::declaration(
            stored.map(|table| table.visibility.as_ref()),
            self.dropped.get(name).and_then(|table| table.visibility.as_ref()),
        );
        let admitted = match memory_step::visibility_admission(declared.map(|held| held == visibility), put, dropped) {
            memory_step::VisibilityAdmission::Admit => true,
            memory_step::VisibilityAdmission::Refuse => false,
            memory_step::VisibilityAdmission::RequireEmpty => state_step::allows_first_visibility(stored.map(|table| table.holds_rows(erased))),
        };
        if !admitted { return Err(name.clone()); }
        Ok(())
    }

    /// Takes the entries that name the row at `key` with an end in `expiries`.
    fn end_expiries(&mut self, table: &TableName, key: &[u8], expiries: &BTreeSet<i64>) {
        for &expires in expiries {
            self.expiries.remove(&(expires, table.clone(), key.to_vec()));
        }
        let Some(entries) = self.expiries_by_table.get_mut(table) else { return };
        for &expires in expiries {
            entries.remove(&(expires, key.to_vec()));
        }
        if state_step::expiry_bucket_ends(entries.len()) {
            self.expiries_by_table.remove(table);
        }
    }

    pub(super) fn apply(
        &mut self, database: [u8; 16], decided: &DecidedSubmit, erased: &BTreeSet<KeyId>, effects: &mut Effects,
    ) -> Result<(), Refusal> {
        let Effects { delta, expiry_transfers, changes, erased: erasures, feed, named_globals, closed, held, kept_totals } = effects;
        let head = decided.head();
        let position = head.cut.through;
        let at = position.0;
        let time = head.time.ok_or(Refusal::EvidenceUnavailable)?.0;
        if let Recorded::Applied { row_deadlines, cancelled, .. } = &decided.recorded {
            for cancel in cancelled {
                let row = RowAddress { table: cancel.address.key.table.clone(), row_key: cancel.address.key.bytes.to_vec() };
                let mut slots = self.deadlines.get(&row).cloned().unwrap_or_default();
                slots.end(&cancel.address.role);
                self.deadlines.replace(row, slots);
            }
            for (edit, receipt) in decided.arm.deadlines.iter().zip(row_deadlines) {
                let mutation = receipt.mutation_ordinal as usize;
                let key = RowAddress { table: edit.address.key.table.clone(), row_key: edit.address.key.bytes.to_vec() };
                let slots = self.deadlines.get(&key).cloned().unwrap_or_default();
                let slots = edit.preview_slots(slots, receipt).map_err(|_| Refusal::RowDeadline { mutation })?;
                self.deadlines.replace(key, slots);
            }
        }
        let writes = decided.writes.as_slice();
        let mut series = BTreeMap::new();
        for write in writes {
            if let Write::InstantSeries(edit) = write {
                series.entry((edit.table.clone(), edit.place.clone(), edit.series_id.clone()))
                    .or_insert_with(rtdb_typed::instant::Reduction::default).push(&edit.op);
            }
        }
        for (key, reduction) in series {
            let live = Arc::make_mut(self.instant_series.entry(key.clone()).or_default());
            live.apply(position, &reduction);
            // An erase finds a series by its samples, so the address of one without samples would outlive every erase.
            if live.is_empty() { self.instant_series.remove(&key); }
        }
        // What each table that this commit defines or drops showed before it.
        let shown = writes.iter().filter_map(|write| match write {
            Write::Define { def, .. } => Some(&def.table),
            Write::Drop(table) => Some(table),
            _ => None,
        }).map(|name| (name.clone(), self.tables.get(name).map(|table| {
            (table.def.def.clone(), table.visibility.clone(), table.generation)
        }))).collect::<BTreeMap<_, _>>();
        for (ordinal, write) in writes.iter().enumerate() {
            match write {
                Write::Define { def, lineage, visibility, uncovered_fields } => {
                    let kept = self.dropped.remove(&def.table).and_then(|dropped| dropped.visibility);
                    let table = Arc::make_mut(self.tables.entry(def.table.clone()).or_insert_with(|| {
                        Arc::new(Table::new(Defined::fresh(def.clone()), Version(at), kept, at))
                    }));
                    let previous = maintained_keys(&table.def, table.generation, time).map(|(_, _, _, key)| key).collect::<BTreeSet<_>>();
                    table.defined_at = Version(at);
                    table.def = lineage.defined(def.clone(), at, uncovered_fields.clone());
                    if let Some(visibility) = visibility { table.visibility = Some(visibility.clone()); }
                    Arc::make_mut(&mut self.definitions).insert(def.table.clone(), table.def.clone());
                    let missing = index_targets(&table.def, table.generation, time).filter(|target| !previous.contains(&target.key)).collect::<Vec<_>>();
                    if !missing.is_empty() {
                        for target in &missing {
                            self.sections.remove(&target.key);
                            delta.remove(&target.key);
                        }
                        for events in table.rows.values() {
                            let mut held = Vec::new();
                            for event in events {
                                let image = (!event.erased(erased)).then(|| event.image(&table.def)).flatten();
                                derive_event(&mut held, span(event.valid), image, Some((event.at, event.version.system_from)), &missing, delta);
                            }
                        }
                    }
                    if !stats::TableStats::is_eligible(&table.def.def, &table.visibility) {
                        table.stats.clear_untracked();
                    } else if !table.rows.is_empty() && !table.stats.sketches_dropped {
                        table.stats = stats::TableStats::rebuild(table, erased);
                    }
                    changes.entry(def.table.clone()).or_default().wholesale = Some(Version(at));
                }
                Write::Drop(table) => {
                    if let Some(removed) = self.tables.remove(table) {
                        Arc::make_mut(&mut self.definitions).remove(table);
                        self.dropped.insert(table.clone(), Dropped {
                            visibility: removed.visibility.clone(), placed: removed.def.def.place_by.is_some(),
                            rewind_exempt: removed.def.def.rewind_exempt, at: Version(at),
                        });
                    }
                    self.expiries = self.expiries.iter().filter(|(_, name, _)| name != table).cloned().collect();
                    self.expiries_by_table.remove(table);
                    self.sections = self.sections.iter()
                        .filter(|(key, _)| key.table != table.table_ref())
                        .map(|(key, section)| (key.clone(), section.clone()))
                        .collect();
                    changes.entry(table.clone()).or_default().wholesale = Some(Version(at));
                    StoredChange::end_rows(feed, table);
                }
                Write::Put { table, row } => {
                    if table.is_retention_hold() { *held += 1; }
                    let key = row.key();
                    if let Some(expires) = row.expires {
                        self.expiries.insert((expires, table.clone(), key.clone()));
                        self.expiries_by_table.entry(table.clone()).or_default().insert((expires, key.clone()));
                    }
                    self.apply_row(database, table, key, EventOperation::Put(row.clone()), row.valid, at, time, ordinal, erased, delta, changes, feed);
                }
                Write::Delete { table, key, valid, units } => {
                    let valid = valid.at(time);
                    self.apply_row(database, table, key.clone(), EventOperation::Delete(units.clone()), valid, at, time, ordinal, erased, delta, changes, feed);
                }
                Write::Erase { table, key, versions, units, ends_visible, expiries, .. } => {
                    self.end_expiries(table, key, expiries);
                    let stored = self.tables.get(table).and_then(|table| table.rows.get(key).map(|events| (table, events)));
                    if let Some((table_state, events)) = stored {
                        // The erase changes only this row, never its table as a whole. Every version visible now changes
                        // at this position, as the persisted host's images of a row's first later change. The issuer
                        // purges the removed versions' payloads at this commit, scrubbing their images from the entry,
                        // so each also leaves its address and valid slice, the evidence the persisted host keeps of a
                        // redacted row.
                        let removed = |event: &Event| versions.contains(&version_at(event.version)) && !event.erased(erased);
                        let changed = changes.entry(table.clone()).or_default();
                        changed.images.extend(events.iter().filter(|event| removed(event)).filter_map(|event| event.row().cloned())
                            .map(|row| (Version(at), row)));
                        let mut source = None;
                        for (row, event) in table_state.visible(events, |event| event.erased(erased)) {
                            if !removed(event) {
                                changed.images.push((Version(at), row.into_owned()));
                            } else if *ends_visible && source.is_none() && row.valid.contains(time) && row.live_at(time) {
                                source = Some(Image { row: row.into_owned(), version: event.version });
                            }
                        }
                        erasures.record(table, key, &table_state.visibility, events.iter().filter(|event| removed(event)));
                        let surviving = table_state.surviving(events, |event| removed(event) || event.erased(erased) || event.erased(closed));
                        feed.extend(StoredChange::erase(table, key, &table_state.visibility, surviving));
                        if let Some(image) = source {
                            let mut carries = Vec::new();
                            for (index, projection, added, section) in maintained_keys(&table_state.def, table_state.generation, time) {
                                if !rtdb_typed::index_projection::counts_erased(&projection, image.row.expires, time) { continue; }
                                let group = rtdb_typed::index_projection::kept_group(&table_state.def, &projection, &image.project(added))
                                    .map_err(|_| Refusal::EvidenceUnavailable)?;
                                kept_totals.insert(KeptTotalIdentity {
                                    database, table: section.table.clone(), index: index.into(),
                                    generation: section.generation, projection: section.identity,
                                });
                                carries.push((section, group));
                            }
                            for (section, group) in carries {
                                Arc::make_mut(&mut self.carries).admit(section, &image.row.place, image.version, group.as_ref(), Timestamp(time))
                                    .map_err(|_| Refusal::EvidenceUnavailable)?;
                            }
                        }
                    }
                    if let Some(table_arc) = self.tables.get_mut(table) {
                        Arc::make_mut(table_arc).stats.mark_erased();
                    }
                    closed.extend(units.iter().map(|unit| KeyId::of(unit)));
                }
                Write::InstantSeries(_) => {}
                Write::SetGlobal { key, .. } => {
                    self.named_globals.insert(key.clone(), Version(at));
                    named_globals.insert(key.clone());
                }
                Write::EndExpiries { table, key, expiries } => self.end_expiries(table, key, expiries),
                Write::FoldExpired { table, place, projection, events } => {
                    let generation = self.tables.get(table).ok_or_else(|| Refusal::UnknownTable { table: table.clone() })?.generation;
                    let key = SectionKey { table: table.table_ref(), identity: *projection, generation };
                    for event in events {
                        let admitted = Arc::make_mut(&mut self.carries).admit(key.clone(), place, event.version, event.group.as_ref(), Timestamp(time))
                            .map_err(|_| Refusal::EvidenceUnavailable)?;
                        if admitted {
                            expiry_transfers.insert((key.clone(), event.version));
                        }
                    }
                }
            }
        }
        // A table that the commit leaves without a definition has no row to delete.
        feed.retain(|event| !matches!(event.change.action, ChangeAction::Delete) || self.tables.contains_key(&event.change.table));
        for (name, before) in shown {
            let after = self.tables.get(&name);
            let same_rows = matches!((&before, after), (Some((def, visibility, generation)), Some(table))
                if def.shows_rows_as(&table.def.def) && *visibility == table.visibility && *generation == table.generation);
            if same_rows { continue; }
            // It has no address, so the sort puts it before the table's rows.
            feed.push(StoredChange {
                series_ordinal: 0, removal: Default::default(), visibility: after.and_then(|table| table.visibility.clone()),
                column_coordinates: Default::default(),
                change: RowChange { table: name, place: Vec::new(), id: Vec::new(), before: Vec::new(), action: ChangeAction::Schema },
            });
        }
        let mut series_ordinal = 0;
        for write in writes {
            if let Write::InstantSeries(edit) = write {
                series_ordinal += 1;
                let table = self.tables.get(&edit.table).ok_or(Refusal::EvidenceUnavailable)?;
                feed.push(StoredChange {
                    series_ordinal, removal: Default::default(), visibility: table.visibility.clone(), column_coordinates: Default::default(),
                    change: RowChange {
                        table: edit.table.clone(), place: edit.place.clone(), id: edit.series_id.clone(),
                        before: Vec::new(), action: ChangeAction::InstantSeries(edit.clone()),
                    },
                });
            }
        }
        for (key, entries) in delta.iter() {
            self.sections.entry(key.clone()).or_default().apply(entries);
        }
        Ok(())
    }

    pub(super) fn prepare_settlement(writes: &[Write], time: Timestamp) -> Result<Vec<LedgerChange<'_>>> {
        writes.iter().map(|write| {
            let (table, key, operation, valid) = match write {
                Write::Put { table, row } => (table, row.key(), EventOperation::Put(row.clone()), row.valid),
                Write::Delete { table, key, valid, units } => (table, key.clone(), EventOperation::Delete(units.clone()), valid.at(time.0)),
                _ => return Err(Anomaly::from_code(Kind::Fault(rtdb_value::error::FaultKind::Internal).code(), "A purge settles ledger rows alone")),
            };
            Ok(LedgerChange { table, key, operation, valid })
        }).collect()
    }

    /// Apply the refunds prepared before history or ledger mutation.
    pub(super) fn apply_settlement(
        &mut self, database: [u8; 16], rows: Vec<LedgerChange<'_>>, at: u64, time: Timestamp,
        erased: &BTreeSet<KeyId>, effects: &mut Effects,
    ) {
        let Effects { delta, changes, feed, .. } = effects;
        for (ordinal, LedgerChange { table, key, operation, valid }) in rows.into_iter().enumerate() {
            self.apply_row(database, table, key, operation, valid, at, time.0, ordinal, erased, delta, changes, feed);
        }
        for (key, entries) in delta.iter() {
            self.sections.entry(key.clone()).or_default().apply(entries);
        }
    }

    fn apply_row(
        &mut self, database: [u8; 16], table: &TableName, key: Vec<u8>, operation: EventOperation, valid: ValidTime,
        at: u64, time: i64, ordinal: usize, erased: &BTreeSet<KeyId>, delta: &mut IndexDelta,
        changes: &mut BTreeMap<TableName, TableChanges>, feed: &mut Vec<StoredChange>,
    ) {
        let storage = Arc::make_mut(self.tables.get_mut(table).expect("judged table"));
        let mut iid = Sha256::new_with_prefix(b"rtdb.memory/typed-iid/v1\0");
        iid.update(database);
        iid.update(table.to_string());
        iid.update(&key);
        let version = VersionId { iid: iid.finalize()[..16].try_into().expect("iid width"), system_from: time, version: at, ordinal: ordinal as u64 };
        let changed = changes.entry(table.clone()).or_default();
        let (place, id) = rtdb_value::place::split_key(&key).expect("a judged key names its place and id");
        let prior = storage.rows.get(&key).map(|history| storage.feed_before(history, valid, erased));
        let (before, masks_image) = state_step::before_image(prior, Vec::new());
        let (action, units) = match &operation {
            EventOperation::Put(row) => (ChangeAction::Put(row.clone()), BTreeSet::new()),
            EventOperation::Delete(units) => (ChangeAction::Delete, units.iter().map(|unit| KeyId::of(unit)).collect()),
            EventOperation::Erased => unreachable!("a batch writes no purged version"),
        };
        let removal = Removal { units, masked: false, masks_image, masked_put: false };
        feed.push(StoredChange { series_ordinal: 0, removal, visibility: storage.visibility.clone(), column_coordinates: Default::default(), change: RowChange {
            table: table.clone(), place: place.to_vec(), id: id.to_vec(), before, action,
        } });
        storage.append(key, Event { version, at, owner: database, valid, operation }, erased, (at, time), delta, changed);
    }
}
