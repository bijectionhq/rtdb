//! Applies an ordered typed decision to one retained in-memory state.

use super::*;

impl State {
    pub(super) fn reflected_clearance(&self, erased: &BTreeSet<UnitDigest>, epoch: usize) -> Result<Cow<'_, ClearanceIndex>> {
        if self.clearance_erase_epoch == epoch {
            return Ok(Cow::Borrowed(&self.clearance));
        }
        let mut clearance = self.clearance.clone();
        for unit in erased { clearance.close_unit(&unit.0)?; }
        Ok(Cow::Owned(clearance))
    }

    pub(super) fn inherit(&mut self, filter: &ForkFilter) -> Result<()> {
        for (name, table) in &mut self.tables {
            let table_ref = name.table_ref();
            table.rows.retain(|key, _| filter.contains(&table_ref, key));
            table.unit_keys.retain(|entry| rtdb_typed::seek::unit_row(entry).is_some_and(|key| filter.contains(&table_ref, &key)));
        }
        let versions: BTreeSet<_> = self.events().map(|event| event.version).collect();
        self.sections.retain(|_, section| {
            *section = section.retaining(|entry| versions.contains(&entry.version));
            !section.is_empty()
        });
        self.clearance.retain_versions(|version| versions.contains(&version))?;
        self.deadlines.retain(|row, _| rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key).is_some()
            || filter.contains(&row.table, &row.row_key));
        self.expiries.retain(|(_, table, key)| filter.contains(&table.table_ref(), key));
        Arc::make_mut(&mut self.carries).inherit(filter);
        Ok(())
    }

    pub(super) fn events(&self) -> impl Iterator<Item = &Event> {
        self.tables.values().flat_map(|table| table.rows.values().flatten())
    }

    pub(super) fn erased_events<'a>(&'a self, units: &'a BTreeSet<UnitDigest>) -> impl Iterator<Item = &'a Event> {
        self.tables.values().flat_map(move |table| {
            table.rows.values().flatten().filter(move |event| event.erased(units))
        })
    }

    pub(super) fn apply(
        &mut self, database: [u8; 16], request: &Submit, batch: &PreparedBatch, head: Head, erased: &BTreeSet<UnitDigest>,
        effects: &mut Effects,
    ) -> Result<Evidence, Refusal> {
        let Effects { delta, expiry_transfers, changes, feed, closed, held, kept_totals } = effects;
        let at = batch.position().0;
        let time = batch.time().0;
        let (writes, evidence) = match batch.outcome() {
            BatchOutcome::Writes { branch, writes, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => {
                for cancel in cancelled {
                    self.deadlines.remove(&RowAddress {
                        table: cancel.address.key.table.clone(), row_key: cancel.address.key.bytes.to_vec(),
                    });
                }
                let operations = request.selected_ops(*branch).expect("a judged branch was submitted");
                for receipt in row_deadlines {
                    let mutation = receipt.mutation_ordinal as usize;
                    let refused = |_| Refusal::RowDeadline { mutation };
                    let Some(Mutation::RowDeadline(edit)) = operations.get(mutation) else { return Err(Refusal::RowDeadline { mutation }); };
                    let key = RowAddress { table: edit.address.key.table.clone(), row_key: edit.address.key.bytes.to_vec() };
                    let slots = self.deadlines.entry(key).or_default();
                    let slot_edit = edit.slot_edit(receipt).ok_or(Refusal::RowDeadline { mutation })?;
                    let armed = slots.edit(&edit.address.role, slot_edit, || {
                        receipt.armed.expect("an arming edit has an arming receipt").event_id
                    }).map_err(refused)?;
                    if armed != receipt.armed { return Err(Refusal::RowDeadline { mutation }); }
                }
                (writes.as_slice(), Evidence::Applied {
                    head, branch: *branch, batch_digest: *batch.fingerprint(), adds: adds.clone(), row_deadlines: row_deadlines.clone(),
                    condition_adds: condition_adds.clone(),
                    cancelled: cancelled.clone(), erasures: erasures.clone(), fit_denials: fit_denials.clone(),
                    fences: Vec::new(),
                    escrow: batch.escrow(),
                })
            }
            BatchOutcome::Refused(cause) => (batch.reclaimed_bounds(), Evidence::Refused(cause.clone())),
        };
        for (ordinal, write) in writes.iter().enumerate() {
            match write {
                Write::Define { def, lineage, visibility, uncovered_fields } => {
                    let table = self.tables.entry(def.table.clone()).or_insert_with(|| Table {
                        def: Defined::fresh(def.clone()), defined_at: Version(at), visibility: None, generation: at, rows: BTreeMap::new(), unit_keys: BTreeSet::new(),
                    });
                    let previous = maintained_keys(&table.def, table.generation, time).map(|(_, _, _, key)| key).collect::<BTreeSet<_>>();
                    table.defined_at = Version(at);
                    table.def = lineage.defined(def.clone(), at, uncovered_fields.clone());
                    if let Some(visibility) = visibility { table.visibility = Some(visibility.clone()); }
                    let missing = index_targets(&table.def, table.generation, time).filter(|target| !previous.contains(&target.key)).collect::<Vec<_>>();
                    if !missing.is_empty() {
                        for target in &missing {
                            self.sections.remove(&target.key);
                            self.clearance.remove(&target.key);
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
                    changes.entry(def.table.clone()).or_default().wholesale = Some(Version(at));
                }
                Write::Drop(table) => {
                    if let Some(removed) = self.tables.remove(table) {
                        for (_, projection, _, key) in maintained_keys(&removed.def, removed.generation, time) {
                            if matches!(projection.kind, rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::TotalClearance { .. })) {
                                delta.remove(&key);
                            }
                        }
                    }
                    self.expiries.retain(|(_, name, _)| name != table);
                    self.sections.retain(|key, _| key.table != table.table_ref());
                    self.clearance.retain_sections(|key| key.table != table.table_ref());
                    changes.entry(table.clone()).or_default().wholesale = Some(Version(at));
                }
                Write::Put { table, row } => {
                    if table.is_legal_hold() { *held += 1; }
                    let key = row.key();
                    if let Some(expires) = row.expires {
                        self.expiries.insert((expires, table.clone(), key.clone()));
                    }
                    self.apply_row(database, table, key, Some(row.clone()), row.valid, at, time, ordinal, erased, delta, changes, feed);
                }
                Write::Delete { table, key, valid } => {
                    let valid = valid.at(time);
                    self.apply_row(database, table, key.clone(), None, valid, at, time, ordinal, erased, delta, changes, feed);
                }
                Write::Erase { table, key, versions, units, ends_visible, .. } => {
                    let stored = self.tables.get(table).and_then(|table| table.rows.get(key).map(|events| (table, events)));
                    if let Some((table_state, events)) = stored {
                        let changed = changes.entry(table.clone()).or_default();
                        changed.wholesale = Some(Version(at));
                        changed.images.extend(events.iter().filter(|event| versions.contains(&version_at(event.version)))
                            .filter_map(|event| event.row().cloned()).map(|row| (Version(at), row)));
                        if let Some((place, id)) = rtdb_value::place::split_key(key) {
                            feed.push(StoredChange { visibility: table_state.visibility.clone(), column_coordinates: Default::default(), change: RowChange {
                                table: table.clone(), place: place.to_vec(), id: id.to_vec(), before: Vec::new(), action: ChangeAction::Erased,
                            } });
                        }
                        let source = table_state.visible(events, |event| event.erased(erased)).into_iter()
                            .find(|(row, event)| row.valid.contains(time) && row.live_at(time) && versions.contains(&version_at(event.version)));
                        if *ends_visible && let Some((row, event)) = source {
                            let mut carries = Vec::new();
                            let image = Image { row, version: event.version };
                            for (index, projection, added, section) in maintained_keys(&table_state.def, table_state.generation, time) {
                                if !rtdb_typed::index_projection::keeps_on_erase(&projection) { continue; }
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
                    closed.extend(units.iter().map(|unit| UnitDigest::of(unit)));
                }
                Write::SetGlobal { key, .. } => {
                    let versions = Arc::make_mut(self.named_globals.entry(key.clone()).or_default());
                    if versions.last() != Some(&Version(at)) { versions.push(Version(at)); }
                }
                Write::EndExpiries { table, key, expiries } => {
                    for &expires in expiries {
                        self.expiries.remove(&(expires, table.clone(), key.clone()));
                    }
                }
                Write::FoldExpired { table, place, projection, events } => {
                    let generation = self.tables.get(table).ok_or_else(|| Refusal::UnknownTable { table: table.clone() })?.generation;
                    let key = SectionKey { table: table.table_ref(), identity: *projection, generation };
                    for event in events {
                        let admitted = Arc::make_mut(&mut self.carries).admit(key.clone(), place, event.version, event.group.as_ref(), Timestamp(time))
                            .map_err(|_| Refusal::EvidenceUnavailable)?;
                        if admitted && event.group.is_some() {
                            expiry_transfers.insert((key.clone(), event.version));
                        }
                    }
                }
            }
        }
        for table in changes.keys().filter_map(|name| self.tables.get(name)) {
            for (_, projection, _, key) in maintained_keys(&table.def, table.generation, time) {
                if matches!(projection.kind, rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::TotalClearance { .. }))
                    && let Some(entries) = delta.remove(&key)
                {
                    let section = self.clearance.section_mut(key);
                    for entry in &entries {
                        section.apply(entry).map_err(|_| Refusal::EvidenceUnavailable)?;
                    }
                }
            }
        }
        for (key, entries) in delta.iter() {
            let mut merged = self.sections.get(key).map(|section| section.entries().to_vec()).unwrap_or_default();
            merged.extend(entries.iter().cloned());
            self.sections.insert(key.clone(), Section::new(merged));
        }
        Ok(evidence)
    }

    fn apply_row(
        &mut self, database: [u8; 16], table: &TableName, key: Vec<u8>, row: Option<Row>, valid: ValidTime,
        at: u64, time: i64, ordinal: usize, erased: &BTreeSet<UnitDigest>, delta: &mut IndexDelta,
        changes: &mut BTreeMap<TableName, TableChanges>, feed: &mut Vec<StoredChange>,
    ) {
        let storage = self.tables.get_mut(table).expect("judged table");
        let mut iid = Sha256::new_with_prefix(b"rtdb.memory/typed-iid/v1\0");
        iid.update(database);
        iid.update(table.to_string());
        iid.update(&key);
        let version = VersionId { iid: iid.finalize()[..16].try_into().expect("iid width"), system_from: time, version: at, ordinal: ordinal as u64 };
        let changed = changes.entry(table.clone()).or_default();
        if let Some(events) = storage.rows.get(&key) {
            changed.images.extend(storage.visible(events, |event| event.erased(erased)).into_iter()
                .filter(|(row, _)| row.valid.overlaps(&valid)).map(|(row, _)| (Version(at), row)));
        }
        changed.images.extend(row.iter().cloned().map(|row| (Version(at), row)));
        let (place, id) = rtdb_value::place::split_key(&key).expect("a judged key names its place and id");
        let history = storage.rows.get(&key).map_or(&[][..], Vec::as_slice);
        let (before, action) = match storage.feed_before(history, valid, row.is_none(), erased) {
            Some(before) => (before, row.as_ref().map_or(ChangeAction::Delete, |row| ChangeAction::Put(row.clone()))),
            None => (Vec::new(), ChangeAction::ErasedAddress),
        };
        feed.push(StoredChange { visibility: storage.visibility.clone(), column_coordinates: Default::default(), change: RowChange {
            table: table.clone(), place: place.to_vec(), id: id.to_vec(), before, action,
        } });
        let operation = row.map_or(EventOperation::Delete, EventOperation::Put);
        storage.append(key, Event { version, at, owner: database, valid, operation }, erased, (at, time), delta);
    }
}
