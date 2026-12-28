//! Applies an ordered typed decision to one retained in-memory state.

use super::*;

#[path = "state_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod state_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod state_w50_step;

/// Only checked ledger mutations reach the irreversible purge phase.
pub(super) struct LedgerChange<'a> {
    table: &'a TableName,
    key: Vec<u8>,
    operation: EventOperation,
    valid: ValidTime,
}

struct ApplyAt<'a> {
    database: [u8; 16],
    at: u64,
    time: i64,
    erased: &'a BTreeSet<KeyId>,
}

type ShownTables = BTreeMap<TableName, Option<(rtdb_typed_model::model::TableDef, Option<ScopeTagColumn>, u64)>>;

impl State {
    pub(super) fn keep_surviving(&mut self, head: &State) {
        use rtdb_storage_encoding::id::survives_restore;

        for (name, table) in head.tables.iter().filter(|(name, _)| survives_restore(&name.table_ref())) {
            self.tables.insert(name.clone(), Arc::clone(table));
        }
        self.sections = self.sections.iter().filter(|(key, _)| state_step::keep_section(survives_restore(&key.table), false))
            .chain(head.sections.iter().filter(|(key, _)| state_step::keep_section(survives_restore(&key.table), true)))
            .map(|(key, section)| (key.clone(), section.clone())).collect();
    }

    pub(super) fn events(&self) -> impl Iterator<Item = &Event> {
        self.tables.values().flat_map(|table| table.rows.values().flat_map(EventList::iter))
    }

    pub(super) fn erased_events<'a>(&'a self, units: &'a BTreeSet<KeyId>) -> impl Iterator<Item = &'a Event> {
        self.tables.values().flat_map(move |table| table.erased_unit_events(units))
    }

    /// Refuses the table whose definition declares another visibility or another placement than the table has or had when
    /// it was dropped, or a first visibility over rows. The hosted catalog refuses the same declarations.
    pub(super) fn admit_declarations(&self, writes: &[Write], erased: &BTreeSet<KeyId>) -> Result<(), TableName> {
        let (mut dropped, mut put) = (BTreeSet::<&TableName>::new(), BTreeSet::<&TableName>::new());
        let mut placed = BTreeSet::<&TableName>::new();
        for write in writes {
            if let Write::Define { def, .. } = write {
                self.admit_placement(&def.table, def.partition_by.is_some(), &mut placed)?;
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
        let live = self.tables.get(name).map(|table| table.def.def.partition_by.is_some());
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
        if state_step::expiry_bucket_ends(entries.by_time.len()) {
            self.expiries_by_table.remove(table);
        }
    }

    pub(super) fn apply(
        &mut self, database: [u8; 16], decided: &DecidedSubmit, erased: &BTreeSet<KeyId>, effects: &mut Effects,
    ) -> Result<(), Refusal> {
        let head = decided.head();
        let position = head.cut.through;
        let at = position.0;
        let time = head.time.ok_or(Refusal::EvidenceUnavailable)?.0;
        let writes = decided.writes.as_slice();
        let commit = ApplyAt { database, at, time, erased };
        self.apply_series(writes, position);
        let shown = self.shown_tables(writes);
        for (ordinal, write) in writes.iter().enumerate() {
            self.apply_catalog_write(write, &commit, effects)?;
            self.apply_row_write(write, ordinal, &commit, effects)?;
        }
        self.emit_schema_changes(shown, &mut effects.feed);
        self.emit_series_changes(writes, &mut effects.feed)?;
        for (key, entries) in effects.delta.iter() {
            self.sections.entry(key.clone()).or_default().apply(entries);
        }
        self.activate_stages(&effects.changes, time, erased)
    }

    fn apply_series(&mut self, writes: &[Write], position: Version) {
        let mut series = BTreeMap::new();
        for write in writes {
            if let Write::InstantSeries(edit) = write {
                series.entry((edit.table.clone(), edit.place.clone(), edit.series_id.clone()))
                    .or_insert_with(rtdb_typed_model::instant::Reduction::default).push(&edit.op);
            }
        }
        for (key, reduction) in series {
            let live = Arc::make_mut(self.instant_series.entry(key.clone()).or_default());
            live.apply(position, &reduction);
            // An erase finds a series by its samples, so the address of one without samples would outlive every erase.
            if live.is_empty() { self.instant_series.remove(&key); }
        }
    }

    fn shown_tables(&self, writes: &[Write]) -> ShownTables {
        // What each table that this commit defines or drops showed before it.
        writes.iter().filter_map(|write| match write {
            Write::Define { def, .. } => Some(&def.table),
            Write::Drop(table) => Some(table),
            _ => None,
        }).map(|name| (name.clone(), self.tables.get(name).map(|table| {
            (table.def.def.clone(), table.visibility.clone(), table.generation)
        }))).collect()
    }

    fn apply_catalog_write(&mut self, write: &Write, commit: &ApplyAt<'_>, effects: &mut Effects) -> Result<(), Refusal> {
        match write {
            Write::Define { def, lineage, visibility, uncovered_fields } => {
                self.apply_definition(def, lineage, visibility, uncovered_fields, commit, effects);
            }
            Write::Drop(table) => self.apply_drop(table, commit.at, effects),
            Write::SetGlobal { key, .. } => {
                self.named_globals.insert(key.clone(), Version(commit.at));
                effects.named_globals.insert(key.clone());
            }
            Write::EndExpiries { table, key, expiries } => self.end_expiries(table, key, expiries),
            Write::FoldExpired { table, place, projection, events } => {
                self.fold_expired(table, place, *projection, events, commit.time, effects)?;
            }
            Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } | Write::InstantSeries(_) => {}
        }
        Ok(())
    }

    fn apply_definition(
        &mut self, def: &rtdb_typed_model::model::TableDef, lineage: &rtdb_typed_model::submit::Lineage,
        visibility: &Option<ScopeTagColumn>, uncovered_fields: &BTreeSet<String>, commit: &ApplyAt<'_>, effects: &mut Effects,
    ) {
        let ApplyAt { at, time, erased, .. } = *commit;
        let Effects { changes, delta, .. } = effects;
        let kept = self.dropped.remove(&def.table).and_then(|dropped| dropped.visibility);
        let table = Arc::make_mut(self.tables.entry(def.table.clone()).or_insert_with(|| {
            Arc::new(Table::new(Defined::fresh(def.clone()), Version(at), kept, at))
        }));
        let previous = maintained_keys(&table.def, table.generation, time).map(|(_, _, _, key)| key).collect::<BTreeSet<_>>();
        table.defined_at = Version(at);
        table.def = lineage.defined(def.clone(), at, uncovered_fields.clone());
        if let Some(visibility) = visibility { table.visibility = Some(visibility.clone()); }
        Arc::make_mut(&mut self.definitions).insert(def.table.clone(), table.def.clone());
        Self::backfill_definition(table, time, erased, &previous, &mut self.sections, delta);
        match state_w50_step::stats_action(
            stats::TableStats::is_eligible(&table.def.def, &table.visibility), table.rows.is_empty(), table.stats.sketches_dropped,
        ) {
            state_w50_step::StatsAction::Clear => table.stats.clear_untracked(),
            state_w50_step::StatsAction::Rebuild => table.stats = stats::TableStats::rebuild(table, erased),
            state_w50_step::StatsAction::Keep => {}
        }
        changes.entry(def.table.clone()).or_default().wholesale = Some(Version(at));
    }

    fn backfill_definition(
        table: &Table, time: i64, erased: &BTreeSet<KeyId>, previous: &BTreeSet<SectionKey>,
        sections: &mut imbl::OrdMap<SectionKey, HeadSection>, delta: &mut IndexDelta,
    ) {
        let missing = index_targets(&table.def, table.generation, time).filter(|target| !previous.contains(&target.key)).collect::<Vec<_>>();
        if missing.is_empty() { return; }
        for target in &missing {
            sections.remove(&target.key);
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

    fn apply_drop(&mut self, table: &TableName, at: u64, effects: &mut Effects) {
        let Effects { changes, feed, .. } = effects;
        if let Some(removed) = self.tables.remove(table) {
            Arc::make_mut(&mut self.definitions).remove(table);
            self.dropped.insert(table.clone(), Dropped {
                visibility: removed.visibility.clone(), placed: removed.def.def.partition_by.is_some(),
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

    fn fold_expired(
        &mut self, table: &TableName, place: &[u8], projection: Digest, events: &BTreeSet<rtdb_typed_model::submit::ExpiredEvent>,
        time: i64, effects: &mut Effects,
    ) -> Result<(), Refusal> {
        let generation = self.tables.get(table).ok_or_else(|| Refusal::UnknownTable { table: table.clone() })?.generation;
        let key = SectionKey { table: table.table_ref(), identity: projection, generation };
        for event in events {
            let admitted = Arc::make_mut(&mut self.carries).admit(key.clone(), place, event.version, event.group.as_ref(), Timestamp(time))
                .map_err(|_| Refusal::EvidenceUnavailable)?;
            if admitted {
                effects.expiry_transfers.insert((key.clone(), event.version));
            }
        }
        Ok(())
    }

    fn apply_row_write(
        &mut self, write: &Write, ordinal: usize, commit: &ApplyAt<'_>, effects: &mut Effects,
    ) -> Result<(), Refusal> {
        let ApplyAt { database, at, time, erased } = *commit;
        let Effects { delta, changes, feed, .. } = effects;
        match write {
            Write::Put { table, row } => {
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
                self.apply_erased_row(table, key, versions, *ends_visible, commit, effects)?;
                if let Some(table_arc) = self.tables.get_mut(table) {
                    Arc::make_mut(table_arc).stats.mark_erased();
                }
                effects.closed.extend(units.iter().map(|unit| KeyId::of(unit)));
            }
            Write::Define { .. } | Write::Drop(_) | Write::InstantSeries(_) | Write::SetGlobal { .. }
            | Write::EndExpiries { .. } | Write::FoldExpired { .. } => {}
        }
        Ok(())
    }

    fn apply_erased_row(
        &mut self, table: &TableName, key: &[u8], versions: &[rtdb_typed_model::submit::VersionAt],
        ends_visible: bool, commit: &ApplyAt<'_>, effects: &mut Effects,
    ) -> Result<(), Refusal> {
        let ApplyAt { erased, .. } = *commit;
        let Effects { changes, erased: erasures, closed, feed, kept_totals, .. } = effects;
        let Some(table_state) = self.tables.get(table) else { return Ok(()) };
        let Some(events) = table_state.rows.get(key) else { return Ok(()) };
        // The erase changes only this row, never its table as a whole. Every version visible now changes
        // at this position, as the persisted host's images of a row's first later change. The issuer
        // purges the removed versions' payloads at this commit, scrubbing their images from the entry,
        // so each also leaves its address and valid slice, the evidence the persisted host keeps of a
        // redacted row.
        let removed = |event: &Event| versions.contains(&version_at(event.version)) && !event.erased(erased);
        let changed = changes.entry(table.clone()).or_default();
        let source = Self::record_visible_erase(table_state, events, changed, commit, ends_visible, removed);
        erasures.record(table, key, &table_state.visibility, events.iter().filter(|event| removed(event)));
        let surviving = table_state.surviving(events, |event| removed(event) || event.erased(erased) || event.erased(closed));
        feed.extend(StoredChange::erase(table, key, &table_state.visibility, surviving));
        if let Some(image) = source {
            Self::carry_erased_image(&mut self.carries, table_state, image, commit, kept_totals)?;
        }
        Ok(())
    }

    fn record_visible_erase(
        table_state: &Table, events: &EventList, changed: &mut TableChanges, commit: &ApplyAt<'_>,
        ends_visible: bool, removed: impl Fn(&Event) -> bool,
    ) -> Option<Image> {
        let ApplyAt { at, time, erased, .. } = *commit;
        changed.images.extend(events.iter().filter(|event| removed(event)).filter_map(|event| event.row().cloned())
            .map(|row| (Version(at), row)));
        let mut source = None;
        for (row, event) in table_state.visible(events, |event| event.erased(erased)) {
            if !removed(event) {
                changed.images.push((Version(at), row.into_owned()));
            } else if state_w50_step::carry_source(ends_visible, source.is_some(), row.valid.contains(time), row.live_at(time)) {
                source = Some(Image { row: row.into_owned(), version: event.version });
            }
        }
        source
    }

    fn carry_erased_image(
        book: &mut Arc<CarryBook>, table_state: &Table, image: Image, commit: &ApplyAt<'_>,
        kept_totals: &mut BTreeSet<KeptTotalIdentity>,
    ) -> Result<(), Refusal> {
        let ApplyAt { database, time, .. } = *commit;
        let mut carries = Vec::new();
        for (index, projection, added, section) in maintained_keys(&table_state.def, table_state.generation, time) {
            if !rtdb_typed_model::index_projection::counts_erased(&projection, image.row.expires, time) { continue; }
            let group = rtdb_typed_model::index_projection::kept_group(&table_state.def, &projection, &image.project(added))
                .map_err(|_| Refusal::EvidenceUnavailable)?;
            kept_totals.insert(KeptTotalIdentity {
                database, table: section.table.clone(), index: index.into(),
                generation: section.generation, projection: section.identity,
            });
            carries.push((section, group));
        }
        for (section, group) in carries {
            Arc::make_mut(book).admit(section, &image.row.key.prefix, image.version, group.as_ref(), Timestamp(time))
                .map_err(|_| Refusal::EvidenceUnavailable)?;
        }
        Ok(())
    }

    fn emit_schema_changes(&self, shown: ShownTables, feed: &mut Vec<StoredChange>) {
        // A table that the commit leaves without a definition has no row to delete.
        feed.retain(|event| !matches!(event.change.action, ChangeAction::Delete) || self.tables.contains_key(&event.change.table));
        for (name, before) in shown {
            let after = self.tables.get(&name);
            let same_rows = matches!((&before, after), (Some((def, visibility, generation)), Some(table))
                if state_w50_step::same_rows(def.shows_rows_as(&table.def.def), *visibility == table.visibility, *generation == table.generation));
            if same_rows { continue; }
            // It has no address, so the sort puts it before the table's rows.
            feed.push(StoredChange {
                series_ordinal: 0, removal: Default::default(), visibility: after.and_then(|table| table.visibility.clone()),
                change: RowChange { table: name, place: Vec::new(), id: Vec::new(), before: Vec::new(), action: ChangeAction::Schema },
            });
        }
    }

    fn emit_series_changes(&self, writes: &[Write], feed: &mut Vec<StoredChange>) -> Result<(), Refusal> {
        let mut series_ordinal = 0;
        for write in writes {
            if let Write::InstantSeries(edit) = write {
                series_ordinal += 1;
                let table = self.tables.get(&edit.table).ok_or(Refusal::EvidenceUnavailable)?;
                feed.push(StoredChange {
                    series_ordinal, removal: Default::default(), visibility: table.visibility.clone(),
                    change: RowChange {
                        table: edit.table.clone(), place: edit.place.clone(), id: edit.series_id.clone(),
                        before: Vec::new(), action: ChangeAction::InstantSeries(edit.clone()),
                    },
                });
            }
        }
        Ok(())
    }

    fn activate_stages(&mut self, changes: &BTreeMap<TableName, TableChanges>, time: i64, erased: &BTreeSet<KeyId>) -> Result<(), Refusal> {
        // This backend materializes complete sections inline, including the predecessor's rows.
        for name in changes.keys() {
            let Some(table) = self.tables.get_mut(name) else { continue };
            if table.def.staged.is_empty() || !table.def.staged.iter().all(|stage| {
                stage.seed.is_none() && rtdb_typed_model::index_projection::staged_projections(&table.def.def, stage)
                    .all(|projection| table.coverage(&projection.identity(), time, erased).complete())
            }) { continue; }
            let table = Arc::make_mut(table);
            table.def.def = table.def.activated_definition().ok_or(Refusal::EvidenceUnavailable)?;
            table.def.staged.clear();
            Arc::make_mut(&mut self.definitions).insert(name.clone(), table.def.clone());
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
        let (place, id) = rtdb_storage_encoding::row_key::split_key(&key).expect("a judged key names its place and id");
        let prior = storage.rows.get(&key).map(|history| storage.feed_before(history, valid, erased));
        let (before, masks_image) = state_step::before_image(prior, Vec::new());
        let (action, units) = match &operation {
            EventOperation::Put(row) => (ChangeAction::Put(row.clone()), BTreeSet::new()),
            EventOperation::Delete(units) => (ChangeAction::Delete, units.iter().map(|unit| KeyId::of(unit)).collect()),
            EventOperation::Erased => unreachable!("a batch writes no purged version"),
        };
        let removal = Removal { units, masked: false, masks_image, masked_put: false };
        feed.push(StoredChange { series_ordinal: 0, removal, visibility: storage.visibility.clone(), change: RowChange {
            table: table.clone(), place: place.to_vec(), id: id.to_vec(), before, action,
        } });
        storage.append(key, Event { version, at, owner: database, valid, operation }, erased, (at, time), delta, changed);
    }
}
