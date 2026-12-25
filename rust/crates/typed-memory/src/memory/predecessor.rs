//! Reads the retained state at the transaction predecessor.

use super::*;
use std::borrow::Cow;
use rtdb_typed::{
    changes::DeclaredReactionKey,
    erase::binding::{AdoptionEvidence, BindingTime, check_probe_batch},
    submit::{VersionAt, WitnessError, reaction::{DeclaredReactionKeys, LayoutToken, LayoutWitness}},
};

/// Merge nearby requests through one tree iterator. Bound the work across sparse gaps.
fn probed_rows<'a>(
    rows: &'a RowMap, keys: &'a BTreeSet<Vec<u8>>,
) -> impl Iterator<Item = (&'a Vec<u8>, &'a EventList)> {
    let mut scan = None;
    keys.iter().filter_map(move |key| {
        if keys.len() == 1 {
            return rows.get_key_value(key);
        }
        let iter = scan.get_or_insert_with(|| rows.range::<Vec<u8>, _>(key.clone()..).peekable());
        for _ in 0..16 {
            let &(stored, _) = iter.peek()?;
            if stored >= key {
                return if stored == key { iter.next() } else { None };
            }
            iter.next();
        }
        *iter = rows.range::<Vec<u8>, _>(key.clone()..).peekable();
        if iter.peek()?.0 == key { iter.next() } else { None }
    })
}

/// Keep projected slices alive alongside borrowed events for repeated registry
/// and answer scans. Replay only needs references to their read shapes.
pub(super) struct ReplayRows<'a>(Vec<Cow<'a, Row>>);

impl<'a> FromIterator<Cow<'a, Row>> for ReplayRows<'a> {
    fn from_iter<I: IntoIterator<Item = Cow<'a, Row>>>(rows: I) -> Self {
        Self(rows.into_iter().collect())
    }
}

impl ReplayRows<'_> {
    pub(super) fn iter(&self) -> impl Iterator<Item = &Row> {
        self.0.iter().map(Cow::as_ref)
    }
}

pub(super) struct PredecessorView<'a> {
    pub(super) db: &'a MemoryDatabase,
    reflected: &'a CarryBook,
    family: &'a purge::Family,
    pub(super) erased: &'a BTreeSet<UnitDigest>,
    pub(super) scope: &'a ReaderScope,
    principal: Digest,
    retry_key: &'a rtdb_value::retry_identity::RetryIdentity,
    commit_time: Timestamp,
    changes: BTreeMap<Version, BTreeMap<Cow<'a, Predicate>, Result<TableChanges, ChangeError>>>,
    indexed_guards: BTreeMap<Option<Version>, BTreeMap<&'a Predicate, Result<IndexedGuardSelection, IndexedGuardError>>>,
    units: Vec<UnitVersion>,
    observed_arm: Option<rtdb_typed::submit::Branch>,
    adoption: AdoptionEvidence,
    binding_time: BindingTime,
    reaction_keys: BTreeMap<TableName, Vec<DeclaredReactionKey>>,
    /// The units of every row version this view handed the judge, its guard selections included: what the decision's
    /// receipt depends on ([`MemoryReceipt`]).
    read_units: std::cell::RefCell<BTreeSet<UnitDigest>>,
    /// The folds the judge read whose contributing rows it cannot list.
    folded: std::cell::RefCell<Folded>,
}

impl<'a> PredecessorView<'a> {
    /// Transfer the decision's erasure and whole-table dependencies to the receipt.
    pub(super) fn into_dependencies(self) -> (BTreeSet<UnitDigest>, Folded) {
        (self.read_units.into_inner(), self.folded.into_inner())
    }

    pub(super) fn note_fold(&self, table: &TableName) { self.folded.borrow_mut().tables.insert(rtdb_typed::bound::table_prefix(table)); }

    fn note<'r>(&self, table: &TableName, rows: impl IntoIterator<Item = &'r Row>) {
        let mut units = self.read_units.borrow_mut();
        for row in rows {
            if rtdb_typed::bound::is_bound_table(table) {
                self.folded.borrow_mut().note_ledger(row);
            }
            units.extend(row.units.iter().map(|unit| UnitDigest::of(unit)));
        }
    }

    fn indexed_guard(
        db: &MemoryDatabase, predicate: &Predicate, since: Option<Version>, erased: &BTreeSet<UnitDigest>, scope: &ReaderScope,
    ) -> Result<IndexedGuardSelection, IndexedGuardError> {
        let at = since.map_or(db.head, |version| version.0);
        if at < db.retention.floor {
            return Err(IndexedGuardError::History(ChangeError::Retired { floor: Version(db.retention.floor) }));
        }
        let state = db.retained(at).map_err(|_| IndexedGuardError::History(ChangeError::Unavailable))?;
        let cut = db.timed_cut(at, state);
        let mut registry_rows = BTreeMap::new();
        let mut replay = rtdb_typed::read::RegistryReplay::for_predicate(predicate);
        let basis = IndexedGuardBasis::capture(predicate, cut, db.state.incarnation, scope, |family, operand| {
            let registry = operand.registry;
            let table = state.tables.get(&registry.table).ok_or_else(|| read::unknown_table(&registry.table))?;
            let dependency = read::membership_dependency(&table.def.def, operand, family, table.generation, cut.system_time)?;
            let access = scope.for_table(table.visibility.is_some());
            let label = table.visibility.as_ref().map(|visibility| visibility.column.as_str());
            if access == RowAccess::Hidden { return Ok((BTreeSet::new(), dependency)); }
            let rows = registry_rows.entry((registry.table.clone(), registry.place.clone())).or_insert_with(|| {
                let (lo, hi) = rtdb_typed::seek::place_rows(&registry.place);
                table.rows.range::<Vec<u8>, _>(lo..hi).flat_map(|(_, events)| table.visible(events, |event| event.erased(erased)))
                    .map(|(row, _)| row).collect::<ReplayRows<'_>>()
            });
            let members = replay.take_members(&table.def.def, table.generation, &dependency, rows.iter(), access, label)?;
            Ok((members, dependency))
        }).map_err(|_| IndexedGuardError::InvalidPredicate)?;
        let registry_changed = if since.is_some() {
            db.match_witness(&basis.registry, Use::Unchanged, scope, cut.system_time, false, erased)
                .map_err(|_| IndexedGuardError::History(ChangeError::Unavailable))?
        } else { None };
        Ok(IndexedGuardSelection { data: basis.data, registry_changed })
    }

    fn compare_ranked_answer(
        &self, answer: &RecordedAnswer, defined: &Defined, places: BTreeSet<Vec<u8>>, time: Timestamp, access: RowAccess<'_>,
    ) -> Result<bool, WitnessError> {
        use std::{future::Future, pin::pin, task::{Context, Poll, Waker}};

        let cut = TimedCut { system_time: time, ..self.db.cut() };
        let state = self.db.state.as_ref();
        let source = source::MemorySections::new(self.db, cut, self.scope, state, self.reflected, self.erased);
        let ranked = read::ServingRanked(&source);
        let mut budget = source::Budget::new(usize::MAX);
        let mut replay = pin!(answer.replays(&ranked, cut, defined, &places, &mut budget, access));
        match replay.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(Ok(agrees)) => Ok(agrees),
            Poll::Ready(Err(_)) => Err(WitnessError::Invalid),
            Poll::Pending => Err(WitnessError::EvidenceUnavailable),
        }
    }

    pub(super) fn new(
        db: &'a MemoryDatabase, reflected: &'a CarryBook, submit: &'a Submit,
        erased: &'a BTreeSet<UnitDigest>, family: &'a purge::Family, visibility: &'a DecisionVisibility,
        binding_time: BindingTime, principal: Digest, commit_time: Timestamp,
    ) -> Result<Self, Refusal> {
        let requested = submit.erased_units();
        let mut units = Vec::new();
        if !requested.is_empty() {
            for (table, data) in &db.state.tables {
                let keys: BTreeSet<_> = requested.iter().flat_map(|unit| {
                    let range = rtdb_typed::seek::unit_entries(unit);
                    data.unit_keys.range(range.0.clone()..).take_while(move |entry| rtdb_value::index_key::KeySpan::of(&range).reaches(entry))
                        .filter_map(|entry| rtdb_typed::seek::unit_row(entry))
                }).collect();
                for (key, events) in probed_rows(&data.rows, &keys) {
                    units.extend(events.iter().filter(|event| !event.erased(erased)).filter_map(|event| {
                        let carried = event.units().filter(|carried| !carried.is_disjoint(&requested))?;
                        Some(UnitVersion {
                            table: table.clone(), key: key.clone(), version: version_at(event.version), units: carried.clone(),
                            row: event.stored_row(&data.def), origin: event.at,
                        })
                    }));
                }
            }
        }
        let enrolled_keys = DeclaredReactionKeys::from_interests(db.state.reactions.enrollments().map(|entry| &entry.interest));
        let reaction_keys = enrolled_keys.bind(|table| db.state.tables.get(table).map(|stored| &stored.def.def))
            .map_err(|error| Refusal::Reaction(Box::new(error)))?;
        let births = submit.binding_points().filter(|binding| visibility.admits_write_label(&binding.place))
            .filter_map(|binding| binding.intent.descendant())
            .collect::<BTreeSet<_>>().into_iter()
            .filter_map(|descendant| Some((descendant, family.adoption_birth(DatabaseId(db.id), descendant)?)))
            .collect();
        let adoption = AdoptionEvidence { births, ..Default::default() };
        let scope = visibility.read_scope();
        let mut view = Self {
            db, reflected, family, erased, scope, principal, retry_key: &submit.retry_key, commit_time, changes: BTreeMap::new(), indexed_guards: BTreeMap::new(),
            units, observed_arm: None, adoption, reaction_keys, binding_time, read_units: Default::default(), folded: Default::default(),
        };
        view.read_guards(submit.selection_guards());
        Ok(view)
    }

    pub(super) fn observe_arm(&mut self, submit: &'a Submit, branch: rtdb_typed::submit::Branch) {
        self.read_guards(submit.arm_observations(branch));
        self.observed_arm = Some(branch);
    }

    pub(super) fn prove_bindings(
        &mut self, bindings: &[rtdb_typed::erase::binding::BindingRef], visibility: &DecisionVisibility,
    ) -> Result<(), Refusal> {
        let results = self.family.probe_bindings(self.db, visibility, bindings)?;
        check_probe_batch(bindings, &results).map_err(|_| Refusal::EvidenceUnavailable)?;
        self.adoption.probes.extend(bindings.iter().cloned().zip(results));
        Ok(())
    }

    fn read_guards(&mut self, guards: impl Iterator<Item = &'a Guard>) {
        let Self { db, erased, scope, commit_time, .. } = *self;
        let guards: Vec<_> = guards.collect();
        // A guard's verdict, and any refusal or branch it selects, depends on the rows of its selection.
        // Deduplicate scanned tables/places/keys across guards and skip tables that carry no erasure units.
        let mut noted_all_tables: BTreeSet<&TableName> = BTreeSet::new();
        let mut noted_places: BTreeMap<&TableName, BTreeSet<Vec<u8>>> = BTreeMap::new();
        let mut noted_keys: BTreeSet<(&TableName, &[u8])> = BTreeSet::new();
        let mut scratch = Vec::new();
        let mut units = self.read_units.borrow_mut();
        let mut record_events = |table: &TableName, data: &Table, events: &EventList| {
            data.visit_visible_rows(events, |event| event.erased(erased), |row| {
                if rtdb_typed::bound::is_bound_table(table) {
                    self.folded.borrow_mut().note_ledger(row);
                }
                units.extend(row.units.iter().map(|unit| UnitDigest::of(unit)));
            });
        };
        for predicate in guards.iter().filter_map(|guard| guard.predicate()) {
            if noted_all_tables.contains(&predicate.table) { continue; }
            let Some(data) = db.state.tables.get(&predicate.table) else { continue; };
            let is_bound = rtdb_typed::bound::is_bound_table(&predicate.table);
            let is_hold = predicate.table.is_legal_hold();
            if data.unit_keys.is_empty() && !is_bound && !is_hold {
                noted_all_tables.insert(&predicate.table);
                continue;
            }
            if let (Some(places), Some(id)) = (predicate.closed_places(), predicate.point_id()) {
                for place in places {
                    if noted_places.get(&predicate.table).is_some_and(|seen| seen.contains(place)) { continue; }
                    rtdb_value::place::row_key_into(place, id, &mut scratch);
                    if let Some((stored, events)) = data.rows.get_key_value(&scratch)
                        && noted_keys.insert((&predicate.table, stored.as_slice()))
                    {
                        record_events(&predicate.table, data, events);
                    }
                }
            } else if let Some(keys) = predicate.pinned_keys() {
                let table_places = noted_places.get(&predicate.table);
                for key in keys {
                    if table_places.is_some_and(|places| rtdb_value::place::split_key(&key).is_some_and(|(place, _)| places.contains(place))) {
                        continue;
                    }
                    if let Some((stored, events)) = data.rows.get_key_value(&key)
                        && noted_keys.insert((&predicate.table, stored.as_slice()))
                    {
                        record_events(&predicate.table, data, events);
                    }
                }
            } else {
                let places: Vec<&[u8]> = match predicate.named_places() {
                    NamedPlaces::Every => {
                        noted_all_tables.insert(&predicate.table);
                        for events in data.rows.values() {
                            record_events(&predicate.table, data, events);
                        }
                        continue;
                    }
                    NamedPlaces::Listed(places) => places.all().iter().map(Vec::as_slice).collect(),
                    NamedPlaces::Families { .. } | NamedPlaces::Members =>
                        data.places().filter(|place| predicate.admits_place(place)).collect(),
                };
                let seen_places = noted_places.entry(&predicate.table).or_default();
                for place in places {
                    if !seen_places.insert(place.to_vec()) { continue; }
                    let range = rtdb_typed::seek::place_rows(place);
                    for (_, events) in data.rows.range::<Vec<u8>, _>(&range.0..).take_while(|(key, _)| rtdb_value::index_key::KeySpan::of(&range).reaches(key)) {
                        record_events(&predicate.table, data, events);
                    }
                }
            }
        }
        drop(units);
        for (predicate, since) in guards.iter().filter_map(|guard| guard.indexed_basis()) {
            if db.state.tables.get(&predicate.table).is_none_or(|table| predicate.check_read(&table.def.def).is_err()) { continue; }
            self.indexed_guards.entry(since).or_default().entry(predicate).or_insert_with(|| Self::indexed_guard(db, predicate, since, erased, scope));
        }
        let mut pending = BTreeMap::<_, BTreeMap<_, _>>::new();
        for guard in guards {
            let Guard::Unchanged { predicate, since } = guard else { continue };
            let predicate = if predicate.has_membership() {
                let Some(Ok(selection)) = self.indexed_guards.get(&Some(Version(*since))).and_then(|set| set.get(predicate)) else { continue };
                let Some(data) = selection.data.as_ref() else { continue };
                // Registry expansion belongs to this view, unlike the request predicates.
                Cow::Owned(data.clone())
            } else { Cow::Borrowed(predicate) };
            let by_version = self.changes.entry(Version(*since)).or_default();
            if by_version.contains_key(predicate.as_ref()) { continue; }
            if *since == db.head
                && let Ok(state) = db.retained(*since)
                && !state.tables.get(&predicate.table).is_some_and(|table| table.def.def.expires)
            {
                by_version.insert(predicate, Ok(TableChanges::default()));
                continue;
            }
            pending.entry((*since, predicate.table.clone())).or_default()
                .entry(predicate).or_insert_with(|| Ok(TableChanges::default()));
        }
        for ((since, table), mut answers) in pending {
            let window = db.retained(since).map_err(|_| ChangeError::Retired { floor: Version(db.retention.floor) })
                .and_then(|state| {
                    Self::unchanged_changes(db, state, since, &table, &mut answers)?;
                    Ok(state)
                });
            for (predicate, answer) in &mut answers {
                match window {
                    Err(error) => *answer = Err(error),
                    Ok(state) => if let Ok(changes) = answer {
                        Self::expiring_changes(state, predicate, erased, commit_time, changes);
                    },
                }
            }
            self.changes.entry(Version(since)).or_default().extend(answers);
        }
    }

    /// Share the position walk, never a predicate's answer. A gap invalidates the
    /// entire window, whereas an inherited erase can obscure just one selection.
    fn unchanged_changes(
        db: &MemoryDatabase, since_state: &State, since: u64, table: &TableName,
        answers: &mut BTreeMap<Cow<'a, Predicate>, Result<TableChanges, ChangeError>>,
    ) -> Result<(), ChangeError> {
        let mut history = db.history.range((std::ops::Bound::Excluded(since), std::ops::Bound::Unbounded)).peekable();
        if history.peek().is_none() {
            return if since == db.head { Ok(()) } else { Err(ChangeError::Unavailable) };
        }
        let since_time = since_state.time.unwrap_or(Timestamp::MIN).0;
        let mut selections: Vec<_> = answers.iter_mut().map(|(predicate, answer)|
            (predicate.as_ref(), predicate.erased_addresses(), answer)).collect();
        let mut through = since;
        for (&at, entry) in history {
            if through.checked_add(1) != Some(at) || at > db.head { return Err(ChangeError::Unavailable); }
            through = at;
            let change = entry.changes.get(table);
            let erasures = entry.erased.of(table);
            for (predicate, addresses, answer) in &mut selections {
                let Ok(changes) = &mut **answer else { continue };
                if let Some(change) = change {
                    changes.images.extend(change.images.iter().filter(|(_, row)|
                        row.live_at(since_time) && predicate.admits_place(&row.place)).cloned());
                    changes.wholesale = changes.wholesale.or(change.wholesale);
                }
                let mut removed = erasures.clone();
                if entry.erased.inherited {
                    if removed.any(|(key, _)| inherited_erase_touches(predicate, key)) {
                        **answer = Err(ChangeError::untold(Version(since), Version(db.head)));
                    }
                } else if removed.any(|(key, valid)| addresses.admits(key, valid)) {
                    changes.redacted = changes.redacted.or(Some(Version(at)));
                }
            }
        }
        if through != db.head { return Err(ChangeError::Unavailable); }
        Ok(())
    }

    fn expiring_changes(
        since_state: &State, predicate: &Predicate, erased: &BTreeSet<UnitDigest>, commit_time: Timestamp,
        changes: &mut TableChanges,
    ) {
        let since_table = since_state.tables.get(&predicate.table);
        let since_time = since_state.time.unwrap_or(Timestamp::MIN).0;
        if let Some(table) = since_table
            && table.def.def.expires
            && let Some(expiries) = since_state.expiries_by_table.get(&predicate.table)
        {
            if since_time < commit_time.0 {
                let lower = (since_time + 1, Vec::new());
                let pinned = predicate.pinned_keys();
                let mut candidate_keys = BTreeSet::new();
                for (_, key) in expiries.range(lower..).take_while(|(expires, _)| *expires <= commit_time.0) {
                    if pinned.as_ref().is_some_and(|keys| !keys.contains(key)) { continue; }
                    if rtdb_value::place::split_key(key).is_some_and(|(place, _)| predicate.admits_place(place)) {
                        candidate_keys.insert(key.as_slice());
                    }
                }
                for key in candidate_keys {
                    let Some(events) = table.rows.get(key) else { continue };
                    changes.expiring.extend(
                        table.visible(events, |event| event.erased(erased))
                            .filter(|(row, _)| predicate.admits_place(&row.place) && row.expires.is_some() && row.live_at(since_time) && !row.live_at(commit_time.0))
                            .map(|(row, _)| row.into_owned()),
                    );
                }
            }
        }
    }
}

/// Whether an erase another family member issued touches a guard: at a row it pins, else at one of its explicit places,
/// or anywhere in the table when it names families or every place, as `inherited_erase_since` decides in the persisted
/// host.
fn inherited_erase_touches(predicate: &Predicate, key: &[u8]) -> bool {
    if let Some(pinned) = predicate.pinned_keys() { return pinned.contains(key); }
    let Some(places) = predicate.closed_places() else { return true };
    rtdb_value::place::split_key(key).is_none_or(|(place, _)| places.contains(place))
}

impl ErasedUnits for PredecessorView<'_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> { Ok(self.erased.contains(&UnitDigest::of(unit))) }
}

impl Predecessor for PredecessorView<'_> {
    fn require_series_labels(
        &self, edit: &rtdb_typed::instant::Edit, admits: &dyn Fn(&rtdb_typed::instant::Sample) -> bool,
    ) -> Result<(), Refusal> {
        let key = (edit.table.clone(), edit.place.clone(), edit.series_id.clone());
        if let Some((first, last)) = edit.op.extent()
            && let Some(rows) = self.db.state.instant_series.get(&key)
            && rows.range(first..=last).any(|(_, (_, row))| !admits(row))
        {
            return Err(Refusal::ProtectedRowUnreadable);
        }
        Ok(())
    }

    fn arm_observations_loaded(&self, branch: rtdb_typed::submit::Branch) -> bool { self.observed_arm == Some(branch) }

    fn binding_time(&self) -> BindingTime { self.binding_time }

    fn binding_adoption(&self) -> Option<&AdoptionEvidence> { Some(&self.adoption) }

    fn unit_binding(
        &self, binding: &rtdb_typed::erase::binding::BindingRef, _: &rtdb_typed::submit::Key,
    ) -> Result<rtdb_typed::erase::binding::BindingEvidence, Refusal> {
        use rtdb_typed::erase::binding::{self, BindingEvidence};

        let proposed = binding.intent.unit();
        let point = binding.point(self.db.binding_cell(&binding.place, &binding.subject));
        if proposed.anchor().cell_number() == point.cell && self.erased.contains(&proposed.anchor().digest()) {
            return Ok(BindingEvidence::Closed);
        }
        let rows = self.versions(&binding::table(), &binding.key())?;
        let time = self.db.state.time.unwrap_or(Timestamp::MIN).0;
        match binding::stored_unit(&rows, time, Some(point)).map_err(|_| Refusal::EvidenceUnavailable)? {
            Some(unit) => Ok(BindingEvidence::Live { point, unit }),
            None => Ok(BindingEvidence::Vacant { point }),
        }
    }

    fn global_generation(&self, record: &rtdb_typed::submit::GlobalRef) -> Option<Version> {
        self.db.state.global_generation(record)
    }


    fn generation_floor(&self, protection: &[u8; 32]) -> rtdb_typed::generation_floor::GenerationFloor {
        self.db.state.generation_floors.get(protection)
            .including_purge(self.family.purged_generation(DatabaseId(self.db.id), protection))
    }
    fn head(&self) -> Head { self.db.head_at(self.db.head, self.db.state.time) }
    fn label_column(&self, table: &TableName) -> Option<&str> {
        self.db.state.tables.get(table)?.visibility.as_ref().map(|visibility| visibility.column.as_str())
    }
    fn receipt(&self, principal: &Digest, key: &rtdb_value::retry_identity::RetryIdentity) -> Result<Option<RetainedReceipt<Recorded>>, Refusal> {
        // The exclusive owner routes occupied slots before building a fresh view.
        if *principal != self.principal || key != self.retry_key {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(None)
    }
    fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal> { Ok(self.db.state.tables.get(table).map(|t| &t.def)) }
    fn declared_reaction_keys(&self, table: &TableName) -> &[DeclaredReactionKey] {
        self.reaction_keys.get(table).map_or(&[], Vec::as_slice)
    }
    fn row(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        let time = self.db.state.time.unwrap_or(Timestamp::MIN).0;
        let Some(data) = self.db.state.tables.get(table) else { return Ok(None); };
        let Some(events) = data.rows.get(key) else { return Ok(None); };
        let mut selected = None;
        for (row, _) in data.visible(events, |event| event.erased(self.erased)) {
            self.note(table, std::iter::once(row.as_ref()));
            if selected.is_none() && row.valid.contains(time) {
                selected = Some(row.into_owned());
            }
        }
        Ok(selected)
    }
    fn versions(&self, table: &TableName, key: &[u8]) -> Result<Cow<'_, [Row]>, Refusal> {
        let Some(data) = self.db.state.tables.get(table) else { return Ok(Cow::Borrowed(&[])); };
        let Some(events) = data.rows.get(key) else { return Ok(Cow::Borrowed(&[])); };
        let rows = data.row_versions(events, self.erased);
        self.note(table, rows.iter());
        Ok(rows)
    }
    fn expiry_version(&self, table: &TableName, key: &[u8], time: i64) -> Result<VersionId, Refusal> {
        let data = self.db.state.tables.get(table).ok_or(Refusal::EvidenceUnavailable)?;
        let events = data.rows.get(key).ok_or(Refusal::EvidenceUnavailable)?;
        events.at(time.min(i64::MAX - 1)).filter(|event| event.row().is_some() && !event.erased(self.erased))
            .map(|event| event.version).ok_or(Refusal::EvidenceUnavailable)
    }
    fn unique_holders(&self, request: &rtdb_typed::submit::UniqueRead) -> Result<u64, Refusal> {
        use rtdb_index::section::{EraseMask, IndexRead, ScanDirection, ValidSlice};

        let data = self.db.state.tables.get(&request.table).ok_or(Refusal::EvidenceUnavailable)?;
        let key = SectionKey { table: request.table.table_ref(), identity: request.projection, generation: data.generation };
        let Some(section) = self.db.state.sections.get(&key) else { return Ok(0); };
        let mask = EraseMask::new(
            (!self.erased.is_empty())
                .then(|| data.erased_unit_events(self.erased).map(|event| event.version))
                .into_iter()
                .flatten(),
        );
        let range = rtdb_value::index_key::prefix_range(request.prefix.clone());
        let section = section.within(&range);
        let read = IndexRead::new(std::slice::from_ref(&section), self.db.head, &mask);
        let time = request.time.0;
        let temporal = request.sliced.then(|| (ValidSlice { from: time, to: time.saturating_add(1) }, time));
        let count = rtdb_index::derive::ordered_keys(&read, &range, ScanDirection::Forward, temporal).count() as u64;
        // The count discloses its holders as a read of them would: a duplicate, a fit or a scoped-evidence verdict over it
        // depends on every holder, so the receipt depends on their units, as the persisted count's does.
        let mut holders = BTreeSet::new();
        let mut keys = BTreeSet::new();
        let mut note_holder = |version: &VersionId| {
            holders.insert(version.iid);
            if let Some((key, _)) = data.version_keys.get(version) { keys.insert(key); }
        };
        match temporal {
            None => read.entries(&range, ScanDirection::Forward).for_each(|entry| note_holder(&entry.version)),
            Some((window, now)) => read.entries_valid(&range, ScanDirection::Forward, window, now)
                .for_each(|entry| note_holder(&entry.version)),
        }
        for key in keys {
            for (row, _) in data.visible(&data.rows[key], |event| !holders.contains(&event.version.iid) || event.erased(self.erased)) {
                self.note(&request.table, std::iter::once(row.as_ref()));
            }
        }
        Ok(count)
    }
    fn scoped_holder(&self, read: &rtdb_typed::submit::ScopedHolderRead)
        -> Result<Option<(rtdb_typed::submit::ScopedHolder, Row)>, Refusal>
    {
        let Some(data) = self.db.state.tables.get(&read.table) else { return Ok(None); };
        let Some(events) = data.rows.get(&read.key) else { return Ok(None); };
        let instant = ValidTime { from: read.time.0, to: read.time.0.checked_add(1) };
        let held = data.overlapping(events, instant, self.erased)
            .find_map(|(row, event)| {
                (row.valid.contains(read.time.0) && row.live_at(read.time.0))
                    .then(|| (rtdb_typed::submit::ScopedHolder::of(&row, event.owner, event.at), row.into_owned()))
            });
        self.note(&read.table, held.as_ref().map(|(_, row)| row));
        Ok(held)
    }

    fn visible(&self, table: &TableName, predicate: &Predicate) -> Result<Vec<Cow<'_, Row>>, Refusal> {
        let Some(data) = self.db.state.tables.get(table) else { return Ok(Vec::new()); };
        let mut rows = Vec::new();
        let window = predicate.valid.section_window();
        let interval = ValidTime::stored(window.from, window.to);
        data.visit_selected_events(predicate, |events| {
            rows.extend(data.overlapping(events, interval, self.erased)
                .filter(|(row, _)| predicate.valid.admits(&row.valid) && predicate.admits_place(&row.place))
                .map(|(row, _)| row));
        });
        self.note(table, rows.iter().map(Cow::as_ref));
        Ok(rows)
    }
    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> Result<&IndexedGuardSelection, IndexedGuardError> {
        self.indexed_guards.get(&since).and_then(|set| set.get(predicate)).ok_or(IndexedGuardError::History(ChangeError::Unavailable))?
            .as_ref().map_err(|error| *error)
    }
    fn changes(&self, predicate: &Predicate, after: Version) -> Result<&TableChanges, ChangeError> {
        self.changes.get(&after).and_then(|changes| changes.get(predicate)).ok_or(ChangeError::Unavailable)?
            .as_ref().map_err(|error| *error)
    }
    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError> {
        let codec = TokenSealer::new(self.db.id);
        if codec.generation::<LayoutToken>(sealed).is_ok() {
            let invalid = |_| WitnessError::Invalid;
            let bytes = codec.open::<LayoutToken>(0, &self.db.key, sealed).map_err(invalid)?;
            let witness = LayoutWitness::decode(&bytes).map_err(invalid)?;
            let at = Version(self.db.head);
            if witness.principal != self.principal || self.scope != &ReaderScope::Unrestricted || witness.observed > at {
                return Err(WitnessError::Invalid);
            }
            let unchanged = self.db.state.incarnation == witness.incarnation
                && self.db.reaction_layout(witness.id) == Some((witness.principal, witness.layout));
            return Ok((!unchanged).then_some(at));
        }
        let witness = self.db.open_witness(sealed).map_err(|_| WitnessError::Invalid)?;
        witness.check_context(self.db.id, self.db.state.incarnation, self.scope).map_err(|_| WitnessError::Invalid)?;
        if let Some(premise) = witness.footprint().place_census_premise() {
            self.note_fold(&witness.selection().table);
            return self.judge_place_census(&witness, premise).map_err(|_| WitnessError::Invalid);
        }
        if let Some(premise) = witness.footprint().place_census_range_premise() {
            self.note_fold(&witness.selection().table);
            return self.judge_place_census_range(&witness, premise).map_err(|_| WitnessError::Invalid);
        }
        self.db.match_witness(&witness, Use::Unchanged, self.scope, time, false, self.erased).map_err(|_| WitnessError::Invalid)
    }
    fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError> {
        let invalid = |_| WitnessError::Invalid;
        let answer = self.db.open_recorded_answer(sealed, recipe, self.erased).map_err(invalid)?;
        let witness = answer.witness();
        witness.check_context(self.db.id, self.db.state.incarnation, self.scope).map_err(invalid)?;
        let query = answer.query();
        let at = witness.cut();
        let name = &query.predicate.table;
        let before = self.db.retained(at.basis.position()).map_err(invalid)?;
        let table = self.db.state.tables.get(name);
        let conflict = || Some(Version(self.db.head));
        let Some(table) = table else { return Ok(conflict()); };
        let label = table.visibility.as_ref().map(|visibility| visibility.column.as_str());
        let access = self.scope.for_table(label.is_some());
        if matches!(query.shape, Shape::InstantSeries { .. }) {
            if !answer.admits_series_replay(self.db.head) { return Err(WitnessError::Invalid); }
            if query.check(&table.def.def).is_err() || before.tables.get(name).is_none_or(|old| old.generation != table.generation) {
                return Ok(conflict());
            }
            let selected = super::source::select_samples(&self.db.state, query, time, access, label, self.erased,
                &mut rtdb_typed::workspace::Workspace::default(), rtdb_typed::read::series::Purpose::Replay).map_err(invalid)?;
            self.note_fold(name);
            let agrees = answer.agrees_series(&selected, time);
            for (&version, entry) in self.db.history.range((std::ops::Bound::Excluded(at.basis.position()), std::ops::Bound::Unbounded)) {
                if entry.feed.iter().any(|change| matches!(&change.change.action,
                    ChangeAction::InstantSeries(edit) if selected.intersects(query, edit, agrees)
                        && rtdb_typed::changes::admits_series_event(edit, self.scope, change.visibility.as_ref())))
                { return Ok(Some(Version(version))); }
            }
            return Ok((!agrees).then_some(Version(self.db.head)));
        }
        let is_total = matches!(query.shape, Shape::Total { .. });
        let ordered = answer.reads_ordered_candidates(&table.def.def, access, label);
        let corpus = matches!(query.shape, Shape::Text { .. } | Shape::Fuse { .. });
        let membership_erased = !self.erased.is_empty() && witness.footprint().memberships().any(|membership| {
            let table = &membership.section.table;
            TableName::new(&table.schema, &table.table).and_then(|name| before.tables.get(&name))
                .is_some_and(|registry| registry.rows.values().flat_map(EventList::iter).any(|event| {
                    event.erased(self.erased) && event.row().is_some_and(|row| row.place == membership.place)
                }))
        });
        let possible = answer.staged_expired_at(time, access, label)
            || self.db.match_witness(witness, Use::Unchanged, self.scope, answer.clock_at_ordering(time), answer.is_aggregate_page(), self.erased).map_err(invalid)?.is_some()
            || membership_erased
            || (!self.erased.is_empty() || !is_total && table.def.def.expires) && before.tables.get(name).is_some_and(|table| {
                table.rows.values().flat_map(EventList::iter).any(|event| event.row().is_some_and(|row| {
                    if is_total {
                        event.erased(self.erased) && query.predicate.admits_place(&row.place)
                    } else {
                        (if ordered || corpus {
                            query.predicate.admits_place(&row.place) && query.predicate.valid.admits(&row.valid)
                        } else {
                            query.predicate.matches(row)
                        }) && (query.reads_expiry() || row.live_at(at.system_time.0))
                            && (event.erased(self.erased) || !query.reads_expiry() && !row.live_at(time.0))
                    }
                }))
            });
        if !possible { return Ok(None); }
        if query.check(&table.def.def).is_err() { return Ok(conflict()); }
        let mut memberships = witness.footprint().memberships().peekable();
        let members = if memberships.peek().is_some() {
            let mut members = query.predicate.places.clone();
            let mut registry_rows = BTreeMap::new();
            let mut registry_replay = rtdb_typed::read::RegistryReplay::for_ranges(witness.footprint().memberships());
            for membership in memberships {
                let table = &membership.section.table;
                let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(conflict()); };
                let Some(registry) = self.db.state.tables.get(&name) else { return Ok(conflict()); };
                let label = registry.visibility.as_ref().map(|visibility| visibility.column.as_str());
                let rows = registry_rows.entry((name, membership.place.clone())).or_insert_with(|| {
                    let (lo, hi) = rtdb_typed::seek::place_rows(&membership.place);
                    registry.rows.range::<Vec<u8>, _>(lo..hi)
                        .flat_map(|(_, events)| registry.visible(events, |event| event.erased(self.erased)))
                        .map(|(row, _)| row).collect::<ReplayRows<'_>>()
                });
                let Ok(places) = registry_replay.take_members(&registry.def.def, registry.generation, membership, rows.iter(), self.scope.for_table(label.is_some()), label)
                    else { return Ok(conflict()); };
                members.extend(places);
            }
            Some(members)
        } else {
            None
        };
        if answer.is_aggregate_page() {
            use rtdb_index::section::{EraseMask, IndexRead};

            let Some(replay) = read::AggregateReplay::new(
                &table.def.def, query, table.generation,
                members.as_ref().unwrap_or(&query.predicate.places), access, label, |_| Ok(()),
            ).map_err(invalid)? else { return Ok(conflict()); };
            let sections: Vec<_> = self.db.state.sections.get(replay.section()).map(HeadSection::section).into_iter().collect();
            let mask = EraseMask::new(
                (!self.erased.is_empty())
                    .then(|| table.erased_unit_events(self.erased).map(|event| event.version))
                    .into_iter()
                    .flatten(),
            );
            let mut cut = self.db.cut();
            cut.system_time = time;
            let signed = replay.answer(cut, Some(IndexRead::new(&sections, self.db.head, &mask))).map_err(invalid)?;
            return Ok(if answer.agrees_signed_answer(&signed).map_err(invalid)? { None } else { conflict() });
        }
        if answer.replays_sections(&table.def.def, access, label) {
            let places = members.unwrap_or_else(|| rtdb_typed::seek::PlaceSeeks::of(&query.predicate).with_members(
                table.places().map(<[u8]>::to_vec),
            ));
            return self.compare_ranked_answer(&answer, &table.def, places, time, access)
                .map(|agrees| if agrees { None } else { conflict() });
        }
        let mut selection = query.predicate.clone();
        if let Some(members) = &members {
            selection.places.clone_from(members);
            selection.families.clear();
            selection.filter = None;
        }
        let selected = if members.as_ref().is_some_and(BTreeSet::is_empty) {
            Vec::new()
        } else {
            table.selected_events(&selection)
        };
        let rows: ReplayRows<'_> = selected.into_iter()
            .flat_map(|events| table.visible(events, |event| event.erased(self.erased)))
            .map(|(row, _)| row)
            .collect();
        let agrees = if is_total {
            answer.agrees_total(&table.def, table.generation, rows.iter(), members.as_ref(), time, access, label, |section, admitted, until| {
                let through = self.db.cut().system_time;
                let carries = self.reflected.kept_counts.iter().filter_map(|((key, place, at), count)| {
                    (key == section && admitted(place) && *at <= through).then_some((*at, *count))
                });
                Ok(rtdb_index::total::kept_total(carries, until)?.count)
            }, |section, admitted, group, until, width| {
                let places = if let Some(members) = &members {
                    members.clone()
                } else {
                    rtdb_typed::seek::PlaceSeeks::of(&query.predicate).with_members(table.places().map(<[u8]>::to_vec))
                };
                places.into_iter().filter(|place| admitted(place)).try_fold(
                    rtdb_index::section::WideSummary::zero(width), |total, place| {
                        let (prefix, _) = rtdb_typed::seek::ordered_prefix(&place, group).ok_or_else(AnswerReadToken::invalid)?;
                        let through = self.db.cut().system_time;
                        let (carry, _) = self.reflected.grouped_carries_at(section, &prefix, through, until, width)?;
                        total.add_expiry(&carry)
                    },
                )
            })
        } else {
            answer.agrees(&table.def.def, rows.iter(), time, access, label)
        }.map_err(invalid)?;
        Ok(if agrees { None } else { conflict() })
    }
    fn unit_versions(&self) -> Result<&[UnitVersion], Refusal> { Ok(&self.units) }
    fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> Result<Vec<FamilyHoldVersion>, Refusal> {
        self.family.hold_versions(DatabaseId(self.db.id), &self.db.state, units)
    }
    fn has_open_ancestor(&self) -> bool { self.family.has_open_ancestor(DatabaseId(self.db.id)) }
    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> Result<SectionCoverage, Refusal> {
        let table = self.db.state.tables.get(table).ok_or(Refusal::EvidenceUnavailable)?;
        Ok(table.coverage(identity, self.db.cut().system_time.0, self.erased))
    }
    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>, Refusal> {
        let rows = self.db.state.tables.get(table).map(|held| &held.rows);
        let table = table.table_ref();
        let held: Vec<_> = self.db.state.deadlines.iter()
            .filter(|(row, _)| row.table == table && key.is_none_or(|key| row.row_key == key)).flat_map(|(row, slots)| {
                slots.armed().chain(slots.pending().map(|(role, fired)| (role, fired.armed)))
                    .map(|(role, armed)| HeldDeadline { row_key: row.row_key.clone(), role: role.to_owned(), armed })
            }).collect();
        // The receipt lists the keys, so it depends on the rows: a later erase of one redacts it.
        let mut units = self.read_units.borrow_mut();
        for events in held.iter().filter_map(|held| rows?.get(&held.row_key)) {
            units.extend(events.iter().filter(|event| !event.erased(self.erased)).filter_map(Event::units).flatten()
                .map(|unit| UnitDigest::of(unit)));
        }
        Ok(held)
    }
    fn ended_deadlines(&self, table: &TableName, key: &[u8], erased: &[VersionAt]) -> Result<Vec<HeldDeadline>, Refusal> {
        let row = RowAddress { table: table.table_ref(), row_key: key.to_vec() };
        if !self.db.state.deadlines.contains_key(&row) { return Ok(Vec::new()); }
        let nothing_left = !erased.is_empty() && self.db.state.tables.get(table).is_some_and(|table| {
            table.rows.get(key).is_some_and(|events| {
                let taken: Vec<_> = table.visible(events, |event| event.erased(self.erased))
                    .map(|(_, event)| erased.contains(&version_at(event.version))).collect();
                !rtdb_history::row_deadline::removal::names_row(&taken)
            })
        });
        if !nothing_left && !self.db.state.deadline_row_ended(&row, self.erased, self.commit_time) { return Ok(Vec::new()); }
        self.row_deadlines(table, Some(key))
    }
    fn row_ends(&self, table: &TableName, key: &[u8]) -> Result<rtdb_typed::submit::RowEnds, Refusal> {
        let events = self.db.state.tables.get(table).and_then(|data| data.rows.get(key)).ok_or(Refusal::EvidenceUnavailable)?;
        // Every stored version is listed, so none is left out that could keep an end.
        let held = events.iter().filter(|event| !event.erased(self.erased)).filter_map(|event| {
            Some(rtdb_typed::erase::row_ends::Ending { name: version_at(event.version).into(), at: event.row()?.expires? })
        }).collect();
        Ok(rtdb_typed::submit::RowEnds { held, kept: BTreeSet::new() })
    }
    fn erases_in_parts(&self) -> bool { false }
    fn require_hold_destinations(&self, _: BTreeSet<Vec<u8>>) -> Result<(), Refusal> { Ok(()) }
}

#[test]
fn predecessor_probes_match_individual_lookups_across_tree_gaps() {
    let mut rows = RowMap::default();
    for n in (0..4096u32).step_by(2) {
        rows.insert(n.to_be_bytes().to_vec(), EventList::default());
    }
    for n in [0u32, 1, 16, 64, 256, 1024] {
        for stride in [1u32, 2, 33, 257] {
            let keys: BTreeSet<_> = (0..n).rev().map(|i| (i * stride % 4200).to_be_bytes().to_vec()).collect();
            let expected: Vec<_> = keys.iter().filter(|key| rows.contains_key(*key)).collect();
            let actual: Vec<_> = probed_rows(&rows, &keys).map(|(key, _)| key).collect();
            assert_eq!(actual, expected);
        }
    }
}
