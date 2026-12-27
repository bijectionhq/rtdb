//! Reads the retained state at the transaction predecessor.

use super::predecessor_step;
use super::*;
use std::borrow::Cow;
use rtdb_typed::{
    changes::DeclaredWakeupKey,
    erase::binding::{AdoptionEvidence, BindingTime, check_probe_batch},
    submit::{VersionAt, WitnessError, wakeup_lane::{DeclaredWakeupKeys, LayoutToken, LayoutWitness}},
};

/// Merge nearby requests through one tree iterator. Bound the work across sparse gaps.
fn probed_rows<'a>(
    rows: &'a RowMap, keys: &'a BTreeSet<Vec<u8>>,
) -> impl Iterator<Item = (&'a Vec<u8>, &'a EventList)> {
    let mut scan = None;
    keys.iter().filter_map(move |key| {
        if predecessor_step::probed_rows_direct_lookup(keys.len()) {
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
    pub(super) erased: &'a BTreeSet<KeyId>,
    pub(super) scope: &'a ScopeFilter,
    principal: Digest,
    retry_key: &'a rtdb_value::retry_identity::RetryIdentity,
    commit_time: Timestamp,
    changes: BTreeMap<Version, BTreeMap<Cow<'a, Predicate>, Result<TableChanges, ChangeError>>>,
    indexed_guards: BTreeMap<Option<Version>, BTreeMap<&'a Predicate, Result<IndexedGuardSelection, IndexedGuardError>>>,
    units: Vec<UnitVersion>,
    observed_arm: Option<rtdb_typed::submit::Branch>,
    adoption: AdoptionEvidence,
    binding_time: BindingTime,
    wakeup_keys: BTreeMap<TableName, Vec<DeclaredWakeupKey>>,
    /// The units of every row version this view handed the judge, its guard selections included: what the decision's
    /// receipt depends on ([`MemoryReceipt`]).
    read_units: std::cell::RefCell<BTreeSet<KeyId>>,
    /// The folds the judge read whose contributing rows it cannot list.
    folded: std::cell::RefCell<Folded>,
}

impl<'a> PredecessorView<'a> {
    /// Transfer the decision's erasure and whole-table dependencies to the receipt.
    pub(super) fn into_dependencies(self) -> (BTreeSet<KeyId>, Folded) {
        (self.read_units.into_inner(), self.folded.into_inner())
    }

    pub(super) fn note_fold(&self, table: &TableName) { self.folded.borrow_mut().tables.insert(rtdb_typed::bound::table_prefix(table)); }

    fn note<'r>(&self, table: &TableName, rows: impl IntoIterator<Item = &'r Row>) {
        let mut units = self.read_units.borrow_mut();
        for row in rows {
            if rtdb_typed::bound::is_bound_table(table) {
                self.folded.borrow_mut().note_ledger(row);
            }
            units.extend(row.units.iter().map(|unit| KeyId::of(unit)));
        }
    }

    fn indexed_guard(
        db: &MemoryDatabase, predicate: &Predicate, since: Option<Version>, erased: &BTreeSet<KeyId>, scope: &ScopeFilter,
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

    fn collect_erased_unit_versions(
        db: &'a MemoryDatabase,
        requested: &BTreeSet<Vec<u8>>,
        erased: &'a BTreeSet<KeyId>,
    ) -> Vec<UnitVersion> {
        let mut units = Vec::new();
        if requested.is_empty() { return units; }
        for (table, data) in &db.state.tables {
            let keys: BTreeSet<_> = requested.iter().flat_map(|unit| {
                data.posted_keys(&rtdb_typed::seek::unit_entries(unit))
            }).collect();
            for (key, events) in probed_rows(&data.rows, &keys) {
                Self::collect_row_unit_versions(table, data, key, events, requested, erased, &mut units);
            }
        }
        units
    }

    fn collect_row_unit_versions(
        table: &TableName,
        data: &Table,
        key: &Vec<u8>,
        events: &EventList,
        requested: &BTreeSet<Vec<u8>>,
        erased: &BTreeSet<KeyId>,
        units: &mut Vec<UnitVersion>,
    ) {
        units.extend(events.iter().filter(|event| !event.erased(erased)).filter_map(|event| {
            let carried = event.units().filter(|carried| !carried.is_disjoint(requested))?;
            Some(UnitVersion {
                table: table.clone(), key: key.clone(), version: version_at(event.version), units: carried.clone(),
                row: event.stored_row(&data.def), origin: event.at,
            })
        }));
    }

    fn collect_adoption_evidence(
        db: &MemoryDatabase,
        submit: &Submit,
        family: &purge::Family,
        visibility: &DecisionScope,
    ) -> AdoptionEvidence {
        let births = submit.binding_points().filter(|binding| visibility.admits_write_label(&binding.place))
            .filter_map(|binding| binding.intent.descendant())
            .collect::<BTreeSet<_>>().into_iter()
            .filter_map(|descendant| Some((descendant, family.adoption_birth(DatabaseId(db.id), descendant)?)))
            .collect();
        AdoptionEvidence { births, ..Default::default() }
    }

    pub(super) fn new(
        db: &'a MemoryDatabase, reflected: &'a CarryBook, submit: &'a Submit,
        erased: &'a BTreeSet<KeyId>, family: &'a purge::Family, visibility: &'a DecisionScope,
        binding_time: BindingTime, principal: Digest, commit_time: Timestamp,
    ) -> Result<Self, Refusal> {
        let units = Self::collect_erased_unit_versions(db, &submit.erased_units(), erased);
        let enrolled_keys = DeclaredWakeupKeys::from_interests(db.state.wakeups.enrollments().map(|entry| &entry.interest));
        let wakeup_keys = enrolled_keys.bind(|table| db.state.tables.get(table).map(|stored| &stored.def.def))
            .map_err(|error| Refusal::Wakeup(Box::new(error)))?;
        let adoption = Self::collect_adoption_evidence(db, submit, family, visibility);
        let scope = visibility.read_scope();
        let mut view = Self {
            db, reflected, family, erased, scope, principal, retry_key: &submit.retry_key, commit_time, changes: BTreeMap::new(), indexed_guards: BTreeMap::new(),
            units, observed_arm: None, adoption, wakeup_keys, binding_time, read_units: Default::default(), folded: Default::default(),
        };
        view.read_guards(submit.selection_guards());
        Ok(view)
    }

    pub(super) fn observe_arm(&mut self, submit: &'a Submit, branch: rtdb_typed::submit::Branch) {
        self.read_guards(submit.arm_observations(branch));
        self.observed_arm = Some(branch);
    }

    pub(super) fn prove_bindings(
        &mut self, bindings: &[rtdb_typed::erase::binding::BindingRef], visibility: &DecisionScope,
    ) -> Result<(), Refusal> {
        let results = self.family.probe_bindings(self.db, visibility, bindings)?;
        check_probe_batch(bindings, &results).map_err(|_| Refusal::EvidenceUnavailable)?;
        self.adoption.probes.extend(bindings.iter().cloned().zip(results));
        Ok(())
    }

    fn record_guard_events(&self, table: &TableName, data: &Table, events: &EventList) {
        let mut units = self.read_units.borrow_mut();
        data.visit_visible_rows(events, |event| event.erased(self.erased), |row| {
            if rtdb_typed::bound::is_bound_table(table) {
                self.folded.borrow_mut().note_ledger(row);
            }
            units.extend(row.units.iter().map(|unit| KeyId::of(unit)));
        });
    }

    fn note_guard_point_places(
        &self,
        table: &'a TableName,
        data: &'a Table,
        places: &BTreeSet<Vec<u8>>,
        id: &[u8],
        noted_places: &BTreeMap<&'a TableName, BTreeSet<Vec<u8>>>,
        noted_keys: &mut BTreeSet<(&'a TableName, &'a [u8])>,
        scratch: &mut Vec<u8>,
    ) {
        for place in places {
            if noted_places.get(table).is_some_and(|seen| seen.contains(place)) { continue; }
            rtdb_value::place::row_key_into(place, id, scratch);
            if let Some((stored, events)) = data.rows.get_key_value(scratch)
                && noted_keys.insert((table, stored.as_slice()))
            {
                self.record_guard_events(table, data, events);
            }
        }
    }

    fn note_guard_pinned_keys(
        &self,
        table: &'a TableName,
        data: &'a Table,
        keys: BTreeSet<Vec<u8>>,
        noted_places: &BTreeMap<&'a TableName, BTreeSet<Vec<u8>>>,
        noted_keys: &mut BTreeSet<(&'a TableName, &'a [u8])>,
    ) {
        let table_places = noted_places.get(table);
        for key in keys {
            if table_places.is_some_and(|places| rtdb_value::place::split_key(&key).is_some_and(|(place, _)| places.contains(place))) {
                continue;
            }
            if let Some((stored, events)) = data.rows.get_key_value(&key)
                && noted_keys.insert((table, stored.as_slice()))
            {
                self.record_guard_events(table, data, events);
            }
        }
    }

    fn note_guard_place_list(
        &self,
        table: &'a TableName,
        data: &'a Table,
        places: Vec<&[u8]>,
        noted_places: &mut BTreeMap<&'a TableName, BTreeSet<Vec<u8>>>,
    ) {
        let seen_places = noted_places.entry(table).or_default();
        for place in places {
            if !seen_places.insert(place.to_vec()) { continue; }
            let range = rtdb_typed::seek::place_rows(place);
            for (_, events) in data.rows.range::<Vec<u8>, _>(&range.0..).take_while(|(key, _)| rtdb_value::index_key::KeySpan::of(&range).reaches(key)) {
                self.record_guard_events(table, data, events);
            }
        }
    }

    fn note_guard_named_places(
        &self,
        predicate: &'a Predicate,
        data: &'a Table,
        noted_all_tables: &mut BTreeSet<&'a TableName>,
        noted_places: &mut BTreeMap<&'a TableName, BTreeSet<Vec<u8>>>,
    ) {
        let places: Vec<&[u8]> = match predicate.named_places() {
            NamedPlaces::Every => {
                noted_all_tables.insert(&predicate.table);
                for events in data.rows.values() { self.record_guard_events(&predicate.table, data, events); }
                return;
            }
            NamedPlaces::Listed(places) => places.all().iter().map(Vec::as_slice).collect(),
            NamedPlaces::Families { .. } | NamedPlaces::Members => {
                data.places().filter(|place| predicate.admits_place(place)).collect()
            }
        };
        self.note_guard_place_list(&predicate.table, data, places, noted_places);
    }

    fn note_one_guard_predicate(
        &self,
        predicate: &'a Predicate,
        data: &'a Table,
        noted_all_tables: &mut BTreeSet<&'a TableName>,
        noted_places: &mut BTreeMap<&'a TableName, BTreeSet<Vec<u8>>>,
        noted_keys: &mut BTreeSet<(&'a TableName, &'a [u8])>,
        scratch: &mut Vec<u8>,
    ) {
        if let (Some(places), Some(id)) = (predicate.closed_places(), predicate.point_id()) {
            self.note_guard_point_places(&predicate.table, data, places, id, noted_places, noted_keys, scratch);
        } else if let Some(keys) = predicate.pinned_keys() {
            self.note_guard_pinned_keys(&predicate.table, data, keys, noted_places, noted_keys);
        } else if predicate.is_cleared() {
            // A row at a place that the reader may not see leaves no trace in the receipt.
            data.visit_selected_events(predicate, |events| self.record_guard_events(&predicate.table, data, events));
        } else {
            self.note_guard_named_places(predicate, data, noted_all_tables, noted_places);
        }
    }

    fn note_guard_units(&self, guards: &[&'a Guard]) {
        let mut noted_all_tables: BTreeSet<&TableName> = BTreeSet::new();
        let mut noted_places: BTreeMap<&TableName, BTreeSet<Vec<u8>>> = BTreeMap::new();
        let mut noted_keys: BTreeSet<(&TableName, &[u8])> = BTreeSet::new();
        let mut scratch = Vec::new();
        for predicate in guards.iter().filter_map(|guard| guard.predicate()) {
            if noted_all_tables.contains(&predicate.table) { continue; }
            let Some(data) = self.db.state.tables.get(&predicate.table) else { continue; };
            let scan = predecessor_step::guard_table_needs_unit_scan(
                data.unit_keys.is_empty(),
                rtdb_typed::bound::is_bound_table(&predicate.table),
                predicate.table.is_retention_hold(),
            );
            if !scan { noted_all_tables.insert(&predicate.table); continue; }
            self.note_one_guard_predicate(predicate, data, &mut noted_all_tables, &mut noted_places, &mut noted_keys, &mut scratch);
        }
    }

    fn expand_unchanged_guard(
        &self,
        predicate: &'a Predicate,
        since: u64,
    ) -> Option<Cow<'a, Predicate>> {
        if !predicate.has_membership() { return Some(Cow::Borrowed(predicate)); }
        let Some(Ok(selection)) = self.indexed_guards.get(&Some(Version(since))).and_then(|set| set.get(predicate)) else {
            return None;
        };
        selection.data.as_ref().map(|data| Cow::Owned(data.clone()))
    }

    fn skips_unchanged_at_head(&self, since: u64, table: &TableName) -> bool {
        let Ok(state) = self.db.retained(since) else { return false; };
        let expires = state.tables.get(table).is_some_and(|t| t.def.def.expires);
        predecessor_step::unchanged_at_head_skips_history(since, self.db.head, expires)
    }

    fn enqueue_unchanged_guards(
        &mut self,
        guards: &[&'a Guard],
    ) -> BTreeMap<(u64, TableName), BTreeMap<Cow<'a, Predicate>, Result<TableChanges, ChangeError>>> {
        let mut pending = BTreeMap::<_, BTreeMap<_, _>>::new();
        for guard in guards {
            let Guard::Unchanged { predicate, since } = guard else { continue };
            let Some(predicate) = self.expand_unchanged_guard(predicate, *since) else { continue };
            let skips = self.skips_unchanged_at_head(*since, &predicate.table);
            let by_version = self.changes.entry(Version(*since)).or_default();
            if by_version.contains_key(predicate.as_ref()) { continue; }
            if skips {
                by_version.insert(predicate, Ok(TableChanges::default()));
                continue;
            }
            pending.entry((*since, predicate.table.clone())).or_default()
                .entry(predicate).or_insert_with(|| Ok(TableChanges::default()));
        }
        pending
    }

    fn resolve_pending_unchanged(
        &mut self,
        pending: BTreeMap<(u64, TableName), BTreeMap<Cow<'a, Predicate>, Result<TableChanges, ChangeError>>>,
    ) {
        for ((since, table), mut answers) in pending {
            let window = self.db.retained(since)
                .map_err(|_| ChangeError::Retired { floor: Version(self.db.retention.floor) })
                .and_then(|state| {
                    Self::unchanged_changes(self.db, state, since, &table, &mut answers)?;
                    Ok(state)
                });
            for (predicate, answer) in &mut answers {
                match window {
                    Err(error) => *answer = Err(error),
                    Ok(state) => if let Ok(changes) = answer {
                        Self::expiring_changes(state, predicate, self.erased, self.commit_time, changes);
                    },
                }
            }
            self.changes.entry(Version(since)).or_default().extend(answers);
        }
    }

    fn read_guards(&mut self, guards: impl Iterator<Item = &'a Guard>) {
        let guards: Vec<_> = guards.collect();
        self.note_guard_units(&guards);
        for (predicate, since) in guards.iter().filter_map(|guard| guard.indexed_basis()) {
            if self.db.state.tables.get(&predicate.table).is_none_or(|table| predicate.check_read(&table.def.def).is_err()) { continue; }
            self.indexed_guards.entry(since).or_default().entry(predicate)
                .or_insert_with(|| Self::indexed_guard(self.db, predicate, since, self.erased, self.scope));
        }
        let pending = self.enqueue_unchanged_guards(&guards);
        self.resolve_pending_unchanged(pending);
    }

    fn apply_history_erasures<'e>(
        predicate: &Predicate,
        addresses: &rtdb_typed::filter::ErasedAddresses<'_>,
        entry: &Entry,
        erasures: impl Iterator<Item = &'e (Vec<u8>, ValidTime)> + Clone,
        since: u64,
        at: u64,
        head: u64,
        answer: &mut Result<TableChanges, ChangeError>,
    ) {
        let Ok(changes) = answer else { return; };
        let mut removed = erasures;
        if entry.erased.inherited {
            if removed.any(|(key, _)| inherited_erase_touches(predicate, key)) {
                *answer = Err(ChangeError::untold(Version(since), Version(head)));
            }
        } else if removed.any(|(key, valid)| addresses.admits(key, valid)) {
            changes.redacted = changes.redacted.or(Some(Version(at)));
        }
    }

    fn state_time_or_min(state: &State) -> i64 {
        match state.time { Some(t) => t.0, None => Timestamp::MIN.0 }
    }

    fn apply_history_to_selections<'p, 'e>(
        change: Option<&TableChanges>,
        entry: &Entry,
        erasures: impl Iterator<Item = &'e (Vec<u8>, ValidTime)> + Clone,
        since: u64,
        at: u64,
        head: u64,
        selections: &mut [(&'p Predicate, rtdb_typed::filter::ErasedAddresses<'p>, &'p mut Result<TableChanges, ChangeError>)],
        live: impl Fn(&Row) -> bool,
    ) {
        for (predicate, addresses, answer) in selections {
            if let (Ok(changes), Some(change)) = (&mut **answer, change) {
                changes.images.extend(change.images.iter().filter(|(_, row)|
                    live(row) && predicate.admits_place(&row.place)).cloned());
                changes.wholesale = changes.wholesale.or(change.wholesale);
            }
            Self::apply_history_erasures(predicate, addresses, entry, erasures.clone(), since, at, head, answer);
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
            return if predecessor_step::history_empty_is_ok(since, db.head) { Ok(()) } else { Err(ChangeError::Unavailable) };
        }
        let since_time = Self::state_time_or_min(since_state);
        let mut selections: Vec<_> = answers.iter_mut().map(|(predicate, answer)|
            (predicate.as_ref(), predicate.erased_addresses(), answer)).collect();
        let mut through = since;
        for (&at, entry) in history {
            if through.checked_add(1) != Some(at) || at > db.head { return Err(ChangeError::Unavailable); }
            through = at;
            let change = entry.changes.get(table);
            let erasures = entry.erased.of(table);
            Self::apply_history_to_selections(change, entry, erasures, since, at, db.head, &mut selections, |row| row.live_at(since_time));
        }
        if through != db.head { return Err(ChangeError::Unavailable); }
        Ok(())
    }

    fn collect_expiring_candidate_keys<'s>(
        expiries: &'s imbl::OrdSet<(i64, Vec<u8>)>,
        lower: i64,
        commit_time: i64,
        predicate: &Predicate,
    ) -> BTreeSet<&'s [u8]> {
        let pinned = predicate.pinned_keys();
        let mut candidate_keys = BTreeSet::new();
        for (_, key) in expiries.range((lower, Vec::new())..).take_while(|(expires, _)| *expires <= commit_time) {
            if pinned.as_ref().is_some_and(|keys| !keys.contains(key)) { continue; }
            if rtdb_value::place::split_key(key).is_some_and(|(place, _)| predicate.admits_place(place)) {
                candidate_keys.insert(key.as_slice());
            }
        }
        candidate_keys
    }

    fn expiring_changes(
        since_state: &State, predicate: &Predicate, erased: &BTreeSet<KeyId>, commit_time: Timestamp,
        changes: &mut TableChanges,
    ) {
        let since_time = Self::state_time_or_min(since_state);
        let Some(lower) = predecessor_step::expiring_window_open(since_time, commit_time.0) else { return; };
        let Some(table) = since_state.tables.get(&predicate.table).filter(|t| t.def.def.expires) else { return; };
        let Some(expiries) = since_state.expiries_by_table.get(&predicate.table) else { return; };
        for key in Self::collect_expiring_candidate_keys(expiries, lower, commit_time.0, predicate) {
            let Some(events) = table.rows.get(key) else { continue };
            changes.expiring.extend(
                table.visible(events, |event| event.erased(erased))
                    .filter(|(row, _)| predecessor_step::expiring_row_qualifies(
                        predicate.admits_place(&row.place),
                        row.expires.is_some(),
                        row.live_at(since_time),
                        row.live_at(commit_time.0),
                    ))
                    .map(|(row, _)| row.into_owned()),
            );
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
    fn is_erased(&self, unit: &[u8]) -> Result<bool> { Ok(self.erased.contains(&KeyId::of(unit))) }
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
        if predecessor_step::unit_binding_closed_at_anchor(
            proposed.anchor().cell_number() == point.cell,
            self.erased.contains(&proposed.anchor().digest()),
        ) {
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
        if !predecessor_step::receipt_context_matches(*principal == self.principal, key == self.retry_key) {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(None)
    }
    fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal> { Ok(self.db.state.tables.get(table).map(|t| &t.def)) }
    fn declared_wakeup_keys(&self, table: &TableName) -> &[DeclaredWakeupKey] {
        self.wakeup_keys.get(table).map_or(&[], Vec::as_slice)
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
        events.at(predecessor_step::expiry_lookup_time_clamped(time))
            .filter(|event| event.row().is_some() && !event.erased(self.erased))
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
        let temporal = request.sliced.then(|| (ValidSlice { from: time, to: predecessor_step::unique_slice_upper_bound(time) }, time));
        let count = rtdb_index::derive::ordered_keys(&read, &range, ScanDirection::Forward, temporal).count() as u64;
        self.note_unique_holder_units(&request.table, data, &read, &range, temporal);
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
                predecessor_step::scoped_holder_admitted(row.valid.contains(read.time.0), row.live_at(read.time.0))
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
        let layout = GuardToken::open(sealed).map_err(|_| WitnessError::Invalid)?;
        if codec.generation::<LayoutToken>(layout).is_ok() {
            return self.layout_witness_conflict(&codec, layout);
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
        let (query, at) = (answer.query(), witness.cut());
        let before = self.db.retained(at.basis.position()).map_err(invalid)?;
        let Some(table) = self.db.state.tables.get(&query.predicate.table) else { return Ok(Some(Version(self.db.head))); };
        let label = table.visibility.as_ref().map(|v| v.column.as_str());
        let access = self.scope.for_table(label.is_some());
        if matches!(query.shape, Shape::InstantSeries { .. }) {
            return self.series_answer_conflict(&answer, before, table, time, access, label);
        }
        let possible = self.answer_change_possible(&answer, before, table, time, access, label)?;
        if !possible { return Ok(None); }
        if query.check(&table.def.def).is_err() { return Ok(Some(Version(self.db.head))); }
        let Some(members) = self.resolve_answer_memberships(witness, query) else { return Ok(Some(Version(self.db.head))); };
        self.replay_answer_conflict(answer, table, members, time, access, label)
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
                .map(|unit| KeyId::of(unit)));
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
        let row_ended = self.db.state.deadline_row_ended(&row, self.erased, self.commit_time);
        if !predecessor_step::ended_deadlines_triggered(nothing_left, row_ended) { return Ok(Vec::new()); }
        self.row_deadlines(table, Some(key))
    }
    fn row_ends(&self, table: &TableName, key: &[u8]) -> Result<rtdb_typed::submit::RowEnds, Refusal> {
        let events = self.db.state.tables.get(table).and_then(|data| data.rows.get(key)).ok_or(Refusal::EvidenceUnavailable)?;
        // Every stored version is listed, so none is left out that could keep an end.
        let held = events.iter().filter(|event| !event.erased(self.erased)).filter_map(|event| {
            Some(rtdb_typed::erase::row_ends::Ending { name: version_at(event.version).into(), at: event.row()?.expires? })
        }).collect();
        let spans = events.iter().filter(|event| !event.erased(self.erased)).filter_map(|event| {
            Some((version_at(event.version), rtdb_typed::seek::span_digest(rtdb_typed::seek::span_of(event.row()?)?)))
        }).collect();
        Ok(rtdb_typed::submit::RowEnds {
            held, kept: BTreeSet::new(), spans: rtdb_typed::submit::RowSpans { held: spans, kept: BTreeSet::new() },
        })
    }
    fn erases_in_parts(&self) -> bool { false }
    fn require_hold_destinations(&self, _: BTreeSet<Vec<u8>>) -> Result<(), Refusal> { Ok(()) }
}

impl PredecessorView<'_> {
    fn note_unique_holder_units(
        &self,
        table: &TableName,
        data: &Table,
        read: &rtdb_index::section::IndexRead<'_>,
        range: &rtdb_value::index_key::KeyRange,
        temporal: Option<(rtdb_index::section::ValidSlice, i64)>,
    ) {
        use rtdb_index::section::ScanDirection;
        let mut holders = BTreeSet::new();
        let mut keys = BTreeSet::new();
        let mut note_holder = |version: &VersionId| {
            holders.insert(version.iid);
            if let Some((key, _)) = data.version_keys.get(version) { keys.insert(key); }
        };
        match temporal {
            None => read.entries(range, ScanDirection::Forward).for_each(|e| note_holder(&e.version)),
            Some((window, now)) => read.entries_valid(range, ScanDirection::Forward, window, now).for_each(|e| note_holder(&e.version)),
        }
        for key in keys {
            for (row, _) in data.visible(&data.rows[key], |e| !holders.contains(&e.version.iid) || e.erased(self.erased)) {
                self.note(table, std::iter::once(row.as_ref()));
            }
        }
    }

    fn layout_witness_conflict(&self, codec: &TokenSealer, sealed: &[u8]) -> Result<Option<Version>, WitnessError> {
        let invalid = |_| WitnessError::Invalid;
        let bytes = codec.open::<LayoutToken>(0, &self.db.key, sealed).map_err(invalid)?;
        let witness = LayoutWitness::decode(&bytes).map_err(invalid)?;
        let at = Version(self.db.head);
        let valid = predecessor_step::layout_witness_context_valid(
            witness.principal == self.principal,
            self.scope == &ScopeFilter::Unrestricted,
            witness.observed.0,
            at.0,
        );
        if !valid { return Err(WitnessError::Invalid); }
        let unchanged = predecessor_step::layout_witness_unchanged(
            self.db.state.incarnation == witness.incarnation,
            self.db.wakeup_layout(witness.id) == Some((witness.principal, witness.layout)),
        );
        Ok((!unchanged).then_some(at))
    }

    fn series_answer_conflict(
        &self,
        answer: &RecordedAnswer,
        before: &State,
        table: &Table,
        time: Timestamp,
        access: RowAccess<'_>,
        label: Option<&str>,
    ) -> Result<Option<Version>, WitnessError> {
        let invalid = |_| WitnessError::Invalid;
        let (query, at) = (answer.query(), answer.witness().cut());
        let name = &query.predicate.table;
        if !answer.admits_series_replay(self.db.head) { return Err(WitnessError::Invalid); }
        if query.check(&table.def.def).is_err() || before.tables.get(name).is_none_or(|old| old.generation != table.generation) {
            return Ok(Some(Version(self.db.head)));
        }
        let selected = super::source::select_samples(&self.db.state, query, time, access, label, self.erased,
            &mut rtdb_typed::workspace::Workspace::default(), rtdb_typed::read::series::Purpose::Replay).map_err(invalid)?;
        self.note_fold(name);
        let agrees = answer.agrees_series(&selected, time);
        if let Some(v) = self.find_series_history_conflict(at.basis.position(), query, &selected, agrees) {
            return Ok(Some(v));
        }
        Ok((!agrees).then_some(Version(self.db.head)))
    }

    fn find_series_history_conflict(
        &self,
        after: u64,
        query: &Query,
        selected: &rtdb_typed::read::series::Selection,
        agrees: bool,
    ) -> Option<Version> {
        for (&version, entry) in self.db.history.range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded)) {
            if entry.feed.iter().any(|change| matches!(&change.change.action,
                ChangeAction::InstantSeries(edit) if selected.intersects(query, edit, agrees)
                    && rtdb_typed::changes::admits_series_event(edit, self.scope, change.visibility.as_ref())))
            {
                return Some(Version(version));
            }
        }
        None
    }

    fn membership_registry_erased(&self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, before: &State) -> bool {
        !self.erased.is_empty() && witness.footprint().memberships().any(|membership| {
            let table = &membership.section.table;
            TableName::new(&table.schema, &table.table).and_then(|name| before.tables.get(&name))
                .is_some_and(|registry| registry.rows.values().flat_map(EventList::iter).any(|event| {
                    event.erased(self.erased) && event.row().is_some_and(|row| row.place == membership.place)
                }))
        })
    }

    fn retained_events_trigger_replay(
        &self,
        before: &State,
        query: &Query,
        at: TimedCut,
        time: Timestamp,
        is_total: bool,
        ordered_or_corpus: bool,
    ) -> bool {
        before.tables.get(&query.predicate.table).is_some_and(|table| {
            table.rows.values().flat_map(EventList::iter).any(|event| event.row().is_some_and(|row| {
                let place_ok = query.predicate.admits_place(&row.place);
                let selected = if ordered_or_corpus { place_ok && query.predicate.valid.admits(&row.valid) } else { query.predicate.matches(row) };
                predecessor_step::answer_event_triggers_replay(
                    is_total, event.erased(self.erased), place_ok, selected,
                    query.reads_expiry(), row.live_at(at.system_time.0), row.live_at(time.0),
                )
            }))
        })
    }

    fn answer_ordered_or_corpus(answer: &RecordedAnswer, table: &Table, access: RowAccess<'_>, label: Option<&str>) -> bool {
        answer.reads_ordered_candidates(&table.def.def, access, label)
            || matches!(answer.query().shape, Shape::Text { .. } | Shape::Fuse { .. })
    }

    fn answer_change_possible(
        &self,
        answer: &RecordedAnswer,
        before: &State,
        table: &Table,
        time: Timestamp,
        access: RowAccess<'_>,
        label: Option<&str>,
    ) -> Result<bool, WitnessError> {
        let (witness, query) = (answer.witness(), answer.query());
        if answer.staged_expired_at(time, access, label) || self.membership_registry_erased(witness, before) {
            return Ok(true);
        }
        let matched = self.db.match_witness(
            witness, Use::Unchanged, self.scope, answer.clock_at_ordering(time), answer.is_aggregate_page(), self.erased,
        ).map_err(|_| WitnessError::Invalid)?;
        if matched.is_some() { return Ok(true); }
        let is_total = matches!(query.shape, Shape::Total { .. });
        if self.erased.is_empty() && (is_total || !table.def.def.expires) { return Ok(false); }
        let ordered_or_corpus = Self::answer_ordered_or_corpus(answer, table, access, label);
        Ok(self.retained_events_trigger_replay(before, query, witness.cut(), time, is_total, ordered_or_corpus))
    }

    fn resolve_answer_memberships(
        &self,
        witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
        query: &Query,
    ) -> Option<Option<BTreeSet<Vec<u8>>>> {
        let mut memberships = witness.footprint().memberships().peekable();
        if memberships.peek().is_none() { return Some(None); }
        let mut members = query.predicate.places.clone();
        let mut registry_rows = BTreeMap::new();
        let mut registry_replay = rtdb_typed::read::RegistryReplay::for_ranges(witness.footprint().memberships());
        for membership in memberships {
            let table = &membership.section.table;
            let name = TableName::new(&table.schema, &table.table)?;
            let registry = self.db.state.tables.get(&name)?;
            let label = registry.visibility.as_ref().map(|visibility| visibility.column.as_str());
            let rows = registry_rows.entry((name, membership.place.clone())).or_insert_with(|| {
                let (lo, hi) = rtdb_typed::seek::place_rows(&membership.place);
                registry.rows.range::<Vec<u8>, _>(lo..hi)
                    .flat_map(|(_, events)| registry.visible(events, |event| event.erased(self.erased)))
                    .map(|(row, _)| row).collect::<ReplayRows<'_>>()
            });
            let places = registry_replay.take_members(&registry.def.def, registry.generation, membership, rows.iter(), self.scope.for_table(label.is_some()), label).ok()?;
            members.extend(places);
        }
        Some(Some(members))
    }

    fn replay_answer_conflict(
        &self,
        answer: RecordedAnswer,
        table: &Table,
        members: Option<BTreeSet<Vec<u8>>>,
        time: Timestamp,
        access: RowAccess<'_>,
        label: Option<&str>,
    ) -> Result<Option<Version>, WitnessError> {
        let query = answer.query();
        let conflict = || Some(Version(self.db.head));
        if answer.is_aggregate_page() {
            return self.replay_aggregate_answer(&answer, table, &members, time, access, label);
        }
        if answer.replays_sections(&table.def.def, access, label) {
            let places = members.unwrap_or_else(|| rtdb_typed::seek::PlaceSeeks::of(&query.predicate).with_members(
                table.places().map(<[u8]>::to_vec),
            ));
            return self.compare_ranked_answer(&answer, &table.def, places, time, access)
                .map(|agrees| if agrees { None } else { conflict() });
        }
        self.replay_rows_or_total_answer(&answer, table, members, time, access, label)
    }

    fn replay_aggregate_answer(
        &self,
        answer: &RecordedAnswer,
        table: &Table,
        members: &Option<BTreeSet<Vec<u8>>>,
        time: Timestamp,
        access: RowAccess<'_>,
        label: Option<&str>,
    ) -> Result<Option<Version>, WitnessError> {
        use rtdb_index::section::{EraseMask, IndexRead};
        let invalid = |_| WitnessError::Invalid;
        let query = answer.query();
        let Some(replay) = read::AggregateReplay::new(
            &table.def.def, query, table.generation,
            members.as_ref().unwrap_or(&query.predicate.places), access, label, |_| Ok(()),
        ).map_err(invalid)? else { return Ok(Some(Version(self.db.head))); };
        let sections: Vec<_> = self.db.state.sections.get(replay.section()).map(HeadSection::section).into_iter().collect();
        let mask = EraseMask::new(
            (!self.erased.is_empty()).then(|| table.erased_unit_events(self.erased).map(|e| e.version)).into_iter().flatten(),
        );
        let mut cut = self.db.cut();
        cut.system_time = time;
        let signed = replay.answer(cut, Some(IndexRead::new(&sections, self.db.head, &mask))).map_err(invalid)?;
        Ok(if answer.agrees_signed_answer(&signed).map_err(invalid)? { None } else { Some(Version(self.db.head)) })
    }

    fn replay_rows_or_total_answer(
        &self,
        answer: &RecordedAnswer,
        table: &Table,
        members: Option<BTreeSet<Vec<u8>>>,
        time: Timestamp,
        access: RowAccess<'_>,
        label: Option<&str>,
    ) -> Result<Option<Version>, WitnessError> {
        let invalid = |_| WitnessError::Invalid;
        let query = answer.query();
        let mut selection = query.predicate.clone();
        if let Some(members) = &members {
            selection.places.clone_from(members);
            selection.families.clear();
            selection.filter = None;
        }
        let selected = if members.as_ref().is_some_and(BTreeSet::is_empty) { Vec::new() } else { table.selected_events(&selection) };
        let rows: ReplayRows<'_> = selected.into_iter()
            .flat_map(|events| table.visible(events, |event| event.erased(self.erased)))
            .map(|(row, _)| row).collect();
        let agrees = if matches!(query.shape, Shape::Total { .. }) {
            self.replay_total_agrees(answer, table, &rows, &members, time, access, label)
        } else {
            answer.agrees(&table.def.def, rows.iter(), time, access, label)
        }.map_err(invalid)?;
        Ok(if agrees { None } else { Some(Version(self.db.head)) })
    }

    fn replay_total_agrees(
        &self,
        answer: &RecordedAnswer,
        table: &Table,
        rows: &ReplayRows<'_>,
        members: &Option<BTreeSet<Vec<u8>>>,
        time: Timestamp,
        access: RowAccess<'_>,
        label: Option<&str>,
    ) -> Result<bool> {
        let query = answer.query();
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
    }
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
