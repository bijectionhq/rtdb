//! Projects and judges witness evidence at the transaction cut.

use super::*;
use super::live_verdict::{self, Observed, Verdict};
use rtdb_index_witness::{touch::{Asked, touches}, witness::{KeptCount as KeptSummaryCount, ReadPlaces}};
use rtdb_typed::{changes::{may_hold_erased, prior_images}, judge::woken::{self, first_woken}, model::ValidTime};
use crate::transact::ended_labels::slice;

/// Which places of a witness one evaluation reads: the places a shard owns at the observation cut (SHARD-v2 ix-guard).
/// `None` reads every place, the unsharded evaluation.
pub type Owns<'a> = &'a (dyn Fn(&[u8]) -> bool + Send + Sync);

/// An owner's logical places at the judging cut, routed under each place's own table.
/// A part's ownership has a cell dimension (SHARD-v2 R57 §3): asked of a place name alone it answers whether the part holds a partial
/// of the place (it owns a cell of it); asked of a row's key as well it answers whether the part owns that row's cell, so a place
/// several shards own is read at each of them, each over its own rows.
pub type OwnsTablePlace<'a> = &'a (dyn Fn(&TableRef, &[u8], Option<&[u8]>) -> bool + Send + Sync);

/// One owner's observation of a witness since its cut: the complete signed commits that touched the places it owns, with
/// whether each wrote a new family member, router and epoch changes, and expiration evidence at the captured cut.
/// [`judge_witness_parts`] folds the complete version line and the captured expirations from every owner together.
pub struct WitnessPart {
    pub(super) commits: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)>,
    /// Earliest router or text epoch change, independent of signed matching.
    pub(super) first_change: Option<Version>,
    pub(super) expiry: Option<Timestamp>,
    pub(super) summary_slices: Vec<SignedEntry>,
    pub(super) summary_kept: Vec<KeptSummaryCount>,
    pub(super) kept_commits: BTreeMap<u64, Vec<KeptSummaryCount>>,
    /// A change the part observed that is not a signed commit (a definition, an erase, a restore): the witness is stale.
    pub(super) conflict: Option<Version>,
}

impl WitnessPart {
    /// The earliest row expiry the part observed at its captured cut, `None` where it saw a conflict: a part that conflicted
    /// invalidates the witness, so no expiry of it is judged.
    pub fn expiry(&self) -> Option<Timestamp> { if self.conflict.is_some() { None } else { self.expiry } }
}

pub(super) enum WitnessCheck {
    Invalid,
    /// The handle is genuine, and its answer is older than each that can still be held.
    TooOld { answer_floor: Version },
    Checked { first: Option<Version>, expiry: Option<Timestamp> },
}

impl WitnessCheck {
    /// What the refusal to open a handle leaves to judge.
    pub(super) fn unopened(error: &rtdb_value::error::Anomaly) -> Self {
        error.answer_floor().map_or(Self::Invalid, |floor| Self::TooOld { answer_floor: Version(floor) })
    }
}

/// The images of one row that its commits after `at` ended or put, from its versions newest first. A commit without a
/// position stands at `unplaced`.
fn row_images(
    events: &[Cow<'_, StoredEvent>], at: Cut, unplaced: u64, valid: rtdb_typed::filter::ValidSelect, reads: impl Fn(&StoredEvent) -> bool,
) -> Vec<woken::Image> {
    let mut images = Vec::new();
    let mut older = events;
    while let Some((event, rest)) = older.split_first() {
        older = rest;
        if !event_after(event, at) { continue; }
        let commit = event_version(event).unwrap_or(unplaced);
        let mut push = |shown: ValidTime, version: &StoredEvent| images.push(woken::Image {
            at: commit, asked: valid.admits(&shown), read: reads(version),
        });
        let edit = if matches!(event.operation, StoredOperation::Erase) { ValidTime::ALWAYS } else { slice(event.valid_time) };
        if matches!(event.operation, StoredOperation::Put(_)) { push(edit, event); }
        let standing = rest.iter().take_while(|version| !matches!(version.operation, StoredOperation::Erase)).map(|version| {
            (slice(version.valid_time), matches!(version.operation, StoredOperation::Put(_)).then_some(version))
        });
        for (shown, version) in prior_images(standing, ValidTime::ALWAYS) {
            if shown.intersection(edit).is_some() { push(shown, version); }
        }
    }
    images
}

#[test]
fn a_row_shows_its_reader_the_images_that_each_commit_ended_or_put() {
    use rtdb_value::{position::TxId, time::EventPosition};
    let at = Cut { basis: Basis::new([1; 16], 4), system_time: Timestamp(4) };
    let event = |position: u64, (from, to): (i64, i64), operation| StoredEvent {
        admission: None, position: Some(EventPosition { transaction: TxId(position as i64), ordinal: 0 }), origin: None, entity_key: None,
        iid: rtdb_value::id::Iid([1; 16]), system_from: Timestamp(position as i64), commit_position: 0,
        valid_time: Interval::from_micros(from, to).unwrap(), operation, recency: None,
    };
    let put = |position, valid, label: u8| event(position, valid, StoredOperation::Put(rtdb_value::ordered::StructFields::from([
        ("label".into(), Value::Binary(vec![label])),
    ])));
    let first = |newest_first: Vec<StoredEvent>, valid| {
        let events: Vec<_> = newest_first.iter().map(Cow::Borrowed).collect();
        let reads = |event: &StoredEvent| matches!(&event.operation, StoredOperation::Put(cells)
            if matches!(cells.get("label"), Some(Value::Binary(label)) if label == &[1]));
        first_woken(&row_images(&events, at, 9, valid, reads), 4)
    };
    let (always, all) = ((i64::MIN, i64::MAX), rtdb_typed::filter::ValidSelect::All);
    // The reader lost the row before the answer, and each later commit is hidden from it.
    assert_eq!(first(vec![put(6, always, 2), put(3, always, 2), put(1, always, 1)], all), None);
    assert_eq!(first(vec![put(7, always, 1), put(6, always, 2), put(3, always, 2)], all), Some(7));
    assert_eq!(first(vec![put(6, always, 2), put(3, always, 1)], all), Some(6), "the row leaves the reader");
    assert_eq!(first(vec![event(6, always, StoredOperation::DELETE), put(3, always, 1)], all), Some(6));
    assert_eq!(first(vec![event(6, always, StoredOperation::Erase), put(3, always, 1)], all), Some(6));
    assert_eq!(first(vec![put(6, always, 2), event(5, always, StoredOperation::Erase), put(3, always, 2), put(1, always, 1)], all), None);
    // Only the slice that a commit changes, and only where the answer looks.
    let at_five = rtdb_typed::filter::ValidSelect::At(5);
    assert_eq!(first(vec![put(6, (0, 10), 2), put(3, (0, 10), 2), put(1, (0, 20), 1)], all), None);
    assert_eq!(first(vec![put(6, (15, 20), 2), put(3, (0, 10), 2), put(1, (0, 20), 1)], at_five), None);
    assert_eq!(first(vec![put(6, (15, 20), 2), put(1, (0, 20), 1)], at_five), Some(6), "the row that is shown ends earlier");
}

/// The first of `commits`, in version order, that adds a family member or the footprint's matcher rechecks.
fn first_recheck(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, use_as: Use,
    commits: impl IntoIterator<Item = (u64, (rtdb_index::section::IndexDelta, bool))>,
) -> Option<Version> {
    let mut matcher = witness.footprint().matcher(use_as);
    commits.into_iter().find_map(|(position, (writes, new_member))| {
        (new_member || matcher.commit(&writes, |_, _| true, |_| true) == Matched::Recheck).then_some(Version(position))
    })
}

pub(super) fn witnessed_changes(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope,
    answer: Option<&RecordedAnswer>,
) -> Result<WitnessCheck> {
    Ok(match witness_part_at(view, definitions, witness, scope, Use::Unchanged, None, answer)? {
        None => WitnessCheck::Invalid,
        Some(part) => {
            let expiry = part.expiry();
            let through = view.cut.frontier(view.head.applied_version());
            let first = judge_unchanged_witness_parts(witness, vec![part], through)?;
            WitnessCheck::Checked { first, expiry }
        }
    })
}

pub(super) fn indexed_guard_selection(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, since: Option<Version>,
    scope: &rtdb_value::labels::ReaderScope,
) -> Result<std::result::Result<IndexedGuardSelection, IndexedGuardError>> {
    use IndexedGuardError::History;

    if rtdb_fold_persisted::index::require_read_owner(view.head, view.cut.basis).is_err() {
        return Ok(Err(History(ChangeError::Unavailable)));
    }
    let cut = if let Some(since) = since {
        let system_time = match change_basis_time(view, since)? {
            Ok(time) => time,
            Err(error) => return Ok(Err(History(error))),
        };
        Cut { basis: Basis::new(view.cut.basis.database_id(), since.0), system_time }
    } else { view.cut };
    let at_basis = if cut != view.cut { Some(definitions_at(view, cut)?) } else { None };
    let basis_definitions = at_basis.as_ref().unwrap_or(definitions);
    let basis = match indexed_guard_basis(view, basis_definitions, predicate, cut, scope, None)? {
        Ok(basis) => basis,
        Err(error) => return Ok(Err(error)),
    };
    let registry_changed = if let Some(since) = since {
        match witnessed_changes(view, definitions, &basis.registry, scope, None)? {
            WitnessCheck::Checked { first, .. } => first,
            WitnessCheck::Invalid | WitnessCheck::TooOld { .. } => return Ok(Err(History(ChangeError::untold(since, view.cut.basis.version())))),
        }
    } else { None };
    Ok(Ok(IndexedGuardSelection { data: basis.data, registry_changed }))
}

/// The members of an indexed guard's registry at its basis `cut`, replayed under the registry's own visibility, generation and
/// the head's family mask. With `owns`, only the registry rows whose cell the owner holds are replayed (SHARD-v2 R43, R57 §3):
/// each owner of the database answers for its own cells, and the writer unions the parts.
fn indexed_guard_basis(
    view: &View<'_>, basis_definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, cut: Cut,
    scope: &rtdb_value::labels::ReaderScope, owns: Option<OwnsTablePlace<'_>>,
) -> Result<std::result::Result<IndexedGuardBasis, IndexedGuardError>> {
    use rtdb_typed::read::{membership_dependency, unknown_table};

    let registry_places: BTreeSet<_> = predicate.memberships().map(|(_, operand)| {
        (&operand.registry.table, &operand.registry.place)
    }).collect();
    let histories = all_read(registry_places.into_iter().map(|(name, place)| {
        let table = name.table_ref();
        let range = index::place_rows(place);
        let rows = if cut == view.cut {
            view.reads.seek(&table, &range.0, &range.1)?.iter().map(|(id, events)| (id.clone(), events.as_slice())).collect()
        } else {
            rows_since(view, &table, &range, cut.basis.version())?
        };
        Ok(((name.clone(), place.clone()), rows))
    }))?.into_iter().collect::<BTreeMap<_, _>>();
    let mut registry_rows = BTreeMap::new();
    let mut replay = rtdb_typed::read::RegistryReplay::for_predicate(predicate);
    let captured = IndexedGuardBasis::capture(predicate, cut, view.meta().incarnation_at(view.cut.basis.position()), scope, |family, operand| {
        let registry = operand.registry;
        let table = registry.table.table_ref();
        let defined = basis_definitions.get(&registry.table).ok_or_else(|| unknown_table(&registry.table))?;
        let definition = view.meta().definition(&table, cut.basis).ok_or_else(|| unknown_table(&registry.table))?;
        let generation = definition.generation;
        let label = definition.visibility.as_ref().map(|visibility| visibility.column.as_str());
        let access = scope.for_table(label.is_some());
        let dependency = membership_dependency(&defined.def, operand, family, generation, cut.system_time)?;
        if access == RowAccess::Hidden { return Ok((BTreeSet::new(), dependency)); }
        let key = (registry.table.clone(), registry.place.clone());
        let rows = match registry_rows.entry(key.clone()) {
            std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
            std::collections::btree_map::Entry::Vacant(slot) => {
                let mut visible = Vec::new();
                for (id, events) in histories.get(&key).ok_or_else(invalid_record)? {
                    // A registry row on a cell another owner holds is that owner's to replay: never dropped, never counted twice.
                    if owns.is_some_and(|owns| !owns(&table, registry.place.as_slice(), Some(id.as_slice()))) { continue; }
                    let history = unmasked_generation(view, &table, generation, events);
                    visible.extend(cells::visible_rows(defined, id, history.iter().map(Cow::as_ref).filter(|event| cut == view.cut || !event_after(event, cut)))?);
                }
                slot.insert(visible)
            }
        };
        let members = replay.take_members(&defined.def, generation, &dependency, rows.iter(), access, label)?;
        Ok((members, dependency))
    });
    match captured {
        Ok(basis) => Ok(Ok(basis)),
        Err(error) if error.code.is_one_of(&[rtdb_typed::errors::INVALID_PREDICATE, rtdb_typed::errors::UNKNOWN_TABLE]) =>
            Ok(Err(IndexedGuardError::InvalidPredicate)),
        Err(error) => Err(error),
    }
}

/// One owner's part of an indexed Absent or Unchanged guard of a placed database (SHARD-v2 R43, R57 §3): the registry members
/// of the cells `owns` admits at the decision's ordered predecessor, replayed at the guard's basis `cut` on `head`, the owner's
/// state at that predecessor. Home's version line fixes `cut` once for every owner, so every part reads the one basis. A cell
/// that moved since the basis is answered by its owner at the predecessor, which holds the history it adopted. A basis below the
/// owner's retention floor or outside its readable window refuses as retired: missing history never reads as no member.
pub async fn indexed_guard_part(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, predicate: &Predicate, since: Option<Version>, cut: Cut,
    scope: &rtdb_value::labels::ReaderScope, owns: OwnsTablePlace<'_>,
) -> Result<std::result::Result<IndexedGuardBasis, IndexedGuardError>> {
    use IndexedGuardError::History;

    let mut admission = rtdb_catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, |view| {
            if let Some(since) = since {
                if let Some(floor) = view.meta().raised_floor().filter(|floor| since.0 < floor.position) {
                    return Ok(Err(History(ChangeError::Retired { floor: Version(floor.position) })));
                }
                let window = i64::try_from(view.meta().readable_window().as_micros()).unwrap_or(i64::MAX);
                if rtdb_typed::judge::judge_step::retired_basis(since.0, cut.system_time.0, view.cut.system_time.0, window) {
                    return Ok(Err(History(ChangeError::Retired { floor: Version(view.cut.basis.position()) })));
                }
            }
            // An owner's own stream need hold no batch at the basis: the version line's cut is Home's, and the owner's state at the
            // ordered predecessor is complete through it (V5), so its head may stand below the basis without missing a write.
            if cut.basis.database_id() != view.cut.basis.database_id() {
                return Ok(Err(History(ChangeError::Unavailable)));
            }
            let definitions = definitions_at(view, cut)?;
            indexed_guard_basis(view, &definitions, predicate, cut, scope, Some(owns))
        })
    }).await?;
    Ok(part)
}

/// Whether the query of `answer` answers otherwise at `time`. It is told unchanged without an evaluation only before the first
/// instant at which time alone can change it (spec/read.allium `UnchangedMeansTheSameAnswer`).
pub(super) fn answer_changed(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, answer: &RecordedAnswer,
    scope: &rtdb_value::labels::ReaderScope, time: Timestamp,
    replay: Option<(&super::answer_replay::AnswerReplays, &(Vec<u8>, rtdb_value::hash::Digest))>,
) -> Result<WitnessCheck> {
    if view.head.check_answer_erasure(answer.erasure()).is_err() {
        return Ok(WitnessCheck::Invalid);
    }
    // The local witness path refuses placed admissions before it can
    // certify an unchanged answer. No split trail is executable here.
    let check = witnessed_changes(view, definitions, answer.witness(), scope, Some(answer))?;
    let WitnessCheck::Checked { first, expiry } = check else { return Ok(WitnessCheck::Invalid); };
    let query = answer.query();
    let table = &query.predicate.table;
    let label = view.meta().visibility(&table.table_ref()).map(|visibility| visibility.column.as_str());
    let access = scope.for_table(label.is_some());
    if matches!(query.shape, rtdb_typed::query::Shape::InstantSeries { .. }) {
        let since = answer.witness().cut().basis.version();
        let manifest = view.meta().instant_series();
        if !answer.admits_series_replay(view.cut.basis.position()) || manifest.check_retained_version(since).is_err() {
            return Ok(WitnessCheck::Invalid);
        }
        let Some(defined) = definitions.get(table) else { return Ok(WitnessCheck::Invalid); };
        if query.check(&defined.def).is_err() || first.is_some() {
            return Ok(WitnessCheck::Checked { first: Some(view.cut.basis.version()), expiry: None });
        }
        let masks = view.head.snapshot().lineage_erasures();
        let selected = manifest.select_samples(query, view.cut.basis.version(), time,
            access, label, |unit| masks.closes(&unit.0), &mut rtdb_typed::workspace::Workspace::default(),
            rtdb_typed::read::series::Purpose::Replay)?;
        let agrees = answer.agrees_series(&selected, time);
        let edits = manifest.events.range((std::ops::Bound::Excluded(since), std::ops::Bound::Unbounded));
        let visibility = view.meta().visibility(&table.table_ref());
        for (&version, events) in edits {
            if events.iter().any(|(_, edit)| selected.intersects(query, edit, agrees)
                && rtdb_typed::changes::admits_series_event(edit, scope, visibility))
            {
                return Ok(WitnessCheck::Checked { first: Some(version), expiry: None });
            }
        }
        return Ok(WitnessCheck::Checked {
            first: (!agrees).then(|| view.cut.basis.version()), expiry: None,
        });
    }
    if first.is_none() && expiry.is_none_or(|expiry| answer.clock_at_ordering(time) < expiry) && !answer.staged_expired_at(time, access, label) {
        return Ok(WitnessCheck::Checked { first: None, expiry: None });
    }
    let conflict = |changed: bool| WitnessCheck::Checked { first: changed.then(|| view.cut.basis.version()), expiry: None };
    let Some(defined) = definitions.get(table) else { return Ok(conflict(true)); };
    if query.check(&defined.def).is_err() { return Ok(conflict(true)); }
    let mut memberships = answer.witness().footprint().memberships().peekable();
    let members = if memberships.peek().is_some() {
        let mut members = query.predicate.places.clone();
        let mut registry_rows = BTreeMap::new();
        let mut registry_replay = rtdb_typed::read::RegistryReplay::for_ranges(answer.witness().footprint().memberships());
        for membership in memberships {
            let table = &membership.section.table;
            let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(conflict(true)); };
            let Some(registry) = definitions.get(&name) else { return Ok(conflict(true)); };
            let rows = match registry_rows.entry((name.clone(), membership.place.clone())) {
                std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
                std::collections::btree_map::Entry::Vacant(slot) => {
                    let registry_predicate = Predicate {
                        table: name, places: BTreeSet::from([membership.place.clone()]),
                        families: BTreeSet::new(), valid: rtdb_typed::filter::ValidSelect::All, filter: None,
                    };
                    slot.insert(sought_rows(view, registry, &registry_predicate)?)
                }
            };
            let label = view.meta().visibility(table).map(|visibility| visibility.column.as_str());
            let generation = view.meta().table(table).map_or(0, |definition| definition.generation);
            let Ok(places) = registry_replay.take_members(
                &registry.def, generation, membership, rows.iter(), scope.for_table(label.is_some()), label,
            ) else { return Ok(conflict(true)); };
            members.extend(places);
        }
        Some(members)
    } else {
        None
    };
    if answer.replays_sections(&defined.def, access, label) {
        let Some((replays, key)) = replay else { return Ok(WitnessCheck::Invalid); };
        let data = table.table_ref();
        let generation = view.meta().table(&data).map_or(0, |definition| definition.generation);
        // An ordered page of a table that was defined again is compared by its rows.
        if answer.requires_local_signed_replay()
            && answer.witness().footprint().sections().any(|key| key.table == data && key.generation != generation)
        {
            return Ok(conflict(true));
        }
        let places = match members {
            Some(places) => places,
            None => {
                let selection = PlaceSeeks::of(&query.predicate);
                let members = family_members(view, table, &selection)?;
                selection.with_members(members)
            }
        };
        let agrees = replays.request(key, view.head, time, || super::answer_replay::Observation {
            answer: answer.clone(), defined: defined.clone(),
            places,
            scope: scope.clone(), visibility: label.map(str::to_owned),
        })?;
        return Ok(conflict(!agrees));
    }
    let mut selection = query.predicate.clone();
    if answer.reads_ordered_candidates(&defined.def, access, label) {
        selection.filter = None;
    }
    let rows = match &members {
        Some(places) => match selection.at(places.clone()) {
            Some(selection) => sought_rows(view, defined, &selection)?,
            None => Vec::new(),
        },
        None => sought_rows(view, defined, &selection)?,
    };
    if matches!(query.shape, rtdb_typed::query::Shape::Total { .. }) {
        let through = (view.cut.system_time, view.cut.basis.position());
        let generation = view.meta().table(&table.table_ref()).map_or(0, |definition| definition.generation);
        let agrees = answer.agrees_total(defined, generation, rows.iter(), members.as_ref(), time, access, label, |section, admitted, valid_until| {
            let places: BTreeSet<_> = view.meta().kept_erased_places(section, through).filter(|place| admitted(place)).collect();
            places.into_iter().try_fold(0, |count, place| {
                let kept = view.meta().kept_erased_total(section, place, through, valid_until)?;
                rtdb_index::total::add_kept(count, kept.count)
            })
        }, |section, admits_carry, group, valid_until, width| {
            let places = if let Some(places) = &members {
                places.clone()
            } else {
                let selection = PlaceSeeks::of(&query.predicate);
                selection.with_members(family_members(view, table, &selection)?)
            };
            places.into_iter().filter(|place| admits_carry(place)).try_fold(
                rtdb_index::section::WideSummary::zero(width), |total, place| {
                    let (prefix, _) = rtdb_typed::index_projection::total_group_range(&place, group).ok_or_else(invalid_record)?;
                    let carry = view.meta().grouped_carries_at(section, &prefix, view.cut, valid_until, width)?.0;
                    total.add_expiry(&carry)
                },
            )
        })?;
        return Ok(conflict(!agrees));
    }
    Ok(conflict(!answer.agrees(&defined.def, rows.iter(), time, access, label)?))
}

/// The commits, router change and expiry the places `owns` admits saw since the witness's cut, at `view`'s head; `None`
/// where the witness is invalid there. With `owns` the head is one owner's part of a sharded database: the head's own
/// position may lie below the witness's cut (the owner wrote nothing since), and the cut's exact batch need not be one of
/// its own, so the cut is judged by the caller's pinned cut ([`judge_witness_parts`]).
fn witness_part_at(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, use_as: Use, owns: Option<OwnsTablePlace<'_>>, answer: Option<&RecordedAnswer>,
) -> Result<Option<WitnessPart>> {
    let part = owns.is_some();
    let head = view.cut;
    let at = witness.cut();
    let since = at.basis.position();
    let meta = view.meta();
    let latest = head.frontier(view.head.applied_version()).0;
    let incarnation = meta.incarnation_at(latest);
    let context = witness.check_context(head.basis.database_id(), incarnation, scope);
    if context.is_err()
        || (!part && since > latest) || meta.raised_floor().is_some_and(|floor| since < floor.position)
        || rtdb_fold_persisted::read::within_floor(at, view.head.catalog().fold().read_floor()).is_err()
        || meta.check_not_undone(since).is_err()
        || before_a_retired_erase(view, Version(since))
        || (!part && rtdb_fold_persisted::index::require_read_owner(view.head, head.basis).is_err())
    {
        return Ok(None);
    }
    let confirmed = if part {
        at
    } else {
        match view.exact(at.basis) {
            Ok(confirmed) => confirmed,
            Err(error) if db_writer::needs_reads(&error) => return Err(error),
            Err(_) => return Ok(None),
        }
    };
    if confirmed != at {
        return Ok(None);
    }
    let census_page = witness.footprint().place_census_range_premise();
    if let Some(premise) = witness.footprint().place_census_premise().or(census_page.map(|page| &page.census)) {
        // A placed census requires cell-filtered parts merged before first occupation is judged.
        if part || use_as != Use::Unchanged {
            return Ok(None);
        }
        let table = witness.selection().table.table_ref();
        let predecessor = place_census::Predecessor {
            version: Version(latest),
            retained_generation: meta.definition_at_version(&table, at.basis.version())
                .filter(|definition| !definition.dropped).map(|definition| definition.generation),
            generation: meta.table(&table).filter(|definition| !definition.dropped).map(|definition| definition.generation),
            erasure: view.head.erasure_fingerprint(),
            access: scope.for_table(meta.visibility(&table).is_some()),
        };
        let judgment = if let Some(page) = census_page {
            let name = &page.hold.name;
            let pin = meta.pin(name).filter(|pin| pin.time >= view.head.catalog().fold().read_floor());
            let floor = meta.floor_version();
            let hold = place_census::named_hold(name.clone(), pin, floor).ok();
            predecessor.judge_range(&table, page, since, hold.as_ref(), |range, generation, since| {
                view.reads.count(ReadKey::Count { table: table.clone(), range: CountRange::CensusPage { generation, since, range: range.clone() } })
                    .map(|count| count != 0)
            })?
        } else {
            let judgment = predecessor.judge(&table, premise, since, |generation, since| {
                view.reads.count(ReadKey::Count { table: table.clone(), range: CountRange::NewlyOccupiedPlaces { generation, since } })
            })?;
            judgment
        };
        let place_census::Judgment::Checked { conflict } = judgment else { return Ok(None); };
        return Ok(Some(WitnessPart {
            commits: BTreeMap::new(), first_change: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict,
        }));
    }
    let predicate = witness.selection().predicate();
    // Only the authenticated, writer-bound series answer is reselected
    // over the whole manifest. A raw witness, live match or shard part
    // cannot use that admission.
    if predicate.every_place() && !answer.is_some_and(|answer| answer.query().is_all_place_series()) {
        return Ok(None);
    }
    let table = predicate.table.table_ref();
    let owned = |place: &[u8]| owns.is_none_or(|owns| owns(&table, place, None));
    let owned_row = |key: &[u8]| rtdb_value::place::split_key(key).is_none_or(|(place, _)| owns.is_none_or(|owns| owns(&table, place, Some(key))));
    let registry = cells::definitions();
    let definition_id = view.reads.entity_iid(&registry, &entity_id(&cells::definition_id(&predicate.table)))?;
    let stale = |conflict: Version| Ok(Some(WitnessPart {
        commits: BTreeMap::new(), first_change: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: Some(conflict),
    }));
    let conflict = Version(latest);
    // A guard keeps the judged head as its competitor. A feed names the earliest commit that ended the answer, so that a page
    // through that commit delivers the news.
    let named = |causes: &[Option<u64>]| match use_as {
        Use::Unchanged => conflict,
        Use::Live => Version(live_verdict::cause(causes, latest)),
    };
    let mut causes = definition_changes(view, definition_id, at)?;
    causes.extend(meta.defined_after(&table, at.basis.version()).map(|version| Some(version.0)));
    // A table that was defined again is read under the definition of the witness, for the commits before the new one.
    let before;
    let (defined, generation, visibility) = if causes.is_empty() {
        let Some(defined) = definitions.get(&predicate.table) else { return stale(conflict); };
        (defined, meta.table(&table).map_or(0, |current| current.generation), meta.visibility(&table))
    } else {
        if use_as == Use::Unchanged { return stale(conflict); }
        before = definitions_at(view, at)?;
        let read = before.get(&predicate.table).zip(meta.definition_at_version(&table, at.basis.version()));
        let Some((defined, definition)) = read else { return stale(named(&causes)); };
        (defined, definition.generation, definition.visibility.as_ref())
    };
    let sections: BTreeMap<_, _> = rtdb_typed::index_projection::section_keys(&defined.def, generation)
        .map(|(_, projection, key)| (key, projection.kind)).collect();
    if witness.footprint().sections().filter(|key| key.table == table).any(|key| !sections.contains_key(key)) {
        return stale(named(&causes));
    }
    let access = scope.for_table(visibility.is_some());
    let label = visibility.map(|visibility| visibility.column.as_str());
    let row_scope = witness.footprint().row_scope();
    // The registry can have granted no place at all. Such a read took no row, and no row of the table can end it.
    let admitted_places = match witness.footprint().read_places(&table) {
        ReadPlaces::Selected => Some(Cow::Borrowed(&predicate)),
        ReadPlaces::Captured(places) => predicate.at(places).map(Cow::Owned),
        ReadPlaces::Unknown => return Ok(None),
    };
    let snapshot = view.head.snapshot();
    let erasures = snapshot.lineage_erasures();
    if let Some(admitted_places) = &admitted_places {
        causes.extend(inherited_erases(view, &table, admitted_places, at.basis.version()));
        let unresolved = erasures.has_unresolved() && !rtdb_fold_persisted::erasure::unit_mask_columns(erasures, &table).is_empty();
        if unresolved || use_as == Use::Unchanged && !causes.is_empty() {
            return stale(named(&causes));
        }
    }
    let mut keys = match &admitted_places {
        Some(admitted_places) => changed_rows(view, &predicate.table, admitted_places, Version(since))?,
        None => BTreeSet::new(),
    };
    keys.retain(|key| owned_row(key));
    let histories = changed_points(view, &table, keys, at.basis.version())?;
    causes.extend(history_erases(view, &table, histories.iter().map(|(key, _)| key.as_slice()), at, scope, visibility)?);
    if use_as == Use::Unchanged && !causes.is_empty() { return stale(conflict); }
    let total = rtdb_typed::total_basis::TotalBasis::of_witness(witness, &predicate, &defined.def, generation, access, label);
    let carries_at = |place: &[u8]| owned(place) && total.as_ref().is_some_and(|total| total.carries_at(place));
    let place_selection = witness.footprint().is_place_selection() || row_scope.is_some();
    let reads = |event: &StoredEvent| matches!(&event.operation, StoredOperation::Put(stored)
        if access.admits_cell(label.and_then(|column| stored.get(column))));
    let reached = if place_selection {
        let images: Vec<_> = histories.iter()
            .filter(|(key, _)| rtdb_value::place::split_key(key).is_some_and(|(place, _)| owned(place)))
            .flat_map(|(_, events)| row_images(&unmasked_generation(view, &table, generation, events), at, latest.max(since + 1), predicate.valid, reads))
            .collect();
        first_woken(&images, since)
    } else {
        None
    };
    if let Some(first) = reached {
        if use_as == Use::Unchanged { return stale(conflict); }
        causes.push(Some(first));
        return stale(Version(live_verdict::cause(&causes, latest)));
    }
    // The commits from the cause on are not judged: their rows can follow another definition.
    let until = (!causes.is_empty()).then(|| named(&causes).0);
    let mut commits = if place_selection {
        BTreeMap::new()
    } else {
        let histories: Vec<_> = histories.into_iter().flat_map(|(_, events)| unmasked_generation(view, &table, generation, events))
            .filter(|event| until.is_none_or(|until| event_version(event).is_none_or(|version| version < until))).collect();
        let folded_group = (use_as == Use::Live).then(|| witness.footprint().summary_section()).flatten().filter(|section| {
            matches!(sections.get(*section), Some(rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::ExpiryFoldedTotal { .. })))
                && !rtdb_index::projection::Projection::is_expiry_folded_count(&section.identity)
        });
        let deadlines = if folded_group.is_some() {
            histories.iter().filter_map(|event| match &event.operation {
                StoredOperation::Put(stored) => Some(cells::expiry(stored).map(|deadline| deadline.map(|deadline|
                    (rtdb_fold_persisted::index::derive::version_of(event), deadline)))),
                _ => None,
            }).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect()
        } else {
            BTreeMap::new()
        };
        let valid = (!answer.is_some_and(RecordedAnswer::is_aggregate_page)).then_some(predicate.valid);
        let mut commits = crate::typed::derive::witness_commits(defined, generation, histories, at, valid, access, label, witness.footprint())?;
        if let Some(section) = folded_group {
            for entries in commits.values_mut().filter_map(|writes| writes.get_mut(section)) {
                let transfers = entries.iter().filter_map(|entry| {
                    if entry.sign != rtdb_index::section::Sign::Minus { return None; }
                    let deadline = *deadlines.get(&entry.version)?;
                    let (place, _) = split_ordered_place(&entry.key)?;
                    if !carries_at(&place) { return None; }
                    let identity = rtdb_index::kept_total::KeptEvent {
                        database: view.cut.basis.database_id(), ended_at: entry.at, owner: 0,
                        table: section.table.clone(), generation, projection: section.identity, place,
                        version: entry.version, deadline: Some(deadline),
                    };
                    (meta.kept_event_admitted_at(&identity) == Some((Timestamp(entry.time), entry.at))).then(|| {
                        let mut carry = entry.clone();
                        carry.sign = rtdb_index::section::Sign::Plus;
                        carry
                    })
                }).collect::<Vec<_>>();
                entries.extend(transfers);
            }
        }
        commits
    };
    let mut kept_commits = BTreeMap::new();
    if use_as == Use::Live {
        for (&position, writes) in &commits {
            let kept = witness.footprint().kept_counts(writes, predicate.valid.section_window(), |section, place, time, version| {
                if !carries_at(place) { return None; }
                meta.kept_count_at(section, place, (time, version))
            });
            if !kept.is_empty() { kept_commits.insert(position, kept); }
        }
    }
    if part {
        // An entry whose place another shard owns at the cut is that owner's to report; one whose place cannot be read
        // from its key stays, so a part never hides a change.
        for writes in commits.values_mut() {
            for entries in writes.values_mut() {
                entries.retain(|entry| split_ordered_place(&entry.key).is_none_or(|(place, _)| owned(&place)));
            }
            writes.retain(|_, entries| !entries.is_empty());
        }
        commits.retain(|_, writes| !writes.is_empty());
    }
    let mut registries = BTreeMap::<_, Vec<_>>::new();
    for membership in witness.footprint().memberships().filter(|membership| {
        owns.is_none_or(|owns| owns(&membership.section.table, &membership.place, None))
    }) {
        registries.entry(&membership.section.table).or_default().push(membership);
    }
    for (table, memberships) in registries {
        let (changes, ended) = membership_commits(view, definitions, witness, table, &memberships, scope, owns)?;
        if use_as == Use::Unchanged && !ended.is_empty() { return stale(conflict); }
        causes.extend(ended);
        for (position, writes) in changes {
            commits.entry(position).or_default().extend(writes);
        }
    }
    let commits: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)> = commits.into_iter().map(|(position, writes)| {
        // An entry says that the selection takes its row. A row at a named place is judged by its images above.
        let asked = Asked { selected: true, timed: false, grows: predicate.grows() };
        let new_member = writes.values().flatten().any(|entry| {
            split_ordered_place(&entry.key).is_some_and(|(place, _)| touches(&witness.footprint().parts_at(&place), asked))
        });
        (position, (writes, new_member))
    }).collect();
    let learned: BTreeSet<_> = witness.footprint().router_sections()
        .filter(|key| matches!(sections.get(*key), Some(rtdb_index::projection::Kind::Vector { .. })))
        .collect();
    let lifecycle = crate::typed::routers::router_generations_table();
    let router = if let Some(admitted_places) = &admitted_places && !learned.is_empty() && snapshot.contains_table(&lifecycle) {
        if erasures.has_unresolved() {
            Some(Version(latest.max(since)))
        } else {
            let (lo, hi) = crate::typed::routers::generation_bounds(&table)?;
            let transition = if view.head.may_have_written_since(&lifecycle, Version(since)) {
                let rows = view.reads.range(&lifecycle, &lo, &hi)?;
                first_router_change(rows.iter().flat_map(|(_, events)| events), &learned, admitted_places, at, &owned)?
            } else {
                None
            };
            // A model row holds the whole router, so it is read only where one was written since the witness.
            let models = crate::typed::routers::router_models_table();
            let calibration = if view.head.may_have_written_since(&models, Version(since)) {
                let rows = view.reads.range(&models, &lo, &hi)?;
                first_calibration(rows.iter().flat_map(|(_, events)| events), &learned, admitted_places, at, &owned)?
            } else {
                None
            };
            transition.into_iter().chain(calibration).min()
        }
    } else {
        None
    };
    let mut corpus_expiry = None;
    let epoch = witness.footprint().matcher(use_as).first_epoch_change(|section, place, selected| {
        if !owned(place) { return None; }
        if !meta.admits_text_statistics(&section.table, erasures)
            || (erasures.has_inherited_unit_masks()
                && !rtdb_fold_persisted::erasure::unit_mask_columns(erasures, &section.table).is_empty())
        {
            return Some(Version(latest.max(since)));
        }
        let Some(epochs) = meta.text_epochs(section, place) else { return Some(Version(latest.max(since))); };
        corpus_expiry = corpus_expiry.into_iter().chain(epochs.earliest_expiry(selected, Version(latest)).map(Timestamp)).min();
        epochs.first_change(selected, Version(since), Version(latest.max(since)))
    });
    let summary = (use_as == Use::Live).then(|| witness.footprint().summary_section()).flatten();
    let mut summary_slices = Vec::new();
    let mut summary_kept = Vec::new();
    let expiry = if let Some(section) = summary {
        let mut grouped_admission = None;
        if let Some(admitted_places) = &admitted_places && let Some(target) = rtdb_typed::index_projection::index_targets(defined, generation, at.system_time.0).find(|target| target.key == *section) {
            let time = witness.footprint().total_time();
            let live_at = witness.footprint().summary_frame(section, at).live_at;
            let moving = time.is_some_and(|time| time.frame.moving_valid_time);
            if moving && rtdb_typed::index_projection::groups_kept_erasures(&target.projection) {
                grouped_admission = time.and_then(|time| time.recheck_at);
            }
            let rows = if moving {
                let mut rows = Vec::new();
                let places: BTreeSet<_> = witness.footprint().summary_places().filter(|place| owned(place)).collect();
                // The rows as the witness saw them, and not as they stand now.
                let stood = places.iter().map(|place| rows_since(view, &table, &index::place_rows(place), at.basis.version()));
                for (id, events) in all_read(stood)?.into_iter().flatten() {
                    let history = unmasked_generation(view, &table, generation, events);
                    rows.extend(cells::visible_versions(defined, &id, history.iter().map(Cow::as_ref).filter(|event| !event_after(event, at)), |_| true)?
                        .into_iter().map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
                }
                rows
            } else if defined.def.expires {
                expiring_rows(view, defined, admitted_places, Some(at), live_at)?
            } else {
                Vec::new()
            };
            for (version, row) in rows {
                if owned(&row.place) && owned_row(&rtdb_value::place::row_key(&row.place, &row.id))
                    && access.admits(label.and_then(|column| row.visibility_label(column)))
                {
                    rtdb_typed::index_projection::summary_slice(&target, row, version, at, &mut summary_slices);
                }
            }
            if moving {
                let places: BTreeSet<_> = witness.footprint().summary_places().collect();
                for place in places.iter().filter(|place| carries_at(place)) {
                    for (time, count) in meta.kept_count_timeline(section, place, (at.system_time, at.basis.position())) {
                        summary_kept.push(KeptSummaryCount::new(place, time, count));
                    }
                }
            }
        }
        grouped_admission
    } else if let Some(time) = witness.footprint().total_time() {
        time.recheck_at
    } else if let Some(admitted_places) = &admitted_places && defined.def.expires && causes.is_empty() {
        // The rows of the head: one put since the read can end before every row that the read saw.
        let mut rows = expiring_rows(view, defined, admitted_places, None, at.system_time)?;
        rows.retain(|(_, row)| owned(&row.place) && predicate.valid.admits(&row.valid)
            && access.admits(label.and_then(|column| row.visibility_label(column))));
        rows.sort_by_key(|(_, row)| row.expires);
        // One matcher asks for the rows in the order of their ends, so it also finds when several of them together leave
        // the bounds. A part does not hold every commit, so it does not count its own against the ends.
        let mut matcher = witness.footprint().matcher(use_as);
        if !part {
            for (writes, _) in commits.values() { let _ = matcher.commit(writes, |_, _| true, |_| true); }
        }
        rows.into_iter().find_map(|(_, row)| {
            rtdb_typed::witness_expiry::ends_answer(witness.footprint(), &mut matcher, defined, generation, row, latest)
        })
    } else {
        None
    };
    let expiry = expiry.into_iter().chain(corpus_expiry).min();
    // Held copies stored at or below the witness's cut, and shown only after it: no commit since names one.
    let held = witness.selection().table.is_legal_hold()
        || witness.footprint().memberships().any(|membership| membership.section.table.is_legal_hold());
    let shown = held.then(|| meta.held_copies_shown_after(Version(since))).flatten();
    let first_change = router.into_iter().chain(epoch).chain(shown).min();
    let conflict = (!causes.is_empty()).then(|| named(&causes));
    Ok(Some(WitnessPart { commits, first_change, expiry, summary_slices, summary_kept, kept_commits, conflict }))
}

/// The positions at which the definition of a typed table, at `definition` in the registry, changed after `since`.
fn definition_changes(view: &View<'_>, definition: rtdb_value::id::Iid, since: Cut) -> Result<Vec<Option<u64>>> {
    Ok(view.reads.point(&cells::definitions(), definition)?.iter().filter(|event| event_after(event, since)).map(event_version).collect())
}

pub(super) fn ledger_erase_after(
    meta: &rtdb_fold_persisted::history::DbHead, boundary: &rtdb_fold_core::erasure::LedgerBoundary, since: Version,
) -> bool {
    meta.erase_on_history(boundary.issuer, boundary.version.0).is_none_or(|at| at > since)
}

/// A ledger erase can take effect without an entry in the local row change index. It touches the rows `selection` pins,
/// else its explicit places, or the whole table.
pub(super) fn inherited_erase_since(view: &View<'_>, table: &TableRef, selection: &Predicate, since: Version) -> bool {
    !inherited_erases(view, table, selection, since).is_empty()
}

/// Where each such erase after `since` lies on this history, `None` for one that this history has not reflected yet.
fn inherited_erases(view: &View<'_>, table: &TableRef, selection: &Predicate, since: Version) -> Vec<Option<u64>> {
    let snapshot = view.head.snapshot();
    let Some(rows) = snapshot.lineage_erasures().boundaries(table) else { return Vec::new(); };
    let meta = view.meta();
    let class = snapshot.placement(table);
    let places = selection.closed_places().filter(|_| class.placed_by_key_place()).map(|places| places.iter().map(|place| {
        crate::typed::placer::place_in(snapshot.lineage_keys(), class, place)
    }).collect::<BTreeSet<_>>());
    let pinned = selection.pinned_keys().and_then(|keys| {
        keys.iter().map(|key| view.reads.entity_iid(table, &entity_id(key))).collect::<Result<BTreeSet<_>>>().ok()
    });
    rows.iter().filter(|(iid, _)| {
        pinned.as_ref().is_none_or(|pinned| pinned.contains(*iid))
            && places.as_ref().is_none_or(|places| places.contains(&rtdb_value::cell::Cell::At(iid.cell()).place()))
    }).flat_map(|(_, boundaries)| boundaries.iter()).filter(|boundary| {
        boundary.issuer != meta.head().basis.database_id()
            && ledger_erase_after(meta, boundary, since)
    }).map(|boundary| erase_position(meta, boundary)).collect()
}

fn erase_position(meta: &rtdb_fold_persisted::history::DbHead, boundary: &rtdb_fold_core::erasure::LedgerBoundary) -> Option<u64> {
    meta.erase_on_history(boundary.issuer, boundary.version.0).map(|at| at.0)
}

/// The position of each erase after `since` that hid a version of the rows at `keys` from a reader who may hold it. An erase
/// of a row that the reader cannot have read is not told.
fn history_erases<'a>(
    view: &View<'_>, table: &TableRef, keys: impl Iterator<Item = &'a [u8]>, since: Cut, scope: &rtdb_value::labels::ReaderScope,
    visibility: Option<&rtdb_value::labels::Visibility>,
) -> Result<Vec<Option<u64>>> {
    let erasures = view.head.snapshot().lineage_erasures();
    let boundaries = erasures.boundaries(table);
    let masks = erasures.table(table);
    let meta = view.meta();
    let since = since.basis.version();
    let mut recorded = BTreeMap::<u64, Option<bool>>::new();
    // The commit of an erase of this history names the labels that it took from readers. Another's erase names none here.
    let mut told = |place: Option<&[u8]>, own: Option<u64>| -> Result<bool> {
        let Some(place) = place else { return Ok(true) };
        if !may_hold_erased(scope, visibility, place, None) { return Ok(false); }
        let (rtdb_value::labels::ReaderScope::Scoped { labels }, Some(at)) = (scope, own) else { return Ok(true) };
        let names = match recorded.get(&at) {
            Some(names) => *names,
            None => *recorded.entry(at).or_insert(view.reads.batch_names(at, &labels.read)?),
        };
        Ok(may_hold_erased(scope, visibility, place, names))
    };
    let mut erases = Vec::new();
    for key in keys {
        let iid = view.reads.entity_iid(table, &entity_id(key))?;
        let place = rtdb_value::place::split_key(key).map(|(place, _)| place);
        if let Some(boundaries) = boundaries.and_then(|rows| rows.get(&iid)) {
            for boundary in boundaries.iter().filter(|boundary| ledger_erase_after(meta, boundary, since)) {
                let at = erase_position(meta, boundary);
                if told(place, at.filter(|_| boundary.issuer == meta.head().basis.database_id()))? { erases.push(at); }
            }
        } else if let Some(masks) = masks {
            // Locally staged marks are already on this history and have no ledger entry yet.
            let whole = masks.mark(iid).map(|mark| mark.version);
            let exact = masks.exact().filter(|(erased, ..)| *erased == iid).map(|(_, _, (_, at))| at);
            for at in whole.into_iter().chain(exact).filter(|at| *at > since.0) {
                if told(place, Some(at))? { erases.push(Some(at)); }
            }
        }
    }
    Ok(erases)
}

/// The commits that changed the registry places of `memberships` since the witness's cut. Where the registry was defined again
/// or a row of it was erased, no commit is told and the positions of those changes are.
fn membership_commits(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    table: &TableRef, memberships: &[&rtdb_index_witness::witness::MembershipRange],
    scope: &rtdb_value::labels::ReaderScope, owns: Option<OwnsTablePlace<'_>>,
) -> Result<(BTreeMap<u64, rtdb_index::section::IndexDelta>, Vec<Option<u64>>)> {
    let at = witness.cut();
    let ended = |causes: Vec<Option<u64>>| Ok((BTreeMap::new(), causes));
    let Some(name) = TableName::new(&table.schema, &table.table) else { return ended(vec![None]); };
    let definition_id = view.reads.entity_iid(&cells::definitions(), &entity_id(&cells::definition_id(&name)))?;
    let redefined = definition_changes(view, definition_id, at)?;
    if !redefined.is_empty() { return ended(redefined); }
    let Some(defined) = definitions.get(&name) else { return ended(vec![None]); };
    let generation = view.meta().table(table).map_or(0, |current| current.generation);
    let sections: BTreeSet<_> = rtdb_typed::index_projection::section_keys(&defined.def, generation).map(|(_, _, key)| key).collect();
    if memberships.iter().any(|membership| !sections.contains(&membership.section)) { return ended(vec![None]); }
    let predicate = Predicate {
        table: name.clone(), places: memberships.iter().map(|membership| membership.place.clone()).collect(), families: BTreeSet::new(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    };
    let mut erases = inherited_erases(view, table, &predicate, at.basis.version());
    let mut keys = changed_rows(view, &name, &predicate, at.basis.version())?;
    keys.retain(|key| rtdb_value::place::split_key(key).is_some_and(|(place, _)| {
        owns.is_none_or(|owns| owns(table, place, Some(key)))
    }));
    let histories = changed_points(view, table, keys, at.basis.version())?;
    let visibility = view.meta().visibility(table);
    erases.extend(history_erases(view, table, histories.iter().map(|(key, _)| key.as_slice()), at, scope, visibility)?);
    if !erases.is_empty() { return ended(erases); }
    let access = scope.for_table(visibility.is_some());
    let label = visibility.map(|visibility| visibility.column.as_str());
    let histories = histories.into_iter().flat_map(|(_, events)| unmasked(view, table, events)).collect::<Vec<_>>();
    crate::typed::derive::witness_commits(defined, generation, histories, at, Some(predicate.valid), access, label, witness.footprint())
        .map(|commits| (commits, Vec::new()))
}

/// One owner's part of a live witness, read at that owner's published head (SHARD-v2 ix-guard): the commits, router change
/// and expiry among the places `owns` admits. A witness whose footprint spans several owners is judged by reading each
/// owner's part under one pinned cut and handing them all to [`judge_witness_parts`].
pub async fn witness_part(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, _now: Timestamp, owns: Owns<'_>,
) -> Result<WitnessPart> {
    if witness.footprint().memberships().next().is_some() {
        use rtdb_index::read_token::{DerivedReadToken, TokenPayload};
        return Err(DerivedReadToken::invalid());
    }
    witness_part_for_tables(head, buffers, witness, scope, Use::Live, &|_, place, _| owns(place)).await
}

/// Collects one owner's evidence for a live or ordered judgment.
/// The caller checks the common cut and supplies ownership for both data and membership at that cut.
pub async fn witness_part_for_tables(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, use_as: Use, owns: OwnsTablePlace<'_>,
) -> Result<WitnessPart> {
    let mut admission = rtdb_catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, |view| {
            witness_part_at(view, &definitions(view)?, witness, scope, use_as, Some(owns), None)
        })
    }).await?;
    part.ok_or_else(|| {
        use rtdb_index::read_token::TokenPayload;
        rtdb_index::read_token::DerivedReadToken::invalid()
    })
}

fn require_witness_through(parts: &[WitnessPart], witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, through: Version) -> Result<()> {
    if parts.is_empty() || witness.cut().basis.position() > through.0 {
        use rtdb_index::read_token::TokenPayload;
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    }
    Ok(())
}

fn merge_witness_parts(parts: Vec<WitnessPart>, through: Version) -> WitnessPart {
    let mut merged: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)> = BTreeMap::new();
    // Either judge stops at the first unconditional change. Keep whole commits strictly before it,
    // including the corresponding kept counts. Apply the same boundary to every owner.
    let first_change = parts.iter().filter_map(|part| part.first_change).min().filter(|at| *at <= through);
    let needed = |at: &u64| *at <= through.0 && first_change.is_none_or(|change| *at < change.0);
    let (mut expiry, mut conflict) = (None, None);
    let mut summary_slices = Vec::new();
    let mut summary_kept = Vec::new();
    let mut kept_commits = BTreeMap::<_, Vec<_>>::new();
    for part in parts {
        for (position, (writes, new_member)) in part.commits.into_iter().take_while(|(position, _)| needed(position)) {
            let slot = merged.entry(position).or_default();
            for (key, entries) in writes {
                slot.0.entry(key).or_default().extend(entries);
            }
            slot.1 |= new_member;
        }
        expiry = expiry.into_iter().chain(part.expiry).min();
        summary_slices.extend(part.summary_slices);
        summary_kept.extend(part.summary_kept);
        for (position, counts) in part.kept_commits.into_iter().take_while(|(at, _)| needed(at)) {
            kept_commits.entry(position).or_default().extend(counts);
        }
        conflict = conflict.into_iter().chain(part.conflict).min();
    }
    WitnessPart { commits: merged, first_change, expiry, summary_slices, summary_kept, kept_commits, conflict }
}

/// The first conflict of a witnessed guard over the owners at its ordered predecessor.
/// The caller checks the common cut and collects each part in unchanged mode under the effective read scope.
pub fn judge_unchanged_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version,
) -> Result<Option<Version>> {
    require_witness_through(&parts, witness, through)?;
    let WitnessPart { commits, first_change, conflict, .. } = merge_witness_parts(parts, through);
    Ok(conflict.or_else(|| first_recheck(witness, Use::Unchanged, commits).or(first_change)))
}

/// Folds the owner's observations at one retained cut into the live witness's next verdict.
/// All signs of one version are compared together, including changes in different owner parts.
pub fn judge_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version, now: Timestamp,
) -> Result<super::LiveWitness> {
    require_witness_through(&parts, witness, through)?;
    let WitnessPart { commits: merged, first_change, expiry, summary_slices, summary_kept, mut kept_commits, conflict } = merge_witness_parts(parts, through);
    let judge = |change: Option<Version>, lapsed: bool, due: Option<Timestamp>| {
        let seen = Observed {
            conflict: conflict.map(|at| at.0), change: change.map(|at| at.0), lapsed,
            expiry: expiry.map(|at| at.0), due: due.map(|at| at.0),
        };
        match live_verdict::judged(seen, now.0, through.0) {
            Verdict::Invalidated(at) => super::LiveWitness::Invalidated { at: Version(at) },
            Verdict::Stable(expiry) => super::LiveWitness::Stable { expiry: expiry.map(Timestamp) },
        }
    };
    if let Some(mut clock) = witness.footprint().summary_clock(witness.cut(), witness.selection().valid.section_window(), summary_slices, summary_kept) {
        let mut matcher = witness.footprint().matcher(Use::Live);
        let recheck = merged.into_iter().find_map(|(position, (writes, new_member))| {
            let time = Timestamp(writes.values().flatten().next()?.time);
            (new_member || clock.commit(time, writes, kept_commits.remove(&position).unwrap_or_default(), &mut matcher) == Matched::Recheck)
                .then_some(Version(position))
        });
        let change = recheck.or(first_change);
        let lapsed = change.is_none() && clock.advance(now, &mut matcher) == Matched::Recheck;
        return Ok(judge(change, lapsed, clock.next()));
    }
    Ok(judge(first_recheck(witness, Use::Live, merged).or(first_change), false, None))
}

/// Evaluate an already redeemed live witness at one held head, using the
/// same authorized, ordered evidence as a searching mutation.
pub async fn live_witness(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, now: Timestamp,
) -> Result<super::LiveWitness> {
    let mut admission = rtdb_catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, |view| {
            witness_part_at(view, &definitions(view)?, witness, scope, Use::Live, None, None)
        })
    }).await?;
    let Some(part) = part else {
        use rtdb_index::read_token::TokenPayload;
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    };
    judge_witness_parts(witness, vec![part], head.cut().frontier(head.applied_version()), now)
}

/// An activation, taint or retirement can change the ranking without writing a signed row in the selected table.
pub(super) fn first_router_change<'a>(
    events: impl Iterator<Item = &'a StoredEvent>, learned: &BTreeSet<&SectionKey>, predicate: &Predicate, at: Cut,
    owned: &dyn Fn(&[u8]) -> bool,
) -> Result<Option<Version>> {
    use crate::typed::routers::{decode_generation, generation_transition};

    let mut first = None;
    for event in events.filter(|event| event_after(event, at)) {
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let generation = decode_generation(cells)?;
        if !routes(&generation.id().scope, learned, predicate, owned) { continue; }
        let Some(version) = generation_transition(&generation) else { continue; };
        if version > at.basis.version() {
            first = Some(first.map_or(version, |before: Version| before.min(version)));
        }
    }
    Ok(first)
}

/// A calibration changes how many cells an approximate read opens, so its hits can change while no row of the table and no
/// lifecycle row is written.
pub(super) fn first_calibration<'a>(
    events: impl Iterator<Item = &'a StoredEvent>, learned: &BTreeSet<&SectionKey>, predicate: &Predicate, at: Cut,
    owned: &dyn Fn(&[u8]) -> bool,
) -> Result<Option<Version>> {
    let mut first = None;
    for event in events.filter(|event| event_after(event, at)) {
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let Some(scope) = crate::typed::routers::calibrated_scope(cells)? else { continue };
        if !routes(&scope, learned, predicate, owned) { continue; }
        let version = event_version(event).map_or(at.basis.version(), Version);
        first = Some(first.map_or(version, |before: Version| before.min(version)));
    }
    Ok(first)
}

/// Whether a router of `scope` serves one of the `learned` sections at a place this evaluation reads.
fn routes(
    scope: &rtdb_index::generation::RouterScope, learned: &BTreeSet<&SectionKey>, predicate: &Predicate, owned: &dyn Fn(&[u8]) -> bool,
) -> bool {
    predicate.admits_place(&scope.place) && owned(&scope.place) && learned.iter().any(|section| {
        section.table == scope.table && section.identity == scope.projection && section.generation == scope.table_generation
    })
}
