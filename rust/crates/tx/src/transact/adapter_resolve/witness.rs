//! Projects and judges witness evidence at the transaction cut.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_w50_step;

use super::*;
use super::{basis_held, live_verdict::{self, Observed, Verdict}, witness_line};
use rtdb_index_witness::{touch::{Asked, touches}, witness::{KeptCount as KeptSummaryCount, ReadPlaces}};
use rtdb_changes::changes::{prior_images};
use rtdb_schema::model::ValidTime;
use rtdb_query::judge::woken::{self, first_woken};
use rtdb_fold_core::erasure::{ErasedIids, LedgerBoundary, RowBoundaries};
use crate::transact::ended_labels::slice;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_w33_step;
use witness_w33_step::{ClockRows, changed_at, clock_rows};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_w34_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_w41_step;
use witness_w34_step::{asks_every_place, guard_ends, live_generation};

/// What the head observed of a witness since its cut: the complete signed commits that touched its places, with whether each
/// wrote a new family member, router and epoch changes, and expiration evidence at the captured cut.
/// [`judge_witness_parts`] folds the parts of one version line together.
pub(super) struct WitnessPart {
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
    pub(super) fn expiry(&self) -> Option<Timestamp> {
        witness_step::unconflicted(self.conflict.is_some(), self.expiry.map(|at| at.0)).map(Timestamp)
    }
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
    events: &[Cow<'_, StoredEvent>], at: Cut, unplaced: u64, valid: rtdb_read::filter::ValidSelect, reads: impl Fn(&StoredEvent) -> bool,
) -> Vec<woken::Image> {
    let mut images = Vec::new();
    let mut older = events;
    while let Some((event, rest)) = older.split_first() {
        older = rest;
        if event_after(event, at) {
            commit_images(&mut images, event, rest, witness_step::commit_at(event_version(event), unplaced), valid, &reads);
        }
    }
    images
}

/// Adds the images that `event`, at `commit`, ended or put, over the older versions `rest` of its row.
fn commit_images(
    images: &mut Vec<woken::Image>, event: &StoredEvent, rest: &[Cow<'_, StoredEvent>], commit: u64,
    valid: rtdb_read::filter::ValidSelect, reads: &impl Fn(&StoredEvent) -> bool,
) {
    let mut push = |shown: ValidTime, version: &StoredEvent| images.push(woken::Image {
        at: commit, asked: valid.admits(&shown), read: reads(version),
    });
    let edit = edited_slice(event);
    if is_put(event) { push(edit, event); }
    for (shown, version) in prior_images(standing_slices(rest), ValidTime::ALWAYS) {
        if shown.intersection(edit).is_some() { push(shown, version); }
    }
}

/// An erase edits every valid time of its row.
fn edited_slice(event: &StoredEvent) -> ValidTime {
    if is_erase(event) { ValidTime::ALWAYS } else { slice(event.valid_time) }
}

/// The slices of a row's versions, newest first, down to its last erase, each with the version where it is a put.
fn standing_slices<'a>(versions: &'a [Cow<'a, StoredEvent>]) -> impl Iterator<Item = (ValidTime, Option<&'a StoredEvent>)> {
    versions.iter().map(|version| &**version).take_while(|version| !is_erase(version))
        .map(|version| (slice(version.valid_time), is_put(version).then_some(version)))
}

fn is_erase(event: &StoredEvent) -> bool { matches!(event.operation, StoredOperation::Erase) }

fn is_put(event: &StoredEvent) -> bool { matches!(event.operation, StoredOperation::Put(_)) }

#[test]
fn a_row_shows_its_reader_the_images_that_each_commit_ended_or_put() {
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};
    let at = Cut { basis: Basis::new([1; 16], 4), system_time: Timestamp(4) };
    let event = |position: u64, (from, to): (i64, i64), operation| StoredEvent {
        position: Some(EventPosition { transaction: TxId(position as i64), ordinal: 0 }), origin: None, entity_key: None,
        iid: rtdb_storage_encoding::id::Iid([1; 16]), system_from: Timestamp(position as i64), commit_position: 0,
        valid_time: Interval::from_micros(from, to).unwrap(), operation, recency: None,
    };
    let put = |position, valid, label: u8| event(position, valid, StoredOperation::Put(rtdb_storage_encoding::ordered::StructFields::from([
        ("label".into(), Value::Binary(vec![label])),
    ])));
    let first = |newest_first: Vec<StoredEvent>, valid| {
        let events: Vec<_> = newest_first.iter().map(Cow::Borrowed).collect();
        let reads = |event: &StoredEvent| matches!(&event.operation, StoredOperation::Put(cells)
            if matches!(cells.get("label"), Some(Value::Binary(label)) if label == &[1]));
        first_woken(&row_images(&events, at, 9, valid, reads), 4)
    };
    let (always, all) = ((i64::MIN, i64::MAX), rtdb_read::filter::ValidSelect::All);
    // The reader lost the row before the answer, and each later commit is hidden from it.
    assert_eq!(first(vec![put(6, always, 2), put(3, always, 2), put(1, always, 1)], all), None);
    assert_eq!(first(vec![put(7, always, 1), put(6, always, 2), put(3, always, 2)], all), Some(7));
    assert_eq!(first(vec![put(6, always, 2), put(3, always, 1)], all), Some(6), "the row leaves the reader");
    assert_eq!(first(vec![event(6, always, StoredOperation::DELETE), put(3, always, 1)], all), Some(6));
    assert_eq!(first(vec![event(6, always, StoredOperation::Erase), put(3, always, 1)], all), Some(6));
    assert_eq!(first(vec![put(6, always, 2), event(5, always, StoredOperation::Erase), put(3, always, 2), put(1, always, 1)], all), None);
    // Only the slice that a commit changes, and only where the answer looks.
    let at_five = rtdb_read::filter::ValidSelect::At(5);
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
        (new_member || matcher.commit(&writes, |_, _| true) == Matched::Recheck).then_some(Version(position))
    })
}

pub(super) fn witnessed_changes(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_domain::scope::ScopeFilter,
    answer: Option<&QueryReplay>,
) -> Result<WitnessCheck> {
    Ok(match witness_part_at(view, definitions, witness, scope, Use::Unchanged, answer)? {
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
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, predicate: &Predicate, since: Option<Version>,
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<std::result::Result<IndexedGuardSelection, IndexedGuardError>> {
    if rtdb_fold_persisted::index::require_read_owner(view.head, view.cut.basis).is_err() {
        return Ok(Err(IndexedGuardError::History(ChangeError::Unavailable)));
    }
    let cut = match guard_cut(view, predicate, since)? {
        Ok(cut) => cut,
        Err(error) => return Ok(Err(IndexedGuardError::History(error))),
    };
    match guard_basis_at(view, definitions, predicate, cut, scope)? {
        Ok(basis) => guard_since(view, definitions, basis, since, scope),
        Err(error) => Ok(Err(error)),
    }
}

/// The cut of a guard's basis: the one of `since`, or that of the view.
fn guard_cut(view: &View<'_>, predicate: &Predicate, since: Option<Version>) -> Result<std::result::Result<Cut, ChangeError>> {
    let Some(since) = since else { return Ok(Ok(view.cut)) };
    Ok(change_basis_time(view, &predicate.table.table_ref(), since)?
        .map(|system_time| Cut { basis: Basis::new(view.cut.basis.database_id(), since.0), system_time }))
}

/// The basis of a guard under the definitions that stood at `cut`.
fn guard_basis_at(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, predicate: &Predicate, cut: Cut,
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<std::result::Result<IndexedGuardBasis, IndexedGuardError>> {
    if cut == view.cut { return indexed_guard_basis(view, definitions, predicate, cut, scope); }
    indexed_guard_basis(view, &definitions_at(view, cut)?, predicate, cut, scope)
}

/// The selection of a guard at its `basis`, with the first change of its registry after `since`.
fn guard_since(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, basis: IndexedGuardBasis, since: Option<Version>,
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<std::result::Result<IndexedGuardSelection, IndexedGuardError>> {
    let Some(since) = since else {
        return Ok(Ok(IndexedGuardSelection { data: basis.data, registry_changed: None }));
    };
    Ok(match witnessed_changes(view, definitions, &basis.registry, scope, None)? {
        WitnessCheck::Checked { first, .. } => Ok(IndexedGuardSelection { data: basis.data, registry_changed: first }),
        WitnessCheck::Invalid | WitnessCheck::TooOld { .. } =>
            Err(IndexedGuardError::History(ChangeError::untold(since, view.cut.basis.version()))),
    })
}

/// The members of an indexed guard's registry at its basis `cut`, replayed under the registry's own visibility, generation and
/// the head's family mask.
fn indexed_guard_basis(
    view: &View<'_>, basis_definitions: &crate::typed::derive::DefinitionsMap, predicate: &Predicate, cut: Cut,
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<std::result::Result<IndexedGuardBasis, IndexedGuardError>> {
    let histories = registry_histories(view, predicate, cut)?;
    match captured_basis(view, basis_definitions, predicate, cut, scope, &histories) {
        Ok(basis) => Ok(Ok(basis)),
        Err(error) if error.code.is_one_of(&[rtdb_schema::errors::INVALID_PREDICATE, rtdb_schema::errors::UNKNOWN_TABLE]) =>
            Ok(Err(IndexedGuardError::InvalidPredicate)),
        Err(error) => Err(error),
    }
}

/// The rows of each registry place that a guard asks, with their events up to its basis.
type RegistryHistories<'v> = BTreeMap<(TableName, Vec<u8>), Vec<(&'v [u8], &'v [StoredEvent])>>;

fn registry_histories<'v>(view: &'v View<'_>, predicate: &Predicate, cut: Cut) -> Result<RegistryHistories<'v>> {
    let registry_places: BTreeSet<_> = predicate.memberships().map(|(_, operand)| {
        (&operand.registry.table, &operand.registry.partition_key)
    }).collect();
    let mut histories = BTreeMap::new();
    read_round(registry_places, |(name, place)| {
        let table = name.table_ref();
        let range = rtdb_query::sections::index_seek::place_rows(place);
        let rows = if cut == view.cut {
            view.reads.seek(&table, &range.0, &range.1)?.iter().map(|(id, events)| (id.as_slice(), events.as_slice())).collect()
        } else {
            rows_since(view, &table, &range, cut.basis.version())?
        };
        histories.insert((name.clone(), place.clone()), rows);
        Ok(())
    })?;
    Ok(histories)
}

fn captured_basis(
    view: &View<'_>, basis_definitions: &crate::typed::derive::DefinitionsMap, predicate: &Predicate, cut: Cut,
    scope: &rtdb_domain::scope::ScopeFilter, histories: &RegistryHistories<'_>,
) -> Result<IndexedGuardBasis> {
    use rtdb_query::sections::read::{membership_dependency, unknown_table};

    let (access, mut registry_rows) = (scope.access(), RegistryRows::new());
    let mut replay = rtdb_query::sections::read::RegistryReplay::for_predicate(predicate);
    IndexedGuardBasis::capture(predicate, cut, view.meta().incarnation_at(view.cut.basis.position()), scope, |family, operand| {
        let name = &operand.registry.table;
        let defined = basis_definitions.get(name).ok_or_else(|| unknown_table(name))?;
        let definition = view.meta().definition(&name.table_ref(), cut.basis).ok_or_else(|| unknown_table(name))?;
        let label = definition.visibility.as_ref().map(|visibility| visibility.column.as_str());
        let dependency = membership_dependency(&defined.def, operand, family, definition.generation, cut.system_time)?;
        if access == RowAccess::Hidden { return Ok((BTreeSet::new(), dependency)); }
        let rows = held_rows(&mut registry_rows, (name.clone(), operand.registry.partition_key.clone()), |key| {
            captured_rows(view, defined, definition.generation, histories.get(key).ok_or_else(invalid_record)?, cut)
        })?;
        let members = replay.take_members(&defined.def, definition.generation, &dependency, rows.iter(), access, label)?;
        Ok((members, dependency))
    })
}

/// The rows of each registry place that one comparison already read.
type RegistryRows = BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>;

/// The rows of the registry place at `key`, which `read` gives once.
fn held_rows(
    held: &mut RegistryRows, key: (TableName, Vec<u8>), read: impl FnOnce(&(TableName, Vec<u8>)) -> Result<Vec<typed::Row>>,
) -> Result<&[typed::Row]> {
    Ok(match held.entry(key) {
        std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
        std::collections::btree_map::Entry::Vacant(slot) => {
            let rows = read(slot.key())?;
            slot.insert(rows)
        }
    })
}

/// The visible rows of one registry place at the basis `cut`. Histories at the cut of the view hold nothing later.
fn captured_rows(
    view: &View<'_>, defined: &Defined, generation: u64, histories: &[(&[u8], &[StoredEvent])], cut: Cut,
) -> Result<Vec<typed::Row>> {
    let table = defined.def.table.table_ref();
    let mut visible = Vec::new();
    for (id, events) in histories {
        let history = unmasked_generation(view, &table, generation, events);
        cells::append_visible(defined, history.into_iter().filter(|event| cut == view.cut || !event_after(event, cut)),
            |_, valid, stored| cells::row(defined, id, valid, stored), &mut visible, |_, row| Ok(row))?;
    }
    Ok(visible)
}

type ReplayRequest<'a> = Option<(&'a super::answer_replay::AnswerReplays, &'a (Vec<u8>, rtdb_storage_encoding::hash::Digest))>;

pub(super) fn answer_changed(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, answer: &QueryReplay,
    scope: &rtdb_domain::scope::ScopeFilter, time: Timestamp,
    replay: ReplayRequest<'_>,
) -> Result<WitnessCheck> {
    if view.head.check_answer_erasure(answer.erasure(), answer.witness().cut().basis.version()).is_err() {
        return Ok(WitnessCheck::Invalid);
    }
    // The local witness path refuses placed admissions before it can
    // certify an unchanged answer. No split trail is executable here.
    let check = witnessed_changes(view, definitions, answer.witness(), scope, Some(answer))?;
    let WitnessCheck::Checked { first, expiry } = check else { return Ok(WitnessCheck::Invalid); };
    if matches!(answer.query().shape, rtdb_read::query::Shape::InstantSeries { .. }) {
        return series_changed(view, definitions, answer, scope, time, first);
    }
    compare_answer(view, definitions, answer, scope, time, (first.is_some(), expiry), replay)
}

/// Compares an answer with the head, unless nothing that its witness saw can have changed it.
fn compare_answer(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, answer: &QueryReplay,
    scope: &rtdb_domain::scope::ScopeFilter, time: Timestamp, (changed, expiry): (bool, Option<Timestamp>),
    replay: ReplayRequest<'_>,
) -> Result<WitnessCheck> {
    let label = view.meta().visibility(&answer.query().predicate.table.table_ref()).map(|visibility| visibility.column.as_str());
    let access = scope.access();
    if witness_w33_step::before_expiry(changed, expiry.map(|end| end.0), answer.clock_at_ordering(time).0) && !answer.staged_expired_at(time, access, label) {
        return Ok(WitnessCheck::Checked { first: None, expiry: None });
    }
    AnswerComparison { view, answer, scope, time, access, label }.recheck(definitions, replay)
}

/// The scopes and assigned clock of one comparison, shared by registry, signed and row replay.
#[derive(Clone, Copy)]
struct AnswerComparison<'a, 'v> {
    view: &'a View<'v>,
    answer: &'a QueryReplay,
    scope: &'a rtdb_domain::scope::ScopeFilter,
    time: Timestamp,
    access: RowAccess,
    label: Option<&'a str>,
}

enum Membership {
    Conflict,
    Current(Option<BTreeSet<Vec<u8>>>),
}

impl AnswerComparison<'_, '_> {
    fn recheck(self, definitions: &crate::typed::derive::DefinitionsMap, replay: ReplayRequest<'_>) -> Result<WitnessCheck> {
        let (answer, query) = (self.answer, self.answer.query());
        let Some(defined) = definitions.get(&query.predicate.table) else { return Ok(self.verdict(true)); };
        if query.check(&defined.def).is_err() { return Ok(self.verdict(true)); }
        let Membership::Current(members) = self.current_members(definitions)? else { return Ok(self.verdict(true)); };
        if !answer.replays_sections(&defined.def, self.access, self.label) { return self.compare_rows(defined, members); }
        self.compare_signed(defined, members, replay)
    }

    fn current_members(self, definitions: &crate::typed::derive::DefinitionsMap) -> Result<Membership> {
        let footprint = self.answer.witness().footprint();
        if footprint.memberships().next().is_none() { return Ok(Membership::Current(None)); }
        let mut members = self.answer.query().predicate.partition_in.clone();
        let mut registry_rows = RegistryRows::new();
        let mut replay = rtdb_query::sections::read::RegistryReplay::for_ranges(footprint.memberships());
        for membership in footprint.memberships() {
            let Some(places) = self.granted_places(definitions, membership, &mut registry_rows, &mut replay)? else {
                return Ok(Membership::Conflict);
            };
            members.extend(places);
        }
        Ok(Membership::Current(Some(members)))
    }

    /// The places that one membership grants now. `None` where its registry changed too much to tell.
    fn granted_places(
        self, definitions: &crate::typed::derive::DefinitionsMap, membership: &rtdb_index_witness::witness::MembershipRange,
        registry_rows: &mut RegistryRows, replay: &mut rtdb_query::sections::read::RegistryReplay,
    ) -> Result<Option<BTreeSet<Vec<u8>>>> {
        let Self { view, scope, .. } = self;
        let table = &membership.section.table;
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(None); };
        let Some(registry) = definitions.get(&name) else { return Ok(None); };
        let rows = registry_place_rows(view, registry, name, &membership.place, registry_rows)?;
        let label = view.meta().visibility(table).map(|visibility| visibility.column.as_str());
        let granted = replay.take_members(&registry.def, standing_generation(view, table), membership, rows.iter(), scope.access(), label);
        let Ok(places) = granted else { return Ok(None); };
        Ok(Some(places))
    }

    fn compare_signed(
        self, defined: &Defined, members: Option<BTreeSet<Vec<u8>>>, replay: ReplayRequest<'_>,
    ) -> Result<WitnessCheck> {
        let Some((replays, key)) = replay else { return Ok(WitnessCheck::Invalid); };
        if self.is_redefined_page() { return Ok(self.verdict(true)); }
        let places = self.selected_places(members)?;
        let agrees = replays.request(key, self.view.head, self.time, || super::answer_replay::Observation {
            answer: self.answer.clone(), defined: defined.clone(), places,
            scope: self.scope.clone(), visibility: self.label.map(str::to_owned),
        })?;
        Ok(self.verdict(!agrees))
    }

    /// An ordered page of a table that was defined again is compared by its rows.
    fn is_redefined_page(self) -> bool {
        let table = self.answer.query().predicate.table.table_ref();
        let generation = standing_generation(self.view, &table);
        self.answer.requires_local_signed_replay() && self.answer.witness().footprint().sections()
            .any(|key| witness_w33_step::redefined(key.table == table, key.generation, generation))
    }

    /// The places that the answer selects: its granted members, or else the named places and the present members of its families.
    fn selected_places(self, members: Option<BTreeSet<Vec<u8>>>) -> Result<BTreeSet<Vec<u8>>> {
        if let Some(places) = members { return Ok(places); }
        let predicate = &self.answer.query().predicate;
        let selection = PartitionSeeks::of(predicate);
        let members = family_members(self.view, &predicate.table, &selection)?;
        Ok(selection.with_members(members))
    }

    fn compare_rows(self, defined: &Defined, members: Option<BTreeSet<Vec<u8>>>) -> Result<WitnessCheck> {
        let Self { answer, time, access, label, .. } = self;
        let query = answer.query();
        let mut selection = query.predicate.clone();
        if answer.reads_ordered_candidates(&defined.def, access, label) { selection.filter = None; }
        let rows = self.member_rows(defined, &selection, members.as_ref())?;
        if matches!(query.shape, rtdb_read::query::Shape::Total { .. }) { return self.compare_total(defined, &rows, members); }
        Ok(self.verdict(!answer.agrees(&defined.def, rows.iter().map(|(row, position)| (row, *position)), time, access, label)?))
    }

    /// The selected rows at the granted members. A selection without one of them has no row.
    fn member_rows(
        self, defined: &Defined, selection: &Predicate, members: Option<&BTreeSet<Vec<u8>>>,
    ) -> Result<Vec<(typed::Row, (Version, u64))>> {
        let Some(places) = members else { return self.candidate_rows(defined, selection); };
        let Some(selection) = selection.at(places.clone()) else { return Ok(Vec::new()); };
        self.candidate_rows(defined, &selection)
    }

    fn candidate_rows(self, defined: &Defined, selection: &Predicate) -> Result<Vec<(typed::Row, (Version, u64))>> {
        rows::sought_versions(self.view, defined, selection, |event| {
            let position = super::answer_replay::committed_position(event)?;
            Ok((Version(position), rtdb_fold_persisted::index::derive::version_of(event).ordinal))
        })
    }

    fn compare_total(
        self, defined: &Defined, rows: &[(typed::Row, (Version, u64))], members: Option<BTreeSet<Vec<u8>>>,
    ) -> Result<WitnessCheck> {
        let Self { view, answer, time, access, label, .. } = self;
        let generation = standing_generation(view, &answer.query().predicate.table.table_ref());
        let agrees = answer.agrees_total(
            defined, generation, rows.iter().map(|(row, _)| row), members.as_ref(), time, access, label,
            |section, admitted, valid_until| self.kept_total(section, admitted, valid_until),
            |section, admits_carry, group, valid_until, width| {
                let places = self.selected_places(members.clone())?;
                self.carried_total(section, places.into_iter().filter(|place| admits_carry(place)), group, (valid_until, width))
            },
        )?;
        Ok(self.verdict(!agrees))
    }

    /// The kept counts of erased rows at the admitted places, as one total.
    fn kept_total(self, section: &SectionKey, admitted: &dyn Fn(&[u8]) -> bool, valid_until: Timestamp) -> Result<u64> {
        let meta = self.view.meta();
        let through = (self.view.cut.system_time, self.view.cut.basis.position());
        let places: BTreeSet<_> = meta.kept_erased_places(section, through).filter(|place| admitted(place)).collect();
        places.into_iter().try_fold(0, |count, place| {
            rtdb_index::total::add_kept(count, meta.kept_erased_total(section, place, through, valid_until)?.count)
        })
    }

    /// The carries of one group at `places`, as one summary of `width` measures.
    fn carried_total(
        self, section: &SectionKey, places: impl Iterator<Item = Vec<u8>>, group: &[typed::Value], (valid_until, width): (Timestamp, usize),
    ) -> Result<rtdb_index::section::WideSummary> {
        let mut total = rtdb_index::section::WideSummary::zero(width);
        for place in places {
            let (prefix, _) = rtdb_typed_index::index_projection::total_group_range(&place, group).ok_or_else(invalid_record)?;
            let carry = self.view.meta().grouped_carries_at(section, &prefix, self.view.cut, valid_until, width)?.0;
            total = total.add_expiry(&carry)?;
        }
        Ok(total)
    }

    fn verdict(self, changed: bool) -> WitnessCheck {
        WitnessCheck::Checked {
            first: changed_at(changed, self.view.cut.basis.version().0).map(Version), expiry: None,
        }
    }
}

fn registry_place_rows<'a>(
    view: &View<'_>, registry: &Defined, name: TableName, place: &[u8], registry_rows: &'a mut RegistryRows,
) -> Result<&'a [typed::Row]> {
    held_rows(registry_rows, (name, place.to_vec()), |(table, place)| sought_rows(view, registry, &Predicate {
        table: table.clone(), partition_in: BTreeSet::from([place.clone()]),
        partition_prefixes: BTreeSet::new(), valid: rtdb_read::filter::ValidSelect::All, filter: None,
    }))
}

/// Judges the answer of an instant series, which is selected again over the whole manifest. `first` is what its witness saw change.
fn series_changed(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, answer: &QueryReplay,
    scope: &rtdb_domain::scope::ScopeFilter, time: Timestamp, first: Option<Version>,
) -> Result<WitnessCheck> {
    if !retains_series(view, answer) { return Ok(WitnessCheck::Invalid); }
    let Some(defined) = definitions.get(&answer.query().predicate.table) else { return Ok(WitnessCheck::Invalid); };
    if first.is_some() || answer.query().check(&defined.def).is_err() {
        return Ok(WitnessCheck::Checked { first: Some(view.cut.basis.version()), expiry: None });
    }
    Ok(WitnessCheck::Checked { first: selected_series_change(view, answer, scope, time)?, expiry: None })
}

/// Whether the manifest still holds the samples that a series answer was selected from.
fn retains_series(view: &View<'_>, answer: &QueryReplay) -> bool {
    answer.admits_series_replay(view.cut.basis.position())
        && view.meta().instant_series().check_retained_version(answer.witness().cut().basis.version()).is_ok()
}

/// Selects the series again and tells where it changed.
fn selected_series_change(
    view: &View<'_>, answer: &QueryReplay, scope: &rtdb_domain::scope::ScopeFilter, time: Timestamp,
) -> Result<Option<Version>> {
    let query = answer.query();
    let label = view.meta().visibility(&query.predicate.table.table_ref()).map(|visibility| visibility.column.as_str());
    let masks = view.head.snapshot().lineage_erasures();
    let selected = view.meta().instant_series().select_samples(query, view.cut.basis.version(), time,
        scope.access(), label, |unit| masks.closes_in_memory(&unit.0), &mut rtdb_budget::workspace::Workspace::default(),
        rtdb_read::read::series::Purpose::Replay)?;
    let agrees = answer.agrees_series(&selected, time);
    let edited = first_series_edit(view, answer, scope, &selected, agrees);
    Ok(witness_w41_step::series_change(edited, agrees, view.cut.basis.version().0).map(Version))
}

/// The version of the first edit since the answer that reaches what was `selected` again and that the reader may see.
fn first_series_edit(
    view: &View<'_>, answer: &QueryReplay, scope: &rtdb_domain::scope::ScopeFilter,
    selected: &rtdb_read::read::series::Selection, agrees: bool,
) -> Option<u64> {
    let query = answer.query();
    let since = answer.witness().cut().basis.version();
    let visibility = view.meta().visibility(&query.predicate.table.table_ref());
    view.meta().instant_series().events().range((std::ops::Bound::Excluded(since), std::ops::Bound::Unbounded))
        .find(|(_, events)| events.iter().any(|(_, edit)| selected.intersects(query, edit, agrees)
            && scope.access().is_allowed()))
        .map(|(version, _)| version.0)
}

/// The commits, router change and expiry that the places of the witness saw since its cut, at `view`'s head; `None` where the
/// witness is invalid there.
fn witness_part_at(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_domain::scope::ScopeFilter, use_as: Use, answer: Option<&QueryReplay>,
) -> Result<Option<WitnessPart>> {
    let at = witness.cut();
    let latest = view.cut.frontier(view.head.applied_version()).0;
    if !context_held(view, witness, scope, latest) || !confirmed_cut(view, at)? { return Ok(None); }
    let predicate = witness.selection().predicate();
    // Only the authenticated, writer-bound series answer is reselected
    // over the whole manifest. A raw witness or live match
    // cannot use that admission.
    if asks_every_place(predicate.every_place(), answer.map(|answer| answer.query().is_all_place_series())) {
        return Ok(None);
    }
    let table = predicate.table.table_ref();
    let read = WitnessRead { view, definitions, witness, scope, use_as, answer, at, latest, predicate, table };
    read.judge()
}

fn context_held(
    view: &View<'_>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_domain::scope::ScopeFilter, latest: u64,
) -> bool {
    let (meta, since) = (view.meta(), witness.cut().basis.position());
    let selected = witness.selection().table.table_ref();
    witness.check_context(view.cut.basis.database_id(), meta.incarnation_at(latest), scope).is_ok()
        && basis_held::is_held(since, latest, meta.raised_floor().map(|floor| floor.position), view.head.erases_named_from(|table| *table == selected).map(|named| named.0))
        && history_held(view, witness.cut())
}

/// Whether this writer still holds the history from `at` on.
fn history_held(view: &View<'_>, at: Cut) -> bool {
    rtdb_fold_persisted::read::within_floor(at, view.head.catalog().fold().read_floor()).is_ok()
        && view.meta().check_not_undone(at.basis.position()).is_ok()
        && rtdb_fold_persisted::index::require_read_owner(view.head, view.cut.basis).is_ok()
}

fn confirmed_cut(view: &View<'_>, at: Cut) -> Result<bool> {
    match view.exact(at.basis) {
        Err(error) if db_writer::needs_reads(&error) => Err(error),
        confirmed => Ok(confirmed.is_ok_and(|confirmed| confirmed == at)),
    }
}

type Changes = BTreeMap<u64, rtdb_index::section::IndexDelta>;
type JudgedChanges = BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)>;
type SectionKinds = BTreeMap<SectionKey, rtdb_index::projection::Kind>;
type ChangedPoints<'a> = Vec<(Vec<u8>, &'a [StoredEvent])>;
type SummaryRows = Vec<(rtdb_index::projection::VersionId, typed::Row)>;

struct WitnessRead<'a, 'v> {
    view: &'a View<'v>,
    definitions: &'a crate::typed::derive::DefinitionsMap,
    witness: &'a WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &'a rtdb_domain::scope::ScopeFilter,
    use_as: Use,
    answer: Option<&'a QueryReplay>,
    at: Cut,
    latest: u64,
    predicate: Predicate,
    table: TableRef,
}

struct SelectionBasis<'a> {
    defined: &'a Defined,
    generation: u64,
    access: RowAccess,
    label: Option<&'a str>,
    sections: SectionKinds,
    total: Option<rtdb_query::sections::total_basis::TotalBasis<'a>>,
}

impl SelectionBasis<'_> {
    fn carries_at(&self, place: &[u8]) -> bool { self.total.as_ref().is_some_and(|total| total.carries_at(place)) }
}

/// The places that a witness read.
enum AdmittedPlaces<'a> {
    /// The registry can have granted no place at all. Such a read took no row, and no row of the table can end it.
    Known(Option<Cow<'a, Predicate>>),
    /// The footprint does not tell them.
    Unknown,
}

fn stale(conflict: Version) -> Result<Option<WitnessPart>> {
    Ok(Some(WitnessPart {
        commits: BTreeMap::new(), first_change: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: Some(conflict),
    }))
}

impl WitnessRead<'_, '_> {
    fn named(&self, causes: &[Option<u64>]) -> Version {
        let guard = self.use_as == Use::Unchanged;
        Version(witness_step::named_at(guard, live_verdict::cause(causes, self.latest), self.latest))
    }

    fn judge(&self) -> Result<Option<WitnessPart>> {
        let causes = self.definition_causes()?;
        if !causes.is_empty() { return self.judge_redefined(causes); }
        let Some(defined) = self.definitions.get(&self.predicate.table) else { return stale(Version(self.latest)); };
        self.read_selection(defined, standing_generation(self.view, &self.table), self.view.meta().visibility(&self.table), causes)
    }

    /// Where the selected table was defined again since the witness.
    fn definition_causes(&self) -> Result<Vec<Option<u64>>> {
        let definition_id = self.view.reads.binary_iid(cells::definitions_table_ref(), &cells::definition_id(&self.predicate.table))?;
        let mut causes = definition_changes(self.view, definition_id, self.at)?;
        causes.extend(self.view.meta().defined_after(&self.table, self.at.basis.version()).map(|version| Some(version.0)));
        Ok(causes)
    }

    /// A table that was defined again is read under the definition of the witness, for the commits before the new one.
    fn judge_redefined(&self, causes: Vec<Option<u64>>) -> Result<Option<WitnessPart>> {
        if self.use_as == Use::Unchanged { return stale(Version(self.latest)); }
        let before = definitions_at(self.view, self.at)?;
        let read = before.get(&self.predicate.table).zip(self.view.meta().definition_at_version(&self.table, self.at.basis.version()));
        let Some((defined, definition)) = read else { return stale(self.named(&causes)); };
        self.read_selection(defined, definition.generation, definition.visibility.as_ref(), causes)
    }

    fn read_selection(
        &self, defined: &Defined, generation: u64, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>,
        causes: Vec<Option<u64>>,
    ) -> Result<Option<WitnessPart>> {
        let sections: SectionKinds = rtdb_typed_index::index_projection::section_keys(&defined.def, generation)
            .map(|(_, projection, key)| (key, projection.kind)).collect();
        if self.missing_section(&sections) { return stale(self.named(&causes)); }
        let (access, label) = (self.scope.access(), visibility.map(|visibility| visibility.column.as_str()));
        let AdmittedPlaces::Known(admitted_places) = self.admitted_places() else { return Ok(None); };
        let total = rtdb_query::sections::total_basis::TotalBasis::of_witness(self.witness, &self.predicate, &defined.def, generation, access, label);
        let basis = SelectionBasis { defined, generation, access, label, sections, total };
        self.read_rows(&basis, visibility, admitted_places.as_deref(), causes)
    }

    fn admitted_places(&self) -> AdmittedPlaces<'_> {
        match self.witness.footprint().read_places(&self.table) {
            ReadPlaces::Selected => AdmittedPlaces::Known(Some(Cow::Borrowed(&self.predicate))),
            ReadPlaces::Captured(places) => AdmittedPlaces::Known(self.predicate.at(places).map(Cow::Owned)),
            ReadPlaces::Unknown => AdmittedPlaces::Unknown,
        }
    }

    /// Reads the changed rows at the admitted places, unless a mask or an erase already ends the witness.
    fn read_rows(
        &self, basis: &SelectionBasis<'_>, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>,
        admitted_places: Option<&Predicate>, mut causes: Vec<Option<u64>>,
    ) -> Result<Option<WitnessPart>> {
        if self.mask_ends(admitted_places, &mut causes) { return stale(self.named(&causes)); }
        let histories = self.changed_histories(admitted_places, visibility, &mut causes)?;
        if guard_ends(self.use_as == Use::Unchanged, !causes.is_empty()) { return stale(Version(self.latest)); }
        self.judge_rows(basis, admitted_places, histories, causes)
    }

    fn missing_section(&self, sections: &SectionKinds) -> bool {
        self.witness.footprint().sections().filter(|key| key.table == self.table).any(|key| !sections.contains_key(key))
    }

    fn mask_ends(&self, admitted_places: Option<&Predicate>, causes: &mut Vec<Option<u64>>) -> bool {
        let (view, table, at, guard) = (self.view, &self.table, self.at, self.use_as == Use::Unchanged);
        let snapshot = view.head.snapshot();
        let erasures = snapshot.lineage_erasures();
        if let Some(admitted_places) = admitted_places {
            causes.extend(inherited_erases(view, table, admitted_places, at.basis.version()));
            let unresolved = erasures.has_unresolved() && !rtdb_fold_persisted::erasure::unit_mask_columns(erasures, table).is_empty();
            return witness_step::ends_now(unresolved, guard, !causes.is_empty());
        }
        false
    }

    fn changed_histories(
        &self, admitted_places: Option<&Predicate>, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>,
        causes: &mut Vec<Option<u64>>,
    ) -> Result<ChangedPoints<'_>> {
        let (view, predicate, table, at, scope) = (self.view, &self.predicate, &self.table, self.at, self.scope);
        let since = at.basis.position();
        let keys = match admitted_places {
            Some(admitted_places) => changed_rows(view, &predicate.table, admitted_places, Version(since))?,
            None => BTreeSet::new(),
        };
        let histories = changed_points(view, &self.table, keys, at.basis.version())?;
        causes.extend(history_erases(view, table, histories.iter().map(|(key, _)| key.as_slice()), at, scope, visibility)?);
        Ok(histories)
    }

    fn judge_rows(
        &self, basis: &SelectionBasis<'_>, admitted_places: Option<&Predicate>, histories: ChangedPoints<'_>,
        causes: Vec<Option<u64>>,
    ) -> Result<Option<WitnessPart>> {
        let footprint = self.witness.footprint();
        if witness_w50_step::reads_images(footprint.is_place_selection(), footprint.row_scope().is_some()) {
            if let Some(first) = self.first_place_change(basis, &histories) { return self.ended_at(first, causes); }
            return self.judge_commits(basis, admitted_places, BTreeMap::new(), causes);
        }
        // The commits from the cause on are not judged: their rows can follow another definition.
        let commits = self.signed_changes(basis, histories, changed_at(!causes.is_empty(), self.named(&causes).0))?;
        self.judge_commits(basis, admitted_places, commits, causes)
    }

    /// The part of a witness whose named place first changed at `first`.
    fn ended_at(&self, first: u64, mut causes: Vec<Option<u64>>) -> Result<Option<WitnessPart>> {
        causes.push(Some(first));
        stale(self.named(&causes))
    }

    fn judge_commits(
        &self, basis: &SelectionBasis<'_>, admitted_places: Option<&Predicate>, mut commits: Changes, mut causes: Vec<Option<u64>>,
    ) -> Result<Option<WitnessPart>> {
        let kept_commits = self.kept_changes(basis, &commits);
        if self.merge_memberships(&mut commits, &mut causes)? { return stale(Version(self.latest)); }
        let commits = self.mark_members(commits);
        let router = self.router_change(&basis.sections, admitted_places)?;
        let (epoch, corpus_expiry) = self.epoch_change();
        let (expiry, summary_slices, summary_kept) = self.expiry_evidence(basis, admitted_places, &commits, causes.is_empty())?;
        let conflict = changed_at(!causes.is_empty(), self.named(&causes).0).map(Version);
        Ok(Some(WitnessPart {
            commits, first_change: earliest(router, epoch), expiry: earlier(expiry, corpus_expiry), summary_slices, summary_kept,
            kept_commits, conflict,
        }))
    }

    fn first_place_change(&self, basis: &SelectionBasis<'_>, histories: &ChangedPoints<'_>) -> Option<u64> {
        let since = self.at.basis.position();
        let unplaced = witness_step::unplaced_at(self.latest, since);
        let reads = |event: &StoredEvent| is_put(event) && basis.access.is_allowed();
        let images: Vec<_> = histories.iter().filter(|(key, _)| rtdb_storage_encoding::row_key::split_key(key).is_some())
            .flat_map(|(_, events)| row_images(
                &unmasked_generation(self.view, &self.table, basis.generation, events), self.at, unplaced, self.predicate.valid, reads,
            )).collect();
        first_woken(&images, since)
    }

    fn signed_changes(&self, basis: &SelectionBasis<'_>, histories: ChangedPoints<'_>, until: Option<u64>) -> Result<Changes> {
        let (defined, generation) = (basis.defined, basis.generation);
        let histories: Vec<_> = histories.into_iter().flat_map(|(_, events)| rows::retained_generation(self.view, &self.table, generation, events))
            .filter(|event| witness_step::is_judged(event_version(event), until)).collect();
        let folded_group = self.folded_group(&basis.sections);
        let deadlines = Self::deadlines(&histories, folded_group.is_some())?;
        let mut commits = crate::typed::derive::witness_commits(
            defined, generation, histories, self.at, self.judged_times(), basis.access, basis.label, self.witness.footprint(),
        )?;
        if let Some(section) = folded_group {
            Self::add_transfers(section, &mut commits, |entry| self.transfer(basis, section, &deadlines, entry));
        }
        Ok(commits)
    }

    /// The valid times that the commits are judged at. An aggregate page is judged at every one.
    fn judged_times(&self) -> Option<rtdb_read::filter::ValidSelect> {
        if self.answer.is_some_and(QueryReplay::is_aggregate_page) { None } else { Some(self.predicate.valid) }
    }

    /// The summary that a live witness keeps.
    fn live_summary(&self) -> Option<&SectionKey> {
        if self.use_as == Use::Live { self.witness.footprint().summary_section() } else { None }
    }

    fn folded_group(&self, sections: &SectionKinds) -> Option<&SectionKey> {
        self.live_summary().filter(|section| {
            matches!(sections.get(*section), Some(rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::ExpiryFoldedTotal { .. })))
                && !rtdb_index::projection::Projection::is_expiry_folded_count(&section.identity)
        })
    }

    fn deadlines(
        histories: &[Cow<'_, StoredEvent>], folded: bool,
    ) -> Result<BTreeMap<rtdb_index::projection::VersionId, i64>> {
        let mut deadlines = BTreeMap::new();
        if folded {
            for event in histories {
                let StoredOperation::Put(stored) = &event.operation else { continue; };
                if let Some(deadline) = cells::expiry(stored)? {
                    deadlines.insert(rtdb_fold_persisted::index::derive::version_of(event), deadline);
                }
            }
        }
        Ok(deadlines)
    }

    /// Adds each carry that `transfer` finds beside the entry of the summary `section` that it moves.
    fn add_transfers(section: &SectionKey, commits: &mut Changes, transfer: impl Fn(&SignedEntry) -> Option<SignedEntry>) {
        for entries in commits.values_mut().filter_map(|writes| writes.get_mut(section)) {
            let carried: Vec<_> = entries.iter().filter_map(&transfer).collect();
            entries.extend(carried);
        }
    }

    fn transfer(
        &self, basis: &SelectionBasis<'_>, section: &SectionKey,
        deadlines: &BTreeMap<rtdb_index::projection::VersionId, i64>, entry: &SignedEntry,
    ) -> Option<SignedEntry> {
        if entry.sign != rtdb_index::section::Sign::Minus { return None; }
        let deadline = *deadlines.get(&entry.version)?;
        let (place, _) = split_ordered_component(&entry.key)?;
        if !basis.carries_at(&place) { return None; }
        let identity = rtdb_index::kept_total::KeptEvent {
            database: self.view.cut.basis.database_id(), ended_at: entry.at, owner: 0,
            table: section.table.clone(), generation: basis.generation, projection: section.identity, place,
            version: entry.version, deadline: Some(deadline),
        };
        if self.view.meta().kept_event_admitted_at(&identity) != Some((Timestamp(entry.time), entry.at)) { return None; }
        Some(SignedEntry { sign: rtdb_index::section::Sign::Plus, ..entry.clone() })
    }

    fn kept_changes(&self, basis: &SelectionBasis<'_>, commits: &Changes) -> BTreeMap<u64, Vec<KeptSummaryCount>> {
        if self.use_as != Use::Live { return BTreeMap::new(); }
        commits.iter().map(|(&position, writes)| (position, self.kept_counts(basis, writes))).filter(|(_, kept)| !kept.is_empty()).collect()
    }

    fn kept_counts(&self, basis: &SelectionBasis<'_>, writes: &rtdb_index::section::IndexDelta) -> Vec<KeptSummaryCount> {
        self.witness.footprint().kept_counts(writes, self.predicate.valid.section_window(), |section, place, time, version| {
            if !basis.carries_at(place) { return None; }
            self.view.meta().kept_count_at(section, place, (time, version))
        })
    }

    fn merge_memberships(&self, commits: &mut Changes, causes: &mut Vec<Option<u64>>) -> Result<bool> {
        for (table, memberships) in self.registries() {
            let (changes, ended) = membership_commits(self.view, self.definitions, self.witness, table, &memberships, self.scope)?;
            if guard_ends(self.use_as == Use::Unchanged, !ended.is_empty()) { return Ok(true); }
            causes.extend(ended);
            for (position, writes) in changes { commits.entry(position).or_default().extend(writes); }
        }
        Ok(false)
    }

    /// The memberships of the witness, by the registry that holds them.
    fn registries(&self) -> BTreeMap<&TableRef, Vec<&rtdb_index_witness::witness::MembershipRange>> {
        let mut registries = BTreeMap::<_, Vec<_>>::new();
        for membership in self.witness.footprint().memberships() {
            registries.entry(&membership.section.table).or_default().push(membership);
        }
        registries
    }

    fn mark_members(&self, commits: Changes) -> JudgedChanges {
        let (predicate, witness) = (&self.predicate, self.witness);
        let commits: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)> = commits.into_iter().map(|(position, writes)| {
            // An entry says that the selection takes its row. A row at a named place is judged by its images above.
            let asked = Asked { selected: true, timed: false, grows: predicate.grows() };
            let new_member = writes.values().flatten().any(|entry| {
                split_ordered_component(&entry.key).is_some_and(|(place, _)| touches(&witness.footprint().parts_at(&place), asked))
            });
            (position, (writes, new_member))
        }).collect();
        commits
    }

    fn router_change(&self, sections: &SectionKinds, admitted_places: Option<&Predicate>) -> Result<Option<Version>> {
        let snapshot = self.view.head.snapshot();
        let lifecycle = rtdb_index::generation::router_generations_table();
        let learned = self.learned_routers(sections);
        let Some(admitted_places) = admitted_places else { return Ok(None); };
        match witness_w50_step::router_evidence(
            !learned.is_empty(), snapshot.contains_table(&lifecycle), snapshot.lineage_erasures().has_unresolved(),
        ) {
            witness_w50_step::RouterEvidence::Unrouted => Ok(None),
            witness_w50_step::RouterEvidence::Unresolved => Ok(Some(self.judged_head())),
            witness_w50_step::RouterEvidence::Rows => self.router_rows(&lifecycle, &learned, admitted_places),
        }
    }

    fn learned_routers(&self, sections: &SectionKinds) -> BTreeSet<&SectionKey> {
        self.witness.footprint().router_sections()
            .filter(|key| matches!(sections.get(*key), Some(rtdb_index::projection::Kind::Vector { .. })))
            .collect()
    }

    /// The judged head, and never a version before the witness.
    fn judged_head(&self) -> Version { Version(self.latest.max(self.at.basis.position())) }

    fn router_rows(&self, lifecycle: &TableRef, learned: &BTreeSet<&SectionKey>, admitted_places: &Predicate) -> Result<Option<Version>> {
        let (view, table, since, at) = (self.view, &self.table, self.at.basis.position(), self.at);
        let (lo, hi) = rtdb_fold_persisted::router_rows::generation_bounds(table)?;
        let transition = if view.head.may_have_written_since(lifecycle, Version(since)) {
            let rows = view.reads.range(lifecycle, &lo, &hi)?;
            first_router_change(rows.iter().flat_map(|(_, events)| events), learned, admitted_places, at)?
        } else {
            None
        };
        // A model row holds the whole router, so it is read only where one was written since the witness.
        let models = rtdb_index::generation::router_models_table();
        let calibration = if view.head.may_have_written_since(&models, Version(since)) {
            let rows = view.reads.range(&models, &lo, &hi)?;
            first_calibration(rows.iter().flat_map(|(_, events)| events), learned, admitted_places, at)?
        } else {
            None
        };
        Ok(transition.into_iter().chain(calibration).min())
    }

    fn epoch_change(&self) -> (Option<Version>, Option<Timestamp>) {
        let (meta, since, through) = (self.view.meta(), self.at.basis.version(), self.judged_head());
        let mut corpus_expiry = None;
        let epoch = self.witness.footprint().matcher(self.use_as).first_epoch_change(|section, place, selected| {
            if !self.reads_epochs(&section.table) { return Some(through); }
            let Some(epochs) = meta.text_epochs(section, place) else { return Some(through); };
            corpus_expiry = earlier(corpus_expiry, epochs.earliest_expiry(selected, Version(self.latest)).map(Timestamp));
            epochs.first_change(selected, since, through)
        });
        (epoch, corpus_expiry)
    }

    /// Whether the text epochs of `table` count every row that is still readable.
    fn reads_epochs(&self, table: &TableRef) -> bool {
        let erasures = self.view.head.snapshot().lineage_erasures();
        let masked = !rtdb_fold_persisted::erasure::unit_mask_columns(erasures, table).is_empty();
        witness_w50_step::epochs_count(self.view.meta().admits_text_statistics(table, erasures), erasures.has_inherited_unit_masks(), masked)
    }

    fn expiry_evidence(
        &self, basis: &SelectionBasis<'_>, admitted_places: Option<&Predicate>, commits: &JudgedChanges, unchanged: bool,
    ) -> Result<(Option<Timestamp>, Vec<SignedEntry>, Vec<KeptSummaryCount>)> {
        let (mut summary_slices, mut summary_kept) = (Vec::new(), Vec::new());
        let expiry = if let Some(section) = self.live_summary() {
            self.summary_expiry(basis, admitted_places, section, &mut summary_slices, &mut summary_kept)?
        } else if let Some(time) = self.witness.footprint().total_time() {
            time.recheck_at
        } else {
            self.row_expiry(basis, admitted_places, commits, unchanged)?
        };
        Ok((expiry, summary_slices, summary_kept))
    }

    /// The first end of a row that the answer depends on, while nothing else ended the witness.
    fn row_expiry(
        &self, basis: &SelectionBasis<'_>, admitted_places: Option<&Predicate>, commits: &JudgedChanges, unchanged: bool,
    ) -> Result<Option<Timestamp>> {
        let Some(admitted_places) = admitted_places else { return Ok(None); };
        if !witness_w50_step::judges_ends(basis.defined.def.expires, unchanged) { return Ok(None); }
        self.first_expiry(basis, admitted_places, commits)
    }

    fn summary_expiry(
        &self, basis: &SelectionBasis<'_>, admitted_places: Option<&Predicate>, section: &SectionKey,
        summary_slices: &mut Vec<SignedEntry>, summary_kept: &mut Vec<KeptSummaryCount>,
    ) -> Result<Option<Timestamp>> {
        let Some(admitted_places) = admitted_places else { return Ok(None); };
        let mut targets = rtdb_typed_index::index_projection::index_targets(basis.defined, basis.generation, self.at.system_time.0);
        let Some(target) = targets.find(|target| target.key == *section) else { return Ok(None); };
        self.add_summary_slices(basis, admitted_places, &target, summary_slices)?;
        if self.moving_summary() { self.collect_kept(basis, section, summary_kept); }
        Ok(self.grouped_recheck(rtdb_typed_index::index_projection::groups_kept_erasures(&target.projection)))
    }

    fn add_summary_slices(
        &self, basis: &SelectionBasis<'_>, admitted_places: &Predicate,
        target: &rtdb_index::derive::IndexTarget<'_, typed::ColumnDef>, summary_slices: &mut Vec<SignedEntry>,
    ) -> Result<()> {
        let live_at = self.witness.footprint().summary_frame(&target.key, self.at).live_at;
        let rows = self.summary_rows(basis, admitted_places, self.moving_summary(), live_at)?;
        if !basis.access.is_allowed() { return Ok(()); }
        for (version, row) in rows {
            rtdb_typed_index::index_projection::summary_slice(target, row, version, self.at, summary_slices);
        }
        Ok(())
    }

    /// A grouped total over a moving valid time is checked again at the end that it recorded.
    fn grouped_recheck(&self, kept: bool) -> Option<Timestamp> {
        if !witness_w50_step::recheck_group(self.moving_summary(), kept) { return None; }
        self.witness.footprint().total_time().and_then(|time| time.recheck_at)
    }

    fn moving_summary(&self) -> bool {
        self.witness.footprint().total_time().is_some_and(|time| time.frame.moving_valid_time)
    }

    fn summary_rows(&self, basis: &SelectionBasis<'_>, admitted_places: &Predicate, moving: bool, live_at: Timestamp) -> Result<SummaryRows> {
        match clock_rows(moving, basis.defined.def.expires) {
            ClockRows::Stood => self.stood_rows(basis),
            ClockRows::Ending => expiring_rows(self.view, basis.defined, admitted_places, Some(self.at), live_at),
            ClockRows::Nothing => Ok(Vec::new()),
        }
    }

    /// The rows as the witness saw them, and not as they stand now.
    fn stood_rows(&self, basis: &SelectionBasis<'_>) -> Result<SummaryRows> {
        let (view, at, table, defined) = (self.view, self.at, &self.table, basis.defined);
        let mut rows = Vec::new();
        let places: BTreeSet<_> = self.witness.footprint().summary_places().collect();
        let stood = places.iter().map(|place| rows_since(view, table, &rtdb_query::sections::index_seek::place_rows(place), at.basis.version()));
        for (id, events) in all_read(stood)?.into_iter().flatten() {
            let history = unmasked_generation(view, table, basis.generation, events);
            rows.extend(cells::visible_versions(defined, &id, history.iter().map(Cow::as_ref).filter(|event| !event_after(event, at)), |_| true)?
                .into_iter().map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
        }
        Ok(rows)
    }

    fn collect_kept(&self, basis: &SelectionBasis<'_>, section: &SectionKey, summary_kept: &mut Vec<KeptSummaryCount>) {
        let (meta, through) = (self.view.meta(), (self.at.system_time, self.at.basis.position()));
        let places: BTreeSet<_> = self.witness.footprint().summary_places().collect();
        for place in places.iter().filter(|place| basis.carries_at(place)) {
            for (time, count) in meta.kept_count_timeline(section, place, through) {
                summary_kept.push(KeptSummaryCount::new(place, time, count));
            }
        }
    }

    fn first_expiry(&self, basis: &SelectionBasis<'_>, admitted_places: &Predicate, commits: &JudgedChanges) -> Result<Option<Timestamp>> {
        let footprint = self.witness.footprint();
        // The rows of the head: one put since the read can end before every row that the read saw.
        let mut rows = expiring_rows(self.view, basis.defined, admitted_places, None, self.at.system_time)?;
        rows.retain(|(_, row)| self.predicate.valid.admits(&row.valid) && basis.access.is_allowed());
        rows.sort_by_key(|(_, row)| row.expires);
        // One matcher asks for the rows in the order of their ends, so it also finds when several of them together leave
        // the bounds.
        let mut matcher = footprint.matcher(self.use_as);
        commits.values().map(|(writes, _)| matcher.commit(writes, |_, _| true)).for_each(drop);
        Ok(rows.into_iter().find_map(|(_, row)| {
            rtdb_query::witness_expiry::ends_answer(footprint, &mut matcher, basis.defined, basis.generation, row, self.latest)
        }))
    }
}

/// The positions at which the definition of a typed table, at `definition` in the registry, changed after `since`.
fn definition_changes(view: &View<'_>, definition: rtdb_storage_encoding::id::Iid, since: Cut) -> Result<Vec<Option<u64>>> {
    Ok(view.reads.point(cells::definitions_table_ref(), definition)?.iter().filter(|event| event_after(event, since)).map(event_version).collect())
}

pub(super) fn ledger_erase_after(
    meta: &rtdb_fold_persisted::history::DbHead, issuer: [u8; 16], position: u64, since: Version,
) -> bool {
    crate::claim_step::entry_after(since.0, erase_position(meta, issuer, position))
}

/// A ledger erase can take effect without an entry in the local row change index. It touches the rows `selection` pins,
/// else its explicit places, or the whole table.
pub(super) fn inherited_erase_since(view: &View<'_>, table: &TableRef, selection: &Predicate, since: Version) -> bool {
    !inherited_erases(view, table, selection, since).is_empty()
}

/// Where each such erase after `since` lies on this history, `None` for one that this history has not reflected yet. An
/// entry whose rows the masks left in the ledger counts, whatever it named.
fn inherited_erases(view: &View<'_>, table: &TableRef, selection: &Predicate, since: Version) -> Vec<Option<u64>> {
    let meta = view.meta();
    match view.head.snapshot().lineage_erasures().named_rows(table, |left| is_inherited(meta, left.issuer, left.position, since)) {
        Err(left) => vec![erase_position(meta, left.issuer, left.position)],
        Ok(None) => Vec::new(),
        Ok(Some(rows)) => ReachedRows { pinned: pinned_rows(view, table, selection), places: named_cells(view, table, selection) }
            .boundaries(rows).filter(|boundary| is_inherited(meta, boundary.issuer, boundary.version.0, since))
            .map(|boundary| erase_position(meta, boundary.issuer, boundary.version.0)).collect(),
    }
}

/// Whether another history issued an erase, and this one took it after `since`.
fn is_inherited(meta: &rtdb_fold_persisted::history::DbHead, issuer: [u8; 16], position: u64, since: Version) -> bool {
    issuer != meta.head().basis.database_id() && ledger_erase_after(meta, issuer, position, since)
}

/// The rows that a selection can take, by what it pins and by the places that it names.
struct ReachedRows {
    pinned: Option<BTreeSet<rtdb_storage_encoding::id::Iid>>,
    places: Option<BTreeSet<rtdb_storage_encoding::id::Place>>,
}

impl ReachedRows {
    /// The ledger boundaries of the erased rows among these.
    fn boundaries<'r>(&self, rows: &'r BTreeMap<rtdb_storage_encoding::id::Iid, RowBoundaries>) -> impl Iterator<Item = &'r LedgerBoundary> {
        rows.iter().filter(|(iid, _)| self.contains(**iid)).flat_map(|(_, boundaries)| boundaries.iter())
    }

    fn contains(&self, iid: rtdb_storage_encoding::id::Iid) -> bool {
        witness_step::in_selection(
            self.pinned.as_ref().map(|pinned| pinned.contains(&iid)),
            self.places.as_ref().map(|places| places.contains(&rtdb_domain::cell::Cell::At(iid.cell()).place())),
        )
    }
}

/// Where the places that `selection` names lie. `None` where it names not all of them, or where another column places the rows.
fn named_cells(view: &View<'_>, table: &TableRef, selection: &Predicate) -> Option<BTreeSet<rtdb_storage_encoding::id::Place>> {
    let snapshot = view.head.snapshot();
    let class = snapshot.placement(table);
    let places = selection.closed_partitions().filter(|_| class.placed_by_key_place())?;
    Some(places.iter().map(|place| crate::typed::placer::place_in(snapshot.lineage_keys(), class, place)).collect())
}

/// The rows that `selection` pins. `None` where it pins none, or where the id of one cannot be read.
fn pinned_rows(view: &View<'_>, table: &TableRef, selection: &Predicate) -> Option<BTreeSet<rtdb_storage_encoding::id::Iid>> {
    selection.pinned_keys()?.iter().map(|key| view.reads.binary_iid(table, key)).collect::<Result<_>>().ok()
}

fn erase_position(meta: &rtdb_fold_persisted::history::DbHead, issuer: [u8; 16], position: u64) -> Option<u64> {
    meta.erase_on_history(issuer, position).map(|at| at.0)
}

/// The position of each erase after `since` that hid a version of the rows at `keys` from a reader who may hold it. An erase
/// of a row that the reader cannot have read is not told. An entry whose rows the masks left in the ledger is told, since it may
/// name one of these.
fn history_erases<'a>(
    view: &View<'_>, table: &TableRef, keys: impl Iterator<Item = &'a [u8]>, since: Cut, scope: &rtdb_domain::scope::ScopeFilter,
    visibility: Option<&rtdb_domain::scope::ScopeTagColumn>,
) -> Result<Vec<Option<u64>>> {
    let erasures = view.head.snapshot().lineage_erasures();
    let (meta, since) = (view.meta(), since.basis.version());
    let boundaries = match erasures.named_rows(table, |left| ledger_erase_after(meta, left.issuer, left.position, since)) {
        Ok(boundaries) => boundaries,
        Err(left) => return Ok(vec![erase_position(meta, left.issuer, left.position)]),
    };
    let masks = erasures.table(table);
    if boundaries.is_none() && masks.is_none() { return Ok(Vec::new()); }
    let mut told = ToldErases { view, scope, visibility, recorded: BTreeMap::new() };
    let mut erases = Vec::new();
    for key in keys {
        let iid = view.reads.binary_iid(table, key)?;
        let found = row_erases(meta, boundaries.and_then(|rows| rows.get(&iid)), masks, iid, since);
        told.tell(key, found, &mut erases)?;
    }
    Ok(erases)
}

/// The erases of one row after `since`. The ledger entries that name the row come before its masks.
fn row_erases(
    meta: &rtdb_fold_persisted::history::DbHead, boundaries: Option<&RowBoundaries>, masks: Option<&ErasedIids>,
    iid: rtdb_storage_encoding::id::Iid, since: Version,
) -> Vec<(Option<u64>, Option<u64>)> {
    match (boundaries, masks) {
        (Some(boundaries), _) => entry_erases(meta, boundaries, since),
        (None, Some(masks)) => mask_erases(masks, iid, since),
        (None, None) => Vec::new(),
    }
}

/// The erases of one row that ledger entries after `since` hold: where each lies on this history, and its commit where this
/// history issued it.
fn entry_erases(
    meta: &rtdb_fold_persisted::history::DbHead, boundaries: &RowBoundaries, since: Version,
) -> Vec<(Option<u64>, Option<u64>)> {
    let database = meta.head().basis.database_id();
    boundaries.iter().filter(|boundary| ledger_erase_after(meta, boundary.issuer, boundary.version.0, since)).map(|boundary| {
        let at = erase_position(meta, boundary.issuer, boundary.version.0);
        (at, witness_step::own_commit(boundary.issuer == database, at))
    }).collect()
}

/// The erases of one row after `since` that only the masks hold. Locally staged marks are already on this history and have no
/// ledger entry yet.
fn mask_erases(masks: &ErasedIids, iid: rtdb_storage_encoding::id::Iid, since: Version) -> Vec<(Option<u64>, Option<u64>)> {
    let whole = masks.mark(iid).map(|mark| mark.version);
    let exact = masks.versions_of(iid).map(|(_, at)| at);
    whole.into_iter().chain(exact).filter(|at| witness_step::is_later(*at, since.0)).map(|at| (Some(at), Some(at))).collect()
}

#[test]
fn only_the_selected_rows_masks_after_the_cut_are_told() {
    use rtdb_storage_encoding::id::Iid;
    let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
    let table = TableRef::new("app", "records");
    let row = Iid([2; 16]);
    for (iid, at) in [(Iid([1; 16]), 9), (row, 5), (row, 7), (Iid([3; 16]), 8)] {
        let version = EraseMark { time: Timestamp(10), version: 1, ordinal: at };
        masks.erase_version(&table, iid, version, (Timestamp(100), at));
    }
    let masks = masks.table(&table).unwrap();
    assert_eq!(mask_erases(masks, row, Version(5)), [(Some(7), Some(7))]);
    assert!(mask_erases(masks, row, Version(7)).is_empty());
}

/// Which erases a reader is told of, with the labels that each commit is known to have taken from readers.
struct ToldErases<'a, 'v> {
    view: &'a View<'v>,
    scope: &'a rtdb_domain::scope::ScopeFilter,
    visibility: Option<&'a rtdb_domain::scope::ScopeTagColumn>,
    recorded: BTreeMap<u64, Option<bool>>,
}

impl ToldErases<'_, '_> {
    /// Adds the position of each found erase of the row at `key` that the reader is told of.
    fn tell(&mut self, key: &[u8], found: Vec<(Option<u64>, Option<u64>)>, erases: &mut Vec<Option<u64>>) -> Result<()> {
        if found.is_empty() { return Ok(()); }
        let place = rtdb_storage_encoding::index_key::split_ordered_component_cow(key).map(|(place, _)| place);
        for (at, own) in found {
            if self.tells(place.as_deref(), own)? { erases.push(at); }
        }
        Ok(())
    }

    /// Whether the reader may hold a version at `place` that an erase hid. The commit `own` of an erase of this history names
    /// the labels that it took from readers. Another's erase names none here.
    fn tells(&mut self, place: Option<&[u8]>, own: Option<u64>) -> Result<bool> {
        let Some(place) = place else { return Ok(true) };
        if !self.scope.access().is_allowed() { return Ok(false); }
        Ok(true)
    }
}

/// The commits that changed the registry places of `memberships` since the witness's cut. Where the registry was defined again
/// or a row of it was erased, no commit is told and the positions of those changes are.
fn membership_commits(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    table: &TableRef, memberships: &[&rtdb_index_witness::witness::MembershipRange],
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<(BTreeMap<u64, rtdb_index::section::IndexDelta>, Vec<Option<u64>>)> {
    let (at, since) = (witness.cut(), witness.cut().basis.version());
    let (defined, generation) = match standing_registry(view, definitions, table, memberships, at)? {
        Ok(standing) => standing,
        Err(causes) => return Ok((BTreeMap::new(), causes)),
    };
    let predicate = registry_predicate(&defined.def.table, memberships);
    let mut erases = inherited_erases(view, table, &predicate, since);
    let mut keys = changed_rows(view, &predicate.table, &predicate, since)?;
    keys.retain(|key| rtdb_storage_encoding::row_key::split_key(key).is_some());
    let histories = changed_points(view, table, keys, since)?;
    let visibility = view.meta().visibility(table);
    erases.extend(history_erases(view, table, histories.iter().map(|(key, _)| key.as_slice()), at, scope, visibility)?);
    if !erases.is_empty() { return Ok((BTreeMap::new(), erases)); }
    let histories = histories.into_iter().flat_map(|(_, events)| rows::retained_events(view, table, events)).collect::<Vec<_>>();
    let label = visibility.map(|visibility| visibility.column.as_str());
    crate::typed::derive::witness_commits(defined, generation, histories, at, Some(predicate.valid), scope.access(), label, witness.footprint())
        .map(|commits| (commits, Vec::new()))
}

/// The definition and generation of a registry that still serves `memberships`, or the positions of what ended them.
fn standing_registry<'d>(
    view: &View<'_>, definitions: &'d crate::typed::derive::DefinitionsMap, table: &TableRef,
    memberships: &[&rtdb_index_witness::witness::MembershipRange], at: Cut,
) -> Result<std::result::Result<(&'d Defined, u64), Vec<Option<u64>>>> {
    let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(Err(vec![None])); };
    let definition_id = view.reads.binary_iid(cells::definitions_table_ref(), &cells::definition_id(&name))?;
    let redefined = definition_changes(view, definition_id, at)?;
    if !redefined.is_empty() { return Ok(Err(redefined)); }
    let Some(defined) = definitions.get(&name) else { return Ok(Err(vec![None])); };
    let generation = standing_generation(view, table);
    if !has_sections(defined, generation, memberships) { return Ok(Err(vec![None])); }
    Ok(Ok((defined, generation)))
}

/// Every row of the registry at the places of `memberships`.
fn registry_predicate(name: &TableName, memberships: &[&rtdb_index_witness::witness::MembershipRange]) -> Predicate {
    Predicate {
        table: name.clone(), partition_in: memberships.iter().map(|membership| membership.place.clone()).collect(),
        partition_prefixes: BTreeSet::new(), valid: rtdb_read::filter::ValidSelect::All, filter: None,
    }
}

/// The generation of the definition that `table` has now, zero for a table without one.
fn standing_generation(view: &View<'_>, table: &TableRef) -> u64 {
    view.meta().table(table).map_or(0, |current| current.generation)
}

/// Whether `defined` still has the section of each of `memberships`.
fn has_sections(
    defined: &Defined, generation: u64, memberships: &[&rtdb_index_witness::witness::MembershipRange],
) -> bool {
    let sections: BTreeSet<_> = rtdb_typed_index::index_projection::section_keys(&defined.def, generation).map(|(_, _, key)| key).collect();
    memberships.iter().all(|membership| sections.contains(&membership.section))
}

fn require_witness_through(parts: &[WitnessPart], witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, through: Version) -> Result<()> {
    if parts.is_empty() || witness.cut().basis.position() > through.0 {
        use rtdb_storage_encoding::read_token::TokenPayload;
        return Err(rtdb_storage_encoding::read_token::DerivedReadToken::invalid());
    }
    Ok(())
}

fn earlier(held: Option<Timestamp>, next: Option<Timestamp>) -> Option<Timestamp> {
    witness_step::earlier(held.map(|at| at.0), next.map(|at| at.0)).map(Timestamp)
}

fn earliest(held: Option<Version>, next: Option<Version>) -> Option<Version> {
    witness_w50_step::earliest(held.map(|at| at.0), next.map(|at| at.0)).map(Version)
}

fn merge_witness_parts(parts: Vec<WitnessPart>, through: Version) -> WitnessPart {
    // A single owner already supplies complete commits. Keep its buffers, applying the same cut to both maps.
    let parts = match <[WitnessPart; 1]>::try_from(parts) {
        Ok([mut part]) => {
            let change = witness_line::first_change(&[part.first_change.map(|at| at.0)], through.0);
            part.first_change = change.map(Version);
            part.commits.retain(|at, _| witness_line::is_judged(*at, change, through.0));
            part.kept_commits.retain(|at, _| witness_line::is_judged(*at, change, through.0));
            return part;
        }
        Err(parts) => parts,
    };
    // Either judge stops at the first unconditional change. Keep whole commits strictly before it,
    // including the corresponding kept counts. Apply the same boundary to every part.
    let changes: Vec<_> = parts.iter().map(|part| part.first_change.map(|at| at.0)).collect();
    let first_change = witness_line::first_change(&changes, through.0);
    let needed = |at: &u64| witness_line::is_judged(*at, first_change, through.0);
    let mut merged = WitnessPart {
        commits: BTreeMap::new(), first_change: first_change.map(Version), expiry: None, summary_slices: Vec::new(),
        summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: None,
    };
    for part in parts {
        merge_commits(&mut merged.commits, part.commits.into_iter().take_while(|(position, _)| needed(position)));
        merge_kept(&mut merged.kept_commits, part.kept_commits.into_iter().take_while(|(at, _)| needed(at)));
        merged.expiry = earlier(merged.expiry, part.expiry);
        merged.summary_slices.extend(part.summary_slices);
        merged.summary_kept.extend(part.summary_kept);
        merged.conflict = earliest(merged.conflict, part.conflict);
    }
    merged
}

fn merge_commits(merged: &mut JudgedChanges, commits: impl Iterator<Item = (u64, (rtdb_index::section::IndexDelta, bool))>) {
    for (position, (writes, new_member)) in commits {
        let slot = merged.entry(position).or_default();
        for (key, entries) in writes { slot.0.entry(key).or_default().extend(entries); }
        slot.1 |= new_member;
    }
}

fn merge_kept(merged: &mut BTreeMap<u64, Vec<KeptSummaryCount>>, kept: impl Iterator<Item = (u64, Vec<KeptSummaryCount>)>) {
    for (position, counts) in kept { merged.entry(position).or_default().extend(counts); }
}

#[test]
fn one_owner_keeps_its_buffers_and_stops_both_histories_at_the_same_commit() {
    let counts = || vec![KeptSummaryCount::new(b"here", Timestamp(40), 2)];
    for (through, expected) in [(4, None), (5, Some(Version(5))), (6, Some(Version(5)))] {
        let part = WitnessPart {
            commits: [4, 5, 6].map(|at| (at, (BTreeMap::new(), true))).into(),
            first_change: Some(Version(5)), expiry: Some(Timestamp(70)), summary_slices: Vec::new(),
            summary_kept: counts(), kept_commits: [4, 5, 6].map(|at| (at, counts())).into(),
            conflict: Some(Version(8)),
        };
        let initial = part.summary_kept.as_ptr();
        let first = part.kept_commits.get(&4).unwrap().as_ptr();
        let merged = merge_witness_parts(vec![part], Version(through));
        assert_eq!(merged.first_change, expected);
        assert_eq!(merged.commits.keys().copied().collect::<Vec<_>>(), [4]);
        assert_eq!(merged.kept_commits.keys().copied().collect::<Vec<_>>(), [4]);
        assert_eq!(merged.summary_kept.as_ptr(), initial);
        assert_eq!(merged.kept_commits.get(&4).unwrap().as_ptr(), first);
        assert_eq!(merged.conflict, Some(Version(8)));
        assert_eq!(merged.expiry, Some(Timestamp(70)));
    }
}

/// The first conflict of a witnessed guard at its ordered predecessor.
/// The caller checks the cut and collects each part in unchanged mode under the effective read scope.
pub(super) fn judge_unchanged_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version,
) -> Result<Option<Version>> {
    require_witness_through(&parts, witness, through)?;
    let WitnessPart { commits, first_change, conflict, .. } = merge_witness_parts(parts, through);
    Ok(conflict.or_else(|| first_recheck(witness, Use::Unchanged, commits).or(first_change)))
}

/// Folds the observations at one retained cut into the live witness's next verdict.
/// All signs of one version are compared together, including changes in different parts.
pub(super) fn judge_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version, now: Timestamp,
) -> Result<rtdb_tx_contract::premises::LiveWitness> {
    require_witness_through(&parts, witness, through)?;
    let WitnessPart { commits, first_change, expiry, summary_slices, summary_kept, kept_commits, conflict } = merge_witness_parts(parts, through);
    let footprint = witness.footprint();
    let clock = footprint.summary_clock(witness.cut(), witness.selection().valid.section_window(), summary_slices, summary_kept);
    let (change, lapsed, due) = match clock {
        Some(clock) => judge_summary(witness, clock, commits, kept_commits, first_change, now),
        None => (first_recheck(witness, Use::Live, commits).or(first_change), false, None),
    };
    Ok(told_live(live_verdict::judged(observed(conflict, change, lapsed, expiry, due), now.0, through.0)))
}

/// Runs the clock of a summary over its commits and up to `now`: the first change, whether time alone ended it, and when it
/// is due again.
fn judge_summary(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, mut clock: rtdb_index_witness::witness::SummaryClock,
    commits: JudgedChanges, mut kept: BTreeMap<u64, Vec<KeptSummaryCount>>, first_change: Option<Version>, now: Timestamp,
) -> (Option<Version>, bool, Option<Timestamp>) {
    let mut matcher = witness.footprint().matcher(Use::Live);
    let recheck = commits.into_iter().find_map(|(position, (writes, new_member))| {
        let time = Timestamp(writes.values().flatten().next()?.time);
        let counts = std::mem::take(kept.entry(position).or_default());
        (new_member || clock.commit(time, writes, counts, &mut matcher) == Matched::Recheck).then_some(Version(position))
    });
    let change = recheck.or(first_change);
    let lapsed = change.is_none() && clock.advance(now, &mut matcher) == Matched::Recheck;
    (change, lapsed, clock.next())
}

fn observed(
    conflict: Option<Version>, change: Option<Version>, lapsed: bool, expiry: Option<Timestamp>, due: Option<Timestamp>,
) -> Observed {
    Observed {
        conflict: conflict.map(|at| at.0), change: change.map(|at| at.0), lapsed,
        expiry: expiry.map(|at| at.0), due: due.map(|at| at.0),
    }
}

fn told_live(verdict: Verdict) -> rtdb_tx_contract::premises::LiveWitness {
    match verdict {
        Verdict::Invalidated(at) => rtdb_tx_contract::premises::LiveWitness::Invalidated { at: Version(at) },
        Verdict::Stable(expiry) => rtdb_tx_contract::premises::LiveWitness::Stable { expiry: expiry.map(Timestamp) },
    }
}

/// Evaluate an already redeemed live witness at one held head, using the
/// same authorized, ordered evidence as a searching mutation.
pub async fn live_witness(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_domain::scope::ScopeFilter, now: Timestamp,
) -> Result<rtdb_tx_contract::premises::LiveWitness> {
    let mut admission = rtdb_catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::new(), |set| {
        super::receipts::lookup_view(set, head, |view| {
            witness_part_at(view, &definitions_arc(view)?, witness, scope, Use::Live, None)
        })
    }).await?;
    let Some(part) = part else {
        use rtdb_storage_encoding::read_token::TokenPayload;
        return Err(rtdb_storage_encoding::read_token::DerivedReadToken::invalid());
    };
    judge_witness_parts(witness, vec![part], head.cut().frontier(head.applied_version()), now)
}

/// An activation, taint or retirement can change the ranking without writing a signed row in the selected table.
pub(super) fn first_router_change<'a>(
    events: impl Iterator<Item = &'a StoredEvent>, learned: &BTreeSet<&SectionKey>, predicate: &Predicate, at: Cut,
) -> Result<Option<Version>> {
    let mut first = None;
    for event in events.filter(|event| event_after(event, at)) {
        let changed = router_transition(event, learned, predicate)?.filter(|version| *version > at.basis.version());
        first = earliest(first, changed);
    }
    Ok(first)
}

/// Where a lifecycle row changes which router serves one of the `learned` sections.
fn router_transition(event: &StoredEvent, learned: &BTreeSet<&SectionKey>, predicate: &Predicate) -> Result<Option<Version>> {
    let StoredOperation::Put(cells) = &event.operation else { return Ok(None); };
    let generation = rtdb_fold_persisted::router_rows::decode_generation(cells)?;
    if !routes(&generation.id().scope, learned, predicate) { return Ok(None); }
    Ok(rtdb_fold_persisted::router_rows::generation_transition(&generation))
}

/// A calibration changes how many cells an approximate read opens, so its hits can change while no row of the table and no
/// lifecycle row is written.
pub(super) fn first_calibration<'a>(
    events: impl Iterator<Item = &'a StoredEvent>, learned: &BTreeSet<&SectionKey>, predicate: &Predicate, at: Cut,
) -> Result<Option<Version>> {
    let mut first = None;
    for event in events.filter(|event| event_after(event, at)) {
        if calibrates(event, learned, predicate)? {
            let version = witness_step::commit_at(event_version(event), at.basis.position());
            first = earliest(first, Some(Version(version)));
        }
    }
    Ok(first)
}

/// Whether a model row calibrates a router that serves one of the `learned` sections.
fn calibrates(event: &StoredEvent, learned: &BTreeSet<&SectionKey>, predicate: &Predicate) -> Result<bool> {
    let StoredOperation::Put(cells) = &event.operation else { return Ok(false); };
    let scope = rtdb_fold_persisted::router_rows::calibrated_scope(cells)?;
    Ok(scope.is_some_and(|scope| routes(&scope, learned, predicate)))
}

/// Whether a router of `scope` serves one of the `learned` sections at a place this evaluation reads.
fn routes(
    scope: &rtdb_index::generation::RouterScope, learned: &BTreeSet<&SectionKey>, predicate: &Predicate,
) -> bool {
    predicate.admits_place(&scope.place) && learned.iter().any(|section| {
        section.table == scope.table && section.identity == scope.projection && section.generation == scope.table_generation
    })
}
