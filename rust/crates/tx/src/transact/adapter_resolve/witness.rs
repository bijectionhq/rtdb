//! Projects and judges witness evidence at the transaction cut.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_w50_step;

use super::*;
use super::{basis_held, live_verdict::{self, Observed, Verdict}, witness_line};
use rtdb_index_witness::{touch::{Asked, touches}, witness::{KeptCount as KeptSummaryCount, ReadPlaces}};
use rtdb_typed_model::{changes::{may_hold_erased, prior_images}, model::ValidTime};
use rtdb_typed_engine::judge::woken::{self, first_woken};
use rtdb_fold_core::erasure::{ErasedIids, RowBoundaries};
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
    events: &[Cow<'_, StoredEvent>], at: Cut, unplaced: u64, valid: rtdb_typed_model::filter::ValidSelect, reads: impl Fn(&StoredEvent) -> bool,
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
    valid: rtdb_typed_model::filter::ValidSelect, reads: &impl Fn(&StoredEvent) -> bool,
) {
    let mut push = |shown: ValidTime, version: &StoredEvent| images.push(woken::Image {
        at: commit, asked: valid.admits(&shown), read: reads(version),
    });
    let edit = if is_erase(event) { ValidTime::ALWAYS } else { slice(event.valid_time) };
    if is_put(event) { push(edit, event); }
    let standing = rest.iter().take_while(|version| !is_erase(version))
        .map(|version| (slice(version.valid_time), is_put(version).then_some(version)));
    for (shown, version) in prior_images(standing, ValidTime::ALWAYS) {
        if shown.intersection(edit).is_some() { push(shown, version); }
    }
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
    let put = |position, valid, label: u8| event(position, valid, StoredOperation::Put(rtdb_value::ordered::StructFields::from([
        ("label".into(), Value::Binary(vec![label])),
    ])));
    let first = |newest_first: Vec<StoredEvent>, valid| {
        let events: Vec<_> = newest_first.iter().map(Cow::Borrowed).collect();
        let reads = |event: &StoredEvent| matches!(&event.operation, StoredOperation::Put(cells)
            if matches!(cells.get("label"), Some(Value::Binary(label)) if label == &[1]));
        first_woken(&row_images(&events, at, 9, valid, reads), 4)
    };
    let (always, all) = ((i64::MIN, i64::MAX), rtdb_typed_model::filter::ValidSelect::All);
    // The reader lost the row before the answer, and each later commit is hidden from it.
    assert_eq!(first(vec![put(6, always, 2), put(3, always, 2), put(1, always, 1)], all), None);
    assert_eq!(first(vec![put(7, always, 1), put(6, always, 2), put(3, always, 2)], all), Some(7));
    assert_eq!(first(vec![put(6, always, 2), put(3, always, 1)], all), Some(6), "the row leaves the reader");
    assert_eq!(first(vec![event(6, always, StoredOperation::DELETE), put(3, always, 1)], all), Some(6));
    assert_eq!(first(vec![event(6, always, StoredOperation::Erase), put(3, always, 1)], all), Some(6));
    assert_eq!(first(vec![put(6, always, 2), event(5, always, StoredOperation::Erase), put(3, always, 2), put(1, always, 1)], all), None);
    // Only the slice that a commit changes, and only where the answer looks.
    let at_five = rtdb_typed_model::filter::ValidSelect::At(5);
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
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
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
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, since: Option<Version>,
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<std::result::Result<IndexedGuardSelection, IndexedGuardError>> {
    use IndexedGuardError::History;

    if rtdb_fold_persisted::index::require_read_owner(view.head, view.cut.basis).is_err() {
        return Ok(Err(History(ChangeError::Unavailable)));
    }
    let cut = if let Some(since) = since {
        let system_time = match change_basis_time(view, &predicate.table.table_ref(), since)? {
            Ok(time) => time,
            Err(error) => return Ok(Err(History(error))),
        };
        Cut { basis: Basis::new(view.cut.basis.database_id(), since.0), system_time }
    } else { view.cut };
    let at_basis = if cut != view.cut { Some(definitions_at(view, cut)?) } else { None };
    let basis_definitions = at_basis.as_ref().unwrap_or(definitions);
    let basis = match indexed_guard_basis(view, basis_definitions, predicate, cut, scope)? {
        Ok(basis) => basis,
        Err(error) => return Ok(Err(error)),
    };
    guard_since(view, definitions, basis, since, scope)
}

/// The selection of a guard at its `basis`, with the first change of its registry after `since`.
fn guard_since(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, basis: IndexedGuardBasis, since: Option<Version>,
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
    view: &View<'_>, basis_definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, cut: Cut,
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<std::result::Result<IndexedGuardBasis, IndexedGuardError>> {
    let histories = registry_histories(view, predicate, cut)?;
    match captured_basis(view, basis_definitions, predicate, cut, scope, &histories) {
        Ok(basis) => Ok(Ok(basis)),
        Err(error) if error.code.is_one_of(&[rtdb_typed_model::errors::INVALID_PREDICATE, rtdb_typed_model::errors::UNKNOWN_TABLE]) =>
            Ok(Err(IndexedGuardError::InvalidPredicate)),
        Err(error) => Err(error),
    }
}

/// The rows of each registry place that a guard asks, with their events up to its basis.
type RegistryHistories<'v> = BTreeMap<(TableName, Vec<u8>), Vec<(Vec<u8>, &'v [StoredEvent])>>;

fn registry_histories<'v>(view: &'v View<'_>, predicate: &Predicate, cut: Cut) -> Result<RegistryHistories<'v>> {
    let registry_places: BTreeSet<_> = predicate.memberships().map(|(_, operand)| {
        (&operand.registry.table, &operand.registry.partition_key)
    }).collect();
    Ok(all_read(registry_places.into_iter().map(|(name, place)| {
        let table = name.table_ref();
        let range = rtdb_typed_model::operators::seek::place_rows(place);
        let rows = if cut == view.cut {
            view.reads.seek(&table, &range.0, &range.1)?.iter().map(|(id, events)| (id.clone(), events.as_slice())).collect()
        } else {
            rows_since(view, &table, &range, cut.basis.version())?
        };
        Ok(((name.clone(), place.clone()), rows))
    }))?.into_iter().collect())
}

fn captured_basis(
    view: &View<'_>, basis_definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, cut: Cut,
    scope: &rtdb_domain::scope::ScopeFilter, histories: &RegistryHistories<'_>,
) -> Result<IndexedGuardBasis> {
    use rtdb_typed_engine::read::{membership_dependency, unknown_table};

    let mut registry_rows = BTreeMap::new();
    let mut replay = rtdb_typed_engine::read::RegistryReplay::for_predicate(predicate);
    IndexedGuardBasis::capture(predicate, cut, view.meta().incarnation_at(view.cut.basis.position()), scope, |family, operand| {
        let registry = operand.registry;
        let table = registry.table.table_ref();
        let defined = basis_definitions.get(&registry.table).ok_or_else(|| unknown_table(&registry.table))?;
        let definition = view.meta().definition(&table, cut.basis).ok_or_else(|| unknown_table(&registry.table))?;
        let generation = definition.generation;
        let label = definition.visibility.as_ref().map(|visibility| visibility.column.as_str());
        let access = scope.for_table(label.is_some());
        let dependency = membership_dependency(&defined.def, operand, family, generation, cut.system_time)?;
        if access == RowAccess::Hidden { return Ok((BTreeSet::new(), dependency)); }
        let key = (registry.table.clone(), registry.partition_key.clone());
        let rows = match registry_rows.entry(key.clone()) {
            std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
            std::collections::btree_map::Entry::Vacant(slot) => {
                let mut visible = Vec::new();
                for (id, events) in histories.get(&key).ok_or_else(invalid_record)? {
                    let history = unmasked_generation(view, &table, generation, events);
                    visible.extend(cells::visible_rows(defined, id, history.iter().map(Cow::as_ref).filter(|event| cut == view.cut || !event_after(event, cut)))?);
                }
                slot.insert(visible)
            }
        };
        let members = replay.take_members(&defined.def, generation, &dependency, rows.iter(), access, label)?;
        Ok((members, dependency))
    })
}

type ReplayRequest<'a> = Option<(&'a super::answer_replay::AnswerReplays, &'a (Vec<u8>, rtdb_storage_encoding::hash::Digest))>;

pub(super) fn answer_changed(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, answer: &QueryReplay,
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
    let query = answer.query();
    let table = &query.predicate.table;
    let label = view.meta().visibility(&table.table_ref()).map(|visibility| visibility.column.as_str());
    let access = scope.for_table(label.is_some());
    if matches!(query.shape, rtdb_typed_model::query::Shape::InstantSeries { .. }) {
        return series_changed(view, definitions, answer, scope, time, first);
    }
    if witness_w33_step::before_expiry(first.is_some(), expiry.map(|end| end.0), answer.clock_at_ordering(time).0) && !answer.staged_expired_at(time, access, label) {
        return Ok(WitnessCheck::Checked { first: None, expiry: None });
    }
    let comparison = AnswerComparison { view, answer, scope, time, access, label };
    comparison.recheck(definitions, replay)
}

/// The scopes and assigned clock of one comparison, shared by registry, signed and row replay.
#[derive(Clone, Copy)]
struct AnswerComparison<'a, 'v> {
    view: &'a View<'v>,
    answer: &'a QueryReplay,
    scope: &'a rtdb_domain::scope::ScopeFilter,
    time: Timestamp,
    access: RowAccess<'a>,
    label: Option<&'a str>,
}

enum Membership {
    Conflict,
    Current(Option<BTreeSet<Vec<u8>>>),
}

impl AnswerComparison<'_, '_> {
    fn recheck(self, definitions: &BTreeMap<TableName, Defined>, replay: ReplayRequest<'_>) -> Result<WitnessCheck> {
        let Self { answer, access, label, .. } = self;
        let query = answer.query();
        let table = &query.predicate.table;
        let Some(defined) = definitions.get(table) else { return Ok(self.verdict(true)); };
        if query.check(&defined.def).is_err() { return Ok(self.verdict(true)); }
        let Membership::Current(members) = self.current_members(definitions)? else { return Ok(self.verdict(true)); };
        if answer.replays_sections(&defined.def, access, label) {
            self.compare_signed(defined, members, replay)
        } else {
            self.compare_rows(defined, members)
        }
    }

    fn current_members(self, definitions: &BTreeMap<TableName, Defined>) -> Result<Membership> {
        let Self { view, answer, scope, .. } = self;
        let query = answer.query();
        let mut memberships = answer.witness().footprint().memberships().peekable();
        let members = if memberships.peek().is_some() {
            let mut members = query.predicate.partition_in.clone();
            let mut registry_rows = BTreeMap::new();
            let mut registry_replay = rtdb_typed_engine::read::RegistryReplay::for_ranges(answer.witness().footprint().memberships());
            for membership in memberships {
                let table = &membership.section.table;
                let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(Membership::Conflict); };
                let Some(registry) = definitions.get(&name) else { return Ok(Membership::Conflict); };
                let rows = registry_place_rows(view, registry, name, &membership.place, &mut registry_rows)?;
                let label = view.meta().visibility(table).map(|visibility| visibility.column.as_str());
                let generation = view.meta().table(table).map_or(0, |definition| definition.generation);
                let Ok(places) = registry_replay.take_members(
                    &registry.def, generation, membership, rows.iter(), scope.for_table(label.is_some()), label,
                ) else { return Ok(Membership::Conflict); };
                members.extend(places);
            }
            Some(members)
        } else {
            None
        };
        Ok(Membership::Current(members))
    }

    fn compare_signed(
        self, defined: &Defined, members: Option<BTreeSet<Vec<u8>>>, replay: ReplayRequest<'_>,
    ) -> Result<WitnessCheck> {
        let Self { view, answer, scope, time, label, .. } = self;
        let query = answer.query();
        let table = &query.predicate.table;
        let Some((replays, key)) = replay else { return Ok(WitnessCheck::Invalid); };
        let data = table.table_ref();
        let generation = view.meta().table(&data).map_or(0, |definition| definition.generation);
        // An ordered page of a table that was defined again is compared by its rows.
        if answer.requires_local_signed_replay()
            && answer.witness().footprint().sections().any(|key| witness_w33_step::redefined(key.table == data, key.generation, generation))
        {
            return Ok(self.verdict(true));
        }
        let places = match members {
            Some(places) => places,
            None => {
                let selection = PartitionSeeks::of(&query.predicate);
                let members = family_members(view, table, &selection)?;
                selection.with_members(members)
            }
        };
        let agrees = replays.request(key, view.head, time, || super::answer_replay::Observation {
            answer: answer.clone(), defined: defined.clone(),
            places,
            scope: scope.clone(), visibility: label.map(str::to_owned),
        })?;
        Ok(self.verdict(!agrees))
    }

    fn compare_rows(self, defined: &Defined, members: Option<BTreeSet<Vec<u8>>>) -> Result<WitnessCheck> {
        let Self { view, answer, time, access, label, .. } = self;
        let query = answer.query();
        let mut selection = query.predicate.clone();
        if answer.reads_ordered_candidates(&defined.def, access, label) {
            selection.filter = None;
        }
        let seek = |selection: &Predicate| {
            rows::sought_versions(view, defined, selection, |event| {
                let position = super::answer_replay::committed_position(event)?;
                let version = rtdb_fold_persisted::index::derive::version_of(event);
                Ok((Version(position), version.ordinal))
            })
        };
        let rows = match &members {
            Some(places) => match selection.at(places.clone()) {
                Some(selection) => seek(&selection)?,
                None => Vec::new(),
            },
            None => seek(&selection)?,
        };
        if matches!(query.shape, rtdb_typed_model::query::Shape::Total { .. }) {
            return self.compare_total(defined, &rows, members);
        }
        Ok(self.verdict(!answer.agrees(&defined.def, rows.iter().map(|(row, position)| (row, *position)), time, access, label)?))
    }

    fn compare_total(
        self, defined: &Defined, rows: &[(typed::Row, (Version, u64))], members: Option<BTreeSet<Vec<u8>>>,
    ) -> Result<WitnessCheck> {
        let Self { view, answer, time, access, label, .. } = self;
        let query = answer.query();
        let table = &query.predicate.table;
        let through = (view.cut.system_time, view.cut.basis.position());
        let generation = view.meta().table(&table.table_ref()).map_or(0, |definition| definition.generation);
        let agrees = answer.agrees_total(defined, generation, rows.iter().map(|(row, _)| row), members.as_ref(), time, access, label, |section, admitted, valid_until| {
            let places: BTreeSet<_> = view.meta().kept_erased_places(section, through).filter(|place| admitted(place)).collect();
            places.into_iter().try_fold(0, |count, place| {
                let kept = view.meta().kept_erased_total(section, place, through, valid_until)?;
                rtdb_index::total::add_kept(count, kept.count)
            })
        }, |section, admits_carry, group, valid_until, width| {
            let places = if let Some(places) = &members {
                places.clone()
            } else {
                let selection = PartitionSeeks::of(&query.predicate);
                selection.with_members(family_members(view, table, &selection)?)
            };
            places.into_iter().filter(|place| admits_carry(place)).try_fold(
                rtdb_index::section::WideSummary::zero(width), |total, place| {
                    let (prefix, _) = rtdb_typed_model::index_projection::total_group_range(&place, group).ok_or_else(invalid_record)?;
                    let carry = view.meta().grouped_carries_at(section, &prefix, view.cut, valid_until, width)?.0;
                    total.add_expiry(&carry)
                },
            )
        })?;
        Ok(self.verdict(!agrees))
    }

    fn verdict(self, changed: bool) -> WitnessCheck {
        WitnessCheck::Checked {
            first: changed_at(changed, self.view.cut.basis.version().0).map(Version), expiry: None,
        }
    }
}

fn registry_place_rows<'a>(
    view: &View<'_>, registry: &Defined, name: TableName, place: &[u8],
    registry_rows: &'a mut BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
) -> Result<&'a [typed::Row]> {
    Ok(match registry_rows.entry((name.clone(), place.to_vec())) {
        std::collections::btree_map::Entry::Occupied(slot) => slot.into_mut(),
        std::collections::btree_map::Entry::Vacant(slot) => {
            let registry_predicate = Predicate {
                table: name, partition_in: BTreeSet::from([place.to_vec()]),
                partition_prefixes: BTreeSet::new(), valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
            };
            slot.insert(sought_rows(view, registry, &registry_predicate)?)
        }
    })
}

/// Judges the answer of an instant series, which is selected again over the whole manifest. `first` is what its witness saw change.
fn series_changed(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, answer: &QueryReplay,
    scope: &rtdb_domain::scope::ScopeFilter, time: Timestamp, first: Option<Version>,
) -> Result<WitnessCheck> {
    let query = answer.query();
    let table = &query.predicate.table;
    let manifest = view.meta().instant_series();
    if !answer.admits_series_replay(view.cut.basis.position())
        || manifest.check_retained_version(answer.witness().cut().basis.version()).is_err()
    {
        return Ok(WitnessCheck::Invalid);
    }
    let Some(defined) = definitions.get(table) else { return Ok(WitnessCheck::Invalid); };
    if query.check(&defined.def).is_err() || first.is_some() {
        return Ok(WitnessCheck::Checked { first: Some(view.cut.basis.version()), expiry: None });
    }
    let label = view.meta().visibility(&table.table_ref()).map(|visibility| visibility.column.as_str());
    let masks = view.head.snapshot().lineage_erasures();
    let selected = manifest.select_samples(query, view.cut.basis.version(), time,
        scope.for_table(label.is_some()), label, |unit| masks.closes_in_memory(&unit.0), &mut rtdb_typed_model::workspace::Workspace::default(),
        rtdb_typed_model::read::series::Purpose::Replay)?;
    let agrees = answer.agrees_series(&selected, time);
    let edited = first_series_edit(view, answer, scope, &selected, agrees);
    Ok(WitnessCheck::Checked {
        first: witness_w41_step::series_change(edited, agrees, view.cut.basis.version().0).map(Version), expiry: None,
    })
}

/// The version of the first edit since the answer that reaches what was `selected` again and that the reader may see.
fn first_series_edit(
    view: &View<'_>, answer: &QueryReplay, scope: &rtdb_domain::scope::ScopeFilter,
    selected: &rtdb_typed_model::read::series::Selection, agrees: bool,
) -> Option<u64> {
    let query = answer.query();
    let since = answer.witness().cut().basis.version();
    let visibility = view.meta().visibility(&query.predicate.table.table_ref());
    view.meta().instant_series().events().range((std::ops::Bound::Excluded(since), std::ops::Bound::Unbounded))
        .find(|(_, events)| events.iter().any(|(_, edit)| selected.intersects(query, edit, agrees)
            && rtdb_typed_model::changes::admits_series_event(edit, scope, visibility)))
        .map(|(version, _)| version.0)
}

/// The commits, router change and expiry that the places of the witness saw since its cut, at `view`'s head; `None` where the
/// witness is invalid there.
fn witness_part_at(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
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
    let head = view.cut;
    let at = witness.cut();
    let since = at.basis.position();
    let meta = view.meta();
    let incarnation = meta.incarnation_at(latest);
    let selected = witness.selection().table.table_ref();
    let context = witness.check_context(head.basis.database_id(), incarnation, scope);
    !(context.is_err()
        || !basis_held::is_held(since, latest, meta.raised_floor().map(|floor| floor.position), view.head.erases_named_from(|table| *table == selected).map(|named| named.0))
        || rtdb_fold_persisted::read::within_floor(at, view.head.catalog().fold().read_floor()).is_err()
        || meta.check_not_undone(since).is_err()
        || rtdb_fold_persisted::index::require_read_owner(view.head, head.basis).is_err())
}

fn confirmed_cut(view: &View<'_>, at: Cut) -> Result<bool> {
    let confirmed = match view.exact(at.basis) {
        Ok(confirmed) => confirmed,
        Err(error) if db_writer::needs_reads(&error) => return Err(error),
        Err(_) => return Ok(false),
    };
    Ok(confirmed == at)
}

type Changes = BTreeMap<u64, rtdb_index::section::IndexDelta>;
type JudgedChanges = BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)>;
type SectionKinds = BTreeMap<SectionKey, rtdb_index::projection::Kind>;
type ChangedPoints<'a> = Vec<(Vec<u8>, &'a [StoredEvent])>;
type SummaryRows = Vec<(rtdb_index::projection::VersionId, typed::Row)>;

struct WitnessRead<'a, 'v> {
    view: &'a View<'v>,
    definitions: &'a BTreeMap<TableName, Defined>,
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
    access: RowAccess<'a>,
    label: Option<&'a str>,
    sections: SectionKinds,
    total: Option<rtdb_typed_engine::total_basis::TotalBasis<'a>>,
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
        let (view, predicate, table, at) = (self.view, &self.predicate, &self.table, self.at);
        let (definitions, meta, use_as, conflict) = (self.definitions, view.meta(), self.use_as, Version(self.latest));
        let registry = cells::definitions();
        let definition_id = view.reads.entity_iid(&registry, &entity_id(&cells::definition_id(&predicate.table)))?;
        let mut causes = definition_changes(view, definition_id, at)?;
        causes.extend(meta.defined_after(table, at.basis.version()).map(|version| Some(version.0)));
        // A table that was defined again is read under the definition of the witness, for the commits before the new one.
        let before;
        let (defined, generation, visibility) = if causes.is_empty() {
            let Some(defined) = definitions.get(&predicate.table) else { return stale(conflict); };
            (defined, standing_generation(view, table), meta.visibility(table))
        } else {
            if use_as == Use::Unchanged { return stale(conflict); }
            before = definitions_at(view, at)?;
            let read = before.get(&predicate.table).zip(meta.definition_at_version(table, at.basis.version()));
            let Some((defined, definition)) = read else { return stale(self.named(&causes)); };
            (defined, definition.generation, definition.visibility.as_ref())
        };
        self.read_selection(defined, generation, visibility, causes)
    }

    fn read_selection(
        &self, defined: &Defined, generation: u64, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>,
        mut causes: Vec<Option<u64>>,
    ) -> Result<Option<WitnessPart>> {
        let (witness, scope, table, predicate) = (self.witness, self.scope, &self.table, &self.predicate);
        let sections: BTreeMap<_, _> = rtdb_typed_model::index_projection::section_keys(&defined.def, generation)
            .map(|(_, projection, key)| (key, projection.kind)).collect();
        if self.missing_section(&sections) {
            return stale(self.named(&causes));
        }
        let access = scope.for_table(visibility.is_some());
        let label = visibility.map(|visibility| visibility.column.as_str());
        // The registry can have granted no place at all. Such a read took no row, and no row of the table can end it.
        let admitted_places = match witness.footprint().read_places(table) {
            ReadPlaces::Selected => Some(Cow::Borrowed(predicate)),
            ReadPlaces::Captured(places) => predicate.at(places).map(Cow::Owned),
            ReadPlaces::Unknown => return Ok(None),
        };
        let admitted_places = admitted_places.as_deref();
        if self.mask_ends(admitted_places, &mut causes) { return stale(self.named(&causes)); }
        let histories = self.changed_histories(admitted_places, visibility, &mut causes)?;
        if guard_ends(self.use_as == Use::Unchanged, !causes.is_empty()) { return stale(Version(self.latest)); }
        let total = rtdb_typed_engine::total_basis::TotalBasis::of_witness(witness, predicate, &defined.def, generation, access, label);
        let basis = SelectionBasis { defined, generation, access, label, sections, total };
        self.judge_rows(&basis, admitted_places, histories, causes)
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
        mut causes: Vec<Option<u64>>,
    ) -> Result<Option<WitnessPart>> {
        let (witness, use_as, latest, conflict) = (self.witness, self.use_as, self.latest, Version(self.latest));
        let row_scope = witness.footprint().row_scope();
        let place_selection = witness_w50_step::reads_images(witness.footprint().is_place_selection(), row_scope.is_some());
        if let Some(first) = self.first_place_change(basis, &histories, place_selection) {
            if use_as == Use::Unchanged { return stale(conflict); }
            causes.push(Some(first));
            return stale(Version(live_verdict::cause(&causes, latest)));
        }
        // The commits from the cause on are not judged: their rows can follow another definition.
        let until = changed_at(!causes.is_empty(), self.named(&causes).0);
        let mut commits = if place_selection {
            BTreeMap::new()
        } else {
            self.signed_changes(basis, histories, until)?
        };
        let kept_commits = self.kept_changes(basis, &commits);
        if self.merge_memberships(&mut commits, &mut causes)? { return stale(conflict); }
        let commits = self.mark_members(commits);
        let router = self.router_change(&basis.sections, admitted_places)?;
        let (epoch, corpus_expiry) = self.epoch_change();
        let (expiry, summary_slices, summary_kept) = self.expiry_evidence(basis, admitted_places, &commits, causes.is_empty())?;
        let expiry = earlier(expiry, corpus_expiry);
        let first_change = router.into_iter().chain(epoch).min();
        let conflict = changed_at(!causes.is_empty(), self.named(&causes).0).map(Version);
        Ok(Some(WitnessPart { commits, first_change, expiry, summary_slices, summary_kept, kept_commits, conflict }))
    }

    fn first_place_change(&self, basis: &SelectionBasis<'_>, histories: &ChangedPoints<'_>, place_selection: bool) -> Option<u64> {
        let (view, table, predicate, at, latest, since) = (self.view, &self.table, &self.predicate, self.at, self.latest, self.at.basis.position());
        let (generation, access, label) = (basis.generation, basis.access, basis.label);
        let reads = |event: &StoredEvent| matches!(&event.operation, StoredOperation::Put(stored)
            if access.admits_cell(label.and_then(|column| stored.get(column))));
        if place_selection {
            let images: Vec<_> = histories.iter()
                .filter(|(key, _)| rtdb_storage_encoding::row_key::split_key(key).is_some())
                .flat_map(|(_, events)| row_images(&unmasked_generation(view, table, generation, events), at, witness_step::unplaced_at(latest, since), predicate.valid, reads))
                .collect();
            first_woken(&images, since)
        } else {
            None
        }
    }

    fn signed_changes(&self, basis: &SelectionBasis<'_>, histories: ChangedPoints<'_>, until: Option<u64>) -> Result<Changes> {
        let (view, table, witness, predicate, answer, at) = (self.view, &self.table, self.witness, &self.predicate, self.answer, self.at);
        let (defined, generation, access, label) = (basis.defined, basis.generation, basis.access, basis.label);
        let histories: Vec<_> = histories.into_iter().flat_map(|(_, events)| unmasked_generation(view, table, generation, events))
            .filter(|event| witness_step::is_judged(event_version(event), until)).collect();
        let folded_group = self.folded_group(&basis.sections);
        let deadlines = Self::deadlines(&histories, folded_group.is_some())?;
        let valid = (!answer.is_some_and(QueryReplay::is_aggregate_page)).then_some(predicate.valid);
        let mut commits = crate::typed::derive::witness_commits(defined, generation, histories, at, valid, access, label, witness.footprint())?;
        if let Some(section) = folded_group {
            self.add_transfers(basis, section, &deadlines, &mut commits);
        }
        Ok(commits)
    }

    fn folded_group(&self, sections: &SectionKinds) -> Option<&SectionKey> {
        let (use_as, witness) = (self.use_as, self.witness);
        let folded_group = (use_as == Use::Live).then(|| witness.footprint().summary_section()).flatten().filter(|section| {
            matches!(sections.get(*section), Some(rtdb_index::projection::Kind::Ordered(rtdb_index::projection::Ordered::ExpiryFoldedTotal { .. })))
                && !rtdb_index::projection::Projection::is_expiry_folded_count(&section.identity)
        });
        folded_group
    }

    fn deadlines(
        histories: &[Cow<'_, StoredEvent>], folded: bool,
    ) -> Result<BTreeMap<rtdb_index::projection::VersionId, i64>> {
        Ok(if folded {
            histories.iter().filter_map(|event| match &event.operation {
                StoredOperation::Put(stored) => Some(cells::expiry(stored).map(|deadline| deadline.map(|deadline|
                    (rtdb_fold_persisted::index::derive::version_of(event), deadline)))),
                _ => None,
            }).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect()
        } else {
            BTreeMap::new()
        })
    }

    fn add_transfers(
        &self, basis: &SelectionBasis<'_>, section: &SectionKey,
        deadlines: &BTreeMap<rtdb_index::projection::VersionId, i64>, commits: &mut Changes,
    ) {
        for entries in commits.values_mut().filter_map(|writes| writes.get_mut(section)) {
            let transfers = entries.iter().filter_map(|entry| self.transfer(basis, section, deadlines, entry)).collect::<Vec<_>>();
            entries.extend(transfers);
        }
    }

    fn transfer(
        &self, basis: &SelectionBasis<'_>, section: &SectionKey,
        deadlines: &BTreeMap<rtdb_index::projection::VersionId, i64>, entry: &SignedEntry,
    ) -> Option<SignedEntry> {
        let (view, meta, generation, total) = (self.view, self.view.meta(), basis.generation, &basis.total);
        let carries_at = |place: &[u8]| total.as_ref().is_some_and(|total| total.carries_at(place));
        if entry.sign != rtdb_index::section::Sign::Minus { return None; }
        let deadline = *deadlines.get(&entry.version)?;
        let (place, _) = split_ordered_component(&entry.key)?;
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
    }

    fn kept_changes(&self, basis: &SelectionBasis<'_>, commits: &Changes) -> BTreeMap<u64, Vec<KeptSummaryCount>> {
        let (witness, predicate, use_as, meta, total) = (self.witness, &self.predicate, self.use_as, self.view.meta(), &basis.total);
        let carries_at = |place: &[u8]| total.as_ref().is_some_and(|total| total.carries_at(place));
        let mut kept_commits = BTreeMap::new();
        if use_as == Use::Live {
            for (&position, writes) in commits {
                let kept = witness.footprint().kept_counts(writes, predicate.valid.section_window(), |section, place, time, version| {
                    if !carries_at(place) { return None; }
                    meta.kept_count_at(section, place, (time, version))
                });
                if !kept.is_empty() { kept_commits.insert(position, kept); }
            }
        }
        kept_commits
    }

    fn merge_memberships(&self, commits: &mut Changes, causes: &mut Vec<Option<u64>>) -> Result<bool> {
        let (view, definitions, witness, scope, use_as) = (self.view, self.definitions, self.witness, self.scope, self.use_as);
        let mut registries = BTreeMap::<_, Vec<_>>::new();
        for membership in witness.footprint().memberships() {
            registries.entry(&membership.section.table).or_default().push(membership);
        }
        for (table, memberships) in registries {
            let (changes, ended) = membership_commits(view, definitions, witness, table, &memberships, scope)?;
            if use_as == Use::Unchanged && !ended.is_empty() { return Ok(true); }
            causes.extend(ended);
            for (position, writes) in changes {
                commits.entry(position).or_default().extend(writes);
            }
        }
        Ok(false)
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
        let (view, witness, latest, since) = (self.view, self.witness, self.latest, self.at.basis.position());
        let snapshot = view.head.snapshot();
        let erasures = snapshot.lineage_erasures();
        let learned: BTreeSet<_> = witness.footprint().router_sections()
            .filter(|key| matches!(sections.get(*key), Some(rtdb_index::projection::Kind::Vector { .. })))
            .collect();
        let lifecycle = rtdb_index::generation::router_generations_table();
        Ok(if let Some(admitted_places) = admitted_places && !learned.is_empty() && snapshot.contains_table(&lifecycle) {
            if erasures.has_unresolved() {
                Some(Version(latest.max(since)))
            } else {
                self.router_rows(&lifecycle, &learned, admitted_places)?
            }
        } else {
            None
        })
    }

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
        let (meta, witness, use_as) = (self.view.meta(), self.witness, self.use_as);
        let (latest, since, erasures) = (self.latest, self.at.basis.position(), self.view.head.snapshot().lineage_erasures());
        let mut corpus_expiry = None;
        let epoch = witness.footprint().matcher(use_as).first_epoch_change(|section, place, selected| {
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
        (epoch, corpus_expiry)
    }

    fn expiry_evidence(
        &self, basis: &SelectionBasis<'_>, admitted_places: Option<&Predicate>, commits: &JudgedChanges, unchanged: bool,
    ) -> Result<(Option<Timestamp>, Vec<SignedEntry>, Vec<KeptSummaryCount>)> {
        let (witness, use_as, defined) = (self.witness, self.use_as, basis.defined);
        let summary = (use_as == Use::Live).then(|| witness.footprint().summary_section()).flatten();
        let mut summary_slices = Vec::new();
        let mut summary_kept = Vec::new();
        let expiry = if let Some(section) = summary {
            self.summary_expiry(basis, admitted_places, section, &mut summary_slices, &mut summary_kept)?
        } else if let Some(time) = witness.footprint().total_time() {
            time.recheck_at
        } else if let Some(admitted_places) = admitted_places && defined.def.expires && unchanged {
            self.first_expiry(basis, admitted_places, commits)?
        } else {
            None
        };
        Ok((expiry, summary_slices, summary_kept))
    }

    fn summary_expiry(
        &self, basis: &SelectionBasis<'_>, admitted_places: Option<&Predicate>, section: &SectionKey,
        summary_slices: &mut Vec<SignedEntry>, summary_kept: &mut Vec<KeptSummaryCount>,
    ) -> Result<Option<Timestamp>> {
        let (witness, at, defined, generation) = (self.witness, self.at, basis.defined, basis.generation);
        let mut grouped_admission = None;
        if let Some(admitted_places) = admitted_places && let Some(target) = rtdb_typed_model::index_projection::index_targets(defined, generation, at.system_time.0).find(|target| target.key == *section) {
            let time = witness.footprint().total_time();
            let live_at = witness.footprint().summary_frame(section, at).live_at;
            let moving = self.moving_summary();
            if witness_w50_step::recheck_group(moving, rtdb_typed_model::index_projection::groups_kept_erasures(&target.projection)) {
                grouped_admission = time.and_then(|time| time.recheck_at);
            }
            let rows = self.summary_rows(basis, admitted_places, moving, live_at)?;
            for (version, row) in rows {
                if basis.access.admits(basis.label.and_then(|column| row.scope_label(column))) {
                    rtdb_typed_model::index_projection::summary_slice(&target, row, version, at, summary_slices);
                }
            }
            if moving { self.collect_kept(basis, section, summary_kept); }
        }
        Ok(grouped_admission)
    }

    fn moving_summary(&self) -> bool {
        self.witness.footprint().total_time().is_some_and(|time| time.frame.moving_valid_time)
    }

    fn summary_rows(&self, basis: &SelectionBasis<'_>, admitted_places: &Predicate, moving: bool, live_at: Timestamp) -> Result<SummaryRows> {
        let (view, witness, at, table, defined, generation) = (self.view, self.witness, self.at, &self.table, basis.defined, basis.generation);
        Ok(match clock_rows(moving, defined.def.expires) {
            ClockRows::Stood => {
                let mut rows = Vec::new();
                let places: BTreeSet<_> = witness.footprint().summary_places().collect();
                // The rows as the witness saw them, and not as they stand now.
                let stood = places.iter().map(|place| rows_since(view, table, &rtdb_typed_model::operators::seek::place_rows(place), at.basis.version()));
                for (id, events) in all_read(stood)?.into_iter().flatten() {
                    let history = unmasked_generation(view, table, generation, events);
                    rows.extend(cells::visible_versions(defined, &id, history.iter().map(Cow::as_ref).filter(|event| !event_after(event, at)), |_| true)?
                        .into_iter().map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
                }
                rows
            }
            ClockRows::Ending => expiring_rows(view, defined, admitted_places, Some(at), live_at)?,
            ClockRows::Nothing => Vec::new(),
        })
    }

    fn collect_kept(&self, basis: &SelectionBasis<'_>, section: &SectionKey, summary_kept: &mut Vec<KeptSummaryCount>) {
        let (witness, meta, at, total) = (self.witness, self.view.meta(), self.at, &basis.total);
        let carries_at = |place: &[u8]| total.as_ref().is_some_and(|total| total.carries_at(place));
        let places: BTreeSet<_> = witness.footprint().summary_places().collect();
        for place in places.iter().filter(|place| carries_at(place)) {
            for (time, count) in meta.kept_count_timeline(section, place, (at.system_time, at.basis.position())) {
                summary_kept.push(KeptSummaryCount::new(place, time, count));
            }
        }
    }

    fn first_expiry(&self, basis: &SelectionBasis<'_>, admitted_places: &Predicate, commits: &JudgedChanges) -> Result<Option<Timestamp>> {
        let (view, witness, at, use_as, predicate, latest) = (self.view, self.witness, self.at, self.use_as, &self.predicate, self.latest);
        let (defined, generation, access, label) = (basis.defined, basis.generation, basis.access, basis.label);
        // The rows of the head: one put since the read can end before every row that the read saw.
        let mut rows = expiring_rows(view, defined, admitted_places, None, at.system_time)?;
        rows.retain(|(_, row)| predicate.valid.admits(&row.valid)
            && access.admits(label.and_then(|column| row.scope_label(column))));
        rows.sort_by_key(|(_, row)| row.expires);
        // One matcher asks for the rows in the order of their ends, so it also finds when several of them together leave
        // the bounds.
        let mut matcher = witness.footprint().matcher(use_as);
        for (writes, _) in commits.values() { let _ = matcher.commit(writes, |_, _| true); }
        Ok(rows.into_iter().find_map(|(_, row)| {
            rtdb_typed_engine::witness_expiry::ends_answer(witness.footprint(), &mut matcher, defined, generation, row, latest)
        }))
    }
}

/// The positions at which the definition of a typed table, at `definition` in the registry, changed after `since`.
fn definition_changes(view: &View<'_>, definition: rtdb_storage_encoding::id::Iid, since: Cut) -> Result<Vec<Option<u64>>> {
    Ok(view.reads.point(&cells::definitions(), definition)?.iter().filter(|event| event_after(event, since)).map(event_version).collect())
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
    let snapshot = view.head.snapshot();
    let meta = view.meta();
    let inherited = |issuer: [u8; 16], position: u64| issuer != meta.head().basis.database_id() && ledger_erase_after(meta, issuer, position, since);
    let rows = match snapshot.lineage_erasures().named_rows(table, |left| inherited(left.issuer, left.position)) {
        Ok(Some(rows)) => rows,
        Ok(None) => return Vec::new(),
        Err(left) => return vec![erase_position(meta, left.issuer, left.position)],
    };
    let places = named_cells(view, table, selection);
    let pinned = pinned_rows(view, table, selection);
    rows.iter().filter(|(iid, _)| {
        witness_step::in_selection(
            pinned.as_ref().map(|pinned| pinned.contains(*iid)),
            places.as_ref().map(|places| places.contains(&rtdb_domain::cell::Cell::At(iid.cell()).place())),
        )
    }).flat_map(|(_, boundaries)| boundaries.iter()).filter(|boundary| inherited(boundary.issuer, boundary.version.0))
        .map(|boundary| erase_position(meta, boundary.issuer, boundary.version.0)).collect()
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
    selection.pinned_keys()?.iter().map(|key| view.reads.entity_iid(table, &entity_id(key))).collect::<Result<_>>().ok()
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
    let masks = erasures.table(table);
    let meta = view.meta();
    let since = since.basis.version();
    let boundaries = match erasures.named_rows(table, |left| ledger_erase_after(meta, left.issuer, left.position, since)) {
        Ok(boundaries) => boundaries,
        Err(left) => return Ok(vec![erase_position(meta, left.issuer, left.position)]),
    };
    let mut told = ToldErases { view, scope, visibility, recorded: BTreeMap::new() };
    let mut erases = Vec::new();
    for key in keys {
        let iid = view.reads.entity_iid(table, &entity_id(key))?;
        let place = rtdb_storage_encoding::row_key::split_key(key).map(|(place, _)| place);
        let found = match (boundaries.and_then(|rows| rows.get(&iid)), masks) {
            (Some(boundaries), _) => entry_erases(meta, boundaries, since),
            (None, Some(masks)) => mask_erases(masks, iid, since),
            (None, None) => Vec::new(),
        };
        for (at, own) in found {
            if told.tells(place.as_deref(), own)? { erases.push(at); }
        }
    }
    Ok(erases)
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
    let exact = masks.exact().filter(|(erased, ..)| *erased == iid).map(|(_, _, (_, at))| at);
    whole.into_iter().chain(exact).filter(|at| witness_step::is_later(*at, since.0)).map(|at| (Some(at), Some(at))).collect()
}

/// Which erases a reader is told of, with the labels that each commit is known to have taken from readers.
struct ToldErases<'a, 'v> {
    view: &'a View<'v>,
    scope: &'a rtdb_domain::scope::ScopeFilter,
    visibility: Option<&'a rtdb_domain::scope::ScopeTagColumn>,
    recorded: BTreeMap<u64, Option<bool>>,
}

impl ToldErases<'_, '_> {
    /// Whether the reader may hold a version at `place` that an erase hid. The commit `own` of an erase of this history names
    /// the labels that it took from readers. Another's erase names none here.
    fn tells(&mut self, place: Option<&[u8]>, own: Option<u64>) -> Result<bool> {
        let Some(place) = place else { return Ok(true) };
        if !may_hold_erased(self.scope, self.visibility, place, None) { return Ok(false); }
        let (rtdb_domain::scope::ScopeFilter::Scoped { labels }, Some(at)) = (self.scope, own) else { return Ok(true) };
        let names = match self.recorded.get(&at) {
            Some(names) => *names,
            None => *self.recorded.entry(at).or_insert(self.view.reads.batch_names(at, &labels.read)?),
        };
        Ok(may_hold_erased(self.scope, self.visibility, place, names))
    }
}

/// The commits that changed the registry places of `memberships` since the witness's cut. Where the registry was defined again
/// or a row of it was erased, no commit is told and the positions of those changes are.
fn membership_commits(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    table: &TableRef, memberships: &[&rtdb_index_witness::witness::MembershipRange],
    scope: &rtdb_domain::scope::ScopeFilter,
) -> Result<(BTreeMap<u64, rtdb_index::section::IndexDelta>, Vec<Option<u64>>)> {
    let at = witness.cut();
    let ended = |causes: Vec<Option<u64>>| Ok((BTreeMap::new(), causes));
    let Some(name) = TableName::new(&table.schema, &table.table) else { return ended(vec![None]); };
    let definition_id = view.reads.entity_iid(&cells::definitions(), &entity_id(&cells::definition_id(&name)))?;
    let redefined = definition_changes(view, definition_id, at)?;
    if !redefined.is_empty() { return ended(redefined); }
    let Some(defined) = definitions.get(&name) else { return ended(vec![None]); };
    let generation = standing_generation(view, table);
    if !has_sections(defined, generation, memberships) { return ended(vec![None]); }
    let predicate = Predicate {
        table: name.clone(), partition_in: memberships.iter().map(|membership| membership.place.clone()).collect(), partition_prefixes: BTreeSet::new(),
        valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
    };
    let mut erases = inherited_erases(view, table, &predicate, at.basis.version());
    let mut keys = changed_rows(view, &name, &predicate, at.basis.version())?;
    keys.retain(|key| rtdb_storage_encoding::row_key::split_key(key).is_some());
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

/// The generation of the definition that `table` has now, zero for a table without one.
fn standing_generation(view: &View<'_>, table: &TableRef) -> u64 {
    view.meta().table(table).map_or(0, |current| current.generation)
}

/// Whether `defined` still has the section of each of `memberships`.
fn has_sections(
    defined: &Defined, generation: u64, memberships: &[&rtdb_index_witness::witness::MembershipRange],
) -> bool {
    let sections: BTreeSet<_> = rtdb_typed_model::index_projection::section_keys(&defined.def, generation).map(|(_, _, key)| key).collect();
    memberships.iter().all(|membership| sections.contains(&membership.section))
}

fn require_witness_through(parts: &[WitnessPart], witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, through: Version) -> Result<()> {
    if parts.is_empty() || witness.cut().basis.position() > through.0 {
        use rtdb_index::read_token::TokenPayload;
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    }
    Ok(())
}

fn earlier(held: Option<Timestamp>, next: Option<Timestamp>) -> Option<Timestamp> {
    witness_step::earlier(held.map(|at| at.0), next.map(|at| at.0)).map(Timestamp)
}

fn merge_witness_parts(parts: Vec<WitnessPart>, through: Version) -> WitnessPart {
    let mut merged: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)> = BTreeMap::new();
    // Either judge stops at the first unconditional change. Keep whole commits strictly before it,
    // including the corresponding kept counts. Apply the same boundary to every part.
    let changes: Vec<_> = parts.iter().map(|part| part.first_change.map(|at| at.0)).collect();
    let first_change = witness_line::first_change(&changes, through.0);
    let needed = |at: &u64| witness_line::is_judged(*at, first_change, through.0);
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
        expiry = earlier(expiry, part.expiry);
        summary_slices.extend(part.summary_slices);
        summary_kept.extend(part.summary_kept);
        for (position, counts) in part.kept_commits.into_iter().take_while(|(at, _)| needed(at)) {
            kept_commits.entry(position).or_default().extend(counts);
        }
        conflict = conflict.into_iter().chain(part.conflict).min();
    }
    WitnessPart { commits: merged, first_change: first_change.map(Version), expiry, summary_slices, summary_kept, kept_commits, conflict }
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
    let WitnessPart { commits: merged, first_change, expiry, summary_slices, summary_kept, mut kept_commits, conflict } = merge_witness_parts(parts, through);
    let judge = |change: Option<Version>, lapsed: bool, due: Option<Timestamp>| {
        let seen = observed(conflict, change, lapsed, expiry, due);
        told_live(live_verdict::judged(seen, now.0, through.0))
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
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, |view| {
            witness_part_at(view, &definitions(view)?, witness, scope, Use::Live, None)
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
) -> Result<Option<Version>> {
    use rtdb_fold_persisted::router_rows::{decode_generation, generation_transition};

    let mut first = None;
    for event in events.filter(|event| event_after(event, at)) {
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let generation = decode_generation(cells)?;
        if !routes(&generation.id().scope, learned, predicate) { continue; }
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
) -> Result<Option<Version>> {
    let mut first = None;
    for event in events.filter(|event| event_after(event, at)) {
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let Some(scope) = rtdb_fold_persisted::router_rows::calibrated_scope(cells)? else { continue };
        if !routes(&scope, learned, predicate) { continue; }
        let version = event_version(event).map_or(at.basis.version(), Version);
        first = Some(first.map_or(version, |before: Version| before.min(version)));
    }
    Ok(first)
}

/// Whether a router of `scope` serves one of the `learned` sections at a place this evaluation reads.
fn routes(
    scope: &rtdb_index::generation::RouterScope, learned: &BTreeSet<&SectionKey>, predicate: &Predicate,
) -> bool {
    predicate.admits_place(&scope.place) && learned.iter().any(|section| {
        section.table == scope.table && section.identity == scope.projection && section.generation == scope.table_generation
    })
}
