//! Projects and judges witness evidence at the transaction cut.

use super::*;
use rtdb_index_witness::witness::KeptCount as KeptSummaryCount;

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
    pub(super) router: Option<Version>,
    pub(super) epoch: Option<Version>,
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
    Checked { first: Option<Version>, expiry: Option<Timestamp> },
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
            let expiry = if part.conflict.is_some() { None } else { part.expiry };
            let through = view.head.applied_version().max(view.cut.basis.version());
            let first = judge_unchanged_witness_parts(witness, vec![part], through)?;
            WitnessCheck::Checked { first, expiry }
        }
    })
}

pub(super) fn indexed_guard_selection(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, predicate: &Predicate, since: Option<Version>,
    scope: &rtdb_value::labels::ReaderScope,
    owners: Option<&std::result::Result<IndexedGuardSelection, IndexedGuardError>>,
) -> Result<std::result::Result<IndexedGuardSelection, IndexedGuardError>> {
    use IndexedGuardError::History;

    // At N > 1 the shard writer that collected every registry and data-cell owner at the ordered predecessor supplies the
    // selection (SHARD-v2 R43): Home's one cut, the members each registry owner holds by cell, deduplicated, and the registry
    // judgment over every owner's part. A placed guard without that evidence refuses; it never reads one owner's rows as the whole.
    if view.meta().placed() {
        return Ok(owners.cloned().unwrap_or(Err(History(ChangeError::Unavailable))));
    }
    let cut = if let Some(since) = since {
        if let Some(floor) = view.meta().raised_floor().filter(|floor| since.0 < floor.position) {
            return Ok(Err(History(ChangeError::Retired { floor: Version(floor.position) })));
        }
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
    let registry_changed = if since.is_some() {
        match witnessed_changes(view, definitions, &basis.registry, scope, None)? {
            WitnessCheck::Checked { first, .. } => first,
            WitnessCheck::Invalid => return Ok(Err(History(ChangeError::Unavailable))),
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
        let (lo, hi) = index::place_rows(place);
        let rows = if cut == view.cut { view.reads.seek(&table, &lo, &hi)? }
            else { view.reads.range(&table, &lo, &hi)? };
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
                for (id, events) in histories[&key] {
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
        Err(error) if error.code == rtdb_typed::errors::INVALID_PREDICATE || error.code == rtdb_typed::errors::UNKNOWN_TABLE =>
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
        super::receipts::lookup_view(set, head, &rtdb_format::log_record::AlignedRecordFacts, |view| {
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

pub(super) fn answer_changed(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, answer: &RecordedAnswer,
    scope: &rtdb_value::labels::ReaderScope, time: Timestamp, judged: Option<super::OwnerJudgment>,
    owner_kept: Option<&dyn super::OwnerKept>,
    replay: Option<(&super::answer_replay::AnswerReplays, &(Vec<u8>, rtdb_value::hash::Digest))>,
) -> Result<WitnessCheck> {
    if view.head.check_answer_erasure(answer.erasure()).is_err() {
        return Ok(WitnessCheck::Invalid);
    }
    let check = match judged {
        Some(super::OwnerJudgment::Invalid) => WitnessCheck::Invalid,
        Some(super::OwnerJudgment::Checked { first, expiry }) => WitnessCheck::Checked { first, expiry },
        None => witnessed_changes(view, definitions, answer.witness(), scope, Some(answer))?,
    };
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
    if answer.requires_local_signed_replay() {
        let Some((replays, key)) = replay else { return Ok(WitnessCheck::Invalid); };
        // A family's members across owners are not in one owner's index: a database of shards has no evidence for them here.
        if members.is_none() && owner_kept.is_some() && !query.predicate.families.is_empty() {
            return Ok(WitnessCheck::Invalid);
        }
        let places = match members {
            Some(places) => places,
            None => {
                let selection = PlaceSeeks::of(&query.predicate);
                let members = family_members(view, table, &selection)?;
                selection.with_members(members)
            }
        };
        // SHARD-v2 R38: a database of shards replays the signed answer over every owner of its places at the pinned predecessor,
        // each owner's signed entries merged as a read across them merges; an owner with no head at the pin is missing
        // evidence, never unchanged.
        let owners = match owner_kept {
            Some(owners) => match owners.answer_owners(&table.table_ref(), &places)? {
                Some(heads) => heads,
                None => return Ok(WitnessCheck::Invalid),
            },
            None => Vec::new(),
        };
        let agrees = replays.request(key, || super::answer_replay::Observation {
            owners, answer: answer.clone(), defined: defined.clone(),
            generation: view.meta().table(&table.table_ref()).map_or(0, |definition| definition.generation),
            places,
            scope: scope.clone(), visibility: label.map(str::to_owned), time,
        })?;
        return Ok(conflict(!agrees));
    }
    let mut selection = query.predicate.clone();
    if answer.reads_ordered_candidates(&defined.def, access, label) {
        selection.filter = None;
    }
    let rows = match &members {
        Some(places) if places.is_empty() => Vec::new(),
        Some(places) => {
            let predicate = Predicate {
                places: places.clone(), families: BTreeSet::new(), filter: selection.row_filter().cloned(), ..selection
            };
            sought_rows(view, defined, &predicate)?
        }
        None => sought_rows(view, defined, &selection)?,
    };
    if matches!(query.shape, rtdb_typed::query::Shape::Total { .. }) {
        let through = (view.cut.system_time, view.cut.basis.position());
        let generation = view.meta().table(&table.table_ref()).map_or(0, |definition| definition.generation);
        let admits_carry = |place: &[u8]| rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), place);
        let agrees = answer.agrees_total(defined, generation, rows.iter(), time, access, label, |section, valid_until| {
            let admitted = |place: &[u8]| query.predicate.admits_place(place) && members.as_ref().is_none_or(|members| members.contains(place))
                && rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), place);
            // A placed database's residue of a place is the sum of every owner's signed partial at the one pinned predecessor
            // (SHARD-v2 R57 §3.1, R38), never the deciding head's alone.
            if let Some(owners) = owner_kept {
                let places: BTreeSet<Vec<u8>> = owners.places(section, through).into_iter().filter(|place| admitted(place)).collect();
                return places.into_iter().try_fold(0, |count, place| {
                    let kept = rtdb_index::total::kept_total(owners.timeline(section, &place, through)?.into_iter(), valid_until)?;
                    rtdb_index::total::add_kept(count, kept.count)
                });
            }
            let places: BTreeSet<_> = view.meta().kept_erased_places(section, through).filter(|place| admitted(place)).collect();
            places.into_iter().try_fold(0, |count, place| {
                let kept = view.meta().kept_erased_total(section, place, through, valid_until)?;
                rtdb_index::total::add_kept(count, kept.count)
            })
        }, |section, group, valid_until, width| {
            let places = if let Some(places) = &members {
                places.clone()
            } else {
                let selection = PlaceSeeks::of(&query.predicate);
                selection.with_members(family_members(view, table, &selection)?)
            };
            places.into_iter().filter(|place| admits_carry(place)).try_fold(
                rtdb_index::section::WideSummary::zero(width), |total, place| {
                    let (prefix, _) = rtdb_typed::index_projection::total_group_range(&place, group).ok_or_else(invalid_record)?;
                    // A placed database's grouped residue is every owner's partial of the place at the one pinned predecessor,
                    // combined before overflow (SHARD-v2 R44, R57 §3.1), never the deciding head's alone.
                    let carry = match owner_kept {
                        Some(owners) => owners.grouped(section, &place, &prefix, view.cut, valid_until, width)?,
                        None => view.meta().grouped_carries_at(section, &prefix, view.cut, valid_until, width)?.0,
                    };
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
    let indexed = witness.footprint().memberships().next().is_some();
    let since = at.basis.position();
    let meta = view.meta();
    let latest = view.head.applied_version().0.max(head.basis.position());
    let incarnation = meta.incarnation_at(latest);
    let context = witness.check_context(head.basis.database_id(), incarnation, scope);
    if context.is_err()
        || (!part && since > latest) || meta.raised_floor().is_some_and(|floor| since < floor.position)
        || rtdb_fold_persisted::read::within_floor(at, view.head.catalog().fold().read_floor()).is_err()
        || meta.check_not_undone(since).is_err() || (!part && meta.placed())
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
            let floor = meta.raised_floor().map_or(Version(0), |floor| Version(floor.position));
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
            commits: BTreeMap::new(), router: None, epoch: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict,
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
        commits: BTreeMap::new(), router: None, epoch: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: Some(conflict),
    }));
    let conflict = Version(latest);
    let Some(defined) = definitions.get(&predicate.table) else { return stale(conflict); };
    let current = meta.table(&table);
    let generation = current.map_or(0, |current| current.generation);
    let sections: BTreeMap<_, _> = rtdb_typed::index_projection::section_keys(&defined.def, generation)
        .map(|(_, projection, key)| (key, projection.kind)).collect();
    if witness.footprint().sections().filter(|key| key.table == table).any(|key| !sections.contains_key(key))
        || meta.defined_at(&table).is_some_and(|basis| basis.database_id() == head.basis.database_id() && basis.position() > since)
        || view.reads.point(&registry, definition_id)?.iter().any(|event| event_after(event, at))
    {
        return stale(conflict);
    }
    let visibility = meta.visibility(&table);
    let access = scope.for_table(visibility.is_some());
    let label = visibility.map(|visibility| visibility.column.as_str());
    let row_scope = witness.footprint().row_scope();
    let selected = if let Some((places, _)) = row_scope {
        Some(Predicate { places: places.clone(), families: BTreeSet::new(), ..predicate.clone() })
    } else {
        indexed.then(|| {
            let mut places = BTreeSet::new();
            witness.footprint().visit_ranges(|section, (lo, _)| {
                if section.table == table && let Some((place, _)) = split_ordered_place(lo) {
                    places.insert(place);
                }
            });
            Predicate { places, families: BTreeSet::new(), ..predicate.clone() }
        })
    };
    let admitted_places = selected.as_ref().unwrap_or(&predicate);
    let data_empty = selected.as_ref().is_some_and(|selection| selection.places.is_empty());
    let snapshot = view.head.snapshot();
    let erasures = snapshot.lineage_erasures();
    if !data_empty && (
        inherited_erase_since(view, &table, admitted_places, at.basis.version())
        || (!erasures.unresolved().is_empty()
            && !rtdb_fold_persisted::erasure::unit_mask_columns(erasures, &table).is_empty())
    ) {
        return stale(conflict);
    }
    let mut keys = if data_empty { BTreeSet::new() } else { changed_rows(view, &predicate.table, admitted_places, Version(since))? };
    keys.retain(|key| owned_row(key));
    let histories = points(view, &table, keys)?;
    if history_erased_since(view, &table, histories.iter().map(|(key, _)| key.as_slice()), at)? {
        return stale(conflict);
    }
    let place_selection = witness.footprint().is_place_selection() || row_scope.is_some();
    if place_selection && histories.iter().any(|(key, events)| {
        rtdb_value::place::split_key(key).is_some_and(|(place, _)| owned(place))
            && events.iter().any(|event| matches!(&event.operation, StoredOperation::Put(stored)
                if access.admits_cell(label.and_then(|column| stored.get(column)))))
    }) {
        return stale(conflict);
    }
    let mut commits = if place_selection {
        BTreeMap::new()
    } else {
        let histories: Vec<_> = histories.into_iter().flat_map(|(_, events)| unmasked(view, &table, events)).collect();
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
                    if !owned(&place) || !rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), &place) { return None; }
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
                if !owned(place) || !rtdb_index::total::admits_carry(access, label == Some(rtdb_typed::model::PLACE), place) { return None; }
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
        let Some(changes) = membership_commits(view, definitions, witness, table, &memberships, scope, owns)? else { return stale(conflict); };
        for (position, writes) in changes {
            commits.entry(position).or_default().extend(writes);
        }
    }
    let commits = commits.into_iter().map(|(position, writes)| {
        let new_member = !indexed && writes.values().flatten().any(|entry| {
            split_ordered_place(&entry.key).is_some_and(|(place, _)| witness.footprint().admits_member(&predicate.families, &place))
        });
        (position, (writes, new_member))
    }).collect();
    let learned: BTreeSet<_> = witness.footprint().router_sections()
        .filter(|key| matches!(sections.get(*key), Some(rtdb_index::projection::Kind::Vector { .. })))
        .collect();
    let lifecycle = crate::typed::routers::router_generations_table();
    let router = if !data_empty && !learned.is_empty() && snapshot.contains_table(&lifecycle) {
        if !erasures.unresolved().is_empty() {
            Some(Version(latest.max(since)))
        } else {
            let (lo, hi) = crate::typed::routers::generation_bounds(&table)?;
            let rows = view.reads.range(&lifecycle, &lo, &hi)?;
            let transition = first_router_change(rows.iter().flat_map(|(_, events)| events), &learned, admitted_places, at, &owned)?;
            // A model row holds the whole router, so it is read only where one was written since the witness.
            let models = crate::typed::routers::router_models_table();
            let calibration = if crate::typed::routers::router_table_changed(view.head, &models, since) {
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
        if !data_empty && let Some(target) = rtdb_typed::index_projection::index_targets(defined, generation, at.system_time.0).find(|target| target.key == *section) {
            let time = witness.footprint().total_time();
            let live_at = time.map_or(at.system_time, |time| time.frame.live_at);
            let moving = time.is_some_and(|time| time.frame.moving_valid_time);
            if moving && rtdb_typed::index_projection::groups_kept_erasures(&target.projection) {
                grouped_admission = time.and_then(|time| time.recheck_at);
            }
            let rows = if moving {
                let mut rows = Vec::new();
                let places: BTreeSet<_> = witness.footprint().summary_places().filter(|place| owned(place)).collect();
                let ranges = places.iter().map(|place| index::place_rows(place));
                for (id, events) in seeks(view, &table, ranges)?.into_iter().flatten() {
                    let history = unmasked(view, &table, events);
                    rows.extend(cells::visible_versions(defined, id, history.iter().map(Cow::as_ref).filter(|event| !event_after(event, at)), |_| true)?
                        .into_iter().map(|(event, row)| (rtdb_fold_persisted::index::derive::version_of(event), row)));
                }
                rows
            } else if defined.def.expires {
                expiring_rows(view, defined, admitted_places, at, live_at)?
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
                for place in places.iter().filter(|place| owned(place) && rtdb_index::total::admits_carry(access, label == Some(typed::PLACE), place)) {
                    for (time, count) in meta.kept_count_timeline(section, place, (at.system_time, at.basis.position())) {
                        summary_kept.push(KeptSummaryCount::new(place, time, count));
                    }
                }
            }
        }
        grouped_admission
    } else if let Some(time) = witness.footprint().total_time() {
        time.recheck_at
    } else if !data_empty && defined.def.expires {
        expiring_rows(view, defined, admitted_places, at, at.system_time)?.into_iter().filter_map(|(_, row)| {
            if !owned(&row.place) { return None; }
            let label = label.and_then(|column| row.visibility_label(column));
            let expiry = row.expires?;
            if !predicate.valid.admits(&row.valid) || !access.admits(label) { return None; }
            if place_selection { return Some(Timestamp(expiry)); }
            let writes = crate::typed::derive::witness_expiry(defined, generation, row, latest, expiry);
            let matched = witness.footprint().matcher(use_as).commit(&writes, |_, _| true, |_| true);
            (matched == rtdb_index_witness::footprint::Effect::Recheck).then_some(Timestamp(expiry))
        }).min()
    } else {
        None
    };
    let expiry = expiry.into_iter().chain(corpus_expiry).min();
    Ok(Some(WitnessPart { commits, router, epoch, expiry, summary_slices, summary_kept, kept_commits, conflict: None }))
}

pub(super) fn ledger_erase_after(
    meta: &rtdb_fold_persisted::history::DbHead, boundary: &rtdb_fold_core::erasure::LedgerBoundary, since: Version,
) -> bool {
    meta.erase_on_history(boundary.issuer, boundary.version.0).is_none_or(|at| at > since)
}

/// A ledger erase can take effect without an entry in the local row change index.
pub(super) fn inherited_erase_since(view: &View<'_>, table: &TableRef, selection: &Predicate, since: Version) -> bool {
    let snapshot = view.head.snapshot();
    let Some(rows) = snapshot.lineage_erasures().boundaries(table) else { return false; };
    let meta = view.meta();
    let class = snapshot.placement(table);
    let places = (class.placed_by_key_place() && !selection.places.is_empty() && selection.families.is_empty())
        .then(|| selection.places.iter().map(|place| {
            crate::typed::placer::place_in(snapshot.lineage_keys(), class, place)
        }).collect::<BTreeSet<_>>());
    rows.iter().any(|(iid, boundaries)| {
        places.as_ref().is_none_or(|places| places.contains(&rtdb_value::cell::Cell::At(iid.cell()).place()))
            && boundaries.iter().any(|boundary| {
                boundary.issuer != meta.head().basis.database_id()
                    && ledger_erase_after(meta, boundary, since)
            })
    })
}

fn history_erased_since<'a>(
    view: &View<'_>, table: &TableRef, keys: impl Iterator<Item = &'a [u8]>, since: Cut,
) -> Result<bool> {
    let erasures = view.head.snapshot().lineage_erasures();
    let boundaries = erasures.boundaries(table);
    let masks = erasures.table(table);
    let meta = view.meta();
    let since = since.basis.version();
    for key in keys {
        let iid = view.reads.entity_iid(table, &entity_id(key))?;
        let erased_since = match boundaries.and_then(|rows| rows.get(&iid)) {
            Some(boundaries) => boundaries.iter().any(|boundary| ledger_erase_after(meta, boundary, since)),
            // Locally staged marks are already on this history and have no ledger entry yet.
            None => masks.is_some_and(|masks| {
                masks.mark(iid).is_some_and(|mark| mark.version > since.0)
                    || masks.exact().any(|(erased, _, (_, at))| erased == iid && at > since.0)
            }),
        };
        if erased_since { return Ok(true); }
    }
    Ok(false)
}

fn membership_commits(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    table: &TableRef, memberships: &[&rtdb_index_witness::witness::MembershipRange],
    scope: &rtdb_value::labels::ReaderScope, owns: Option<OwnsTablePlace<'_>>,
) -> Result<Option<BTreeMap<u64, rtdb_index::section::IndexDelta>>> {
    let at = witness.cut();
    let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(None); };
    let Some(defined) = definitions.get(&name) else { return Ok(None); };
    let generation = view.meta().table(table).map_or(0, |current| current.generation);
    let registry = cells::definitions();
    let definition_id = view.reads.entity_iid(&registry, &entity_id(&cells::definition_id(&name)))?;
    let sections: BTreeSet<_> = rtdb_typed::index_projection::section_keys(&defined.def, generation).map(|(_, _, key)| key).collect();
    if memberships.iter().any(|membership| !sections.contains(&membership.section))
        || view.reads.point(&registry, definition_id)?.iter().any(|event| event_after(event, at))
    {
        return Ok(None);
    }
    let predicate = Predicate {
        table: name.clone(), places: memberships.iter().map(|membership| membership.place.clone()).collect(), families: BTreeSet::new(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    };
    if inherited_erase_since(view, table, &predicate, at.basis.version()) {
        return Ok(None);
    }
    let mut keys = changed_rows(view, &name, &predicate, at.basis.version())?;
    keys.retain(|key| rtdb_value::place::split_key(key).is_some_and(|(place, _)| {
        owns.is_none_or(|owns| owns(table, place, Some(key)))
    }));
    let histories = points(view, table, keys)?;
    if history_erased_since(view, table, histories.iter().map(|(key, _)| key.as_slice()), at)? {
        return Ok(None);
    }
    let visibility = view.meta().visibility(table);
    let access = scope.for_table(visibility.is_some());
    let label = visibility.map(|visibility| visibility.column.as_str());
    let histories = histories.into_iter().flat_map(|(_, events)| unmasked(view, table, events)).collect::<Vec<_>>();
    crate::typed::derive::witness_commits(defined, generation, histories, at, Some(predicate.valid), access, label, witness.footprint()).map(Some)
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
        super::receipts::lookup_view(set, head, &rtdb_format::log_record::AlignedRecordFacts, |view| {
            witness_part_at(view, &definitions(view)?, witness, scope, use_as, Some(owns), None)
        })
    }).await?;
    part.ok_or_else(|| {
        use rtdb_index::read_token::TokenPayload;
        rtdb_index::read_token::DerivedReadToken::invalid()
    })
}

fn require_witness_through(witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, through: Version) -> Result<()> {
    if witness.cut().basis.position() > through.0 {
        use rtdb_index::read_token::TokenPayload;
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    }
    Ok(())
}

fn merge_witness_parts(parts: Vec<WitnessPart>, through: Version) -> WitnessPart {
    let mut merged: BTreeMap<u64, (rtdb_index::section::IndexDelta, bool)> = BTreeMap::new();
    let (mut router, mut epoch, mut expiry, mut conflict) = (None, None, None, None);
    let mut summary_slices = Vec::new();
    let mut summary_kept = Vec::new();
    let mut kept_commits = BTreeMap::<_, Vec<_>>::new();
    for part in parts {
        for (position, (writes, new_member)) in part.commits.into_iter().filter(|(position, _)| *position <= through.0) {
            let slot = merged.entry(position).or_default();
            for (key, entries) in writes {
                slot.0.entry(key).or_default().extend(entries);
            }
            slot.1 |= new_member;
        }
        router = router.into_iter().chain(part.router.filter(|version| *version <= through)).min();
        epoch = epoch.into_iter().chain(part.epoch.filter(|version| *version <= through)).min();
        expiry = expiry.into_iter().chain(part.expiry).min();
        summary_slices.extend(part.summary_slices);
        summary_kept.extend(part.summary_kept);
        for (position, counts) in part.kept_commits.into_iter().take_while(|(at, _)| *at <= through.0) {
            kept_commits.entry(position).or_default().extend(counts);
        }
        conflict = conflict.into_iter().chain(part.conflict).min();
    }
    WitnessPart { commits: merged, router, epoch, expiry, summary_slices, summary_kept, kept_commits, conflict }
}

/// The first conflict of a witnessed guard over the owners at its ordered predecessor.
/// The caller checks the common cut and collects each part in unchanged mode under the effective read scope.
pub fn judge_unchanged_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version,
) -> Result<Option<Version>> {
    require_witness_through(witness, through)?;
    let WitnessPart { commits, router, epoch, conflict, .. } = merge_witness_parts(parts, through);
    Ok(conflict.or_else(|| first_recheck(witness, Use::Unchanged, commits).into_iter().chain(router).chain(epoch).min()))
}

/// Folds the owner's observations at one retained cut into the live witness's next verdict.
/// All signs of one version are compared together, including changes in different owner parts.
pub fn judge_witness_parts(
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, parts: Vec<WitnessPart>, through: Version, now: Timestamp,
) -> Result<super::LiveWitness> {
    require_witness_through(witness, through)?;
    let WitnessPart { commits: merged, router, epoch, expiry, summary_slices, summary_kept, mut kept_commits, conflict } = merge_witness_parts(parts, through);
    // A stale definition seen past the judged cut invalidates at that cut.
    if let Some(conflict) = conflict {
        return Ok(super::LiveWitness::Invalidated { at: conflict.min(through) });
    }
    let unordered = router.into_iter().chain(epoch).min();
    if let Some(mut clock) = witness.footprint().summary_clock(witness.cut(), witness.selection().valid.section_window(), summary_slices, summary_kept) {
        let mut matcher = witness.footprint().matcher(Use::Live);
        for (position, (writes, new_member)) in merged {
            if unordered.is_some_and(|at| at.0 <= position) { break; }
            if let Some(time) = writes.values().flatten().next().map(|entry| Timestamp(entry.time))
                && (new_member || clock.commit(time, writes, kept_commits.remove(&position).unwrap_or_default(), &mut matcher) == Matched::Recheck)
            {
                return Ok(super::LiveWitness::Invalidated { at: Version(position) });
            }
        }
        // A router or epoch change invalidates at its own version; only the clock invalidates at the judged cut.
        if router.is_some() || epoch.is_some() || expiry.is_some_and(|expiry| expiry <= now)
            || clock.advance(now, &mut matcher) == Matched::Recheck
        {
            return Ok(super::LiveWitness::Invalidated { at: unordered.unwrap_or(through) });
        }
        return Ok(super::LiveWitness::Stable { expiry: clock.next().into_iter().chain(expiry).min() });
    }
    let first = first_recheck(witness, Use::Live, merged).into_iter().chain(router).chain(epoch).min();
    Ok(match (first, expiry) {
        (Some(at), _) => super::LiveWitness::Invalidated { at },
        (None, Some(expiry)) if expiry <= now => super::LiveWitness::Invalidated { at: through },
        (None, expiry) => super::LiveWitness::Stable { expiry },
    })
}

/// Evaluate an already redeemed live witness at one held head, using the
/// same authorized, ordered evidence as a searching mutation.
pub async fn live_witness(
    head: &HeadState, buffers: &Arc<rtdb_unit_store::cache::BufferPool>, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>,
    scope: &rtdb_value::labels::ReaderScope, now: Timestamp,
) -> Result<super::LiveWitness> {
    let mut admission = rtdb_catalog::Admission::read(buffers.read_memory())?;
    let (part, _) = super::read_until(head, buffers, &mut admission, BTreeSet::from([whole_table(&cells::definitions())]), |set| {
        super::receipts::lookup_view(set, head, &rtdb_format::log_record::AlignedRecordFacts, |view| {
            witness_part_at(view, &definitions(view)?, witness, scope, Use::Live, None, None)
        })
    }).await?;
    let Some(part) = part else {
        use rtdb_index::read_token::TokenPayload;
        return Err(rtdb_index::read_token::DerivedReadToken::invalid());
    };
    judge_witness_parts(witness, vec![part], head.applied_version().max(head.cut().basis.version()), now)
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
