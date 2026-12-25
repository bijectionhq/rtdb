//! Reads the versions selected by an issuer or a member resolving a family erase.

use super::{*, lowering::{EngineOp, TypedBatch, erase_posted, lower_onto, lowered}, part_room::{rows_to_read, units_left, versions_that_fit}};
use rtdb_fold_persisted::persisted::{CarrierRead, Carriers, Told};
use rtdb_typed::{erase::{stray_posting::goes_alone, row_ends::Ending}, submit::RowEnds};
use rtdb_value::unit_digest::UnitDigest;
use crate::{transact::left_counts::LeftCounts, typed::derive::RowHistories};

/// What the erases of one batch find: the versions that they name, and how many more a row has than `versions` holds.
#[derive(Default)]
pub(super) struct UnitVersions {
    pub versions: Vec<UnitVersion>,
    pub beyond: BTreeMap<(TableName, Vec<u8>), usize>,
    /// The ends of each row.
    pub ends: BTreeMap<(TableName, Vec<u8>), RowEnds>,
    /// For each erased unit how many of its entries lead to no version that the erase can name ([`goes_alone`]).
    pub strays: BTreeMap<Vec<u8>, usize>,
}

impl UnitVersions {
    /// Counts those of `found`, the entries of one row by the numbers of their `units`, whose unit no version of the row carries.
    /// The read shows no entry that another database erased.
    fn stray(&mut self, units: &[&Vec<u8>], found: &BTreeSet<usize>, carried: impl Fn(&Vec<u8>) -> bool) {
        for unit in found.iter().filter_map(|number| units.get(*number)) {
            if goes_alone(carried(unit), false) { *self.strays.entry(unit.to_vec()).or_default() += 1; }
        }
    }
}

/// Every stored version, in every typed table, that carries a unit that `submit` erases and that no erase already hides, over
/// the rows each table's unit index names for them: the exact versions an erase by unit masks. A dropped table and an earlier
/// generation of a live one count, since their versions stay stored and an older instant still reads them.
///
/// A hold copies the image of each version, and a lift reads the hold of each copy, so those versions are read whole. Of any
/// other row the erase needs the names alone. One that the batch changes itself has to be named in this record. Of the rest it
/// takes no more versions than one record names: past that the judge leaves the row to later records
/// ([`rtdb_typed::erase::parts`]).
pub(super) fn unit_versions(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, submit: &adapter::Submit) -> Result<UnitVersions> {
    use rtdb_typed::erase::parts::{ERASE_PART_BYTES, VERSION_BYTES};

    let units = submit.erased_units();
    let numbered: Vec<&Vec<u8>> = units.iter().collect();
    let ranges: Vec<KeyRange> = units.iter().map(|unit| index::unit_entries(unit)).collect();
    let dropped = dropped_typed_tables(view, definitions);
    let carrying = carrying_keys(view, definitions, &dropped, &ranges)?;
    let copies = submit.erases_under_hold();
    let whole = |name: &TableName| copies || name.is_legal_hold();
    let (imaged, named): (Vec<_>, Vec<_>) = carrying.into_iter().partition(|(name, _, _)| whole(name));
    let digests = std::sync::Arc::new(units.iter().map(|unit| rtdb_value::unit_digest::UnitDigest::of(unit).0).collect::<BTreeSet<_>>());
    let changed: BTreeSet<_> = submit.rows().into_iter()
        .chain(submit.removable().into_iter().filter_map(|(table, key)| Some((table, key?)))).collect();
    let part = usize::try_from(ERASE_PART_BYTES / VERSION_BYTES).unwrap_or(usize::MAX).saturating_add(1);
    let named = all_read(named.into_iter().flat_map(|(name, _, keys)| keys.into_iter().map(move |(key, entries)| ((name.clone(), key), entries))).map(|(row, entries)| {
        let table = row.0.table_ref();
        let iid = view.reads.entity_iid(&table, &entity_id(&row.1))?;
        let within = !changed.contains(&row) && !rtdb_typed::erase::binding::is_system_table(&row.0);
        let most = if within { part } else { usize::MAX };
        let units = std::sync::Arc::clone(&digests);
        Ok((row, entries, view.reads.carriers(CarrierRead { table, iid, units, told: Told::Sought, emptied: false, most })?))
    }));
    let imaged = all_read(imaged.into_iter().map(|(name, defined, keys)| {
        let rows = points(view, &name.table_ref(), keys.keys().cloned().collect())?;
        Ok((name, defined, rows, keys))
    }));
    let mut found = UnitVersions::default();
    for ((table, key), entries, carriers) in named? {
        found.stray(&numbered, &entries, |unit| carriers.later.contains(unit) || carriers.versions.values().any(|units| units.contains(unit)));
        found.versions.extend(carriers.versions.iter().map(|(version, units)| UnitVersion {
            table: table.clone(), key: key.clone(), version: *version, units: units.clone(), row: None, origin: version.version,
        }));
        found.ends.insert((table.clone(), key.clone()), carriers.ends.clone());
        if carriers.beyond != 0 { found.beyond.insert((table, key), carriers.beyond); }
    }
    for (name, defined, rows, keys) in imaged? {
        let first = found.versions.len();
        carriers(view, name, defined, rows, &units, &mut found)?;
        let mut carried = BTreeMap::<Vec<u8>, BTreeSet<Vec<u8>>>::new();
        for version in found.versions.iter().skip(first) { carried.entry(version.key.clone()).or_default().extend(version.units.iter().cloned()); }
        for (key, entries) in keys {
            found.stray(&numbered, &entries, |unit| carried.get(&key).is_some_and(|units| units.contains(unit)));
        }
    }
    Ok(found)
}

/// Reads the protected cut's primary history using retained definitions from the typed registry.
/// A retired unit index cannot establish that its table generation held no matching version.
pub async fn retained_hold_versions(
    head: &super::super::HeadState,
    buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    admission: &mut rtdb_catalog::Admission,
    units: &BTreeSet<Vec<u8>>,
) -> Result<Vec<adapter::FamilyHoldVersion>> {
    use rtdb_fold_persisted::persisted::retained_table_history;
    use rtdb_lineage::lineage::hold_fence::fenced;
    use rtdb_value::coord::DatabaseId;

    let registry = cells::definitions();
    let mut definitions = BTreeMap::<_, BTreeMap<_, _>>::new();
    let registered = retained_table_history(head, buffers, &registry, admission, |event| {
        let version = event.header().version().transaction_version();
        let definition = cells::decode_definition_bytes(cells::event_binary(event, cells::DEFINITION_CELL));
        Ok(Some((version, definition)))
    }).await?;
    for (version, defined) in registered {
        let defined = defined?;
        let table = defined.def.table.table_ref();
        let branch = head.meta.definition_at_version(&table, version).filter(|branch| !branch.dropped);
        if let Some(branch) = branch {
            definitions.entry(table).or_default().entry(branch.generation)
                .or_insert_with(|| (defined, branch.visibility.as_ref().map(|rule| rule.column.clone())));
        }
    }

    let tables: BTreeSet<_> = head.catalog().tables().chain(head.snapshot().table_names()).chain(definitions.keys()).cloned().collect();
    let mut versions = Vec::new();
    for table in tables {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        if name.is_legal_hold() || rtdb_typed::erase::binding::is_system_table(&name)
            || rtdb_typed::bound::is_bound_table(&name)
        {
            continue;
        }
        let found = retained_table_history(head, buffers, &table, admission, |event| {
            let mut attached = false;
            for unit in cells::event_units(event, &name)? {
                attached |= units.contains(unit?);
            }
            if !attached { return Ok(None); }
            let project = || {
                let header = event.header();
                let version = header.version().transaction_version();
                let branch = head.meta.definition_at_version(&table, version)
                    .filter(|branch| !branch.dropped).ok_or_else(fenced)?;
                let (defined, label_column) = definitions.get(&table)
                    .and_then(|generations| generations.get(&branch.generation)).ok_or_else(fenced)?;
                let basis = cells::event_written_basis(event).ok_or_else(fenced)?;
                let key = cells::event_binary(event, typed::ID).ok_or_else(fenced)?;
                let row = cells::event_row(defined, event, key)?;
                let source = UnitVersion {
                    table: name.clone(),
                    key: key.to_vec(),
                    units: row.units.clone(),
                    version: VersionAt { system_from: header.system_from, version: version.0, ordinal: header.ordinal() },
                    row: Some(row),
                    origin: basis.position(),
                };
                Ok(adapter::FamilyHoldVersion {
                    database: DatabaseId(basis.database_id()),
                    source,
                    label_column: label_column.clone(),
                    presence: Default::default(),
                })
            };
            Ok(Some(project()))
        }).await?;
        versions.extend(found.into_iter().collect::<Result<Vec<_>>>()?);
    }
    // The fence visits the issuer too. A native sample has no primary
    // history or unit posting and must never lower to Write::Erase.
    let masks = head.snapshot().lineage_erasures();
    for (version, key, ordinal, sample) in head.meta.instant_series()
        .retained_samples(units, |unit| masks.closes_in_memory(&unit.0), admission)?
    {
        let table = TableName::new(&key.table.schema, &key.table.table).ok_or_else(fenced)?;
        let branch = head.meta.definition_at_version(&key.table, version)
            .filter(|branch| !branch.dropped).ok_or_else(fenced)?;
        let label = branch.visibility.as_ref().map(|rule| rule.column.clone());
        let ancestors = head.meta.ancestors();
        let writer = rtdb_fold_core::ancestry::Ancestor::holder(ancestors, version.0).and_then(|at| ancestors.get(at))
            .map_or_else(|| head.meta.head().basis.database_id(), |ancestor| ancestor.database_id);
        let held = sample.hold_version(&table, &key.place, &key.series_id, version.0, ordinal, DatabaseId(writer), label)
            .ok_or_else(fenced)?;
        versions.push(held);
    }
    Ok(versions)
}

/// What the versions that a part names carry.
#[derive(Clone, Copy)]
enum Names<'a> {
    /// One of the units with these digests, in any typed table. Only the postings of these units go.
    Units(&'a BTreeSet<[u8; 32]>),
    /// The unit with this digest, in `sys.held`: the copies of one preparation. No erase closes their other units, so every
    /// posting of such a copy goes with it.
    Copies(&'a [u8; 32]),
}

/// The versions one part of a resolution names, by row, each with the digests of its postings that no later part needs and the
/// ends that no version left has. A row without versions here only loses postings that lead to nothing ([`goes_alone`]).
type Part = BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<[u8; 32]>, BTreeSet<i64>)>;

/// About how many bytes of versions one part goes through, in the unit column alone. The rows that it did not reach are the
/// next part's.
const PART_READ_BYTES: u64 = 64 << 20;

/// The first stored versions, in the order of their tables and keys, that carry a unit whose digest is one of `units` and
/// that no erase already hides, up to about `budget` bytes of a record and [`PART_READ_BYTES`] of histories, and whether more
/// follow. This is what a resolution of a family erase names, holding the units' digests alone.
/// A posting whose versions an earlier erase of another unit has emptied goes too, without a version. An ancestor's entry can have
/// taken it already, and then the part passes over it.
/// The versions that an entry of its ancestors names are hidden already, one by one. Every other version that its history
/// holds is found, an inherited one too: a restore in place can have taken it back in the ancestor before the erase. An
/// ancestor's erase of the same row and unit hides no posting here
/// ([`rtdb_fold_core::erasure::LineageErasures::for_family_resolution_reads`]).
/// A version that a pass emptied before this member named it lists no unit any more. The posting still leads to its row, and it is
/// named by its place and time. The row's bounds stay charged for it, since what it was charged is gone with its content.
/// A part names nothing twice for the same reason: the masks of the parts before it hide what they named. They are in the ledger, so a part after a restart goes on
/// there too. It holds of a row no more versions than it can name, whatever the length of the history
/// ([`rtdb_fold_persisted::persisted::CarrierRead`]).
fn part_versions(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, names: Names<'_>, budget: u64,
) -> Result<(Part, bool)> {
    let held;
    let (definitions, dropped, ranges) = match names {
        Names::Units(units) => (definitions, dropped_typed_tables(view, definitions), units.iter().map(index::digest_entries).collect::<Vec<KeyRange>>()),
        Names::Copies(unit) => {
            let table = typed::legal_hold_definition().table;
            held = definitions.get(&table).map(|defined| (table, defined.clone())).into_iter().collect::<BTreeMap<_, _>>();
            (&held, Vec::new(), vec![index::digest_entries(unit)])
        }
    };
    let (sought, told) = match names {
        Names::Units(units) => (units.clone(), Told::Sought),
        Names::Copies(unit) => ([*unit].into(), Told::Every),
    };
    let digests: Vec<[u8; 32]> = sought.iter().copied().collect();
    let units = std::sync::Arc::new(sought);
    // No pass empties a copy before its removal, so there every version still tells its units.
    let emptied = matches!(names, Names::Units(_));
    let most = usize::try_from(budget / rtdb_typed::erase::parts::VERSION_BYTES).unwrap_or(usize::MAX).saturating_add(1);
    let mut rows = Vec::new();
    for (name, _, keys) in carrying_keys(view, definitions, &dropped, &ranges)? {
        rows.extend(keys.into_iter().map(|(key, found)| (name, key, found.into_iter().filter_map(|at| digests.get(at).copied()).collect::<BTreeSet<_>>())));
    }
    let mut left = PartRoom { budget, spent: 0 };
    let mut part = Part::new();
    let (mut done, mut bytes) = (0, 0u64);
    while done < rows.len() {
        let next = rows_to_read(bytes, done, PART_READ_BYTES, part.is_empty(), budget <= crate::request::FamilyResolution::LEAST_BUDGET);
        if next == 0 { return Ok((part, true)); }
        let chunk: Vec<_> = rows.iter().skip(done).take(next).collect();
        done += chunk.len();
        let read = all_read(chunk.into_iter().map(|(name, key, found)| {
            let table = name.table_ref();
            let iid = view.reads.entity_iid(&table, &entity_id(key))?;
            let units = std::sync::Arc::clone(&units);
            let found: BTreeSet<[u8; 32]> = found.iter().copied().map(|digest| Ok((digest, took_posting(view, name, &digest, key)?)))
                .collect::<Result<Vec<_>>>()?.into_iter().filter(|(_, taken)| !taken).map(|(digest, _)| digest).collect();
            Ok((*name, key, found, view.reads.carriers(CarrierRead { table, iid, units, told, emptied, most })?))
        }))?;
        for (name, key, found, carriers) in read {
            bytes = bytes.saturating_add(carriers.read);
            if carriers.versions.is_empty() {
                if found.is_empty() { continue; }
                if !left.fits(key.len(), found.len()) { return Ok((part, true)); }
                part.insert((name.clone(), key.clone()), (BTreeSet::new(), found, BTreeSet::new()));
                continue;
            }
            let Some((named, postings, whole)) = left.take(key.len(), carriers, &found) else { return Ok((part, true)) };
            let expiries = carriers.ends.taken(named.iter().copied(), []);
            part.insert((name.clone(), key.clone()), (named, postings, expiries));
            if !whole { return Ok((part, true)); }
        }
    }
    Ok((part, false))
}

/// The room one part has left.
struct PartRoom {
    budget: u64,
    spent: u64,
}

impl PartRoom {
    /// Whether `postings` entries of one row still fit that go without a version, and takes their room. An empty part always takes
    /// them, so each part advances.
    fn fits(&mut self, key: usize, postings: usize) -> bool {
        let bytes = rtdb_typed::erase::parts::posting_bytes(key).saturating_mul(postings as u64);
        if self.spent != 0 && self.spent.saturating_add(bytes) > self.budget { return false; }
        self.spent = self.spent.saturating_add(bytes);
        true
    }

    /// The oldest of one row's versions that still fit, the digests of the units of them that no version left behind carries,
    /// and whether that is all of them. `found` are the digests whose postings lead to the row. A version that lists no unit
    /// could have carried any of them, so it counts as carrying them all. A posting that no version carries goes too. `None` where
    /// the part is full. An empty part always takes one version, so each part advances.
    fn take(
        &mut self, key: usize, carriers: &Carriers, found: &BTreeSet<[u8; 32]>,
    ) -> Option<(BTreeSet<VersionAt>, BTreeSet<[u8; 32]>, bool)> {
        use rtdb_typed::erase::parts::{VERSION_BYTES, end_bytes, row_bytes};
        let Carriers { versions, later, beyond, later_emptied, ends, .. } = carriers;
        // Each version can take one entry of its end with it.
        let version = if ends.held.is_empty() { VERSION_BYTES } else { VERSION_BYTES + end_bytes(key) };
        let mut numbers = BTreeMap::<[u8; 32], (Vec<u8>, usize)>::new();
        let mut number = |units: &BTreeSet<Vec<u8>>, emptied: bool| -> Vec<usize> {
            let told = units.iter().map(|unit| (UnitDigest::of(unit).0, unit.clone()));
            let could = found.iter().filter(|_| emptied).map(|digest| (*digest, digest.to_vec()));
            told.chain(could).map(|(digest, unit)| {
                let next = numbers.len();
                numbers.entry(digest).or_insert((unit, next)).1
            }).collect()
        };
        let carried: Vec<Vec<usize>> = versions.values().map(|units| number(units, units.is_empty())).collect();
        let rest = number(later, *later_emptied);
        for digest in found {
            let next = numbers.len();
            numbers.entry(*digest).or_insert((digest.to_vec(), next));
        }
        let row = row_bytes(key, numbers.values().map(|(unit, _)| unit));
        // A long history does not start in a part that others filled: only a row no part holds whole is split.
        let room = versions_that_fit(self.budget, self.spent, row, version, versions.len())?;
        let whole = room == versions.len() && *beyond == 0;
        let left = units_left(&carried, &rest, room, numbers.len());
        let named: BTreeSet<VersionAt> = versions.keys().take(room).copied().collect();
        self.spent = self.spent.saturating_add(row).saturating_add(version.saturating_mul(named.len() as u64));
        let postings = numbers.into_iter().filter(|(_, (_, number))| left.get(*number) == Some(&false)).map(|(digest, _)| digest).collect();
        Some((named, postings, whole))
    }
}

/// Whether another database of the chain erased the entry of the unit with `digest` that names the row at `key` of `name`. The
/// reads of a resolution show such an entry, and the member hides it by the ancestor's entry once it has resolved.
fn took_posting(view: &View<'_>, name: &TableName, digest: &[u8; 32], key: &[u8]) -> Result<bool> {
    let units = Index::Units.of(name);
    let (place, _) = rtdb_value::place::split_key(key).ok_or_else(invalid_record)?;
    let entry = [digest.as_slice(), key].concat();
    let iid = rtdb_value::id::RowIids::new(view.snapshot().lineage_keys().table(&units), view.snapshot().placement(&units).clone())
        .of(&entity_id(&entry), Some(&entity_id(place))).ok_or_else(invalid_record)?;
    Ok(view.snapshot().lineage_erasures().took_posting(&units, iid))
}

/// The typed tables whose newest definition is a drop. Their rows and their unit postings stay stored, and nothing but
/// this list leads to them.
fn dropped_typed_tables(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>) -> Vec<TableName> {
    let dropped: BTreeSet<&TableRef> = view.meta().dropped_tables().collect();
    dropped.iter().filter_map(|table| TableName::new(&table.schema, &table.table))
        .filter(|name| !definitions.contains_key(name) && dropped.contains(&Index::Units.of(name))).collect()
}

/// Each typed table, a dropped one without its definition, and the storage keys the `units` index entries in `ranges` name,
/// each with the numbers of the ranges that name it.
/// Every erase by unit finds its rows here, so a database that lacks entries of inherited rows is refused before the seek.
#[allow(clippy::type_complexity)]
fn carrying_keys<'d>(
    view: &View<'_>, definitions: &'d BTreeMap<TableName, Defined>, dropped: &'d [TableName], ranges: &[KeyRange],
) -> Result<Vec<(&'d TableName, Option<&'d Defined>, BTreeMap<Vec<u8>, BTreeSet<usize>>)>> {
    if !ranges.is_empty() { view.meta().require_index_rows()?; }
    let tables = definitions.iter().map(|(name, defined)| (name, Some(defined))).chain(dropped.iter().map(|name| (name, None)));
    all_read(tables.map(|(name, defined)| {
        let units = Index::Units.of(name);
        let entries = all_read(ranges.iter().map(|(lo, hi)| view.reads.keys(&units, lo, hi)))?;
        let mut keys = BTreeMap::<Vec<u8>, BTreeSet<usize>>::new();
        for (at, entries) in entries.into_iter().enumerate() {
            for key in entries.iter().filter_map(|entry| index::unit_row(entry)) { keys.entry(key).or_default().insert(at); }
        }
        Ok((name, defined, keys))
    }))
}

/// Adds to `found` each version of the read `rows` of one table that carries one of `erased` and that no erase already hides.
///
/// A put of a dropped table or an earlier generation shows no image: its definition is gone, and a hold takes the image from the
/// evidence captured before the decision ([`retained_hold_versions`]).
fn carriers(
    view: &View<'_>, name: &TableName, defined: Option<&Defined>, rows: Vec<(Vec<u8>, &[StoredEvent])>,
    erased: &BTreeSet<Vec<u8>>, found: &mut UnitVersions,
) -> Result<()> {
    let table = name.table_ref();
    let generation = view.meta().table(&table).map_or(0, |definition| definition.generation);
    for (key, events) in rows {
        let id = &key;
        let mut ends = RowEnds::default();
        // A version an erase already hides is dropped, and one an erase by unit named reads as its tombstone, so
        // neither is found again; nothing below an erase of the whole entity is found either, whether or not its
        // masks are loaded yet.
        for event in unerased_carriers(unmasked_generation(view, &table, 0, events)) {
            let version = VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() };
            if let StoredOperation::Put(stored) = &event.operation && let Ok(Some(at)) = rtdb_fold_persisted::typed_cell::end_of(stored) {
                ends.held.push(Ending { name: version.into(), at });
            }
            let (units, row) = match &event.operation {
                StoredOperation::Put(stored) => {
                    let current = !rtdb_fold_persisted::census::predates_generation(generation, cells::written_position(stored));
                    match defined.filter(|_| current) {
                        Some(defined) => {
                            let row = cells::row(defined, id, event.valid_time, stored)?;
                            (row.units.clone(), Some(row))
                        }
                        None => (cells::attached_units(stored, name)?, None),
                    }
                }
                StoredOperation::Delete(units) => (units.iter().map(<[u8]>::to_vec).collect(), None),
                StoredOperation::Erase | StoredOperation::Redacted => continue,
            };
            if !units.is_disjoint(erased) {
                let origin = match &event.operation {
                    StoredOperation::Put(_) => rtdb_format::event::written_basis(&event).map_or(0, |basis| basis.position()),
                    _ => version.version,
                };
                found.versions.push(UnitVersion { table: name.clone(), key: key.clone(), version, units, row, origin });
            }
        }
        found.ends.insert((name.clone(), key), ends);
    }
    Ok(())
}

/// The bound rows a resolution has read, at its erase time.
struct BoundRows {
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    at: Timestamp,
}

impl rtdb_typed::judge::StoredRows for BoundRows {
    fn versions(&self, table: &TableName, key: &[u8]) -> std::result::Result<Cow<'_, [typed::Row]>, Refusal> {
        self.rows.get(&(table.clone(), key.to_vec())).map(|rows| Cow::Borrowed(rows.as_slice())).ok_or(Refusal::EvidenceUnavailable)
    }

    fn time(&self) -> i64 { self.at.0 }
}

/// Settles the bounds of the rows a resolution ends, as the commit judge settles an erase by unit.
fn settle_ended(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, ended: &[(TableName, typed::Row, BTreeSet<String>)], at: Timestamp,
) -> Result<Vec<adapter::Write>> {
    let ended = ended.iter().map(|(table, row, lacks)| Ok((definitions.get(table).ok_or_else(invalid_record)?, row, lacks)))
        .collect::<Result<Vec<_>>>()?;
    let mut stored = BoundRows { rows: BTreeMap::new(), at };
    loop {
        match rtdb_typed::judge::settle_erased(&stored, ended.iter().copied()) {
            Ok(writes) => return Ok(writes),
            Err(Refusal::BoundUnread { keys }) => super::predecessor::read_bound_rows(view, definitions, keys, &mut stored.rows)?,
            Err(Refusal::StoredContradiction { table }) => return Err(super::super::checked::stored_contradiction(view.cut.basis, &table)),
            Err(_) => return Err(invalid_record()),
        }
    }
}

/// The operations of a member's resolution at `cut`: the erase of each version of its own history carrying one of `units`,
/// with the change entry of each row it erases, the expiry carries of the rows that ends, and the ledger rows of the
/// bounds that charged them. They name about `budget` bytes of versions, and the answer says whether a later part has more
/// to name.
pub(in crate::transact) fn resolution_ops(
    view: &View<'_>, units: &BTreeSet<[u8; 32]>, cut: Cut, budget: u64,
) -> Result<Named> {
    named_ops(view, Names::Units(units), cut, budget)
}

/// The operations that take about `budget` bytes of the held copies away whose unit has the digest `unit`, with all their
/// index entries, and whether more are left.
pub(in crate::transact) fn removal_ops(view: &View<'_>, unit: &[u8; 32], cut: Cut, budget: u64) -> Result<(Lowered, bool)> {
    named_ops(view, Names::Copies(unit), cut, budget).map(|named| (named.ops, named.more))
}

/// What one part of a resolution does.
pub(in crate::transact) struct Named {
    pub ops: Lowered,
    /// Whether a later part has more to name.
    pub more: bool,
    /// What the rows of the part leave counted wrong.
    pub left: LeftCounts,
}

fn named_ops(view: &View<'_>, names: Names<'_>, cut: Cut, budget: u64) -> Result<Named> {
    let at = cut.system_time;
    let definitions = definitions(view)?;
    let (rows, more) = part_versions(view, &definitions, names, budget)?;
    let (strays, rows): (Vec<_>, Vec<_>) = rows.into_iter().partition(|(_, (versions, ..))| versions.is_empty());
    let rows = all_read(rows.into_iter().map(|((table, key), (versions, carried, expiries))| {
        // A dropped table shows no row, so nothing visible ends and no bound or expiry is settled.
        let Some(defined) = definitions.get(&table) else { return Ok((table, key, versions, carried, expiries, false, Vec::new(), Vec::new(), BTreeSet::new(), None)) };
        let table_ref = table.table_ref();
        let iid = view.reads.entity_iid(&table_ref, &entity_id(&key))?;
        // What the erase ends for a reader stands at the cut. A timeline counts each of its slices.
        // A cell that no reader decodes keeps no row from its erase, so the row is read without it.
        let events = unmasked(view, &table_ref, view.reads.standing(&table_ref, iid, Timestamp::MIN)?);
        let read = |event: &StoredEvent, valid, stored: &_| cells::erased_row(defined, &key, valid, stored, &untold(view, defined, &table_ref, event));
        let lacks: BTreeSet<String> = events.iter().filter(|event| versions.contains(&VersionAt {
            system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
        })).flat_map(|event| untold(view, defined, &table_ref, event)).collect();
        let ended = rtdb_fold_persisted::persisted::selected_event(&events, at, None)
            .filter(|event| versions.contains(&VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }))
            .filter(|event| matches!(&event.operation, StoredOperation::Put(_)));
        let mut expired = Vec::new();
        // A timeline is charged for every slice of the erased versions that is still visible, whatever instant it holds at.
        let slices: Option<Vec<typed::Row>> = if defined.def.valid_time()
            && (rtdb_typed::bound::bounded(&defined.def).next().is_some() || defined.staged.iter().any(|stage| stage.seed.is_some()))
        {
            Some(cells::visible_versions_as(defined, events.iter().map(Cow::as_ref), |_| true, read)?.into_iter()
                .filter(|(event, _)| versions.contains(&VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }))
                .map(|(_, row)| row).collect())
        } else {
            None
        };
        let row = match ended.map(|event| (event, &event.operation)) {
            Some((event, StoredOperation::Put(stored))) => Some(read(event, event.valid_time, stored)?),
            _ => None,
        };
        // No group of a total is guessed from a row that does not tell a cell.
        if defined.def.expires && lacks.is_empty() && let Some(ended) = ended && let Some(event) = expired_put(&key, ended, at)? {
            for projection in rtdb_typed::index_projection::expiry_fold_projections(defined, at.0) {
                let group = expiry_group(defined, projection, at, ended, &event)?;
                expired.push((projection, ExpiredEvent { group, ..event.clone() }));
            }
        }
        let ends_visible = row.is_some();
        let expires = row.as_ref().and_then(|row| row.expires);
        let erased = slices.unwrap_or_else(|| row.into_iter().collect());
        Ok((table, key, versions, carried, expiries, ends_visible, erased, expired, lacks, expires))
    }))?;
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let mut batch = TypedBatch::new(cut.basis.position());
    // No row changes with these entries, so no guard on a row hears of them.
    for ((table, key), (_, digests, _)) in strays {
        for entry in index::posting_ends(&table, &key, digests).ok_or_else(invalid_record)? {
            batch = batch.entry(entry, super::lowering::Placing { placed: placed(&table.table_ref()), ..Default::default() });
        }
    }
    let mut folded = BTreeMap::<_, BTreeSet<_>>::new();
    let mut ended = Vec::new();
    let mut left = LeftCounts::default();
    for (table, key, versions, carried, expiries, ends_visible, erased, expired, lacks, expires) in rows {
        let versions: Vec<_> = versions.into_iter().collect();
        batch = erase_posted(batch, &table, &key, carried, &versions, &expiries, None, ends_visible, placed(&table.table_ref()))?;
        if !lacks.is_empty() && !erased.is_empty() && let Some(defined) = definitions.get(&table) {
            left.row(&table, rtdb_typed::judge::stays_charged(defined, &lacks), rtdb_typed::judge::goes_uncounted(defined, &lacks, expires, at.0));
        }
        ended.extend(erased.into_iter().map(|row| (table.clone(), row, lacks.clone())));
        for (projection, event) in expired {
            let (place, _) = rtdb_value::place::split_key(&key).ok_or_else(invalid_record)?;
            folded.entry((table.clone(), place.to_vec(), projection)).or_default().insert(event);
        }
    }
    for ((table, place, projection), events) in folded {
        batch = batch.other(EngineOp::FoldExpired { table, place, projection, events });
    }
    let settled = settle_ended(view, &definitions, &ended, at)?;
    Ok(Named { ops: lowered(lower_onto(batch, &settled, at, &placed)?)?, more, left })
}

#[cfg(test)]
mod part_tests {
    use super::*;

    fn history(versions: std::ops::Range<u64>, unit: impl Fn(u64) -> &'static [u8]) -> BTreeMap<VersionAt, BTreeSet<Vec<u8>>> {
        versions.map(|at| (VersionAt { system_from: Timestamp(at as i64), version: at, ordinal: 0 }, [unit(at).to_vec()].into())).collect()
    }

    /// A row as a read gives it: `held` with nothing after them, or with `later` units after them.
    fn row(held: BTreeMap<VersionAt, BTreeSet<Vec<u8>>>, later: BTreeSet<Vec<u8>>) -> Carriers {
        Carriers { versions: held, beyond: later.len(), later, ..Carriers::default() }
    }

    fn digests<'u>(units: impl IntoIterator<Item = &'u [u8]>) -> BTreeSet<[u8; 32]> {
        units.into_iter().map(|unit| UnitDigest::of(unit).0).collect()
    }

    /// A row that no part holds whole is named over several, and the posting of a unit goes with the last version that
    /// carries it: a posting erased earlier would hide the rest from the next part, and one left behind keeps the unit's name.
    #[test]
    fn a_long_history_is_split_and_each_posting_goes_with_its_last_version() {
        let unit = |at| if at < 2 { b"old".as_slice() } else { b"new" };
        let units: BTreeSet<Vec<u8>> = [b"old".to_vec(), b"new".to_vec()].into();
        let budget = rtdb_typed::erase::parts::row_bytes(4, &units) + 3 * rtdb_typed::erase::parts::VERSION_BYTES;
        let (named, postings, whole) = PartRoom { budget, spent: 0 }.take(4, &row(history(0..5, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
        assert_eq!(named.iter().map(|version| version.version).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!((postings, whole), (digests([b"old".as_slice()]), false));
        let (named, postings, whole) = PartRoom { budget, spent: 0 }.take(4, &row(history(3..5, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
        assert_eq!((named.len(), postings, whole), (2, digests([b"new".as_slice()]), true));
    }

    #[test]
    fn a_part_reads_no_more_rows_than_their_length_allows_and_an_empty_one_goes_on() {
        assert_eq!(rows_to_read(0, 0, PART_READ_BYTES, true, false), 64);
        assert_eq!(rows_to_read(64 << 10, 64, PART_READ_BYTES, false, false), 4096, "short histories");
        assert_eq!(rows_to_read(32 << 20, 32, PART_READ_BYTES, false, false), 31, "a megabyte each");
        assert_eq!(rows_to_read(PART_READ_BYTES, 1, PART_READ_BYTES, false, false), 0);
        assert_eq!(rows_to_read(PART_READ_BYTES, 1, PART_READ_BYTES, true, false), 1);
        assert_eq!(rows_to_read(0, 0, PART_READ_BYTES, true, true), 1);
        assert_eq!(rows_to_read(1, 1, PART_READ_BYTES, false, true), 1, "the least part reads its rows one by one");
    }

    #[test]
    fn every_version_left_keeps_its_posting_until_the_last_part_takes_them_all() {
        let unit = |at: u64| [b"a".as_slice(), b"b", b"a", b"c", b"b"][at as usize];
        let mut posted = digests((0..5).map(unit));
        for at in 0..5 {
            let (named, postings, whole) = PartRoom { budget: 1, spent: 0 }.take(4, &row(history(at..5, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
            assert_eq!(named.iter().map(|version| version.version).collect::<Vec<_>>(), [at]);
            posted.retain(|unit| !postings.contains(unit));
            assert!((at + 1..5).all(|left| posted.contains(&UnitDigest::of(unit(left)).0)), "after version {at}");
            assert_eq!(whole, at == 4);
        }
        assert!(posted.is_empty());
    }

    /// A part that holds only the oldest versions of a row takes of it what one that holds them all takes, while it names fewer
    /// than it holds or tells that more follow.
    #[test]
    fn the_oldest_versions_and_the_units_of_the_rest_give_the_same_part_as_all_of_them() {
        let unit = |at: u64| [b"a".as_slice(), b"b", b"a", b"c", b"b"][at as usize];
        for held in 1..=5 {
            let later: BTreeSet<Vec<u8>> = (held..5).map(|at| unit(at).to_vec()).collect();
            for budget in [1, 600, 900, 1_200] {
                let (named, postings, whole) = PartRoom { budget, spent: 0 }.take(4, &row(history(0..held, unit), later.clone()), &BTreeSet::new()).unwrap();
                let (_, all, _) = PartRoom { budget: 0, spent: 0 }.take(4, &row(history(0..5, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
                if named.len() == 1 { assert_eq!(postings, all, "{held} held of a budget of {budget}"); }
                let left = digests((named.len() as u64..5).map(unit));
                assert!(postings.is_disjoint(&left), "a posting goes only with its last version");
                assert_eq!(whole, named.len() == 5);
            }
        }
    }

    /// A version that a pass emptied lists no unit. While one is left, every posting that leads to its row stays, because the
    /// next part finds it by nothing else.
    #[test]
    fn the_postings_of_a_row_stay_while_an_emptied_version_is_left() {
        let mut held = history(0..3, |_| b"gone");
        if let Some(mut last) = held.last_entry() { last.get_mut().clear(); }
        let found = digests([b"gone".as_slice()]);
        let (named, postings, whole) = PartRoom { budget: 1, spent: 0 }.take(4, &row(held.clone(), BTreeSet::new()), &found).unwrap();
        assert_eq!((named.len(), postings, whole), (1, BTreeSet::new(), false));
        let (named, postings, whole) = PartRoom { budget: u64::MAX, spent: 0 }.take(4, &row(held, BTreeSet::new()), &found).unwrap();
        assert_eq!((named.len(), postings, whole), (3, found.clone(), true));
        let after = Carriers { beyond: 1, later_emptied: true, ..row(history(0..1, |_| b"gone"), BTreeSet::new()) };
        let (_, postings, whole) = PartRoom { budget: u64::MAX, spent: 0 }.take(4, &after, &found).unwrap();
        assert_eq!((postings, whole), (BTreeSet::new(), false));
    }

    /// Unrun. An earlier erase of another unit emptied the version that had `lost`, so only the posting is left of it.
    #[test]
    fn a_posting_that_leads_to_no_version_goes_with_the_part() {
        let found = digests([b"gone".as_slice(), b"lost"]);
        let (named, postings, whole) = PartRoom { budget: u64::MAX, spent: 0 }.take(4, &row(history(0..1, |_| b"gone"), BTreeSet::new()), &found).unwrap();
        assert_eq!((named.len(), postings, whole), (1, found, true));
        let mut room = PartRoom { budget: 1, spent: 0 };
        assert!(room.fits(4, 2), "an empty part takes the postings of a row without a version");
        assert!(!room.fits(4, 1), "a full one leaves them to the next");
    }

    #[test]
    fn a_full_part_takes_no_other_row_and_an_empty_one_always_takes_a_version() {
        let unit = |_| b"gone".as_slice();
        let mut room = PartRoom { budget: 1, spent: 0 };
        let (named, _, whole) = room.take(4, &row(history(0..2, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
        assert_eq!((named.len(), whole), (1, false));
        assert!(room.take(4, &row(history(0..1, unit), BTreeSet::new()), &BTreeSet::new()).is_none());
    }
}

/// The versions of one entity's `events` that can carry a unit, newest first, above its newest erase marker: an erase of
/// the whole entity erased every version below it, so none of them may be found, re-erased or held again.
pub(super) fn unerased_carriers<E: std::borrow::Borrow<StoredEvent>>(events: Vec<E>) -> impl Iterator<Item = E> {
    events.into_iter().take_while(|event| !matches!(event.borrow().operation, StoredOperation::Erase))
        .filter(|event| matches!(event.borrow().operation, StoredOperation::Put(_) | StoredOperation::Delete(_)))
}
