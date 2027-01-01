//! Reads the versions selected by an issuer or a member resolving a family erase.

#[path = "erasure_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure_step;
use erasure_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "erasure_w33_step.rs"]
mod erasure_w33_step;

use super::{*, lowering::{EngineOp, TypedBatch, erase_posted, lower_onto, lowered}, part_room::{charge_versions, history_limit, history_probe, retire_numbered_posting, row_complete, rows_to_read, units_left, versions_that_fit}};
use rtdb_fold_persisted::persisted::{CarrierRead, Carriers, Told};
use rtdb_submit::submit::RowEnds;
use rtdb_storage_encoding::key_id::KeyId;
use crate::{transact::left_counts::LeftCounts, typed::derive::RowHistories};

/// What the erases of one batch find: the versions that they name, and how many more a row has than `versions` holds.
#[derive(Default)]
pub(super) struct UnitVersions {
    pub versions: Vec<UnitVersion>,
    /// Only rows with at least one named version need their remaining cells read.
    pub rows: BTreeSet<(TableName, Vec<u8>)>,
    pub beyond: BTreeMap<(TableName, Vec<u8>), usize>,
    /// The ends and the spans of each row.
    pub ends: BTreeMap<(TableName, Vec<u8>), RowEnds>,
}

/// Every stored version, in every typed table, that carries a unit that `submit` erases and that no erase already hides, over
/// the rows each table's unit index names for them: the exact versions an erase by unit masks. A dropped table and an earlier
/// generation of a live one count, since their versions stay stored and an older instant still reads them.
///
pub(super) fn unit_versions(view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, submit: &adapter::Submit) -> Result<UnitVersions> {
    use rtdb_query::erase::parts::{ERASE_PART_BYTES, VERSION_BYTES};

    let units = submit.erased_units();
    let ranges: Vec<KeyRange> = units.iter().map(|unit| rtdb_query::sections::seek::unit_entries(unit)).collect();
    let dropped = dropped_typed_tables(view, definitions);
    let named = carrying_keys(view, definitions, &dropped, &ranges)?;
    let digests = std::sync::Arc::new(units.iter().map(|unit| rtdb_storage_encoding::key_id::KeyId::of(unit).0).collect::<BTreeSet<_>>());
    let changed: BTreeSet<_> = submit.rows().into_iter()
        .chain(submit.removable().into_iter().filter_map(|(table, key)| Some((table, key?)))).collect();
    let part = history_probe(ERASE_PART_BYTES, VERSION_BYTES);
    let rows = named.into_iter().flat_map(|(name, _, keys)| keys.into_keys().map(move |key| (name.clone(), key)));
    let carriers = rows.map(|row| -> Result<_> {
        let table = row.0.table_ref();
        let iid = view.reads.binary_iid(&table, &row.1)?;
        let most = history_limit(changed.contains(&row), part);
        let units = std::sync::Arc::clone(&digests);
        Ok((row, view.reads.carriers(CarrierRead { table, iid, units, told: Told::Sought, emptied: false, most })?))
    });
    let mut found = UnitVersions::default();
    read_round(carriers, |read| {
        let (row, carriers) = read?;
        name_versions(&mut found, row, carriers);
        Ok(())
    })?;
    Ok(found)
}

/// The versions that a bounded history names, with their units and without their images.
fn name_versions(found: &mut UnitVersions, (table, key): (TableName, Vec<u8>), carriers: &Carriers) {
    if !carriers.versions.is_empty() { found.rows.insert((table.clone(), key.clone())); }
    found.versions.extend(carriers.versions.iter().map(|(version, units)| UnitVersion {
        table: table.clone(), key: key.clone(), version: *version, units: units.clone(), expires: None,
    }));
    if carriers.beyond != 0 { found.beyond.insert((table.clone(), key.clone()), carriers.beyond); }
    found.ends.insert((table, key), carriers.ends.clone());
}

/// The versions one part of a resolution names, by row, each with the digests of its postings that no later part needs and the
/// ends that no version left has.
type Part = BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<[u8; 32]>, BTreeSet<i64>)>;

/// About how many bytes of versions one part goes through, in the unit column alone. The rows that it did not reach are the
/// next part's.
const PART_READ_BYTES: u64 = 64 << 20;

/// The first stored versions, in the order of their tables and keys, that carry a unit whose digest is one of `units` and
/// that no erase already hides, up to about `budget` bytes of a record and [`PART_READ_BYTES`] of histories, and whether more
/// follow. This is what a resolution of a family erase names, holding the units' digests alone.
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
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, names: &BTreeSet<[u8; 32]>, budget: u64,
) -> Result<(Part, bool)> {
    let dropped = dropped_typed_tables(view, definitions);
    let ranges: Vec<KeyRange> = names.iter().map(index::digest_entries).collect();
    let digests: Vec<[u8; 32]> = names.iter().copied().collect();
    let sought = Sought {
        units: std::sync::Arc::new(names.clone()), told: Told::Sought, emptied: true,
        most: history_probe(budget, rtdb_query::erase::parts::VERSION_BYTES),
    };
    let mut rows = Vec::new();
    for (name, _, keys) in carrying_keys(view, definitions, &dropped, &ranges)? {
        rows.extend(keys.into_iter().map(|(key, found)| (name, key, found.into_iter().filter_map(|at| digests.get(at).copied()).collect::<BTreeSet<_>>())));
    }
    fill_part(view, &rows, &sought, budget)
}

/// What a part asks of the history of each of its rows.
struct Sought {
    units: std::sync::Arc<BTreeSet<[u8; 32]>>,
    told: Told,
    emptied: bool,
    most: usize,
}

/// A row that postings lead to, by its table and key, with the digests of these postings.
type PostedRow<'d> = (&'d TableName, Vec<u8>, BTreeSet<[u8; 32]>);

/// The history of each of `rows`, all asked for in one round.
fn read_posted<'r, 'd: 'r, 'v>(
    view: &'v View<'_>, rows: impl Iterator<Item = &'r PostedRow<'d>>, sought: &Sought,
) -> Result<Vec<(&'r PostedRow<'d>, &'v Carriers)>> {
    let Sought { told, emptied, most, .. } = *sought;
    all_read(rows.map(|row| {
        let table = row.0.table_ref();
        let iid = view.reads.binary_iid(&table, &row.1)?;
        let units = std::sync::Arc::clone(&sought.units);
        Ok((row, view.reads.carriers(CarrierRead { table, iid, units, told, emptied, most })?))
    }))
}

/// Names versions of `rows` in their order until the part is full, and tells whether more follow.
fn fill_part(view: &View<'_>, rows: &[PostedRow<'_>], sought: &Sought, budget: u64) -> Result<(Part, bool)> {
    let singly = erasure_w33_step::reads_singly(budget, crate::request::FamilyResolution::LEAST_BUDGET);
    let mut left = PartRoom { budget, spent: 0 };
    let mut part = Part::new();
    let (mut done, mut bytes) = (0, 0u64);
    while done < rows.len() {
        let next = rows_to_read(bytes, done, PART_READ_BYTES, part.is_empty(), singly);
        if next == 0 { return Ok((part, true)); }
        let read = read_posted(view, rows.iter().skip(done).take(next), sought)?;
        done += read.len();
        bytes = read.iter().fold(bytes, |bytes, (_, carriers)| bytes.saturating_add(carriers.read));
        if !name_read(&mut part, &mut left, read) { return Ok((part, true)); }
    }
    Ok((part, false))
}

/// Names versions of the rows of one round in their order, and tells whether all of them fit.
fn name_read(part: &mut Part, left: &mut PartRoom, read: Vec<(&PostedRow<'_>, &Carriers)>) -> bool {
    for ((name, key, found), carriers) in read {
        if carriers.versions.is_empty() { continue; }
        let Some((named, postings, whole)) = left.take(key.len(), carriers, found) else { return false };
        let expiries = carriers.ends.taken(named.iter().copied(), []);
        part.insert(((*name).clone(), key.clone()), (named, postings, expiries));
        if !whole { return false; }
    }
    true
}

/// The room one part has left.
struct PartRoom {
    budget: u64,
    spent: u64,
}

impl PartRoom {
    /// The oldest of one row's versions that still fit, the digests of the units of them that no version left behind carries,
    /// and whether that is all of them. `found` are the digests whose postings lead to the row. A version that lists no unit
    /// could have carried any of them, so it counts as carrying them all. `None` where the part is full. An empty part always
    /// takes one version, so each part advances.
    fn take(
        &mut self, key: usize, carriers: &Carriers, found: &BTreeSet<[u8; 32]>,
    ) -> Option<(BTreeSet<VersionAt>, BTreeSet<[u8; 32]>, bool)> {
        use rtdb_query::erase::parts::{end_bytes, row_bytes, VERSION_BYTES};
        let Carriers { versions, later, beyond, later_emptied, ends, .. } = carriers;
        // Each version can take one entry of its end with it.
        let version = erasure_w33_step::version_charge(!ends.held.is_empty(), VERSION_BYTES, end_bytes(key));
        let mut numbers = BTreeMap::<[u8; 32], (Vec<u8>, usize)>::new();
        let mut number = |units: &BTreeSet<Vec<u8>>, emptied: bool| -> Vec<usize> {
            let told = units.iter().map(|unit| (KeyId::of(unit).0, unit.clone()));
            let could = found.iter().filter(|_| emptied).map(|digest| (*digest, digest.to_vec()));
            told.chain(could).map(|(digest, unit)| {
                let next = numbers.len();
                numbers.entry(digest).or_insert((unit, next)).1
            }).collect()
        };
        let carried: Vec<Vec<usize>> = versions.values().map(|units| number(units, units.is_empty())).collect();
        let rest = number(later, *later_emptied);
        let row = row_bytes(key, numbers.values().map(|(unit, _)| unit));
        // A long history does not start in a part that others filled: only a row no part holds whole is split.
        let room = versions_that_fit(self.budget, self.spent, row, version, versions.len())?;
        let whole = row_complete(room, versions.len(), *beyond);
        let left = units_left(&carried, &rest, room, numbers.len());
        let named: BTreeSet<VersionAt> = versions.keys().take(room).copied().collect();
        self.spent = charge_versions(self.spent, row, version, named.len() as u64);
        let postings = numbers.into_iter().filter(|(_, (_, number))| retire_numbered_posting(&left, *number)).map(|(digest, _)| digest).collect();
        Some((named, postings, whole))
    }
}

/// The typed tables whose newest definition is a drop. Their rows and their unit postings stay stored, and nothing but
/// this list leads to them.
fn dropped_typed_tables(view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap) -> Vec<TableName> {
    let dropped: BTreeSet<&TableRef> = view.meta().dropped_tables().collect();
    dropped.iter().filter_map(|table| TableName::new(&table.schema, &table.table))
        .filter(|name| step::dropped_with_index(definitions.contains_key(name), dropped.contains(&Index::Units.of(name)))).collect()
}

/// Each typed table, a dropped one without its definition, and the storage keys the `units` index entries in `ranges` name,
/// each with the numbers of the ranges that name it.
/// Every erase by unit finds its rows here, so a database that lacks entries of inherited rows is refused before the seek.
#[allow(clippy::type_complexity)]
fn carrying_keys<'d>(
    view: &View<'_>, definitions: &'d crate::typed::derive::DefinitionsMap, dropped: &'d [TableName], ranges: &[KeyRange],
) -> Result<Vec<(&'d TableName, Option<&'d Defined>, BTreeMap<Vec<u8>, BTreeSet<usize>>)>> {
    if !ranges.is_empty() { view.meta().require_index_rows()?; }
    let tables = definitions.iter().map(|(name, defined)| (name, Some(defined))).chain(dropped.iter().map(|name| (name, None)));
    all_read(tables.map(|(name, defined)| {
        let units = Index::Units.of(name);
        let entries = ranges.iter().map(|(lo, hi)| view.reads.keys(&units, lo, hi));
        Ok((name, defined, numbered_rows(entries)?))
    }))
}

/// The rows that the unit entries of each range name, each with the numbers of these ranges.
fn numbered_rows<'e>(ranges: impl Iterator<Item = Result<&'e [Vec<u8>]>>) -> Result<BTreeMap<Vec<u8>, BTreeSet<usize>>> {
    let mut keys = BTreeMap::<Vec<u8>, BTreeSet<usize>>::new();
    read_round(ranges.enumerate(), |(at, entries)| {
        for key in entries?.iter().filter_map(|entry| index::unit_row(entry)) { keys.entry(key).or_default().insert(at); }
        Ok(())
    })?;
    Ok(keys)
}

/// The place and the time that name a stored version.
fn version_at(event: &StoredEvent) -> VersionAt {
    VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }
}

/// The bound rows a resolution has read, at its erase time.
struct BoundRows {
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    at: Timestamp,
}

impl rtdb_query::judge::StoredRows for BoundRows {
    fn versions(&self, table: &TableName, key: &[u8]) -> std::result::Result<Cow<'_, [typed::Row]>, Refusal> {
        self.rows.get(&(table.clone(), key.to_vec())).map(|rows| Cow::Borrowed(rows.as_slice())).ok_or(Refusal::EvidenceUnavailable)
    }

    fn time(&self) -> i64 { self.at.0 }
}

/// Settles the bounds of the rows a resolution ends, as the commit judge settles an erase by unit.
fn settle_ended(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, ended: &[(TableName, typed::Row, BTreeSet<String>)], at: Timestamp,
) -> Result<Vec<adapter::Write>> {
    let ended = ended.iter().map(|(table, row, lacks)| Ok((definitions.get(table).ok_or_else(invalid_record)?, row, lacks)))
        .collect::<Result<Vec<_>>>()?;
    let mut stored = BoundRows { rows: BTreeMap::new(), at };
    loop {
        match rtdb_query::judge::settle_erased(&stored, ended.iter().copied()) {
            Ok(writes) => return Ok(writes),
            Err(Refusal::BoundUnread { keys }) => super::predecessor::read_bound_rows(view, definitions, keys, &mut stored.rows)?,
            Err(refusal) => return Err(settle_fault(view, refusal)),
        }
    }
}

/// A resolution has no caller to refuse, so every refusal of its settlement is a fault.
fn settle_fault(view: &View<'_>, refusal: Refusal) -> Anomaly {
    match refusal {
        Refusal::StoredContradiction { table } => super::super::checked::stored_contradiction(view.cut.basis, &table),
        _ => invalid_record(),
    }
}

/// The operations of a member's resolution at `cut`: the erase of each version of its own history carrying one of `units`,
/// with the change entry of each row it erases, the expiry carries of the rows that ends, and the ledger rows of the
/// bounds that charged them. They name about `budget` bytes of versions, and the answer says whether a later part has more
/// to name.
pub(in crate::transact) fn resolution_ops(
    view: &View<'_>, units: &BTreeSet<[u8; 32]>, cut: Cut, budget: u64,
) -> Result<Named> {
    named_ops(view, units, cut, budget)
}

/// What one part of a resolution does.
pub(in crate::transact) struct Named {
    pub ops: Lowered,
    /// Whether a later part has more to name.
    pub more: bool,
    /// What the rows of the part leave counted wrong.
    pub left: LeftCounts,
}

/// What the erase of the versions that a part names of one row takes with it.
struct ErasedRow {
    table: TableName,
    key: Vec<u8>,
    versions: BTreeSet<VersionAt>,
    carried: BTreeSet<[u8; 32]>,
    expiries: BTreeSet<i64>,
    ends_visible: bool,
    /// The rows whose bounds it settles.
    erased: Vec<typed::Row>,
    /// The expiry folds that lose the row that ends, each by its projection.
    expired: Vec<([u8; 32], ExpiredEvent)>,
    /// The columns that some erased version does not tell.
    lacks: BTreeSet<String>,
    expires: Option<i64>,
}

fn named_ops(view: &View<'_>, names: &BTreeSet<[u8; 32]>, cut: Cut, budget: u64) -> Result<Named> {
    let at = cut.system_time;
    let definitions = definitions_arc(view)?;
    let (rows, more) = part_versions(view, &definitions, names, budget)?;
    let rows = all_read(rows.into_iter().map(|((table, key), (versions, carried, expiries))| {
        let named = ErasedRow {
            table, key, versions, carried, expiries, ends_visible: false, erased: Vec::new(), expired: Vec::new(),
            lacks: BTreeSet::new(), expires: None,
        };
        // A dropped table shows no row, so nothing visible ends and no bound or expiry is settled.
        match definitions.get(&named.table) {
            Some(defined) => named.read(view, defined, at),
            None => Ok(named),
        }
    }))?;
    lower_erased(view, &definitions, rows, cut, more)
}

impl ErasedRow {
    /// Reads what the erase ends for a reader at `at`.
    fn read(self, view: &View<'_>, defined: &Defined, at: Timestamp) -> Result<Self> {
        let Self { table, key, versions, carried, expiries, .. } = self;
        let table_ref = table.table_ref();
        let iid = view.reads.binary_iid(&table_ref, &key)?;
        // What the erase ends for a reader stands at the cut. A timeline counts each of its slices.
        let events = unmasked(view, &table_ref, crate::typed::derive::RowHistories::standing(view.reads, &table_ref, iid, Timestamp::MIN)?);
        let history = ErasedHistory { view, defined, table: &table_ref, key: &key, versions: &versions, events: &events };
        let lacks = history.lacks();
        let ended = history.ended_event(at);
        let slices = history.slices()?;
        let row = history.ended_row(ended)?;
        // No group of a total is guessed from a row that does not tell a cell.
        let expired = match step::expiry_source(defined.def.expires, lacks.len(), ended) {
            Some(ended) => history.expired_folds(ended, at)?,
            None => Vec::new(),
        };
        let (ends_visible, expires) = (row.is_some(), row.as_ref().and_then(|row| row.expires));
        let erased = erasure_w33_step::settled_rows(slices, row);
        Ok(Self { table, key, versions, carried, expiries, ends_visible, erased, expired, lacks, expires })
    }
}

/// The events of one row that a reader can see, and the versions of them that the erase names. A cell that no reader decodes
/// keeps no row from its erase, so each row is read without it.
struct ErasedHistory<'a, 'v> {
    view: &'a View<'v>,
    defined: &'a Defined,
    table: &'a TableRef,
    key: &'a [u8],
    versions: &'a BTreeSet<VersionAt>,
    events: &'a [Cow<'a, StoredEvent>],
}

impl ErasedHistory<'_, '_> {
    fn names(&self, event: &StoredEvent) -> bool { self.versions.contains(&version_at(event)) }

    fn untold(&self, event: &StoredEvent) -> BTreeSet<String> { untold(self.view, self.defined, self.table, event) }

    /// The columns that some erased version does not tell.
    fn lacks(&self) -> BTreeSet<String> {
        self.events.iter().filter(|event| self.names(event)).flat_map(|event| self.untold(event)).collect()
    }

    /// The row that the version `ended` shows until its erase.
    fn ended_row(&self, ended: Option<&StoredEvent>) -> Result<Option<typed::Row>> {
        match ended.map(|event| (event, &event.operation)) {
            Some((event, StoredOperation::Put(stored))) =>
                cells::erased_row(self.defined, self.key, event.valid_time, stored, &self.untold(event)).map(Some),
            _ => Ok(None),
        }
    }

    /// The put that a reader at `at` sees, where the erase names it.
    fn ended_event(&self, at: Timestamp) -> Option<&StoredEvent> {
        rtdb_fold_persisted::persisted::selected_event(self.events, at, None)
            .filter(|event| self.names(event))
            .filter(|event| matches!(&event.operation, StoredOperation::Put(_)))
    }

    /// The folds of expired rows that lose the row of `ended`, each by its projection. None where the row had not expired at `at`.
    fn expired_folds(&self, ended: &StoredEvent, at: Timestamp) -> Result<Vec<([u8; 32], ExpiredEvent)>> {
        let Some(event) = expired_put(self.key, ended, at)? else { return Ok(Vec::new()) };
        rtdb_typed_index::index_projection::expiry_fold_projections(self.defined, at.0).map(|projection| {
            let group = expiry_group(self.defined, projection, at, ended, &event)?;
            Ok((projection, ExpiredEvent { group, ..event.clone() }))
        }).collect()
    }

    /// A timeline is charged for every slice of the erased versions that is still visible, whatever instant it holds at.
    fn slices(&self) -> Result<Option<Vec<typed::Row>>> {
        let def = &self.defined.def;
        let (bounded, seeded) = (rtdb_schema::model::bounded(def).next().is_some(), self.defined.staged.iter().any(|stage| stage.seed.is_some()));
        if !erasure_w33_step::counts_slices(def.valid_time(), bounded, seeded) { return Ok(None); }
        let shown = cells::visible_versions_as(self.defined, self.events.iter().map(Cow::as_ref), |_| true, |event, valid, stored| {
            cells::erased_row(self.defined, self.key, valid, stored, &self.untold(event))
        })?;
        Ok(Some(shown.into_iter().filter(|(event, _)| self.names(event)).map(|(_, row)| row).collect()))
    }
}

fn lower_erased(
    view: &View<'_>, definitions: &crate::typed::derive::DefinitionsMap, rows: Vec<ErasedRow>, cut: Cut, more: bool,
) -> Result<Named> {
    let at = cut.system_time;
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    let mut batch = TypedBatch::new(cut.basis.position());
    let (mut folded, mut ended, mut left) = (ExpiryFolds::new(), Vec::new(), LeftCounts::default());
    for row in rows {
        count_left(&mut left, definitions, &row, at);
        let ErasedRow { table, key, versions, carried, expiries, ends_visible, erased, expired, lacks, .. } = row;
        let versions: Vec<_> = versions.into_iter().collect();
        batch = erase_posted(batch, &table, &key, carried, &versions, &expiries, ends_visible, placed(&table.table_ref()))?;
        ended.extend(erased.into_iter().map(|row| (table.clone(), row, lacks.clone())));
        fold_expired(&mut folded, &table, &key, expired)?;
    }
    for ((table, place, projection), events) in folded {
        batch = batch.other(EngineOp::FoldExpired { table, place, projection, events });
    }
    let settled = settle_ended(view, definitions, &ended, at)?;
    Ok(Named { ops: lowered(lower_onto(batch, &settled, at, &placed)?)?, more, left })
}

/// The expired rows that the folds of a part lose, by table, place and projection.
type ExpiryFolds = BTreeMap<(TableName, Vec<u8>, [u8; 32]), BTreeSet<ExpiredEvent>>;

/// Tells what the erase of `row` leaves counted wrong, where a version of it does not tell a cell.
fn count_left(left: &mut LeftCounts, definitions: &crate::typed::derive::DefinitionsMap, row: &ErasedRow, at: Timestamp) {
    if !step::count_debt(row.lacks.len(), row.erased.len()) { return; }
    let Some(defined) = definitions.get(&row.table) else { return };
    left.row(
        &row.table, rtdb_query::judge::stays_charged(defined, &row.lacks),
        rtdb_query::judge::goes_uncounted(defined, &row.lacks, row.expires, at.0),
    );
}

fn fold_expired(folded: &mut ExpiryFolds, table: &TableName, key: &[u8], expired: Vec<([u8; 32], ExpiredEvent)>) -> Result<()> {
    if expired.is_empty() { return Ok(()); }
    let (place, _) = rtdb_storage_encoding::index_key::split_ordered_component_cow(key).ok_or_else(invalid_record)?;
    for (projection, event) in expired {
        folded.entry((table.clone(), place.to_vec(), projection)).or_default().insert(event);
    }
    Ok(())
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
        units.into_iter().map(|unit| KeyId::of(unit).0).collect()
    }

    #[test]
    fn a_carrier_row_needs_one_read_for_all_versions_and_no_read_for_an_empty_posting() {
        let table = TableName::new("app", "records").unwrap();
        let key = b"p\0\x01a".to_vec();
        let original = key.as_ptr();
        let mut found = UnitVersions::default();
        let held = row(history(1..10, |_| b"unit"), BTreeSet::new());
        name_versions(&mut found, (table.clone(), key), &held);
        assert_eq!(found.ends.keys().next().unwrap().1.as_ptr(), original);
        assert_eq!(found.versions.iter().map(|version| version.version.version).collect::<Vec<_>>(), (1..10).collect::<Vec<u64>>());
        let new = (table.clone(), b"p\0\x01b".to_vec());
        name_versions(&mut found, new.clone(), &Carriers::default());
        assert!(found.ends.contains_key(&new));
        assert!(!found.rows.contains(&new));
        assert!(found.beyond.is_empty());
        let more = row(history(1..3, |_| b"x"), [b"y".to_vec()].into());
        name_versions(&mut found, new.clone(), &more);
        assert_eq!(found.beyond.get(&new), Some(&1));
        assert_eq!(found.rows, BTreeSet::from([(table, b"p\0\x01a".to_vec()), new]));
    }

    #[test]
    fn postings_retain_each_range_number_and_a_miss_still_reads_later_ranges() {
        let first = vec![index::posted_key(&[1; 32], b"a"), index::posted_key(&[1; 32], b"b")];
        let last = vec![index::posted_key(&[2; 32], b"b"), vec![0; 32]];
        let ranges = [first.as_slice(), &[], last.as_slice()];
        let named = numbered_rows(ranges.into_iter().map(Ok)).unwrap();
        assert_eq!(named, BTreeMap::from([
            (b"a".to_vec(), BTreeSet::from([0])), (b"b".to_vec(), BTreeSet::from([0, 2])),
        ]));
        let mut visited = 0;
        let missing = numbered_rows(ranges.into_iter().map(|range| {
            visited += 1;
            if range.is_empty() { Err(db_writer::need_reads()) } else { Ok(range) }
        })).unwrap_err();
        assert!(db_writer::needs_reads(&missing));
        assert_eq!(visited, ranges.len());
    }

    #[test]
    fn expiry_folds_split_the_same_escaped_place_for_all_projections() -> Result<()> {
        let table = TableName::new("app", "records").unwrap();
        let place = b"a\0b";
        let mut folds = ExpiryFolds::new();
        let event = ExpiredEvent {
            key: rtdb_storage_encoding::row_key::row_key(place, b"id"),
            version: rtdb_index::projection::VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 },
            deadline: 9, group: None,
        };
        fold_expired(&mut folds, &table, b"bad", Vec::new())?;
        assert!(fold_expired(&mut folds, &table, b"bad", vec![([1; 32], event.clone())]).is_err());
        fold_expired(&mut folds, &table, &event.key, vec![([1; 32], event.clone()), ([2; 32], event.clone())])?;
        assert_eq!(folds.len(), 2);
        for projection in [[1; 32], [2; 32]] {
            assert!(folds.get(&(table.clone(), place.to_vec(), projection)).unwrap().contains(&event));
        }
        Ok(())
    }

    /// A row that no part holds whole is named over several, and the posting of a unit goes with the last version that
    /// carries it: a posting erased earlier would hide the rest from the next part, and one left behind keeps the unit's name.
    #[test]
    fn a_long_history_is_split_and_each_posting_goes_with_its_last_version() {
        let unit = |at| if at < 2 { b"old".as_slice() } else { b"new" };
        let units: BTreeSet<Vec<u8>> = [b"old".to_vec(), b"new".to_vec()].into();
        let budget = rtdb_query::erase::parts::row_bytes(4, &units) + 3 * rtdb_query::erase::parts::VERSION_BYTES;
        let (named, postings, whole) = PartRoom { budget, spent: 0 }.take(4, &row(history(0..5, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
        assert_eq!(named.iter().map(|version| version.version).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!((postings, whole), (digests([b"old".as_slice()]), false));
        let (named, postings, whole) = PartRoom { budget, spent: 0 }.take(4, &row(history(3..5, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
        assert_eq!((named.len(), postings, whole), (2, digests([b"new".as_slice()]), true));
    }

    #[test]
    fn a_part_reads_no_more_rows_than_their_length_allows_and_an_empty_one_goes_on() {
        assert_eq!(rows_to_read(0, 0, PART_READ_BYTES, true, false), 64);
        assert_eq!(rows_to_read(0, 0, 0, true, true), 1);
        assert_eq!(rows_to_read(u64::MAX, 1, PART_READ_BYTES, false, true), 0);
        assert_eq!(rows_to_read(u64::MAX, 1, PART_READ_BYTES, true, true), 1);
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
            assert!((at + 1..5).all(|left| posted.contains(&KeyId::of(unit(left)).0)), "after version {at}");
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

    #[test]
    fn a_full_part_takes_no_other_row_and_an_empty_one_always_takes_a_version() {
        let unit = |_| b"gone".as_slice();
        assert_eq!(versions_that_fit(12, 1, 3, 4, 2), Some(2));
        assert_eq!(versions_that_fit(11, 1, 3, 4, 2), None);
        assert_eq!(versions_that_fit(11, 0, 3, 4, 3), Some(2));
        assert_eq!(versions_that_fit(u64::MAX, u64::MAX, 1, 1, 1), None);
        let mut room = PartRoom { budget: 1, spent: 0 };
        let (named, _, whole) = room.take(4, &row(history(0..2, unit), BTreeSet::new()), &BTreeSet::new()).unwrap();
        assert_eq!((named.len(), whole), (1, false));
        assert!(room.take(4, &row(history(0..1, unit), BTreeSet::new()), &BTreeSet::new()).is_none());
    }
}

/// The versions of one entity's `events` that can carry a unit, newest first, above its newest erase marker: an erase of
/// the whole entity erased every version below it, so none of them may be found, re-erased or held again.
pub(super) fn unerased_carriers<E: std::borrow::Borrow<StoredEvent>>(events: Vec<E>) -> impl Iterator<Item = E> {
    events.into_iter().take_while(|event| step::above_erase(matches!(event.borrow().operation, StoredOperation::Erase)))
        .filter(|event| can_carry(event.borrow()))
}

fn can_carry(event: &StoredEvent) -> bool {
    step::carries_units(matches!(event.operation, StoredOperation::Put(_)), matches!(event.operation, StoredOperation::Delete(_)))
}
