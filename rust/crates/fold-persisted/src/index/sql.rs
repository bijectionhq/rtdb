//! SQL row images for the shared retained-event fold.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sql_step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::Admission;
use crate::{history::DbHead, live::{sql_place, sql_place_key}, read::Partition, snapshot::Snapshot};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::event::{StoredEvent, StoredOperation, written_basis};
use rtdb_format_keys::{ordered_index_key::{AtomRef, KeyCodec, ORDERED_KIND, float_order}, spatial_index_spec::{SPATIAL_KIND, SpatialSpec}, vector_index_spec::{VECTOR_KIND, VectorSpec, cosine_components}};
use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId, SEARCH_KIND};
use rtdb_text::spec::SearchSpec;
use rtdb_index::{derive::{IndexTarget, ProjectableImage}, projection::{Kind, Ordered, Projection, RouterScheme, RowImage, SpatialEncoding, SqlVector, VectorEncoding, VersionId}, router::{CommittedRouter, invalid_record}, section::{IndexDelta, IndexRead, Section, SectionKey}, spatial::SpatialImage};
use rtdb_typed_model::read::OwnerSectionSource;
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::{
    id::{Iid, Place, PlacementClass},
    index_key::{FieldValue, KeyRange, ordered_component, split_ordered_component, successor},
    keyed_index::least_times,
    position::TransactionKey,
};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, value::Value}};

use self::sql_step::Maintained;
use super::{IndexSections, Repair, SectionDerivation, derive::{derive_events, derive_file, piece, replay_events, version_of}, repaired_sections_at, section_missing};

pub fn maintained_kind(kind: &KindId) -> bool {
    sql_step::is_kept(projection_of(kind))
}

fn projection_of(kind: &KindId) -> Maintained {
    sql_step::maintained(*kind == ORDERED_KIND, *kind == SEARCH_KIND, *kind == VECTOR_KIND, *kind == SPATIAL_KIND)
}

/// The signed-section projections a SQL declaration maintains under a table incarnation.
pub fn targets(declaration: &IndexDeclaration, generation: u64) -> Result<Vec<IndexTarget<'static>>> {
    let (kinds, filters) = match projection_of(&declaration.kind) {
        Maintained::Ordered => (vec![Kind::Ordered(Ordered::SqlRows { columns: declaration.columns.clone() })], Vec::new()),
        Maintained::Search => (text_projections(declaration)?, Vec::new()),
        Maintained::Vector => (vec![vector_projection(declaration)?], Vec::new()),
        Maintained::Spatial => (vec![spatial_projection(declaration)?], declaration.partition_columns.clone()),
        Maintained::Nothing => return Ok(Vec::new()),
    };
    kinds.into_iter().map(|kind| {
        let projection = Projection { kind, filters: filters.clone(), partitions: Vec::new(), sums: Vec::new(), typed_recipe: None };
        projection.validate()?;
        Ok(IndexTarget::unrouted(declaration.table.clone(), generation, projection))
    }).collect()
}

fn text_projections(declaration: &IndexDeclaration) -> Result<Vec<Kind>> {
    let analyzer = SearchSpec::decode(&declaration.spec)?.analyzer;
    Ok(declaration.columns.iter().map(|column| Kind::SqlText { column: column.clone(), analyzer }).collect())
}

fn vector_projection(declaration: &IndexDeclaration) -> Result<Kind> {
    VectorSpec::validate_partition_columns(&declaration.partition_columns)?;
    let spec = VectorSpec::decode(&declaration.spec)?;
    let [column] = declaration.columns.as_slice() else { return Err(invalid_record()); };
    let dimensions = sql_step::vector_width(spec.dimensions).ok_or_else(invalid_record)?;
    Ok(Kind::Vector {
        column: column.clone(), dimensions, encoding: VectorEncoding::SqlCosine, router: RouterScheme::LearnedPerPartition,
    })
}

fn spatial_projection(declaration: &IndexDeclaration) -> Result<Kind> {
    SpatialSpec::validate_partition_columns(&declaration.partition_columns)?;
    SpatialSpec::decode(&declaration.spec)?;
    let [column] = declaration.columns.as_slice() else { return Err(invalid_record()); };
    Ok(Kind::Spatial { column: column.clone(), encoding: SpatialEncoding::SqlCover { spec: declaration.spec.clone() } })
}

/// Sections maintained for this SQL table, including hidden stages with a live lease.
pub fn maintained_targets(
    table: &TableRef, definition: &crate::meta::BranchTable, time: i64,
) -> Result<Vec<IndexTarget<'static>>> {
    let generation = definition.generation;
    let mut result = Vec::new();
    for index in definition.indexes.values() {
        result.extend(targets(&index.declaration(table, generation), generation)?);
    }
    for declaration in definition.maintained_sql_indexes(time) {
        result.extend(targets(declaration, generation)?);
    }
    Ok(result)
}

/// The text projections of `table` that `next` maintains at `time` and `previous`, the definition it replaces, did not: the
/// statistics held of one stopped at some earlier write ([`crate::history::DbHead::begin_text_statistics`]). Each comes with
/// the names that other builds give to it, because a record of such a build begins it under its own name. A declaration
/// that does not decode maintains nothing.
pub fn begun_text_sections(
    previous: Option<&crate::meta::BranchTable>, next: &crate::meta::BranchTable, time: i64,
) -> BTreeSet<SectionKey> {
    let mut begun = text_sections(next, time);
    if begun.is_empty() { return BTreeSet::new(); }
    let kept = previous.map(|definition| text_sections(definition, time)).unwrap_or_default();
    for key in kept.keys() { begun.remove(key); }
    let others: Vec<_> = begun.iter().flat_map(|(key, projection)| projection.other_identities().into_iter()
        .map(|identity| SectionKey { identity, ..key.clone() })).filter(|other| !kept.contains_key(other)).collect();
    begun.into_keys().chain(others).collect()
}

fn text_sections(definition: &crate::meta::BranchTable, time: i64) -> BTreeMap<SectionKey, Projection> {
    definition.maintained_sql_indexes(time)
        .filter(|declaration| sql_step::holds_text(definition.dropped, declaration.kind == SEARCH_KIND))
        .flat_map(|declaration| targets(declaration, definition.generation).unwrap_or_default())
        .map(|target| (target.key, target.projection)).collect()
}

/// The text projections that `previous` declares and `next`, the definition that replaces it, does not, by every name that a
/// build gives to them. No later write or erase corrects the statistics held of one
/// ([`crate::history::DbHead::begin_text_statistics`]). A stage is declared until a definition leaves it out, whatever its lease.
pub fn ended_text_sections(
    previous: Option<&crate::meta::BranchTable>, next: &crate::meta::BranchTable,
) -> BTreeSet<SectionKey> {
    let names = |definition: &crate::meta::BranchTable| definition.maintained_sql_indexes(i64::MIN)
        .filter(|declaration| sql_step::holds_text(definition.dropped, declaration.kind == SEARCH_KIND))
        .flat_map(|declaration| targets(declaration, definition.generation).unwrap_or_default())
        .flat_map(|target| target.projection.other_identities().into_iter().chain([target.key.identity])
            .map(|identity| SectionKey { identity, ..target.key.clone() }).collect::<Vec<_>>())
        .collect::<BTreeSet<_>>();
    let Some(previous) = previous else { return BTreeSet::new() };
    let mut ended = names(previous);
    if !ended.is_empty() {
        for key in names(next) { ended.remove(&key); }
    }
    ended
}

struct SqlImage<'a> {
    event: &'a StoredEvent,
    cells: &'a rtdb_storage_encoding::ordered::StructFields<Value>,
    place: Vec<u8>,
}

impl<'a> SqlImage<'a> {
    fn at_read(
        event: &'a StoredEvent, key: &SectionKey, class: &PlacementClass, private: Option<TransactionKey>,
    ) -> Result<Option<Self>> {
        let StoredOperation::Put(cells) = &event.operation else { return Ok(None); };
        let at = written_basis(event).map(|basis| basis.position()).or_else(|| {
            let (own, position) = (private?, event.position?);
            sql_step::own_position(
                event.system_from == own.system_time, position.transaction == own.tx_id, position.transaction.0,
            )
        });
        if crate::census::predates_generation(key.generation, at) {
            return Ok(None);
        }
        let place = put_place(&key.table, class, cells)?;
        Ok(Some(Self { event, cells, place }))
    }
}

/// Ordered sections of retained definitions that the admitted definition no longer maintains.
/// A historical reader can still derive the section from its own declaration and the retained rows.
pub fn detached_ordered(meta: &DbHead, table: &TableRef, cut: rtdb_storage_encoding::coord::TimedCut) -> Result<BTreeSet<[u8; 32]>> {
    let definitions = &meta.index().definitions;
    let Some(history) = definitions.tables.get(table) else { return Ok(BTreeSet::new()); };
    let basis = meta.lookup_basis(cut.basis);
    let mut previous = BTreeSet::new();
    for entry in history.iter().take_while(|entry| entry.basis.order(basis).is_some_and(|order| order.is_lt())) {
        previous.extend(declared_identities(table, &entry.definition)?);
    }
    if let Some(active) = definitions.definition(table, basis).filter(|definition| !definition.dropped) {
        let protected = protected_identities(table, active, cut.system_time.0)?;
        previous.retain(|identity| !protected.contains(identity));
    }
    Ok(previous)
}

/// The sections of the indexes that `definition` declares. A dropped one declares none.
fn declared_identities(table: &TableRef, definition: &crate::meta::BranchTable) -> Result<BTreeSet<[u8; 32]>> {
    let mut identities = BTreeSet::new();
    if definition.dropped { return Ok(identities); }
    for index in definition.indexes.values() {
        for target in targets(&index.declaration(table, definition.generation), definition.generation)? {
            identities.insert(target.key.identity);
        }
    }
    Ok(identities)
}

/// The sections that `active` declares, and the ordered ones that it maintains at `time`.
fn protected_identities(
    table: &TableRef, active: &crate::meta::BranchTable, time: i64,
) -> Result<BTreeSet<[u8; 32]>> {
    let mut protected = declared_identities(table, active)?;
    for declaration in active.maintained_sql_indexes(time).filter(|decl| decl.kind == ORDERED_KIND) {
        protected.extend(targets(declaration, active.generation)?.into_iter().map(|target| target.key.identity));
    }
    Ok(protected)
}

/// Locates a retained or staged SQL put using the same identity and locality cells as apply.
pub fn put_place(
    table: &TableRef, class: &PlacementClass, cells: &rtdb_storage_encoding::ordered::StructFields<Value>,
) -> Result<Vec<u8>> {
    let id = cells.get("_id").ok_or_else(|| section_missing(table))?.owned_entity_id()?;
    sql_place_key(table, class, &id, Some(cells))
}

impl RowImage for &SqlImage<'_> {
    fn place(&self) -> &[u8] { &self.place }

    fn id(&self) -> &[u8] { &self.event.iid.0 }

    fn version(&self) -> VersionId { version_of(self.event) }

    fn field(&self, column: &str) -> FieldValue<'_> {
        match self.cells.get(column) {
            Some(Value::Utf8(value)) => FieldValue::Utf8(value),
            Some(Value::Binary(value)) => FieldValue::Binary(value),
            Some(Value::Null | Value::Undefined) | None => FieldValue::Null,
            Some(_) => FieldValue::Composite,
        }
    }

    fn append_ordered_field(&self, column: &str, key: &mut Vec<u8>) -> bool {
        let atom = match self.cells.get(column) {
            None => AtomRef::Null,
            Some(Value::F32(value)) => AtomRef::FloatOrder(float_order(f64::from(*value))),
            Some(Value::F64(value)) => AtomRef::FloatOrder(float_order(*value)),
            Some(value) => AtomRef::of(value).unwrap_or(AtomRef::Unordered),
        };
        KeyCodec::encode_atom(atom, key);
        true
    }

    fn spatial(&self, column: &str) -> SpatialImage<'_> {
        match self.cells.get(column) {
            Some(Value::Binary(bytes)) => SpatialImage::Tagged(bytes),
            Some(Value::Null | Value::Undefined) | None => SpatialImage::Null,
            Some(_) => SpatialImage::Residual,
        }
    }

    fn sql_vector(&self, column: &str) -> Option<SqlVector> {
        Some(match self.cells.get(column) {
            Some(Value::Null | Value::Undefined) | None => SqlVector::Null,
            Some(value) => cosine_components(value)
                .map_or(SqlVector::Residual, |(exact, routing)| SqlVector::Numeric { exact, routing }),
        })
    }
}

impl ProjectableImage for SqlImage<'_> {
    type Backfill = ();

    fn project<'a>(&'a self, _: &'a [()]) -> impl RowImage + 'a { self }

    fn expires(&self) -> Option<i64> { None }
}

/// The SQL sections maintained by the declarations in force at a pinned cut.
pub struct SqlDerivation {
    targets: BTreeMap<SectionKey, (IndexTarget<'static>, PlacementClass)>,
}

impl SqlDerivation {
    pub fn at(meta: &DbHead, snapshot: &Snapshot, version: rtdb_storage_encoding::coord::Version, stage_time: rtdb_value::timestamp::Timestamp, only: Option<&TableRef>) -> Result<Self> {
        let mut targets = BTreeMap::new();
        for (table, definition) in meta.tables_at_version(version) {
            if !sql_step::includes_table(only.map(|wanted| wanted == table)) { continue; }
            let class = snapshot.placement(table);
            for target in maintained_targets(table, definition, stage_time.0)? {
                targets.insert(target.key.clone(), (target, class.clone()));
            }
        }
        Ok(Self { targets })
    }

    pub fn keys(&self) -> impl Iterator<Item = &SectionKey> { self.targets.keys() }

    pub fn maintains(&self, key: &SectionKey) -> bool { self.targets.contains_key(key) }

    pub fn router_target<'a>(&self, router: &'a CommittedRouter) -> Result<Option<(IndexTarget<'a>, &PlacementClass)>> {
        let scope = &router.generation.id().scope;
        let base = SectionKey { table: scope.table.clone(), identity: scope.projection, generation: scope.table_generation };
        self.targets.get(&base).map(|(target, class)| Ok((target.with_router(router)?, class))).transpose()
    }
}

impl SectionDerivation for SqlDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        let (target, class) = self.targets.get(key).ok_or_else(|| section_missing(&key.table))?;
        derive_target(target, class, file, histories)
    }
}

/// Repair a flat section or a committed router section using the same SQL row image as apply.
pub fn derive_target(
    target: &IndexTarget<'_>, class: &PlacementClass, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>,
) -> Result<Section> {
    derive_file(target, file, histories, |event| SqlImage::at_read(event, &target.key, class, None))
}

/// The signed sections and logical places of one admitted partition.
pub struct CapturedSections {
    sections: IndexSections,
    places: Vec<Vec<u8>>,
    _memory: Admission,
}

impl CapturedSections {
    pub fn places(&self) -> &[Vec<u8>] { &self.places }

    pub fn read(&self) -> IndexRead<'_> { self.sections.read() }
}

/// Opens a SQL projection with its transaction-local writes and selects the places this partition serves.
pub async fn captured_sections(
    partition: &Partition, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    declaration: &IndexDeclaration, ordinal: usize, home_range: &KeyRange,
) -> Result<CapturedSections> {
    let target = captured_target(partition, declaration, ordinal)?;
    let table = &declaration.table;
    let home = partition.snapshot().placement(table).is_home();
    let all = (Vec::new(), Vec::new());
    let range = sql_step::capture_range(home, home_range, &all);
    let mut admission = Admission::read(memory)?;
    let sections = open_target(partition, storage, target, range, &mut admission).await?;
    let places = if home { vec![Vec::new()] } else { captured_places(&sections, partition, table, &mut admission)? };
    Ok(CapturedSections { sections, places, _memory: admission })
}

fn captured_places(
    sections: &IndexSections, partition: &Partition, table: &TableRef, admission: &mut Admission,
) -> Result<Vec<Vec<u8>>> {
    let mut places = Vec::new();
    let mut range = (Vec::new(), Vec::new());
    while let Some(entry) = sections.first_signed(&range) {
        let (place, _) = split_ordered_component(&entry.key).ok_or_else(|| section_missing(table))?;
        range.0 = successor(&ordered_component(&place));
        if owns_sql_place(partition, table, &place) {
            admission.charge(sql_step::place_charge(size_of::<Vec<u8>>(), place.capacity()))?;
            places.push(place);
        }
    }
    Ok(places)
}

// A whole log may still group rows by a logical place.
fn owns_sql_place(partition: &Partition, table: &TableRef, place: &[u8]) -> bool {
    let snapshot = partition.snapshot();
    let class = snapshot.placement(table);
    match sql_step::check_place(class.is_home(), place.len()) {
        sql_step::PlaceCheck::Home => true,
        sql_step::PlaceCheck::Locate => matches!(sql_place(snapshot.lineage_keys(), class, place), Place::At(_)),
        sql_step::PlaceCheck::Reject => false,
    }
}

pub fn captured_target(partition: &Partition, declaration: &IndexDeclaration, ordinal: usize) -> Result<IndexTarget<'static>> {
    let table = &declaration.table;
    partition.require_pinned(table)?;
    let missing = || section_missing(table);
    let held = partition.declaration(table, &declaration.name)
        .filter(|held| held == declaration).ok_or_else(missing)?;
    let definition = partition.definition(table).ok_or_else(missing)?;
    targets(&held, definition.generation)?.into_iter().nth(ordinal).ok_or_else(missing)
}

pub async fn captured_router_sections(
    partition: &Partition, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    declaration: &IndexDeclaration, router: &CommittedRouter,
) -> Result<IndexSections> {
    let id = router.generation.id();
    if !sql_step::admits_router(
        owns_sql_place(partition, &declaration.table, &id.scope.place),
        router.serves_at(partition.cut().basis.version()),
    ) {
        return Err(section_missing(&declaration.table));
    }
    let target = captured_target(partition, declaration, 0)?.with_router(router)?;
    let range = rtdb_index::projection::vector_generation_range(&id.scope.place, id.staged_at.0);
    let mut admission = Admission::read(memory)?;
    open_target(partition, storage, target, &range, &mut admission).await
}

async fn open_target(
    partition: &Partition, storage: &Arc<BufferPool>, target: IndexTarget<'_>, range: &KeyRange, budget: &mut Admission,
) -> Result<IndexSections> {
    let key = target.key.clone();
    let source = CapturedOwnerSections { partition, storage, target };
    source.owner_sections(&key, range, budget).await
}

/// One admitted whole-log read, including its private overlay.
struct CapturedOwnerSections<'a> {
    partition: &'a Partition,
    storage: &'a Arc<BufferPool>,
    target: IndexTarget<'a>,
}

impl OwnerSectionSource for CapturedOwnerSections<'_> {
    type Budget = Admission;
    type Sections = IndexSections;

    async fn owner_sections(&self, key: &SectionKey, range: &KeyRange, budget: &mut Admission) -> Result<IndexSections> {
        let partition = self.partition;
        partition.require_pinned(&key.table)?;
        let snapshot = super::section_snapshot(partition.read().head(), &key.table)?;
        let private = snapshot.private_write_basis(&key.table);
        let class = snapshot.placement(&key.table);
        let derivation = CapturedDerivation { target: &self.target, class, private };
        let overlay_cut = snapshot.tx_basis().filter(|_| snapshot.has_overlays())
            .and_then(|tx| sql_step::transaction_position(tx.tx_id.0));
        let cut = sql_step::read_cut(partition.cut().basis.position(), overlay_cut);
        let memory = budget.reservation().budget();
        repaired_sections_at(snapshot, self.storage, key, range, cut, Repair { memory, derivation: &derivation }).await
    }
}

struct CapturedDerivation<'a> {
    target: &'a IndexTarget<'a>,
    class: &'a PlacementClass,
    private: Option<TransactionKey>,
}

impl SectionDerivation for CapturedDerivation<'_> {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        if self.target.key != *key { return Err(section_missing(&key.table)); }
        derive_file(self.target, file, histories, |event| SqlImage::at_read(event, key, self.class, self.private))
    }
}

/// The events of one write of a table, and of each row that they write what stood before.
///
/// An entry of an index is taken back only where the version that made it is at hand. So the write asks for the history of every
/// row itself, and its caller cannot leave a row out.
pub struct WrittenRows {
    events: Vec<StoredEvent>,
    before: BTreeMap<Iid, Vec<StoredEvent>>,
}

impl WrittenRows {
    /// Asks `held` once for each row of `events`: for its versions that stand from the given valid time on, and whether an event
    /// erases the row. A write changes what stood from its least valid time on, an erase the whole row, and the counts of a text index
    /// take in what stands at the commit `at`.
    pub fn read(
        events: Vec<StoredEvent>, at: Timestamp, mut held: impl FnMut(Iid, Timestamp, bool) -> Result<Vec<StoredEvent>>,
    ) -> Result<Self> {
        let erases = |event: &StoredEvent| matches!(event.operation, StoredOperation::Erase);
        let times: Vec<(Iid, i64)> = events.iter()
            .map(|event| (event.iid, sql_step::asked_from(erases(event), event.valid_time.lower().0))).collect();
        let erased: BTreeSet<Iid> = events.iter().filter(|event| erases(event)).map(|event| event.iid).collect();
        let mut asked = BTreeMap::<Iid, i64>::new();
        least_times(&mut asked, &times, at.0);
        let before = asked.into_iter().map(|(iid, from)| Ok((iid, held(iid, Timestamp(from), erased.contains(&iid))?))).collect::<Result<_>>()?;
        Ok(Self { events, before })
    }

    /// The events, and what stood before of each row that they write.
    pub fn into_parts(self) -> (Vec<StoredEvent>, BTreeMap<Iid, Vec<StoredEvent>>) { (self.events, self.before) }
}

/// Derive only the current write's events, using retained versions to establish their before-images.
pub fn write_entries(targets: &[IndexTarget<'_>], rows: &WrittenRows, class: &PlacementClass) -> Result<IndexDelta> {
    let Some(target) = targets.first() else { return Ok(IndexDelta::new()); };
    let written = rows.events.iter().map(piece).collect::<BTreeSet<_>>();
    derive_events(
        targets,
        rows.before.values().flatten().chain(&rows.events),
        |event| Ok(written.contains(&piece(event))),
        |event| SqlImage::at_read(event, &target.key, class, None),
    )
}

/// Materializes the current valid coverage of one SQL row history for an epoch checkpoint rebuild.
/// The retained-event fold supplies the same slices as apply and file repair.
pub fn current_text_entries(
    target: &IndexTarget<'_>, class: &PlacementClass, events: &[StoredEvent], at: u64, time: i64,
) -> Result<Vec<rtdb_index::section::SignedEntry>> {
    use rtdb_index::{derive::{Asserted, signed}, section::Sign};

    let events = replay_events(events)?;
    if events.first().is_some_and(|first| events.iter().any(|event| event.iid != first.iid)) {
        return Err(Anomaly::from_code(crate::errors::CORRUPT_PAGE, "A text row history spans multiple IIDs"));
    }
    let mut current: Vec<Asserted<_>> = Vec::new();
    for event in events {
        super::derive::derive_event(&mut current, event, SqlImage::at_read(event, &target.key, class, None)?,
            None, std::slice::from_ref(target), &mut IndexDelta::new());
    }
    let mut entries = Vec::new();
    for row in current {
        signed(target, (at, time), &row.image, Sign::Plus, &row.remaining, true, &mut entries);
    }
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format_keys::ordered_index_key::Atom;
    use rtdb_index::section::{EraseMask, IndexRead, ScanDirection};
    use rtdb_storage_encoding::{index_key::prefix_range, position::TxId, time::EventPosition};
    use {rtdb_storage_encoding::ordered::StructFields, rtdb_value::time::{Interval, TemporalBounds}};

    /// `events` as one write over rows that hold `before`.
    fn wrote(events: &[StoredEvent], before: &[StoredEvent]) -> WrittenRows {
        WrittenRows::read(events.to_vec(), Timestamp::MIN, |iid, _, _| {
            Ok(before.iter().filter(|event| event.iid == iid).cloned().collect())
        }).unwrap()
    }

    #[test]
    fn captured_places_and_ranges_distinguish_home_from_routed_reads() {
        use sql_step::{PlaceCheck, admits_router, capture_range, check_place, includes_table};
        assert_eq!(check_place(true, 0), PlaceCheck::Home);
        assert_eq!(check_place(true, 1), PlaceCheck::Reject);
        assert_eq!(check_place(false, 0), PlaceCheck::Reject);
        assert_eq!(check_place(false, 1), PlaceCheck::Locate);
        assert!(admits_router(true, true));
        assert!(!admits_router(true, false));
        assert!(!admits_router(false, true));
        assert!(includes_table(None));
        assert!(includes_table(Some(true)));
        assert!(!includes_table(Some(false)));
        assert_eq!(capture_range(true, (3, 5), (0, 9)), (3, 5));
        assert_eq!(capture_range(false, (3, 5), (0, 9)), (0, 9));
    }

    #[test]
    fn a_write_asks_once_for_each_row_from_its_least_time_on() {
        let event = |iid: u8, lower, operation| StoredEvent {
            position: None, origin: None, entity_key: None, iid: Iid([iid; 16]), system_from: Timestamp(50),
            commit_position: 0, valid_time: Interval::from_micros(lower, 90).unwrap(), operation, recency: None,
        };
        let put = |iid, lower| event(iid, lower, StoredOperation::Put(StructFields::new()));
        let events = vec![put(2, 30), put(1, 70), put(2, 20), event(3, 40, StoredOperation::Erase), put(2, 60)];
        let mut asked = Vec::new();
        let (told, before) = WrittenRows::read(events.clone(), Timestamp(50), |iid, from, erased| {
            asked.push((iid.0[0], from, erased));
            Ok(Vec::new())
        }).unwrap().into_parts();
        assert_eq!(asked, [(1, Timestamp(50), false), (2, Timestamp(20), false), (3, Timestamp::MIN, true)]);
        assert_eq!((told, before.len()), (events, 3));
    }

    fn assert_identity(target: &IndexTarget<'_>, expected: &str) {
        assert_eq!(target.key.identity, target.projection.identity());
        let hex: String = target.key.identity.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(hex, expected);
    }

    #[test]
    fn sql_vector_targets_refuse_partition_columns() {
        use rtdb_format_keys::vector_index_spec::Method;

        let mut declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "embedding_idx".into(),
            kind: VECTOR_KIND,
            columns: vec!["embedding".into()],
            partition_columns: vec!["region".into()],
            generation: 1,
            spec: VectorSpec { dimensions: 3, method: Method::Ivf, recall: 1.0 }.encode().unwrap(),
        };
        let Err(error) = targets(&declaration, 0) else { panic!("expected invalid partition columns") };
        assert_eq!(error.code, rtdb_format_keys::errors::INVALID_VECTOR_PARTITION);

        declaration.partition_columns.clear();
        assert_eq!(targets(&declaration, 0).unwrap().len(), 1);
    }

    #[test]
    fn a_begun_text_index_is_forgotten_under_every_name_and_a_kept_one_under_none() {
        let table = TableRef::new("public", "docs");
        let declared = |columns: &[&str]| {
            let mut definition = crate::meta::BranchTable { generation: 1, ..Default::default() };
            for column in columns {
                definition.side_indexes.insert((*column).into(), IndexDeclaration {
                    table: table.clone(), name: (*column).into(), kind: SEARCH_KIND, columns: vec![(*column).into()],
                    partition_columns: Vec::new(), generation: 1, spec: b"\x01\x01\x06simple".to_vec(),
                });
            }
            definition
        };
        let (kept, both) = (declared(&["title"]), declared(&["title", "body"]));
        let begun = begun_text_sections(Some(&kept), &both, 0);
        for (column, is_begun) in [("body", true), ("title", false)] {
            let target = targets(&both.side_indexes[column], 1).unwrap().remove(0);
            for identity in target.projection.other_identities().into_iter().chain([target.key.identity]) {
                assert_eq!(begun.contains(&SectionKey { identity, ..target.key.clone() }), is_begun, "{column}");
            }
        }
        assert!(begun_text_sections(Some(&both), &both, 0).is_empty());
    }

    #[tokio::test]
    async fn captured_sql_sections_include_private_writes_under_the_pinned_declaration() {
        use crate::{HeadState, catalog::PageCache, live::TransactionBuffer, meta::BranchTable, read};
        use rtdb_storage_encoding::coord::{Cut, SpaceId, TimedCut};

        let memory = MemoryBudget::new(32 << 20);
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let units: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let database = [1; 16];
        let head = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis(database), &units, PageCache::new(Arc::clone(&memory)),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let table = TableRef::new("public", "scores");
        let declaration = IndexDeclaration {
            table: table.clone(),
            name: "by_score".into(),
            kind: ORDERED_KIND,
            columns: vec!["score".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![1],
        };
        let search = IndexDeclaration {
            table: table.clone(), name: "by_body".into(), kind: SEARCH_KIND, columns: vec!["body".into()],
            partition_columns: vec![], generation: 1, spec: SearchSpec::named("simple", true).unwrap().encode(),
        };
        assert_identity(&targets(&declaration, 1).unwrap()[0], "95becbc061252926fa637f4e6834435f99c335bf2fb4da2ea7fd9e8e724da000");
        let cut = TimedCut { basis: Cut::new(database, 1), system_time: Timestamp(10) };
        let tx = |position| TransactionKey { tx_id: TxId(position), system_time: Timestamp(position * 10) };
        let mut first = TransactionBuffer::new(head.snapshot().clone(), tx(1), Arc::clone(&memory)).unwrap();
        first.put(table.clone(), StructFields::from([
            ("_id".into(), Value::I64(7)), ("score".into(), Value::I64(21)),
            ("body".into(), Value::Utf8("fox".into())),
            (rtdb_schema_vocab::SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec())),
        ]), Interval::ALL).unwrap();
        let snapshot = head.snapshot().with_applied(&first.stage().unwrap()).unwrap();
        let definition = BranchTable {
            generation: 1, side_indexes: BTreeMap::from([
                (declaration.name.clone(), declaration.clone()), (search.name.clone(), search.clone()),
            ]),
            ..BranchTable::default()
        };
        let meta = head.meta.advance(cut).unwrap().define(table.clone(), definition, Timestamp::MIN).unwrap();
        let head = head.with_snapshot(snapshot).with_meta(Arc::new(meta));
        let committed = read::read(&head, None, cut).unwrap();

        let mut private = TransactionBuffer::new(committed.snapshot().clone(), tx(2), Arc::clone(&memory)).unwrap();
        private.put(table, StructFields::from([
            ("_id".into(), Value::I64(7)), ("score".into(), Value::I64(22)),
            ("body".into(), Value::Utf8("dog".into())),
        ]), Interval::from_micros(10, 20).unwrap()).unwrap();
        let capture = read::with_own_writes(&committed, &private).unwrap();
        let database_capture = |read| read::DatabaseCapture::from_read(read, Arc::clone(&storage)).unwrap();
        assert_eq!(database_capture(committed).system_limit(None), Some(Timestamp(10)));
        assert_eq!(database_capture(capture.clone()).system_limit(None), Some(Timestamp(20)));
        let capped = capture.clone().with_system_time_cap(Some(Timestamp(15))).unwrap();
        assert_eq!(database_capture(capped).system_limit(None), Some(Timestamp(15)));
        assert_eq!(capture.cut().timed(), Some(cut));
        let range = prefix_range(ordered_component(b""));
        let capture = Partition::whole(capture);
        let held = captured_sections(&capture, &storage, &memory, &declaration, 0, &range).await.unwrap();
        assert_eq!(held.sections.cut(), 2);
        let scores = |system, valid| {
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(system, system + 1).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            held.read().entries_bitemporal(&range, ScanDirection::Forward, bounds, 20)
                .map(|entry| {
                    let (_, mut rest) = split_ordered_component(&entry.key).unwrap();
                    KeyCodec::decode_atom(&mut rest).unwrap()
                }).collect::<Vec<_>>()
        };
        assert_eq!(scores(10, 15), [Atom::Integer(21)]);
        assert_eq!(scores(20, 15), [Atom::Integer(22)]);
        assert_eq!(scores(20, 25), [Atom::Integer(21)]);
        let text = captured_sections(&capture, &storage, &memory, &search, 0, &range).await.unwrap();
        let term = |word: &[u8], valid| {
            let mut prefix = ordered_component(b"");
            prefix.push(rtdb_index::projection::TEXT_TERM);
            rtdb_storage_encoding::index_key::ordered_bytes(word, &mut prefix);
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(20, 21).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            text.read().entries_bitemporal(&prefix_range(prefix), ScanDirection::Forward, bounds, 20)
                .map(|entry| entry.version.system_from).collect::<Vec<_>>()
        };
        assert!(term(b"fox", 15).is_empty());
        assert_eq!(term(b"dog", 15), [20]);
        assert_eq!(term(b"fox", 20), [10]);
        let stale = IndexDeclaration { generation: 2, ..search.clone() };
        let absent = IndexDeclaration { name: "missing".into(), ..search };
        for unavailable in [stale, absent] {
            assert!(captured_sections(&capture, &storage, &memory, &unavailable, 0, &range).await.is_err());
        }
        let newer = IndexDeclaration { generation: 2, ..declaration };
        assert!(captured_sections(&capture, &storage, &memory, &newer, 0, &range).await.is_err());
    }

    #[tokio::test]
    async fn a_held_shard_cannot_replace_the_whole_sql_read() {
        use crate::{HeadState, catalog::PageCache, live::TransactionBuffer, meta::BranchTable,
            read::{self, HeldOwner, OwnerPin, PartitionPin, partition_share::PartitionShare}};
        use rtdb_storage_encoding::coord::{Cut, SpaceId, TimedCut};
        use rtdb_storage_encoding::id::EntityId;

        #[derive(Debug)]
        struct Held;
        impl HeldOwner for Held {
            fn require_held(&self) -> Result<()> { Ok(()) }
        }

        let memory = MemoryBudget::new(32 << 20);
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let units: Arc<rtdb_unit_store::unit_store::UnitStore> = rtdb_unit_store::memory::writer();
        let database = [1; 16];
        let table = TableRef::new("public", "scores");
        let class = PlacementClass::PartitionBy { column: "region".into() };
        let head = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis(database), &units, PageCache::new(Arc::clone(&memory)),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        ).with_declared_placements(&BTreeMap::from([(table.clone(), class)])).unwrap();
        let declaration = IndexDeclaration {
            table: table.clone(), name: "by_score".into(), kind: ORDERED_KIND, columns: vec!["score".into()],
            partition_columns: vec![], generation: 1, spec: vec![1],
        };
        let cut = TimedCut { basis: Cut::new(database, 1), system_time: Timestamp(10) };
        let tx = TransactionKey { tx_id: TxId(1), system_time: cut.system_time };
        let mut write = TransactionBuffer::new(head.snapshot().clone(), tx, Arc::clone(&memory)).unwrap();
        for (id, region) in [(7, "east"), (8, "west")] {
            write.put(table.clone(), StructFields::from([
                ("_id".into(), Value::I64(id)), ("score".into(), Value::I64(21)),
                ("region".into(), Value::Utf8(region.into())),
            ]), Interval::ALL).unwrap();
        }
        let snapshot = head.snapshot().with_applied(&write.stage().unwrap()).unwrap();
        let definition = BranchTable {
            side_indexes: BTreeMap::from([(declaration.name.clone(), declaration.clone())]),
            ..BranchTable::default()
        };
        let meta = head.meta.advance(cut).unwrap().define(table.clone(), definition, Timestamp::MIN).unwrap();
        let head = head.with_snapshot(snapshot).with_meta(Arc::new(meta));
        let read = read::read(&head, None, cut).unwrap();
        let range = prefix_range(ordered_component(b""));
        let east = EntityId::String("east".into()).handle_bytes();
        let west = EntityId::String("west".into()).handle_bytes();
        let class = read.snapshot().placement(&table);
        let locate = |place: &[u8]| sql_place(read.snapshot().lineage_keys(), class, place);
        let Place::At(east_prefix) = locate(&east) else { panic!("east is placed") };
        assert_ne!(Place::At(east_prefix), locate(&west));
        let bound = |fill| {
            let mut iid = [fill; 16];
            iid[..4].copy_from_slice(&east_prefix);
            Iid(iid)
        };
        let shard = 1;
        let share = PartitionShare::Shard { placed: Some((bound(0), bound(u8::MAX))), home: false };
        let east_owner = Partition::new(read.clone(), share).pinned(PartitionPin::Missing(shard));
        let missing = captured_sections(&east_owner, &storage, &memory, &declaration, 0, &range).await;
        assert!(matches!(missing, Err(error) if error.code.name == crate::errors::PIN_MISSING.name));
        let east_owner = east_owner.pinned(PartitionPin::Owner(OwnerPin { shard, cut, held: Arc::new(Held) }));
        let partial = captured_sections(&east_owner, &storage, &memory, &declaration, 0, &range).await;
        assert!(matches!(partial, Err(error) if error.code.name == crate::errors::PIN_MISSING.name));
        let whole = Partition::whole(read);
        let held = captured_sections(&whole, &storage, &memory, &declaration, 0, &range).await.unwrap();
        assert_eq!(held.places().iter().collect::<BTreeSet<_>>(), BTreeSet::from([&east, &west]));
    }

    #[test]
    fn sql_activation_at_a_tied_time_is_only_visible_at_its_version() {
        use std::sync::Arc;

        use crate::{index::declarations_at, live::LiveIndex, meta::BranchTable};
        use rtdb_format::trie::TrieConfig;
        use rtdb_storage_encoding::coord::{Cut, TimedCut};

        let database = [1; 16];
        let table = TableRef::new("public", "scores");
        let declaration = IndexDeclaration {
            table: table.clone(),
            name: "by_score".into(),
            kind: ORDERED_KIND,
            columns: vec!["score".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![1],
        };
        let definition = BranchTable {
            ..BranchTable::default()
        };
        let at = |version| TimedCut { basis: Cut::new(database, version), system_time: Timestamp(10) };
        let head = DbHead::genesis(database).advance(at(1)).unwrap()
            .define(table.clone(), definition.clone(), Timestamp::MIN).unwrap();
        let live = Arc::new(LiveIndex::new(None, TrieConfig::default()));
        let snapshot = Snapshot::new(Arc::default(), Arc::default(), live, rtdb_keys::memory::lineage_keys());
        let key = targets(&declaration, 0).unwrap().pop().unwrap().key;
        assert!(!SqlDerivation::at(&head, &snapshot, at(1).basis.version(), at(1).system_time, None).unwrap().maintains(&key));
        assert!(!SqlDerivation::at(&head, &snapshot, at(1).basis.version(), Timestamp(20), None).unwrap().maintains(&key));
        assert!(declarations_at(&head, at(1).basis.version()).is_empty());

        let activated = IndexDeclaration { generation: 2, ..declaration };
        let definition = BranchTable {
            side_indexes: BTreeMap::from([(activated.name.clone(), activated.clone())]),
            ..definition
        };
        let head = head.advance(at(2)).unwrap().define(table, definition, Timestamp::MIN).unwrap();
        assert!(SqlDerivation::at(&head, &snapshot, at(2).basis.version(), at(2).system_time, None).unwrap().maintains(&key));
        assert!(declarations_at(&head, at(1).basis.version()).is_empty());
        assert_eq!(declarations_at(&head, at(2).basis.version()), [activated]);
    }

    #[test]
    fn spatial_projection_reports_invalid_records_for_wrong_column_counts() {
        use rtdb_format_keys::spatial_index_spec::TAGGED_WKB_V1;

        for columns in [Vec::new(), vec!["first".into(), "second".into()]] {
            let declaration = IndexDeclaration {
                table: TableRef::new("public", "places"),
                name: "by_location".into(),
                kind: SPATIAL_KIND,
                columns,
                partition_columns: Vec::new(),
                generation: 1,
                spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
            };
            assert_eq!(spatial_projection(&declaration).err().unwrap().code, invalid_record().code);
        }
    }

    #[test]
    fn sql_spatial_sections_retain_residuals_and_retract_the_old_inline_filters() {
        use rtdb_format_keys::spatial_index_spec::TAGGED_WKB_V1;
        use rtdb_index::spatial::{COVERING_GEOMETRY, GEOMETRY_RESIDUAL};
        use rtdb_storage_encoding::spatial_geometry::SpatialValue;

        let mut declaration = IndexDeclaration {
            table: TableRef::new("public", "places"),
            name: "by_location".into(),
            kind: SPATIAL_KIND,
            columns: vec!["location".into()],
            partition_columns: vec!["zone".into()],
            generation: 1,
            spec: SpatialSpec { encoding: TAGGED_WKB_V1.into() }.encode().unwrap(),
        };
        let target = targets(&declaration, 0).unwrap().pop().unwrap();
        assert_eq!(target.projection.filters, declaration.partition_columns);
        assert!(target.projection.partitions.is_empty());
        declaration.partition_columns.clear();
        assert_ne!(target.key, targets(&declaration, 0).unwrap()[0].key);
        assert_identity(&target, "ec08e5e9e7e8ce972e175ec601f0d358735f92233270c3fd8ec4178a5f084ef0");

        let put = |at, zone: &str, location, valid_time| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(7)),
                ("zone".into(), Value::Utf8(zone.into())),
                ("location".into(), location),
            ])),
            recency: None,
        };
        let mut point = vec![1, 1, 0, 0, 0];
        point.extend_from_slice(&2.0f64.to_le_bytes());
        point.extend_from_slice(&3.0f64.to_le_bytes());
        let geometry = SpatialValue::Position { point: &point, accuracy: Some(5.0) }.encode().unwrap();
        let first = put(1, "west", Value::Binary(geometry), Interval::ALL);
        let replacement = put(2, "east", Value::Binary(vec![9]), Interval::from_micros(10, 20).unwrap());
        let histories = BTreeMap::from([(first.iid, vec![replacement.clone(), first.clone()])]);
        let repair = |file: &[StoredEvent], history| {
            let retained = BTreeMap::from([(first.iid, history)]);
            derive_target(&target, &PlacementClass::Home, file, &retained)
        };
        let file = std::slice::from_ref(&replacement);
        let mut changed = replacement.clone();
        changed.valid_time = Interval::from_micros(10, 21).unwrap();
        for incomplete in [
            vec![first.clone()],
            vec![replacement.clone(), replacement.clone(), first.clone()],
            vec![changed, first.clone()],
        ] {
            assert_eq!(repair(file, incomplete).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        }
        let mut sibling = replacement.clone();
        sibling.valid_time = Interval::from_micros(25, 30).unwrap();
        let split = vec![sibling.clone(), replacement.clone(), first.clone()];
        let both = repair(&[replacement.clone(), sibling.clone()], split.clone()).unwrap();
        let one = repair(file, split).unwrap();
        let reversed = vec![replacement.clone(), sibling.clone(), first.clone()];
        assert_eq!(one, repair(file, reversed.clone()).unwrap());
        let other = repair(std::slice::from_ref(&sibling), reversed).unwrap();
        assert!(!one.is_empty() && !other.is_empty());
        let delta = write_entries(
            std::slice::from_ref(&target), &wrote(file, &[sibling, first.clone()]), &PlacementClass::Home,
        ).unwrap();
        assert_eq!(one, Section::new(delta[&target.key].clone()));
        assert_eq!(both, Section::new(one.into_entries().into_iter().chain(other.into_entries()).collect()));
        let repeated = [replacement.clone(), replacement.clone()];
        assert_eq!(repair(&repeated, histories[&first.iid].clone()).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        let mut repacked = replacement.clone();
        repacked.recency = Some(Timestamp(30));
        assert_eq!(repair(file, vec![repacked, first.clone()]).unwrap(), repair(file, histories[&first.iid].clone()).unwrap());
        let delta = write_entries(
            std::slice::from_ref(&target), &wrote(std::slice::from_ref(&replacement), std::slice::from_ref(&first)), &PlacementClass::Home,
        ).unwrap();
        let sections = [
            derive_target(&target, &PlacementClass::Home, std::slice::from_ref(&first), &histories).unwrap(),
            derive_target(&target, &PlacementClass::Home, std::slice::from_ref(&replacement), &histories).unwrap(),
        ];
        assert_eq!(sections[1], Section::new(delta[&target.key].clone()));

        let scan = |zone, tag, system, valid| {
            let mut prefix = ordered_component(b"");
            prefix.push(tag);
            let mut payload = Vec::new();
            KeyCodec::encode_atom(AtomRef::Text(zone), &mut payload);
            payload.extend_from_slice(&i64::MAX.to_be_bytes());
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(system, system + 1).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            let mask = EraseMask::default();
            IndexRead::new(&sections, 2, &mask)
                .entries_bitemporal(&prefix_range(prefix), ScanDirection::Forward, bounds, 20)
                .filter(|entry| entry.payload == payload)
                .map(|entry| entry.version).collect::<Vec<_>>()
        };
        assert_eq!(scan("west", COVERING_GEOMETRY, 10, 15), [version_of(&first)]);
        assert!(scan("west", COVERING_GEOMETRY, 20, 15).is_empty());
        assert_eq!(scan("west", COVERING_GEOMETRY, 20, 25), [version_of(&first)]);
        assert!(scan("east", COVERING_GEOMETRY, 20, 15).is_empty());
        assert_eq!(scan("east", GEOMETRY_RESIDUAL, 20, 15), [version_of(&replacement)]);
    }

    #[test]
    fn placed_sql_vector_repair_uses_the_committed_router_at_the_signed_locality() {
        use rtdb_format_keys::vector_index_spec::Method;
        use rtdb_index::{generation::{RouterGeneration, RouterScope, router_section_identity}, projection::{SQL_VECTOR_EXCEPTIONS, SQL_VECTOR_NULL, SQL_VECTOR_RESIDUAL, VectorRouting, vector_cell_prefix, vector_generation_prefix}, router::RouterModel};
        use rtdb_storage_encoding::coord::Version;

        let spec = VectorSpec { dimensions: 2, method: Method::Ivf, recall: 0.95 };
        let mut declaration = IndexDeclaration {
            table: TableRef::new("public", "embeddings"),
            name: "by_embedding".into(),
            kind: VECTOR_KIND,
            columns: vec!["embedding".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: spec.encode().unwrap(),
        };
        let flat = targets(&declaration, 0).unwrap().pop().unwrap();
        declaration.spec = VectorSpec { recall: 0.88, ..spec }.encode().unwrap();
        assert_eq!(flat.key, targets(&declaration, 0).unwrap()[0].key);
        assert_identity(&flat, "8aba2a17194abe67e94043ffea80cc5aa85dfe07c9020622c7a5c11318017c66");

        let training: Vec<[f32; 2]> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let inputs: Vec<_> = training.iter().map(|vector| vector.as_slice()).collect();
        let model = RouterModel::train(2, &inputs).unwrap().unwrap();
        let key = SectionKey { table: flat.key.table.clone(), identity: router_section_identity(Iid([3; 16])), generation: 0 };
        let class = PlacementClass::PartitionBy { column: "region".into() };
        let locality = rtdb_storage_encoding::id::EntityId::String("east".into()).handle_bytes();
        let router = CommittedRouter {
            generation: RouterGeneration::staged(RouterScope {
                table: key.table.clone(), projection: flat.key.identity, table_generation: key.generation, place: locality.clone(),
            }, Version(2)),
            model, calibration: None, calibrated_in: None, lifecycle_time: Timestamp(20), key: key.clone(),
        };
        let registry = SqlDerivation { targets: BTreeMap::from([(flat.key.clone(), (flat, class))]) };
        let (routed, class) = registry.router_target(&router).unwrap().unwrap();
        let (flat, _) = registry.targets.values().next().unwrap();

        let put = |at, vector: [f64; 2], valid_time| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(7)), ("region".into(), Value::Utf8("east".into())),
                ("embedding".into(), Value::List(vector.into_iter().map(Value::F64).collect::<Vec<_>>().into())),
            ])),
            recency: None,
        };
        let first = put(1, [f64::MAX / 2.0, -f64::MAX], Interval::ALL);
        let replacement = put(3, [0.0, 0.0], Interval::from_micros(10, 20).unwrap());
        let absent = StoredEvent {
            iid: Iid([8; 16]), operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(8)), ("region".into(), Value::Utf8("east".into())), ("embedding".into(), Value::Null),
            ])),
            ..first.clone()
        };
        let mut foreign = StoredEvent { iid: Iid([9; 16]), ..first.clone() };
        let StoredOperation::Put(cells) = &mut foreign.operation else { unreachable!() };
        cells.insert("region".into(), Value::Utf8("west".into()));
        let histories = BTreeMap::from([
            (first.iid, vec![replacement.clone(), first.clone()]),
            (absent.iid, vec![absent.clone()]),
            (foreign.iid, vec![foreign.clone()]),
        ]);
        let delta = write_entries(
            std::slice::from_ref(&routed), &wrote(std::slice::from_ref(&replacement), std::slice::from_ref(&first)), class,
        ).unwrap();
        let routed_sections = [
            derive_target(&routed, class, &[first.clone(), foreign.clone()], &histories).unwrap(),
            derive_target(&routed, class, std::slice::from_ref(&replacement), &histories).unwrap(),
        ];
        assert_eq!(routed_sections[1], Section::new(delta[&key].clone()));
        assert!(routed_sections[0].entries().iter().all(|entry| entry.version == version_of(&first)));
        assert!(!routed_sections[0].is_empty());
        let flat_sections = [derive_target(flat, class, &[first.clone(), replacement.clone(), absent.clone()], &histories).unwrap()];

        let scan = |sections: &[Section], prefix, cut, time, valid| {
            let mask = EraseMask::default();
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(time, time + 1).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            IndexRead::new(sections, cut, &mask)
                .entries_bitemporal(&prefix_range(prefix), ScanDirection::Forward, bounds, 30)
                .map(|entry| entry.version).collect::<Vec<_>>()
        };
        let path = router.model.for_generation(2).route(&[0.5, -1.0]);
        let cell = vector_cell_prefix(&locality, 2, &path);
        for (cut, time, valid, expected) in [(2, 20, 15, true), (3, 30, 15, false), (3, 30, 25, true)] {
            let expected: Vec<_> = expected.then(|| version_of(&first)).into_iter().collect();
            assert_eq!(scan(&routed_sections, cell.clone(), cut, time, valid), expected);
            assert_eq!(scan(&flat_sections, vector_generation_prefix(&locality, 0), cut, time, valid), expected);
        }
        let exception = |tag| {
            let mut prefix = vector_generation_prefix(&locality, SQL_VECTOR_EXCEPTIONS);
            prefix.push(tag);
            prefix
        };
        let residual = exception(SQL_VECTOR_RESIDUAL);
        assert!(scan(&flat_sections, residual.clone(), 2, 20, 15).is_empty());
        assert_eq!(scan(&flat_sections, residual.clone(), 3, 30, 15), [version_of(&replacement)]);
        assert!(scan(&flat_sections, residual.clone(), 3, 30, 25).is_empty());
        assert!(scan(&routed_sections, residual, 3, 30, 15).is_empty());
        assert_eq!(scan(&flat_sections, exception(SQL_VECTOR_NULL), 3, 30, 15), [version_of(&absent)]);

        let bounds = TemporalBounds {
            system_time: Interval::from_micros(20, 21).unwrap(),
            valid_time: Interval::from_micros(15, 16).unwrap(),
        };
        let mask = EraseMask::default();
        let range = prefix_range(cell);
        let read = IndexRead::new(&routed_sections, 2, &mask);
        let entry = read.entries_bitemporal(&range, ScanDirection::Forward, bounds, 30).next().unwrap();
        assert_eq!(&entry.payload[..16], &[f64::MAX / 2.0, -f64::MAX].into_iter().flat_map(f64::to_be_bytes).collect::<Vec<_>>());
    }

    #[test]
    fn sql_search_sections_keep_one_bitemporal_corpus_per_declared_column() {
        use rtdb_index::projection::{TEXT_DOCUMENT, TEXT_TERM};
        use rtdb_storage_encoding::index_key::ordered_bytes;

        let mut declaration = IndexDeclaration {
            table: TableRef::new("public", "docs"),
            name: "search_docs".into(),
            kind: SEARCH_KIND,
            columns: vec!["title".into(), "body".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: SearchSpec::named("simple", true).unwrap().encode(),
        };
        let projections = targets(&declaration, 0).unwrap();
        let [title, body] = projections.as_slice() else { panic!("expected both projected columns") };
        assert_ne!(title.key, body.key);
        assert_identity(title, "b281b7f243385b0c7425ffecc98a699498f37074ae618b93c0f148332002f18b");
        assert_identity(body, "07fa362e5657cc10298f7bf80296bec1e8ab36a5a8198a8258f3acbd87a9fb2d");
        declaration.spec = SearchSpec::named("simple", false).unwrap().encode();
        assert_eq!(targets(&declaration, 0).unwrap()[0].key, title.key);

        let put = |at, title: &str, body: &str, valid_time| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(7)),
                ("title".into(), Value::Utf8(title.to_owned())),
                ("body".into(), Value::Utf8(body.to_owned())),
            ])),
            recency: None,
        };
        let before = put(1, "fox fox", "dog", Interval::ALL);
        let after = put(2, "dog", "fox", Interval::from_micros(10, 20).unwrap());
        let rebuild = |rows: &[StoredEvent]| current_text_entries(title, &PlacementClass::Home, rows, 2, 20);
        let mut old = before.clone();
        old.system_from = after.system_from;
        old.position.as_mut().unwrap().ordinal = u64::MAX;
        let mut last = after.clone();
        last.position.as_mut().unwrap().ordinal = u64::MAX;
        last.operation = StoredOperation::DELETE;
        let mut sibling = last.clone();
        sibling.valid_time = Interval::from_micros(20, 30).unwrap();
        let history = [sibling.clone(), last.clone(), after.clone(), old.clone()];
        let rebuilt = [Section::new(rebuild(&history).unwrap())];
        let mut interrupted = history.to_vec();
        interrupted.push(StoredEvent { operation: after.operation.clone(), ..last });
        assert_eq!(rebuild(&interrupted).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        interrupted.pop();
        interrupted[0].iid = Iid([8; 16]);
        assert_eq!(rebuild(&interrupted).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        let mut unpositioned = old.clone();
        unpositioned.position = None;
        unpositioned.commit_position = u32::MAX;
        assert!(rebuild(&[old.clone(), unpositioned.clone()]).is_ok());
        assert_eq!(rebuild(&[unpositioned.clone(), old.clone(), unpositioned]).unwrap_err().code,
            crate::errors::CORRUPT_PAGE);

        let delta = write_entries(&projections, &wrote(&[before.clone(), after], &[]), &PlacementClass::Home).unwrap();
        let title = [Section::new(delta[&title.key].clone())];
        let body = [Section::new(delta[&body.key].clone())];
        let mask = EraseMask::default();
        let stats = |sections: &[Section], tag, valid| {
            let read = IndexRead::new(sections, 2, &mask);
            let mut prefix = ordered_component(b"");
            prefix.push(tag);
            if tag == TEXT_TERM { ordered_bytes(b"fox", &mut prefix); }
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(20, 21).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            read.entries_bitemporal(&prefix_range(prefix), ScanDirection::Forward, bounds, 20)
                .map(|entry| (entry.version, entry.summary.length)).collect::<Vec<_>>()
        };
        for valid in [9, 30] {
            assert_eq!(stats(&rebuilt, TEXT_DOCUMENT, valid), [(version_of(&old), 2)]);
        }
        for valid in [10, 19, 20, 29] {
            assert!(stats(&rebuilt, TEXT_DOCUMENT, valid).is_empty());
        }
        assert_eq!(stats(&title, TEXT_DOCUMENT, 5), [(version_of(&before), 2)]);
        assert_eq!(stats(&title, TEXT_TERM, 5), [(version_of(&before), 2)]);
        assert!(stats(&title, TEXT_TERM, 15).is_empty());
        assert_eq!(stats(&body, TEXT_TERM, 15).iter().map(|(_, length)| *length).collect::<Vec<_>>(), [1]);
    }

    #[tokio::test]
    async fn a_partially_indexed_live_segment_repairs_before_the_read_nets_it() {
        use std::sync::Arc;

        use rtdb_budget::memory::MemoryBudget;
        use rtdb_format::trie::TrieConfig;
        use rtdb_unit_store::cache::BufferPool;
        use rtdb_storage_encoding::position::TransactionKey;

        use crate::index::{Repair, repaired_sections_at, section_coverage};
        use crate::live::{IndexBatch, LiveIndex, StagedWrite, TableWrite};

        let memory = MemoryBudget::new(32 << 20);
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "scores"),
            name: "by_score".into(),
            kind: ORDERED_KIND,
            columns: vec!["score".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![1],
        };
        let targets = targets(&declaration, 0).unwrap();
        let key = targets[0].key.clone();
        let put = |at, score| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(7)), ("score".into(), Value::I64(score))])),
            recency: None,
        };
        let first = put(1, 21);
        let second = put(2, 22);
        let tx = |at| TransactionKey { tx_id: TxId(at), system_time: Timestamp(10 * at) };
        let write = |at, previous: Option<i64>, event| {
            let rows = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
            let table = TableWrite::new(StructFields::new(), Some(rows));
            StagedWrite::new(tx(at), previous.map(tx), BTreeMap::from([(key.table.clone(), table)])).unwrap()
        };
        let delta = write_entries(&targets, &wrote(std::slice::from_ref(&second), std::slice::from_ref(&first)), &PlacementClass::Home).unwrap();
        let expected = Section::new(delta[&key].clone());
        let live = LiveIndex::new(None, TrieConfig::default()).apply(&write(1, None, first.clone())).unwrap()
            .apply(&write(2, Some(1), second.clone()).with_index(delta)).unwrap();
        let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys());
        assert!(!section_coverage(&snapshot, &key, 2).complete());

        let derivation = SqlDerivation { targets: targets.into_iter().map(|target| (target.key.clone(), (target, PlacementClass::Home))).collect() };
        let output = crate::persisted::output_section_rows(
            &snapshot, &storage, &memory, &key.table, vec![second.clone()], &tokio_util::sync::CancellationToken::new(),
        ).await.unwrap();
        let projected = derivation.derive(&key, &output.events, &output.histories).unwrap();
        assert_eq!(projected, expected);
        assert!(projected.entries().iter().any(|entry| entry.version == version_of(&first)
            && entry.sign == rtdb_index::section::Sign::Minus));
        let absent = put(3, 23);
        assert!(derivation.derive(&key, &[absent], &output.histories).is_err());
        let repair = Repair { memory: &memory, derivation: &derivation };
        let range = prefix_range(ordered_component(b""));
        for (cut, time, event) in [(1, 10, first), (2, 20, second)] {
            let held = repaired_sections_at(&snapshot, &storage, &key, &range, cut, repair).await.unwrap();
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(time, time + 1).unwrap(),
                valid_time: Interval::ALL,
            };
            assert_eq!(held.read().entries_bitemporal(&range, ScanDirection::Forward, bounds, time)
                .map(|entry| entry.version).collect::<Vec<_>>(), [version_of(&event)]);
        }
    }

    #[test]
    fn a_merge_beside_an_archive_nets_each_version_only_over_its_whole_history() {
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "scores"),
            name: "by_score".into(),
            kind: ORDERED_KIND,
            columns: vec!["score".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![1],
        };
        let targets = targets(&declaration, 0).unwrap();
        let key = targets[0].key.clone();
        let put = |at: i64| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(7)), ("score".into(), Value::I64(20 + at))])),
            recency: None,
        };
        let derivation = SqlDerivation { targets: targets.into_iter().map(|target| (target.key.clone(), (target, PlacementClass::Home))).collect() };
        let [first, second, third] = [put(1), put(2), put(3)];
        let section = |file: &[&StoredEvent], history: &[&StoredEvent]| {
            let owned = |events: &[&StoredEvent]| events.iter().map(|event| (*event).clone()).collect::<Vec<_>>();
            derivation.derive(&key, &owned(file), &BTreeMap::from([(first.iid, owned(history))])).unwrap()
        };
        let count = |sections: [Section; 2]| sections.iter().flat_map(|section| section.entries())
            .map(|entry| if entry.sign == rtdb_index::section::Sign::Plus { 1 } else { -1 }).sum::<i32>();
        let whole = [&first, &second, &third];

        // The archive holds the first put. The merge owns the other two.
        assert_eq!(count([section(&[&first], &whole), section(&[&second, &third], &whole)]), 1);
        assert_eq!(count([section(&[&first], &whole), section(&[&third], &[&third])]), 2, "its assertion has no retraction");
        // The archive holds the second put. The merge owns the first and the third.
        assert_eq!(count([section(&[&second], &whole), section(&[&first, &third], &whole)]), 1);
        assert_eq!(count([section(&[&second], &whole), section(&[&third], &[&second, &third])]), 0, "its retraction has no assertion");
    }

    #[test]
    fn placed_sql_ordered_apply_and_file_repair_net_the_same_locality_at_both_cuts() {
        let declaration = IndexDeclaration {
            table: TableRef::new("public", "scores"),
            name: "by_score".into(),
            kind: ORDERED_KIND,
            columns: vec!["score".into()],
            partition_columns: Vec::new(),
            generation: 1,
            spec: vec![1],
        };
        let class = PlacementClass::PartitionBy { column: "region".into() };
        let locality = rtdb_storage_encoding::id::EntityId::String("west".into());
        let target = targets(&declaration, 0).unwrap().pop().unwrap();
        let key = target.key.clone();
        let put = |at, score, start, end| StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }),
            origin: None,
            entity_key: None,
            iid: Iid([7; 16]),
            system_from: Timestamp(10 * at),
            commit_position: 0,
            valid_time: Interval::from_micros(start, end).unwrap(),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(7)), ("score".into(), score),
                ("region".into(), Value::Utf8("west".into())),
            ])),
            recency: None,
        };
        let first = put(1, Value::U64(u64::MAX), 0, 30);
        let replacement = put(2, Value::I64(-8), 10, 20);
        let histories = BTreeMap::from([(first.iid, vec![replacement.clone(), first.clone()])]);
        let fresh = write_entries(
            std::slice::from_ref(&target), &wrote(std::slice::from_ref(&replacement), std::slice::from_ref(&first)), &class,
        ).unwrap().remove(&key).unwrap();
        let derivation = SqlDerivation { targets: BTreeMap::from([(key.clone(), (target, class))]) };
        let sections = [
            derivation.derive(&key, std::slice::from_ref(&first), &histories).unwrap(),
            derivation.derive(&key, std::slice::from_ref(&replacement), &histories).unwrap(),
        ];
        assert_eq!(sections[1], Section::new(fresh));
        for entry in sections.iter().flat_map(Section::entries) {
            assert_eq!(split_ordered_component(&entry.key).unwrap().0, locality.handle_bytes());
        }

        let atoms = |cut, system, valid, mask| {
            let read = IndexRead::new(&sections, cut, mask);
            let bounds = TemporalBounds {
                system_time: Interval::from_micros(system, system + 1).unwrap(),
                valid_time: Interval::from_micros(valid, valid + 1).unwrap(),
            };
            read.entries_bitemporal(&prefix_range(ordered_component(&locality.handle_bytes())), ScanDirection::Forward, bounds, 20)
                .map(|entry| {
                    let (_, mut rest) = split_ordered_component(&entry.key).unwrap();
                    (KeyCodec::decode_atom(&mut rest).unwrap(), entry.version)
                }).collect::<Vec<_>>()
        };
        let mask = EraseMask::default();
        // SQL reads unsigned storage at its signed width.
        let wide = Atom::Integer(-1);
        assert_eq!(atoms(1, 10, 15, &mask), [(wide.clone(), version_of(&first))]);
        assert_eq!(atoms(2, 20, 15, &mask), [(Atom::Integer(-8), version_of(&replacement))]);
        assert_eq!(atoms(2, 20, 25, &mask), [(wide, version_of(&first))]);
        let mask = EraseMask::new([version_of(&first)]);
        assert!(atoms(2, 20, 25, &mask).is_empty());
    }
}
