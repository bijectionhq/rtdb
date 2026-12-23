//! Plans place router changes off the writer task using the existing signed section and row read paths.

use std::{
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_index::{activation_step, generation::{RouterGenerationId, RouterGenerationState, RouterScope, router_section_identity}, projection::VersionId};
use rtdb_fold_persisted::{HeadState, erasure::masked_router_sections, index::{Repair, SectionDerivation, declarations_at, derive::version_of, repaired_sections_at, section_coverage, sql::SqlDerivation}, persisted::{ReadKey, prefetch}};
use rtdb_catalog::Admission;
use rtdb_format::{event::{StoredEvent, StoredOperation}, vector_index_spec::{VECTOR_KIND, routing_components}};
use rtdb_value::index_key::split_ordered_place;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::{Cut, TimedCut}, error::Result, id::{Iid, TableRef}, value::Value as StoredValue};
use sha2::{Digest, Sha256};

use super::{cells, derive::{RowHistories, TypedDerivation, registry_definitions}, routers::{RouterCalibrationCommit, RouterChange, RouterCommit, RouterSample, RouterTraining, committed_routers, decode_generation, router_generations_table, router_models_table, router_row_id}};
use rtdb_index::{router::{invalid_record as invalid_router_record, CommittedRouter, MAX_CALIBRATION_SAMPLE, RouterCalibration}, derive::sliced_entry_key};
use rtdb_typed::{index_projection::section_keys, filter::ValidSelect, model::{Defined, UNITS, Value}};
use {rtdb_value::unit_digest::UnitDigest, crate::record_effect::whole_table};

use rtdb_index::{projection::{Kind, SQL_VECTOR_EXCEPTIONS}, router::FLAT_POPULATION, section::SectionKey};
const SAMPLE_LIMIT: usize = 4096;
/// How many models one record erases. Its decision reads each of them, some 40 kB at 1,536 dimensions and 32 B for each unit
/// that trained it, so a record needs a few megabytes, less than one training.
const MODELS_AT_ONCE: usize = 32;
/// How long a place stays without a model after an erase took one, in microseconds. A run of erases then costs one training.
/// Until the place is trained again its searches read the flat section, as before its first model.
const RETRAIN_PAUSE_MICROS: u32 = 15 * 60 * 1_000_000;

#[derive(Default)]
struct Population {
    rows: usize,
    sample: BinaryHeap<([u8; 32], VersionId)>,
}

impl Population {
    fn add(&mut self, version: VersionId, limit: usize, admission: &mut Admission) -> Result<()> {
        self.rows += 1;
        let priority = Sha256::new_with_prefix(b"rtdb.router.training-sample.v1\0")
            .chain_update(version.iid)
            .finalize()
            .into();
        let point = (priority, version);
        if self.sample.len() < limit {
            admission.charge(2 * std::mem::size_of_val(&point) as u64)?;
            self.sample.push(point);
        } else if let Some(mut worst) = self.sample.peek_mut()
            && point < *worst
        {
            *worst = point;
        }
        Ok(())
    }
}

/// The next operation one maintenance pass can take at the captured writer basis.
pub enum RouterMaintenance {
    AwaitingFlush,
    Commit(RouterCommit),
    Calibrate(CalibrationTarget),
}

/// The generation and projection whose exact cohort the owner will hold at activation.
pub struct CalibrationTarget {
    router: CommittedRouter,
    activated_at: rtdb_value::coord::Version,
    source: CalibrationSource,
    column: String,
}

enum CalibrationSource {
    Typed { definition: Defined, derivation: TypedDerivation },
    Sql(SqlDerivation),
}

impl CalibrationSource {
    fn parts(&self) -> (&dyn SectionDerivation, SampleImage<'_>) {
        match self {
            Self::Typed { definition, derivation } => (derivation, SampleImage::Typed(definition)),
            Self::Sql(derivation) => (derivation, SampleImage::Sql),
        }
    }
}

#[derive(Clone, Copy)]
enum SampleImage<'a> {
    Typed(&'a Defined),
    Sql,
}

struct VectorProjection<'a> {
    section: SectionKey,
    image: SampleImage<'a>,
    column: String,
    dimensions: usize,
}

impl VectorProjection<'_> {
    fn matches(&self, scope: &RouterScope) -> bool {
        self.section.table == scope.table && self.section.identity == scope.projection && self.section.generation == scope.table_generation
    }
}

fn sql_vectors<'a>(head: &HeadState) -> Result<Vec<VectorProjection<'a>>> {
    let version = head.cut().basis.version();
    let mut vectors = Vec::new();
    for declaration in declarations_at(&head.meta, version).into_iter().filter(|declaration| declaration.kind == VECTOR_KIND) {
        let Some(definition) = head.meta.definition_at_version(&declaration.table, version) else { continue; };
        for target in rtdb_fold_persisted::index::sql::targets(&declaration, definition.generation)? {
            let Kind::Vector { column, dimensions, .. } = target.projection.kind else { return Err(invalid_router_record()); };
            vectors.push(VectorProjection { section: target.key, image: SampleImage::Sql, column, dimensions: usize::from(dimensions) });
        }
    }
    Ok(vectors)
}

impl CalibrationTarget {
    pub fn activation(&self) -> rtdb_value::coord::Version {
        self.activated_at
    }

    /// The scope of the generation it calibrates.
    pub fn scope(&self) -> &rtdb_index::generation::RouterScope { &self.router.generation.id().scope }

    /// Measures the calibration from the rows `owns_row` holds, by iid, at the activation cut: the measuring owner's own rows
    /// (SHARD-v2 R57 §3: calibration is per owner), every row at N = 1.
    pub async fn measure(
        self, head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
        owns_row: &(dyn Fn([u8; 16]) -> bool + Sync), cancelled: impl Fn() -> bool,
    ) -> Result<Option<RouterCalibrationCommit>> {
        let active = self.activation();
        let id = self.router.generation.id();
        let cut = TimedCut {
            basis: Cut::new(head.cut().basis.database_id(), active.0),
            system_time: self.router.lifecycle_time,
        };
        let key = rtdb_index::section::SectionKey {
            table: id.scope.table.clone(), identity: id.scope.projection, generation: id.scope.table_generation,
        };
        let missing = head.unresident([&key.table]);
        let resident = if missing.is_empty() { head.clone() } else { head.make_resident(&missing).await? };
        let range = rtdb_index::projection::vector_flat_range(&id.scope.place);
        let (derivation, image) = self.source.parts();
        let held = repaired_sections_at(
            resident.snapshot(), buffers, &key, &range, active.0, Repair { memory, derivation },
        ).await?;
        let mut sample = Population::default();
        let mut sample_memory = Admission::read(memory)?;
        let window = ValidSelect::At(cut.system_time.0).section_window();
        for entry in held.read().scan_valid(&range, window, cut.system_time.0) {
            if cancelled() { return Ok(None); }
            if !owns_row(entry.version.iid) { continue; }
            sample.add(entry.version, MAX_CALIBRATION_SAMPLE, &mut sample_memory)?;
        }
        let mut admission = Admission::read(memory)?;
        let Some(points) = sample_rows(
            &resident, cut, buffers, memory, &key.table, image, &self.column, self.router.model.dimensions(),
            sample, &mut admission, &cancelled,
        ).await? else { return Ok(None) };
        let vectors: Vec<_> = points.iter().map(|(components, _)| components.as_slice()).collect();
        let calibration = RouterCalibration::measure(&self.router.model, active, &vectors)?;
        Ok(Some(RouterCalibrationCommit {
            basis: head.cut().basis,
            id: id.clone(),
            calibration,
            units: points.into_iter().flat_map(|(_, units)| units).collect(),
            restored: head.meta.last_restore_marker(),
        }))
    }
}

pub async fn plan_router_maintenance(
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    cancelled: impl Fn() -> bool,
) -> Result<Option<RouterMaintenance>> {
    plan_router_maintenance_for(head, buffers, memory, &|_, _| true, cancelled).await
}

/// [`plan_router_maintenance`] for a shard owner (SHARD-v2 ix-routers): a generation is calibrated only where `owns` says the
/// shard owns its place under the generation's table. A shard's head also holds the generations of places it gave away (the giver keeps the rows it held), and
/// those are calibrated by their current owner, never by the giver.
pub async fn plan_router_maintenance_for(
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    owns: &(dyn Fn(&rtdb_value::id::TableRef, &[u8]) -> bool + Sync),
    cancelled: impl Fn() -> bool,
) -> Result<Option<RouterMaintenance>> {
    let snapshot = head.snapshot();
    let cut = head.cut();
    let registry = cells::definitions();
    if cancelled() { return Ok(None); }
    let sql = sql_vectors(head)?;
    let holds_registry = snapshot.contains_table(&registry);
    // A model outlives the index that it was trained for, and it is erased all the same.
    if !holds_registry && sql.is_empty() && !snapshot.contains_table(&router_generations_table()) { return Ok(None); }

    let ids = outlived_models(head, buffers, memory).await?;
    if !ids.is_empty() {
        return Ok(Some(RouterMaintenance::Commit(RouterCommit { basis: cut.basis, change: RouterChange::Taint { ids, erase_by: None } })));
    }
    let mut admission = Admission::read(memory)?;
    let lifecycle = router_generations_table();
    let models = router_models_table();
    let mut keys = BTreeSet::new();
    if holds_registry { keys.insert(whole_table(&registry)); }
    if snapshot.contains_table(&lifecycle) {
        keys.extend([whole_table(&lifecycle), whole_table(&models)]);
    }
    let prefetched = prefetch(head, buffers, &keys, cut, &mut admission).await?;
    let (routers, taken) = if keys.contains(&whole_table(&lifecycle)) {
        let (lifecycle, models) = (prefetched.catalog_rows(&lifecycle)?, prefetched.catalog_rows(&models)?);
        (committed_routers(&lifecycle, &models, snapshot)?, last_taken(&lifecycle)?)
    } else {
        (Vec::new(), BTreeMap::new())
    };
    let typed = TypedDerivation {
        cut_time: cut.system_time,
        definitions: if holds_registry {
            registry_definitions(prefetched.range(&registry, &[], &[])?.iter().flat_map(|(_, events)| events))?
        } else {
            BTreeMap::new()
        },
    };
    let projections: Vec<_> = typed.definitions.values().flat_map(|defined| {
        let table = defined.def.table.table_ref();
        head.meta.definition_at_version(&table, cut.basis.version()).into_iter().flat_map(move |definition| {
            section_keys(&defined.def, definition.generation).filter_map(move |(_, projection, section)| {
                let Kind::Vector { column, dimensions, .. } = projection.kind else { return None; };
                Some(VectorProjection { section, column, dimensions: usize::from(dimensions), image: SampleImage::Typed(defined) })
            })
        })
    }).chain(sql).collect();
    let sql = SqlDerivation::at(&head.meta, snapshot, cut.basis.version(), cut.system_time, None)?;
    let commit = |change| {
        Some(RouterMaintenance::Commit(RouterCommit {
            basis: cut.basis,
            change,
        }))
    };
    for router in &routers {
        let scope = &router.generation.id().scope;
        let Some(activated_at) = router.activation() else { continue };
        if !owns(&scope.table, &scope.place) { continue; }
        // A calibration another owner measured is a seed here: this owner measures its own (SHARD-v2 R57 §3).
        if router.calibrated_by(cut.basis.database_id()) || activation_retired(head, router, activated_at)
            || head.meta.definition_at_version(&scope.table, cut.basis.version()).map(|definition| definition.generation) != Some(scope.table_generation)
        {
            continue;
        }
        let Some(projection) = projections.iter().find(|projection| projection.matches(scope)) else { continue; };
        let source = match projection.image {
            SampleImage::Typed(defined) => CalibrationSource::Typed {
                definition: defined.clone(),
                derivation: TypedDerivation { cut_time: cut.system_time, definitions: BTreeMap::from([(defined.def.table.clone(), defined.clone())]) },
            },
            SampleImage::Sql => CalibrationSource::Sql(sql),
        };
        return Ok(Some(RouterMaintenance::Calibrate(CalibrationTarget {
            router: router.clone(), activated_at, source, column: projection.column.clone(),
        })));
    }
    if let Some(change) = activation(head, &projections, &routers, owns).await? {
        return Ok(commit(change));
    }
    let mut awaiting_flush = routers
        .iter()
        .any(|router| router.generation.state() == RouterGenerationState::Staged)
        && snapshot.iter_segments(&lifecycle).next().is_some();
    let maintained: BTreeSet<_> = routers
        .iter()
        .filter(|router| router.calibration.is_some() || router.activation().is_none_or(|at| !activation_retired(head, router, at)))
        .map(|router| &router.generation.id().scope)
        .collect();
    for projection in &projections {
        let table = &projection.section.table;
        let section = &projection.section;
        let derivation: &dyn SectionDerivation = match projection.image {
            SampleImage::Typed(_) => &typed,
            SampleImage::Sql => &sql,
        };
        if cancelled() {
            return Ok(None);
        }
        if snapshot.iter_segments(table).next().is_some() {
            awaiting_flush = true;
            continue;
        }

        let range = (Vec::new(), Vec::new());
        let repair = Repair {
            memory,
            derivation,
        };
        let missing = head.unresident([table]);
        let resident = if missing.is_empty() {
            head.clone()
        } else {
            head.make_resident(&missing).await?
        };
        let held = repaired_sections_at(
            resident.snapshot(),
            buffers,
            section,
            &range,
            cut.basis.position(),
            repair,
        )
        .await?;
        let window = ValidSelect::At(cut.system_time.0).section_window();
        let read = held.read();
        let entries = read
            .scan_valid(&range, window, cut.system_time.0)
            .filter_map(training_entry);
        let mut entries = entries.peekable();
        while let Some(entry) = entries.next() {
            if cancelled() {
                return Ok(None);
            }
            let (place, first) = entry?;
            let scope = RouterScope {
                table: table.clone(),
                projection: section.identity,
                table_generation: section.generation,
                place,
            };
            let needs_model = owns(table, &scope.place) && !maintained.contains(&scope)
                && activation_step::trains_again(cut.system_time.0, taken.get(&scope).copied(), RETRAIN_PAUSE_MICROS);
            let mut population = Population::default();
            let mut sample_memory = Admission::read(memory)?;
            if needs_model {
                population.add(first, SAMPLE_LIMIT, &mut sample_memory)?;
            }
            while let Some(entry) = entries.next_if(|entry| matches!(entry, Ok((place, _)) if place == &scope.place)) {
                if cancelled() {
                    return Ok(None);
                }
                let (_, version) = entry?;
                if needs_model {
                    population.add(version, SAMPLE_LIMIT, &mut sample_memory)?;
                }
            }
            if population.rows <= FLAT_POPULATION {
                continue;
            }
            if let Some(training) = train_population(
                &resident,
                buffers,
                memory,
                projection,
                population,
                &cancelled,
            )
            .await?
            {
                return Ok(commit(RouterChange::Stage { scope, training }));
            }
        }
    }
    Ok(awaiting_flush.then_some(RouterMaintenance::AwaitingFlush))
}

/// The models that can hold a row which the history no longer keeps, [`MODELS_AT_ONCE`] of them at most.
///
/// The history does not keep the state that such a model was trained at, and its table was written since or is gone. The model
/// must not outlast the bytes of a row that was deleted or expired.
pub async fn outlived_models(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>) -> Result<BTreeSet<RouterGenerationId>> {
    standing_models(head, buffers, memory, |id| {
        let (table, staged) = (&id.scope.table, id.staged_at);
        let stands = head.meta.table(table).is_some_and(|definition| {
            !definition.dropped && definition.generation == id.scope.table_generation
        });
        let changed = !stands || head.may_have_written_since(table, staged);
        activation_step::outlives_rows(staged.0, head.meta.floor_version().0, changed)
    }).await
}

/// The models that can hold a row which `masks` take, [`MODELS_AT_ONCE`] of them at most. The erases of `masks` are of other
/// databases of the lineage, and `head` does not reflect them yet, so each model here was trained before this database knew of
/// them. The ledger of an erase of rows by their ids names rows and no model of this database. An erase by unit needs none:
/// this database resolves it, and the resolution takes the models.
pub async fn models_under(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, masks: &rtdb_fold_core::erasure::LineageErasures,
) -> Result<BTreeSet<RouterGenerationId>> {
    standing_models(head, buffers, memory, |id| {
        rtdb_typed::client_write::untyped_may_write(&id.scope.table) && masks.inherits_erase_of(&id.scope.table)
    }).await
}

/// The models that `goes` names and that this database stores, [`MODELS_AT_ONCE`] of them at most. It reads the lifecycle rows
/// and loads no model, except one that a mask of the lineage names: this database can have written a later version of it.
async fn standing_models(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, goes: impl Fn(&RouterGenerationId) -> bool,
) -> Result<BTreeSet<RouterGenerationId>> {
    let snapshot = head.snapshot();
    let lifecycle = router_generations_table();
    let mut standing = BTreeSet::new();
    if !snapshot.contains_table(&lifecycle) { return Ok(standing); }
    let mut admission = Admission::read(memory)?;
    let reads = prefetch(head, buffers, &BTreeSet::from([whole_table(&lifecycle)]), head.cut(), &mut admission).await?;
    let iids = snapshot.iids(&router_models_table());
    let masked = masked_router_sections(snapshot.lineage_erasures());
    for event in reads.catalog_rows(&lifecycle)?.iter().filter_map(|history| history.first()) {
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let generation = decode_generation(cells)?;
        let id = generation.id();
        if matches!(generation.state(), RouterGenerationState::Tainted { .. } | RouterGenerationState::Retired { .. }) || !goes(id) {
            continue;
        }
        let iid = iids.of(&router_row_id(id)?);
        if masked.contains(&router_section_identity(iid)) && !stores_model(head, buffers, memory, iid).await? { continue; }
        standing.insert(id.clone());
        if standing.len() == MODELS_AT_ONCE { break; }
    }
    Ok(standing)
}

/// Whether this database stores a version of the model at `iid` that no mask of the lineage hides.
async fn stores_model(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, iid: Iid) -> Result<bool> {
    let table = router_models_table();
    let mut admission = Admission::read(memory)?;
    let keys = BTreeSet::from([ReadKey::Point { table: table.clone(), iid }]);
    let reads = prefetch(head, buffers, &keys, head.cut(), &mut admission).await?;
    let erasures = head.snapshot().lineage_erasures();
    Ok(reads.point(&table, iid)?.iter().any(|event| {
        matches!(event.operation, StoredOperation::Put(_)) && erasures.slot(
            &table, event.iid, event.system_from, event.header().version().transaction_version().0, event.header().ordinal(),
        ).is_none()
    }))
}

/// When an erase last took the model of each place, as far as that model's retirement is still to come.
fn last_taken(lifecycle: &[&[StoredEvent]]) -> Result<BTreeMap<RouterScope, i64>> {
    let mut taken = BTreeMap::new();
    for event in lifecycle.iter().filter_map(|history| history.first()) {
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let generation = decode_generation(cells)?;
        if matches!(generation.state(), RouterGenerationState::Tainted { .. }) {
            let at = taken.entry(generation.id().scope.clone()).or_insert(i64::MIN);
            *at = (*at).max(event.system_from.0);
        }
    }
    Ok(taken)
}

/// Training groups the flat numeric cohort by its signed place prefix.
/// SQL nulls and residual values share the flat section but have no training coordinates.
fn training_entry(entry: &rtdb_index::section::SignedEntry) -> Option<Result<(Vec<u8>, VersionId)>> {
    training_place(&entry.key).map(|place| place.map(|place| (place, entry.version))).transpose()
}

fn training_place(key: &[u8]) -> Result<Option<Vec<u8>>> {
    let (place, body) = sliced_entry_key(key).and_then(split_ordered_place).ok_or_else(invalid_router_record)?;
    let generation = body.first_chunk::<8>().copied().map(u64::from_be_bytes).ok_or_else(invalid_router_record)?;
    match generation {
        0 => Ok(Some(place)),
        SQL_VECTOR_EXCEPTIONS => Ok(None),
        _ => Err(invalid_router_record()),
    }
}

fn activation_retired(
    head: &HeadState, router: &CommittedRouter, at: rtdb_value::coord::Version,
) -> bool {
    router.lifecycle_time < head.catalog().fold().read_floor()
        || at < head.meta.floor_version()
}

async fn activation(
    head: &HeadState,
    projections: &[VectorProjection<'_>],
    routers: &[CommittedRouter],
    owns: &(dyn Fn(&TableRef, &[u8]) -> bool + Sync),
) -> Result<Option<RouterChange>> {
    for router in routers {
        if router.generation.state() != RouterGenerationState::Staged {
            continue;
        }
        let id = router.generation.id();
        let scope = &id.scope;
        if !owns(&scope.table, &scope.place) || !projections.iter().any(|projection| projection.matches(scope)) {
            continue;
        }
        let missing = head.unresident([&scope.table]);
        let resident = if missing.is_empty() {
            head.clone()
        } else {
            head.make_resident(&missing).await?
        };
        let coverage = section_coverage(resident.snapshot(), &router.key, resident.cut().basis.position()).counts();
        if coverage.complete() {
            return Ok(Some(RouterChange::Activate { id: id.clone(), coverage }));
        }
    }
    Ok(None)
}

async fn train_population(
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    projection: &VectorProjection<'_>,
    population: Population,
    cancelled: &impl Fn() -> bool,
) -> Result<Option<RouterTraining>> {
    let mut admission = Admission::read(memory)?;
    let Some(held) = sample_rows(
        head, head.cut(), buffers, memory, &projection.section.table, projection.image, &projection.column,
        projection.dimensions, population, &mut admission, cancelled,
    ).await? else { return Ok(None) };
    let samples: Vec<_> = held.iter().map(|(components, units)| RouterSample { components, units }).collect();
    RouterTraining::fit(projection.dimensions, &samples)
}

type SampledVector = (Vec<f32>, BTreeSet<[u8; 32]>);

async fn sample_rows(
    head: &HeadState,
    cut: TimedCut,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    table: &TableRef,
    image: SampleImage<'_>,
    column: &str,
    dimensions: usize,
    population: Population,
    admission: &mut Admission,
    cancelled: &impl Fn() -> bool,
) -> Result<Option<Vec<SampledVector>>> {
    let points = population.sample.into_sorted_vec();
    let retained = (points.len() as u64)
        .saturating_mul(dimensions as u64)
        .saturating_mul(24);
    admission.charge(retained)?;
    let mut held = Vec::new();
    for batch in points.chunks(32) {
        if cancelled() {
            return Ok(None);
        }
        let keys = batch
            .iter()
            .map(|(_, version)| ReadKey::Point {
                table: table.clone(),
                iid: Iid(version.iid),
            })
            .collect();
        let mut batch_memory = Admission::read(memory)?;
        let reads = prefetch(head, buffers, &keys, cut, &mut batch_memory).await?;
        for (_, version) in batch {
            let event = reads
                .point(table, Iid(version.iid))?
                .iter()
                .find(|event| version_of(event) == *version)
                .ok_or_else(invalid_router_record)?;
            let (components, units) = image.sample(event, column)?;
            if components.len() != dimensions { return Err(invalid_router_record()); }
            admission.charge((units.len() as u64).saturating_mul(64))?;
            held.push((components, units));
        }
    }
    Ok(Some(held))
}

impl SampleImage<'_> {
    fn sample(self, event: &StoredEvent, column: &str) -> Result<SampledVector> {
        let StoredOperation::Put(stored) = &event.operation else { return Err(invalid_router_record()); };
        match self {
            Self::Typed(defined) => {
                let Some(StoredValue::Binary(id)) = stored.get("_id") else { return Err(invalid_router_record()); };
                let row = cells::row(defined, id, event.valid_time, stored)?;
                let Some(Value::Vector(components)) = row.columns.get(column) else { return Err(invalid_router_record()); };
                let units = row.units.iter().map(|unit| UnitDigest::of(unit).0).collect();
                Ok((components.iter().map(|component| component.0).collect(), units))
            }
            Self::Sql => {
                let components = stored.get(column).and_then(routing_components).ok_or_else(invalid_router_record)?;
                let units = crate::erased_units::row_units(stored.get(UNITS)).iter().map(|unit| UnitDigest::of(unit).0).collect();
                Ok((components, units))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_router_training_reads_the_signed_locality_and_skips_non_numeric_rows() {
        use rtdb_index::{projection::{VersionId, vector_generation_prefix}, section::ValidSlice};
        use rtdb_value::id::EntityId;

        let east = EntityId::String("east".into()).handle_bytes();
        let west = EntityId::String("west".into()).handle_bytes();
        let key = |place: &[u8], generation| {
            let mut key = vector_generation_prefix(place, generation);
            VersionId { iid: [1; 16], system_from: 0, version: 1, ordinal: 0 }.encode(&mut key);
            ValidSlice { from: 0, to: 10 }.append(&mut key);
            key
        };
        assert_eq!(training_place(&key(&east, 0)).unwrap(), Some(east.clone()));
        assert_eq!(training_place(&key(&west, 0)).unwrap(), Some(west));
        assert_eq!(training_place(&key(&east, SQL_VECTOR_EXCEPTIONS)).unwrap(), None);
        assert!(training_place(&key(&east, 7)).is_err());
    }

    #[test]
    fn sql_router_samples_use_the_section_projection_and_carry_erasure_units() {
        let unit = vec![2, 4, 6];
        let event = StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid: Iid([7; 16]),
            system_from: rtdb_value::timestamp::Timestamp(10),
            commit_position: 0,
            valid_time: rtdb_value::time::Interval::ALL,
            operation: StoredOperation::Put(rtdb_value::ordered::StructFields::from([
                ("embedding".into(), StoredValue::List(vec![
                    StoredValue::F64(f64::MAX), StoredValue::F64(-f64::MAX / 2.0),
                ].into())),
                (UNITS.into(), StoredValue::List(vec![StoredValue::Binary(unit.clone())].into())),
            ])),
            recency: None,
        };
        let (components, units) = SampleImage::Sql.sample(&event, "embedding").unwrap();
        assert_eq!(components, [1.0, -0.5]);
        assert_eq!(units, BTreeSet::from([UnitDigest::of(&unit).0]));
        assert!(SampleImage::Sql.sample(&event, "missing").is_err());
    }

    #[test]
    fn router_maintenance_samples_a_place_independently_of_run_order() {
        let memory = MemoryBudget::new(4 << 20);
        let mut forward_memory = Admission::read(&memory).unwrap();
        let mut reverse_memory = Admission::read(&memory).unwrap();
        let mut forward = Population::default();
        let mut reverse = Population::default();
        let rows = SAMPLE_LIMIT + 73;
        let version = |i: usize| VersionId {
            iid: (i as u128).to_be_bytes(),
            system_from: i as i64, version: 0,
            ordinal: 0,
        };
        for i in 0..rows {
            forward.add(version(i), SAMPLE_LIMIT, &mut forward_memory).unwrap();
            reverse
                .add(version(rows - i - 1), SAMPLE_LIMIT, &mut reverse_memory)
                .unwrap();
        }
        assert_eq!(forward.rows, rows);
        assert_eq!(reverse.rows, rows);
        assert_eq!(forward.sample.len(), SAMPLE_LIMIT);
        assert_eq!(
            forward.sample.into_sorted_vec(),
            reverse.sample.into_sorted_vec()
        );
    }
}
