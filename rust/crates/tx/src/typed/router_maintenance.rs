//! Plans place router changes off the writer task using the existing signed section and row read paths.

use std::{
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_index::{activation_step, generation::{RouterGeneration, RouterGenerationId, RouterGenerationState, RouterScope, router_section_identity}, projection::VersionId};
use rtdb_fold_persisted::{HeadState, erasure::masked_router_sections, index::{Repair, SectionDerivation, declarations_at, derive::version_of, repaired_sections_at, section_coverage, sql::SqlDerivation, visit_sections}, persisted::{ReadKey, first_surviving_version_at_or_after, prefetch}};
use rtdb_catalog::Admission;
use rtdb_format::{event::{StoredEvent, StoredOperation}, vector_index_spec::{VECTOR_KIND, routing_components}};
use rtdb_value::index_key::split_ordered_place;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::{Cut, TimedCut, Version}, error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp, value::Value as StoredValue};
use sha2::{Digest, Sha256};

use super::{cells, derive::{RowHistories, TypedDerivation, registry_definitions}, routers::{RouterCalibrationCommit, RouterChange, RouterCommit, RouterSample, RouterTraining, committed_routers, decode_generation, router_generations_table, router_models_table, router_row_id}};
use rtdb_index::{router::{invalid_record as invalid_router_record, CommittedRouter, MAX_CALIBRATION_SAMPLE, RouterCalibration}, derive::sliced_entry_key};
use rtdb_typed::{index_projection::section_keys, filter::ValidSelect, model::{Defined, UNITS, Value}};
use {rtdb_value::unit_digest::UnitDigest, crate::record_effect::whole_table};

use rtdb_index::{projection::{Kind, SQL_VECTOR_EXCEPTIONS, vector_flat_range}, router::FLAT_POPULATION, section::{EraseMask, IndexRead, SectionKey}};
const SAMPLE_LIMIT: usize = 4096;
/// How many models one record erases. Its decision reads each of them, some 40 kB at 1,536 dimensions and 32 B for each unit
/// that trained it, so a record needs a few megabytes, less than one training.
const MODELS_AT_ONCE: usize = 32;
/// About what one more place costs a count of the places, beside its name.
const PLACE_BYTES: u64 = 96;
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

/// The next step of one generation at a head.
pub enum GenerationStep {
    Commit(RouterCommit),
    Calibrate(Box<CalibrationTarget>),
    AwaitingFlush,
    /// It serves with a calibration of its own, or with that of another owner where its own can no longer be measured.
    Finished,
    /// It serves its place no more and never will, so the place needs another model.
    Spent,
    /// Nothing to do at this head.
    Waits,
}

/// The training of one place at a head.
pub enum TrainingStep {
    Commit(RouterCommit),
    /// The table has rows that no file holds yet.
    AwaitingFlush,
    /// The place needs no model.
    Flat,
}

/// The places with a generation, as the lifecycle rows tell them. A mask of the lineage can hide a generation's model, and
/// then it counts as gone.
pub struct RouterPlaces {
    /// Each generation that is neither tainted nor retired, with its phase.
    standing: BTreeMap<RouterGenerationId, RouterGenerationState>,
    /// When an erase last took the model of each place, as far as that model's retirement is still to come.
    taken: BTreeMap<RouterScope, i64>,
}

impl RouterPlaces {
    pub async fn read(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let snapshot = head.snapshot();
        let iids = snapshot.iids(&router_models_table());
        let masked = masked_router_sections(snapshot.lineage_erasures());
        let mut places = Self { standing: BTreeMap::new(), taken: BTreeMap::new() };
        for (generation, written) in lifecycles(head, buffers, memory).await? {
            let id = generation.id();
            match generation.state() {
                RouterGenerationState::Tainted { .. } => {
                    let at = places.taken.entry(id.scope.clone()).or_insert(i64::MIN);
                    *at = (*at).max(written.0);
                }
                RouterGenerationState::Retired { .. } => {}
                state => if !masked.contains(&router_section_identity(iids.of(&router_row_id(id)?))) {
                    places.standing.insert(id.clone(), state);
                },
            }
        }
        Ok(places)
    }
}

/// What this process has read of the active generations, so that no later pass reads their models again.
#[derive(Default)]
pub struct RouterProgress {
    /// The restore under which it was read. Another one can undo a calibration, and the models are then read again.
    restored: Option<rtdb_value::coord::Version>,
    /// Whether each generation still serves its place.
    read: BTreeMap<RouterGenerationId, bool>,
}

impl RouterProgress {
    /// The generations of `places` that can have a step, the staged ones first. What is known of a generation that is gone
    /// is forgotten.
    pub fn unread(&mut self, head: &HeadState, places: &RouterPlaces) -> Vec<RouterGenerationId> {
        let restored = head.meta.last_restore_marker();
        if self.restored != restored { *self = Self { restored, read: BTreeMap::new() }; }
        self.read.retain(|id, _| places.standing.contains_key(id));
        let (staged, active): (Vec<_>, Vec<_>) = places.standing.iter().filter(|(id, _)| !self.read.contains_key(*id))
            .partition(|(_, state)| **state == RouterGenerationState::Staged);
        staged.into_iter().chain(active).map(|(id, _)| id.clone()).collect()
    }

    pub fn record(&mut self, id: RouterGenerationId, serves: bool) { self.read.insert(id, serves); }

    /// The places that have a model or will have one. A generation that no pass has read yet counts as serving.
    pub fn maintained(&self, places: &RouterPlaces) -> BTreeSet<RouterScope> {
        places.standing.keys().filter(|id| self.read.get(*id).is_none_or(|serves| *serves)).map(|id| id.scope.clone()).collect()
    }
}

/// The vector indexes at one head.
struct VectorIndexes {
    typed: TypedDerivation,
    sql: SqlDerivation,
}

impl VectorIndexes {
    async fn at(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (cut, registry) = (head.cut(), cells::definitions());
        let definitions = if head.snapshot().contains_table(&registry) {
            let mut admission = Admission::read(memory)?;
            let reads = prefetch(head, buffers, &BTreeSet::from([whole_table(&registry)]), cut, &mut admission).await?;
            registry_definitions(reads.range(&registry, &[], &[])?.iter().flat_map(|(_, events)| events))?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            typed: TypedDerivation { cut_time: cut.system_time, definitions },
            sql: SqlDerivation::at(&head.meta, head.snapshot(), cut.basis.version(), cut.system_time, None)?,
        })
    }

    fn projections(&self, head: &HeadState) -> Result<Vec<VectorProjection<'_>>> {
        let mut projections = sql_vectors(head)?;
        for defined in self.typed.definitions.values() {
            let Some(definition) = head.meta.definition_at_version(&defined.def.table.table_ref(), head.cut().basis.version()) else { continue };
            projections.extend(section_keys(&defined.def, definition.generation).filter_map(|(_, projection, section)| {
                let Kind::Vector { column, dimensions, .. } = projection.kind else { return None; };
                Some(VectorProjection { section, column, dimensions: usize::from(dimensions), image: SampleImage::Typed(defined) })
            }));
        }
        Ok(projections)
    }

    fn derivation(&self, image: SampleImage<'_>) -> &dyn SectionDerivation {
        match image {
            SampleImage::Typed(_) => &self.typed,
            SampleImage::Sql => &self.sql,
        }
    }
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

/// The next step of the generation `id`: its activation once every file holds its section, and then the calibration at the
/// activation cut. It loads the model of this generation and no other.
pub async fn generation_step(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, id: &RouterGenerationId,
) -> Result<GenerationStep> {
    let (snapshot, cut, scope) = (head.snapshot(), head.cut(), &id.scope);
    let (lifecycle, models) = (router_generations_table(), router_models_table());
    let row = router_row_id(id)?;
    let (phase, model) = (snapshot.iids(&lifecycle).of(&row), snapshot.iids(&models).of(&row));
    let keys = BTreeSet::from([
        ReadKey::Point { table: lifecycle.clone(), iid: phase }, ReadKey::Point { table: models.clone(), iid: model },
    ]);
    let mut admission = Admission::read(memory)?;
    let reads = prefetch(head, buffers, &keys, cut, &mut admission).await?;
    let routers = committed_routers(&[reads.point(&lifecycle, phase)?], &[reads.point(&models, model)?], snapshot)?;
    let Some(router) = routers.into_iter().next() else { return Ok(GenerationStep::Spent) };
    // A calibration that another owner measured is a seed here: this owner measures its own (SHARD-v2 R57 section 3).
    if router.calibrated_by(cut.basis.database_id()) { return Ok(GenerationStep::Finished); }
    let activated_at = router.activation();
    if activated_at.is_some_and(|at| activation_retired(head, &router, at)) {
        return Ok(if router.calibration.is_none() { GenerationStep::Spent } else { GenerationStep::Finished });
    }
    let indexes = VectorIndexes::at(head, buffers, memory).await?;
    let projections = indexes.projections(head)?;
    let Some(projection) = projections.iter().find(|projection| projection.matches(scope)) else { return Ok(GenerationStep::Waits) };
    let Some(activated_at) = activated_at else {
        let missing = head.unresident([&scope.table]);
        let resident = if missing.is_empty() { head.clone() } else { head.make_resident(&missing).await? };
        let coverage = section_coverage(resident.snapshot(), &router.key, resident.cut().basis.position()).counts();
        if coverage.complete() {
            return Ok(GenerationStep::Commit(RouterCommit { basis: cut.basis, change: RouterChange::Activate { id: id.clone(), coverage } }));
        }
        let unflushed = [&lifecycle, &scope.table].into_iter().any(|table| snapshot.iter_segments(table).next().is_some());
        return Ok(if unflushed { GenerationStep::AwaitingFlush } else { GenerationStep::Waits });
    };
    let column = projection.column.clone();
    let typed = match projection.image {
        SampleImage::Typed(defined) => Some(defined.clone()),
        SampleImage::Sql => None,
    };
    drop(projections);
    let source = match typed {
        Some(definition) => CalibrationSource::Typed {
            derivation: TypedDerivation {
                cut_time: cut.system_time, definitions: BTreeMap::from([(definition.def.table.clone(), definition.clone())]),
            },
            definition,
        },
        None => CalibrationSource::Sql(indexes.sql),
    };
    Ok(GenerationStep::Calibrate(Box::new(CalibrationTarget { router, activated_at, source, column })))
}

/// The places that hold more vectors than a flat search reads and have no model, except `maintained`. A place whose model
/// an erase took waits for [`RETRAIN_PAUSE_MICROS`].
///
/// It counts the vectors of each place one file at a time and reads no row. An erased version can still count, so
/// [`training_step`] counts the place again. An index that cannot be counted now stops no other one, and its failure is
/// answered beside the places.
pub async fn untrained_places(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, places: &RouterPlaces, maintained: &BTreeSet<RouterScope>,
    cancelled: impl Fn() -> bool,
) -> Result<(Vec<RouterScope>, Option<Anomaly>)> {
    let (mut untrained, mut failed) = (Vec::new(), None);
    let indexes = VectorIndexes::at(head, buffers, memory).await?;
    let now = head.cut().system_time.0;
    for projection in indexes.projections(head)? {
        if cancelled() { break; }
        let populations = match populations(head, buffers, memory, &indexes, &projection).await {
            Ok(populations) => populations,
            Err(error) => {
                failed.get_or_insert(error);
                continue;
            }
        };
        let section = &projection.section;
        for (place, rows) in populations {
            if rows <= FLAT_POPULATION as i128 { continue; }
            let scope = RouterScope {
                table: section.table.clone(), projection: section.identity, table_generation: section.generation, place,
            };
            if maintained.contains(&scope)
                || !activation_step::trains_again(now, places.taken.get(&scope).copied(), RETRAIN_PAUSE_MICROS) { continue; }
            untrained.push(scope);
        }
    }
    Ok((untrained, failed))
}

/// How many vectors each place of `projection` holds now. Each section adds what it asserts and takes what it retracts.
async fn populations(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, indexes: &VectorIndexes, projection: &VectorProjection<'_>,
) -> Result<BTreeMap<Vec<u8>, i128>> {
    let (table, cut) = (&projection.section.table, head.cut());
    let missing = head.unresident([table]);
    let resident = if missing.is_empty() { head.clone() } else { head.make_resident(&missing).await? };
    let (position, now) = (cut.basis.position(), cut.system_time.0);
    let window = ValidSelect::At(now).section_window();
    let unmasked = EraseMask::default();
    let mut places: BTreeMap<Vec<u8>, i128> = BTreeMap::new();
    let mut admission = Admission::read(memory)?;
    let repair = Repair { memory, derivation: indexes.derivation(projection.image) };
    visit_sections(resident.snapshot(), buffers, &projection.section, position, repair, |section| {
        let read = IndexRead::new(std::slice::from_ref(section), position, &unmasked);
        let mut rest = section.entries();
        while let Some(first) = rest.first() {
            let mut seen = 1;
            if let Some(place) = training_place(&first.key)? {
                let range = vector_flat_range(&place);
                seen = section.in_range(&range).len().max(1);
                let rows = read.summary_valid(&range, window, now).rows;
                if let Some(held) = places.get_mut(&place) {
                    *held += rows;
                } else {
                    admission.charge(place.len() as u64 + PLACE_BYTES)?;
                    places.insert(place, rows);
                }
            }
            rest = rest.get(seen..).unwrap_or_default();
        }
        Ok(())
    }).await?;
    Ok(places)
}

/// Trains a model for `scope` from the vectors that its place holds at `head`.
pub async fn training_step(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, scope: &RouterScope, cancelled: impl Fn() -> bool,
) -> Result<TrainingStep> {
    let (cut, table) = (head.cut(), &scope.table);
    let indexes = VectorIndexes::at(head, buffers, memory).await?;
    let projections = indexes.projections(head)?;
    let Some(projection) = projections.iter().find(|projection| projection.matches(scope)) else { return Ok(TrainingStep::Flat) };
    if head.snapshot().iter_segments(table).next().is_some() { return Ok(TrainingStep::AwaitingFlush); }
    let missing = head.unresident([table]);
    let resident = if missing.is_empty() { head.clone() } else { head.make_resident(&missing).await? };
    let range = vector_flat_range(&scope.place);
    let repair = Repair { memory, derivation: indexes.derivation(projection.image) };
    let held = repaired_sections_at(resident.snapshot(), buffers, &projection.section, &range, cut.basis.position(), repair).await?;
    let mut population = Population::default();
    let mut sample_memory = Admission::read(memory)?;
    let window = ValidSelect::At(cut.system_time.0).section_window();
    for entry in held.read().scan_valid(&range, window, cut.system_time.0) {
        if cancelled() { return Ok(TrainingStep::Flat); }
        population.add(entry.version, SAMPLE_LIMIT, &mut sample_memory)?;
    }
    if population.rows <= FLAT_POPULATION { return Ok(TrainingStep::Flat); }
    drop(held);
    let training = train_population(&resident, buffers, memory, projection, population, &cancelled).await?;
    Ok(training.map_or(TrainingStep::Flat, |training| {
        TrainingStep::Commit(RouterCommit { basis: cut.basis, change: RouterChange::Stage { scope: scope.clone(), training } })
    }))
}

/// The models that can hold a row which the history no longer keeps, [`MODELS_AT_ONCE`] of them at most.
///
/// The history does not keep the state that such a model was trained at, and its table was written since or is gone. The model
/// must not outlast the bytes of a row that was deleted or expired. The models of `failed` are left out. The time that the
/// floor follows the window to is told as the first version from it on, so that a version is compared with versions alone.
pub async fn outlived_models(
    head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, failed: &BTreeSet<RouterGenerationId>,
) -> Result<BTreeSet<RouterGenerationId>> {
    if !head.snapshot().contains_table(&router_generations_table()) { return Ok(BTreeSet::new()); }
    let raised = head.meta.floor_version();
    let floor = head.catalog().fold().read_floor();
    let reached = if floor == Timestamp::MIN { Version(0) } else {
        first_surviving_version_at_or_after(head, buffers, floor).await?.unwrap_or(head.cut().basis.version())
    };
    standing_models(head, buffers, memory, |id| {
        if failed.contains(id) { return false; }
        let (table, staged) = (&id.scope.table, id.staged_at);
        let stands = head.meta.table(table).is_some_and(|definition| {
            !definition.dropped && definition.generation == id.scope.table_generation
        });
        let changed = !stands || head.may_have_written_since(table, staged);
        activation_step::outlives_rows(staged.0, raised.0, reached.0, changed)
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
    let mut standing = BTreeSet::new();
    let iids = snapshot.iids(&router_models_table());
    let masked = masked_router_sections(snapshot.lineage_erasures());
    for (generation, _) in lifecycles(head, buffers, memory).await? {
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

/// Every generation with the time of its lifecycle row. It reads no model.
async fn lifecycles(head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>) -> Result<Vec<(RouterGeneration, Timestamp)>> {
    let lifecycle = router_generations_table();
    if !head.snapshot().contains_table(&lifecycle) { return Ok(Vec::new()); }
    let mut admission = Admission::read(memory)?;
    let reads = prefetch(head, buffers, &BTreeSet::from([whole_table(&lifecycle)]), head.cut(), &mut admission).await?;
    reads.catalog_rows(&lifecycle)?.iter().filter_map(|history| history.first()).filter_map(|event| match &event.operation {
        StoredOperation::Put(cells) => Some(decode_generation(cells).map(|generation| (generation, event.system_from))),
        _ => None,
    }).collect()
}

/// The place of an entry of the flat section, which a training groups by. SQL nulls and residual values share that section and
/// have no training coordinates.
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
                let units = rtdb_value::unit_digest::attached(stored.get(UNITS), |unit| UnitDigest::of(unit).0)
                    .ok_or_else(invalid_router_record)?.into_iter().collect();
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
