//! Plans place router changes off the writer task using the existing signed section and row read paths.

use std::{
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_typed::index::{generation::{Coverage, RouterGenerationState, RouterScope}, projection::VersionId};
use rtdb_fold_persisted::{
    HeadState,
    catalog::Admission,
    index::{Repair, covered, derive::version_of, repaired_sections_at},
    persisted::{ReadKey, prefetch},
};
use rtdb_format::event::StoredOperation;
use rtdb_value::index_key::split_ordered_place;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{coord::{Cut, TimedCut}, error::Result, id::Iid, value::Value as StoredValue};
use sha2::{Digest, Sha256};

use {
    super::{cells, derive::{RowHistories, TypedDerivation, registry_definitions}, routers::{RouterCalibrationCommit, RouterChange, RouterCommit, RouterSample, RouterTraining, committed_routers, router_generations_table, router_models_table}},
    rtdb_typed::{index::router::{invalid_record as invalid_router_record, CommittedRouter, MAX_CALIBRATION_SAMPLE, RouterCalibration}, derive::{section_keys, sliced_entry_key}, filter::ValidSelect, model::{ColumnType, Defined, IndexKind, TableName, Value}, query::VectorCandidates},
};
use {rtdb_value::unit_digest::UnitDigest, crate::transact::db_writer::whole_table};

use rtdb_typed::index::router::FLAT_POPULATION;
const SAMPLE_LIMIT: usize = 4096;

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
    derivation: TypedDerivation,
    defined: Defined,
    column: String,
}

impl CalibrationTarget {
    pub fn activation(&self) -> rtdb_value::coord::Version {
        self.router.activation().expect("only active generations can be calibrated")
    }

    pub async fn measure(
        self, head: &HeadState, buffers: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
        cancelled: impl Fn() -> bool,
    ) -> Result<Option<RouterCalibrationCommit>> {
        let active = self.activation();
        let id = self.router.generation.id();
        let cut = TimedCut {
            basis: Cut::new(head.cut().basis.database_id(), active.0),
            system_time: self.router.lifecycle_time,
        };
        let key = rtdb_typed::index::section::SectionKey {
            table: id.scope.table.clone(), identity: id.scope.projection, generation: id.scope.table_generation,
        };
        let missing = head.unresident([&key.table]);
        let resident = if missing.is_empty() { head.clone() } else { head.make_resident(&missing).await? };
        let range = VectorCandidates::flat_range(&id.scope.place);
        let held = repaired_sections_at(
            resident.snapshot(), buffers, &key, &range, active.0, Repair { memory, derivation: &self.derivation },
        ).await?;
        let mut sample = Population::default();
        let mut sample_memory = Admission::read(memory)?;
        let window = ValidSelect::At(cut.system_time.0).section_window();
        for entry in held.read().scan_valid(&range, window, cut.system_time.0) {
            if cancelled() { return Ok(None); }
            sample.add(entry.version, MAX_CALIBRATION_SAMPLE, &mut sample_memory)?;
        }
        let mut admission = Admission::read(memory)?;
        let Some(points) = sample_rows(
            &resident, cut, buffers, memory, &self.defined, &self.column, self.router.model.dimensions(),
            sample, &mut admission, &cancelled,
        ).await? else { return Ok(None) };
        let vectors: Vec<_> = points.iter().map(|(components, _)| components.as_slice()).collect();
        let calibration = RouterCalibration::measure(&self.router.model, active, &vectors)?;
        Ok(Some(RouterCalibrationCommit {
            basis: head.cut().basis,
            id: id.clone(),
            calibration,
            units: points.into_iter().flat_map(|(_, units)| units).collect(),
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
    if cancelled() || !snapshot.contains_table(&registry) {
        return Ok(None);
    }

    let mut admission = Admission::read(memory)?;
    let lifecycle = router_generations_table();
    let models = router_models_table();
    let mut keys = BTreeSet::from([whole_table(&registry)]);
    if snapshot.contains_table(&lifecycle) {
        keys.extend([whole_table(&lifecycle), whole_table(&models)]);
    }
    let prefetched = prefetch(head, buffers, &keys, cut, &mut admission).await?;
    let routers = if keys.contains(&whole_table(&lifecycle)) {
        committed_routers(
            &prefetched.catalog_rows(&lifecycle)?,
            &prefetched.catalog_rows(&models)?,
            snapshot,
        )?
    } else {
        Vec::new()
    };
    let derivation = TypedDerivation {
        definitions: registry_definitions(
            prefetched
                .catalog_rows(&registry)?
                .into_iter()
                .flatten()
                .collect(),
        )?,
    };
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
        if router.calibration.is_some() || activation_retired(head, router, activated_at)
            || head.meta.definition_at(&scope.table, cut.system_time).map(|definition| definition.generation) != Some(scope.table_generation)
        {
            continue;
        }
        let Some(name) = TableName::new(&scope.table.schema, &scope.table.table) else { continue };
        let Some(defined) = derivation.definitions.get(&name) else { continue };
        let Some((index, ..)) = section_keys(&defined.def, scope.table_generation)
            .find(|(.., key)| key.identity == scope.projection) else { continue };
        let Some(IndexKind::Vector { column, .. }) = defined.def.index(index).map(|index| &index.kind) else { continue };
        return Ok(Some(RouterMaintenance::Calibrate(CalibrationTarget {
            router: router.clone(), derivation: TypedDerivation { definitions: BTreeMap::from([(name, defined.clone())]) }, defined: defined.clone(), column: column.clone(),
        })));
    }
    if let Some(change) = activation(head, &derivation, &routers).await? {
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
    for defined in derivation.definitions.values() {
        let table = defined.def.table.table_ref();
        let Some(definition) = head.meta.definition_at(&table, cut.system_time) else {
            continue;
        };
        let generation = definition.generation;
        for (name, _, section) in section_keys(&defined.def, generation) {
            let Some(IndexKind::Vector { column, .. }) =
                defined.def.index(name).map(|index| &index.kind)
            else {
                continue;
            };
            let Some(ColumnType::Vector { dims }) =
                defined.def.column(column).map(|definition| &definition.ty)
            else {
                continue;
            };
            if cancelled() {
                return Ok(None);
            }
            if snapshot.iter_segments(&table).next().is_some() {
                awaiting_flush = true;
                continue;
            }

            let range = (Vec::new(), Vec::new());
            let repair = Repair {
                memory,
                derivation: &derivation,
            };
            let missing = head.unresident([&table]);
            let resident = if missing.is_empty() {
                head.clone()
            } else {
                head.make_resident(&missing).await?
            };
            let held = repaired_sections_at(
                resident.snapshot(),
                buffers,
                &section,
                &range,
                cut.basis.position(),
                repair,
            )
            .await?;
            let window = ValidSelect::At(cut.system_time.0).section_window();
            let read = held.read();
            let entries = read
                .scan_valid(&range, window, cut.system_time.0)
                .map(|entry| {
                    sliced_entry_key(&entry.key)
                        .and_then(split_ordered_place)
                        .map(|(place, _)| (place, entry.version))
                        .ok_or_else(invalid_router_record)
                });
            let mut entries = entries.peekable();
            while let Some(entry) = entries.next() {
                if cancelled() {
                    return Ok(None);
                }
                let (place, first) = entry?;
                let scope = RouterScope {
                    table: table.clone(),
                    projection: section.identity,
                    table_generation: generation,
                    place,
                };
                let needs_model = !maintained.contains(&scope);
                let mut population = Population::default();
                let mut sample_memory = Admission::read(memory)?;
                if needs_model {
                    population.add(first, SAMPLE_LIMIT, &mut sample_memory)?;
                }
                while entries
                    .peek()
                    .is_some_and(|entry| matches!(entry, Ok((place, _)) if place == &scope.place))
                {
                    if cancelled() {
                        return Ok(None);
                    }
                    let (_, version) = entries.next().expect("peeked place")?;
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
                    defined,
                    column,
                    usize::from(*dims),
                    population,
                    &cancelled,
                )
                .await?
                {
                    return Ok(commit(RouterChange::Stage { scope, training }));
                }
            }
        }
    }
    Ok(awaiting_flush.then_some(RouterMaintenance::AwaitingFlush))
}

fn activation_retired(
    head: &HeadState, router: &CommittedRouter, at: rtdb_value::coord::Version,
) -> bool {
    router.lifecycle_time < head.catalog().fold().read_floor()
        || head.meta.raised_floor().is_some_and(|floor| at.0 < floor.position)
}

async fn activation(
    head: &HeadState,
    derivation: &TypedDerivation,
    routers: &[CommittedRouter],
) -> Result<Option<RouterChange>> {
    for router in routers {
        if router.generation.state() != RouterGenerationState::Staged {
            continue;
        }
        let id = router.generation.id();
        let scope = &id.scope;
        let Some(name) = TableName::new(&scope.table.schema, &scope.table.table) else {
            continue;
        };
        let Some(defined) = derivation.definitions.get(&name) else {
            continue;
        };
        let Some(definition) = head
            .meta
            .definition_at(&scope.table, head.cut().system_time)
        else {
            continue;
        };
        let current = definition.generation;
        let missing = head.unresident([&scope.table]);
        let resident = if missing.is_empty() {
            head.clone()
        } else {
            head.make_resident(&missing).await?
        };
        let snapshot = resident.snapshot();
        if current != scope.table_generation
            || !section_keys(&defined.def, current)
                .any(|(.., key)| key.identity == scope.projection)
            || !covered(snapshot, &router.key)
        {
            continue;
        }
        let segments = snapshot.trie_entries(&scope.table).len() as u64;
        return Ok(Some(RouterChange::Activate {
            id: id.clone(),
            coverage: Coverage {
                segments,
                built: segments,
            },
        }));
    }
    Ok(None)
}

async fn train_population(
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    defined: &Defined,
    column: &str,
    dimensions: usize,
    population: Population,
    cancelled: &impl Fn() -> bool,
) -> Result<Option<RouterTraining>> {
    let mut admission = Admission::read(memory)?;
    let Some(held) = sample_rows(
        head, head.cut(), buffers, memory, defined, column, dimensions, population, &mut admission, cancelled,
    ).await? else { return Ok(None) };
    let samples: Vec<_> = held.iter().map(|(components, units)| RouterSample { components, units }).collect();
    RouterTraining::fit(dimensions, &samples)
}

type SampledVector = (Vec<f32>, BTreeSet<[u8; 32]>);

async fn sample_rows(
    head: &HeadState,
    cut: TimedCut,
    buffers: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    defined: &Defined,
    column: &str,
    dimensions: usize,
    population: Population,
    admission: &mut Admission,
    cancelled: &impl Fn() -> bool,
) -> Result<Option<Vec<SampledVector>>> {
    let table = defined.def.table.table_ref();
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
                .point(&table, Iid(version.iid))?
                .iter()
                .find(|event| version_of(event) == *version)
                .ok_or_else(invalid_router_record)?;
            let StoredOperation::Put(stored) = &event.operation else {
                return Err(invalid_router_record());
            };
            let Some(StoredValue::Binary(id)) = stored.get("_id") else {
                return Err(invalid_router_record());
            };
            let row = cells::row(defined, id, event.valid_time, stored)?;
            let Some(Value::Vector(components)) = row.columns.get(column) else {
                return Err(invalid_router_record());
            };
            let units: BTreeSet<_> = row
                .units
                .iter()
                .map(|unit| UnitDigest::of(unit).0)
                .collect();
            admission.charge((units.len() as u64).saturating_mul(64))?;
            let components: Vec<_> = components.iter().map(|component| component.0).collect();
            held.push((components, units));
        }
    }
    Ok(Some(held))
}

#[cfg(test)]
mod tests {
    use super::*;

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
            system_from: i as i64,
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
