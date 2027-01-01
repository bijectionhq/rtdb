//! The rows that commit the routers of ordered vector sections: what they say, and what a reader of the fold takes from them.
//!
//! `rtdb-tx` decides and writes these rows. Its decisions, the ranked reads and the maintenance of sections read them here.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::Admission;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_index::generation::{
    RouterGeneration, RouterGenerationId, RouterGenerationState, RouterScope, router_generations_table, router_models_table, router_section_identity,
};
use rtdb_index::router::{CommittedRouter, RouterCalibration, RouterModel, invalid_record};
use rtdb_index::section::SectionKey;
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::{coord::{TimedCut, Version}, id::Iid, stretch::Stretch};
use {rtdb_value::{
    error::Result,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::{EntityId, TableRef},
    ordered::StructFields,
    value::Value,
}};

use crate::{erasure::masked_router_sections, head::HeadState, persisted::ReadSet, snapshot::Snapshot};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod router_rows_step;
use router_rows_step::{Phase, phase_name, phase_named};

/// The text of a generation's id, which keys its lifecycle row and its model row.
pub fn router_key(id: &RouterGenerationId) -> Result<String> {
    serde_json::to_string(id).map_err(|_| invalid_record())
}

/// Range of canonical generation ids for `table`. The table is the first field of the
/// router scope and the scope is the first field of the encoded id.
pub fn generation_bounds(table: &TableRef) -> Result<(Vec<u8>, Vec<u8>)> {
    let table = serde_json::to_string(table).map_err(|_| invalid_record())?;
    let prefix = format!(r#"{{"scope":{{"table":{table},"#).into_bytes();
    Ok(rtdb_storage_encoding::index_key::prefix_range(prefix))
}

/// The phase of a generation, and the version that its lifecycle row states.
fn standing(generation: &RouterGeneration) -> (Phase, Version) {
    match generation.state() {
        RouterGenerationState::Staged => (Phase::Staged, generation.id().staged_at),
        RouterGenerationState::Active { activated_at } => (Phase::Active, activated_at),
        RouterGenerationState::Tainted { tainted_at } => (Phase::Tainted, tainted_at),
        RouterGenerationState::Retired { retired_at } => (Phase::Retired, retired_at),
    }
}

fn state_at(phase: Phase, at: Version) -> RouterGenerationState {
    match phase {
        Phase::Staged => RouterGenerationState::Staged,
        Phase::Active => RouterGenerationState::Active { activated_at: at },
        Phase::Tainted => RouterGenerationState::Tainted { tainted_at: at },
        Phase::Retired => RouterGenerationState::Retired { retired_at: at },
    }
}

/// The version at which a generation changed its readers' routing.
pub fn generation_transition(generation: &RouterGeneration) -> Option<Version> {
    let (phase, at) = standing(generation);
    router_rows_step::transition_at(phase, at.0).map(Version)
}

/// The scope whose readers a model row reroutes: its calibration sets how many cells an approximate read opens, and no
/// lifecycle row records it. A model staged without one serves no reader before its generation is activated.
pub fn calibrated_scope(cells: &StructFields<Value>) -> Result<Option<RouterScope>> {
    if cells.get("calibration").is_none_or(Value::is_null) { return Ok(None); }
    model_id(cells).map(|id| Some(id.scope))
}

/// The logical places whose routing changed in this held activity window, by a lifecycle transition or a calibration.
pub async fn changed_router_places(
    head: &HeadState, storage: &Arc<BufferPool>, after: Version, cut: TimedCut, through: Version,
) -> Result<BTreeSet<(TableRef, Vec<u8>)>> {
    use crate::persisted::{ReadKey, prefetch};

    let lifecycle = router_generations_table();
    if !head.snapshot().contains_table(&lifecycle) { return Ok(BTreeSet::new()); }
    let mut admission = Admission::read(storage.read_memory())?;
    let models = router_models_table();
    let transitioned = head.may_have_written_since(&lifecycle, after);
    let calibrated = head.may_have_written_since(&models, after);
    let keys = transitioned.then_some(&lifecycle).into_iter().chain(calibrated.then_some(&models)).map(|table| ReadKey::Range {
        table: table.clone(), lo: Vec::new(), hi: Vec::new(),
    }).collect();
    let reads = prefetch(head, storage, &keys, cut, &mut admission).await?;
    let mut places = BTreeSet::new();
    let window = Stretch::past(after.0, through.0);
    if calibrated { calibrated_places(&reads, &models, window, &mut places)?; }
    if transitioned { transitioned_places(&reads, &lifecycle, window, &mut places)?; }
    Ok(places)
}

fn calibrated_places(
    reads: &ReadSet, models: &TableRef, window: Stretch, places: &mut BTreeSet<(TableRef, Vec<u8>)>,
) -> Result<()> {
    for event in reads.range(models, &[], &[])?.iter().flat_map(|(_, events)| events) {
        let StoredOperation::Put(cells) = &event.operation else { continue; };
        let at = event.header().version().transaction_version();
        if router_rows_step::change_counts(event.position.is_some(), window.contains(at.0)) && let Some(scope) = calibrated_scope(cells)? {
            places.insert((scope.table, scope.place));
        }
    }
    Ok(())
}

fn transitioned_places(
    reads: &ReadSet, lifecycle: &TableRef, window: Stretch, places: &mut BTreeSet<(TableRef, Vec<u8>)>,
) -> Result<()> {
    for event in reads.range(lifecycle, &[], &[])?.iter().flat_map(|(_, events)| events) {
        let StoredOperation::Put(cells) = &event.operation else { continue; };
        let generation = decode_generation(cells)?;
        if generation_transition(&generation).is_some_and(|at| window.contains(at.0)) {
            let scope = &generation.id().scope;
            places.insert((scope.table.clone(), scope.place.clone()));
        }
    }
    Ok(())
}

pub fn router_row_id(id: &RouterGenerationId) -> Result<EntityId> {
    Ok(EntityId::String(router_key(id)?))
}

pub fn generation_cells(generation: &RouterGeneration) -> Result<StructFields<Value>> {
    let (phase, version) = standing(generation);
    Ok(StructFields::from([
        ("_id".into(), Value::Utf8(router_key(generation.id())?)),
        ("phase".into(), Value::Utf8(phase_name(phase).into())),
        ("version".into(), Value::U64(version.0)),
    ]))
}

pub fn decode_generation(cells: &StructFields<Value>) -> Result<RouterGeneration> {
    let (Some(Value::Utf8(id)), Some(Value::Utf8(phase)), Some(Value::U64(version))) =
        (cells.get("_id"), cells.get("phase"), cells.get("version")) else { return Err(invalid_record()); };
    let id: RouterGenerationId = serde_json::from_str(id).map_err(|_| invalid_record())?;
    let at = Version(*version);
    let phase = phase_named(phase.as_str()).ok_or_else(invalid_record)?;
    if !router_rows_step::record_dated(phase, id.staged_at.0, at.0) { return Err(invalid_record()); }
    RouterGeneration::from_record(id, state_at(phase, at)).map_err(|_| invalid_record())
}

pub fn decode_model(cells: &StructFields<Value>) -> Result<RouterModel> {
    let Some(Value::Binary(bytes)) = cells.get("model") else { return Err(invalid_record()); };
    RouterModel::decode(bytes).map_err(|_| invalid_record())
}

pub fn decode_calibration(cells: &StructFields<Value>, model: &RouterModel) -> Result<Option<RouterCalibration>> {
    match cells.get("calibration") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Binary(bytes)) => RouterCalibration::decode(bytes, model.leaves()).map(Some).map_err(|_| invalid_record()),
        Some(_) => Err(invalid_record()),
    }
}

/// The database whose owner measured the calibration a model row carries, `None` where the row names none.
pub fn decode_calibrated_in(cells: &StructFields<Value>) -> Result<Option<[u8; 16]>> {
    match cells.get("calibrated_in") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Binary(bytes)) => <[u8; 16]>::try_from(bytes.as_slice()).map(Some).map_err(|_| invalid_record()),
        Some(_) => Err(invalid_record()),
    }
}

pub fn model_id(cells: &StructFields<Value>) -> Result<RouterGenerationId> {
    let Some(Value::Utf8(id)) = cells.get("_id") else { return Err(invalid_record()); };
    serde_json::from_str(id).map_err(|_| invalid_record())
}

pub fn training_units(cells: &StructFields<Value>) -> Result<impl Iterator<Item = [u8; 32]> + '_> {
    let Some(Value::Binary(bytes)) = cells.get("training_units") else { return Err(invalid_record()); };
    if !router_rows_step::units_framed(bytes.len()) { return Err(invalid_record()); }
    let (units, _) = bytes.as_chunks::<32>();
    Ok(units.iter().copied())
}

/// Reads committed lifecycle, model and calibration rows at an admitted cut.
pub async fn committed_vector_routers(
    head: &HeadState, storage: &Arc<BufferPool>, cut: TimedCut, admission: &mut Admission,
) -> Result<Vec<rtdb_index::router::CommittedRouter>> {
    use crate::persisted::{ReadKey, prefetch};

    let lifecycle = router_generations_table();
    if !head.snapshot().contains_table(&lifecycle) { return Ok(Vec::new()); }
    let models = router_models_table();
    let keys = [&lifecycle, &models].into_iter().map(|table| ReadKey::Range {
        table: table.clone(), lo: Vec::new(), hi: Vec::new(),
    }).collect();
    let reads = prefetch(head, storage, &keys, cut, admission).await?;
    routers_read(&reads, head.snapshot())
}

/// The committed routers in `reads`, which hold the whole of both tables.
pub fn routers_read(reads: &ReadSet, snapshot: &Snapshot) -> Result<Vec<CommittedRouter>> {
    let rows = |table: &TableRef| -> Result<Vec<&[StoredEvent]>> {
        Ok(reads.range(table, &[], &[])?.iter().map(|(_, events)| events.as_slice()).collect())
    };
    committed_routers(&rows(&router_generations_table())?, &rows(&router_models_table())?, snapshot)
}

pub fn committed_routers(
    lifecycle: &[impl AsRef<[StoredEvent]>], models: &[impl AsRef<[StoredEvent]>], snapshot: &Snapshot,
) -> Result<Vec<CommittedRouter>> {
    let rows = ModelRows { admitted: admitted_models(models)?, masked: masked_router_sections(snapshot.lineage_erasures()), snapshot };
    lifecycle.iter().filter_map(|history| {
        let event = history.as_ref().first()?;
        match &event.operation {
            StoredOperation::Put(cells) => rows.committed(cells, event.system_from).transpose(),
            _ => None,
        }
    }).collect()
}

/// The newest row of each model that still has one, by the id of its generation.
fn admitted_models(models: &[impl AsRef<[StoredEvent]>]) -> Result<BTreeMap<&str, (Iid, &StructFields<Value>)>> {
    let mut admitted = BTreeMap::new();
    for history in models {
        let Some(event) = history.as_ref().first() else { continue };
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let Some(Value::Utf8(id)) = cells.get("_id") else { return Err(invalid_record()); };
        admitted.insert(id.as_str(), (event.iid, cells));
    }
    Ok(admitted)
}

/// The model rows that a lifecycle row can name, and the sections whose model an erase of the lineage hides.
struct ModelRows<'a> {
    admitted: BTreeMap<&'a str, (Iid, &'a StructFields<Value>)>,
    masked: BTreeSet<[u8; 32]>,
    snapshot: &'a Snapshot,
}

impl ModelRows<'_> {
    fn hides(&self, model: Iid) -> bool { self.masked.contains(&router_section_identity(model)) }

    fn committed(&self, cells: &StructFields<Value>, lifecycle_time: Timestamp) -> Result<Option<CommittedRouter>> {
        let generation = decode_generation(cells)?;
        let (phase, at) = standing(&generation);
        if !router_rows_step::offers_router(phase) { return Ok(None); }
        let id = router_key(generation.id())?;
        if self.hides(self.snapshot.iids(&router_models_table()).of(&EntityId::String(id.clone()))) { return Ok(None); }
        let (model_iid, cells) = self.admitted.get(id.as_str()).ok_or_else(invalid_record)?;
        if self.hides(*model_iid) { return Ok(None); }
        // A fork's locally trained router is not named by an ancestor's model erase marks;
        // closing any training unit in the family erase ledger immediately masks it.
        let erasures = self.snapshot.lineage_erasures();
        if training_units(cells)?.any(|unit| erasures.closes_in_memory(&unit)) { return Ok(None); }
        let model = decode_model(cells)?;
        let calibration = decode_calibration(cells, &model)?;
        let calibrated_in = decode_calibrated_in(cells)?;
        let measured_at = calibration.as_ref().map(|calibration| calibration.activated_at().0);
        if !router_rows_step::calibration_current(measured_at, router_rows_step::activation_of(phase, at.0)) { return Err(invalid_record()); }
        let scope = &generation.id().scope;
        let key = SectionKey { table: scope.table.clone(), identity: router_section_identity(*model_iid), generation: scope.table_generation };
        Ok(Some(CommittedRouter { generation, model, calibration, calibrated_in, lifecycle_time, key }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_uncalibrated_model_keeps_its_meaning_in_a_page_with_calibration_columns() {
        let points: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let inputs: Vec<_> = points.iter().map(|point| point.as_slice()).collect();
        let model = RouterModel::train(2, &inputs).unwrap().unwrap();
        let mut cells = StructFields::new();
        for with_columns in [false, true] {
            if with_columns {
                cells.insert("calibration".into(), Value::Null);
                cells.insert("calibrated_in".into(), Value::Null);
            }
            assert!(calibrated_scope(&cells).unwrap().is_none());
            assert!(decode_calibration(&cells, &model).unwrap().is_none());
            assert!(decode_calibrated_in(&cells).unwrap().is_none());
        }
        for damaged in [Value::I64(0), Value::Binary(vec![1])] {
            cells.insert("calibration".into(), damaged.clone());
            cells.insert("calibrated_in".into(), damaged);
            assert!(decode_calibration(&cells, &model).is_err());
            assert!(decode_calibrated_in(&cells).is_err());
        }
    }
}
