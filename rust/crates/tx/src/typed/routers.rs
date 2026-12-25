//! The committed lifecycle rows for ordered vector sections.
//! Each owner orders the same transaction behind its own writer and erase-ledger fences.

use rtdb_index::router::invalid_record;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_catalog::Admission;
use rtdb_fold_persisted::head::HeadState;
use rtdb_unit_store::cache::BufferPool;

use rtdb_fold_persisted::erasure::masked_router_sections;
use rtdb_index::router::CommittedRouter;

use rtdb_index::generation::{RouterGeneration, RouterGenerationId, RouterGenerationState, RouterScope};
use rtdb_index::{lifecycle::SectionCoverage, router::{RouterCalibration, RouterModel}};
use rtdb_index::generation::router_section_identity;
use rtdb_index::section::SectionKey;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::{coord::{Cut, TimedCut, Version}, error::{Anomaly, Result}, id::EntityId, ordered::StructFields, timestamp::Timestamp, value::Value};
use rtdb_value::{stretch::Stretch, walks};
use sha2::{Digest, Sha256};

use crate::ledger::TxKey;

pub use rtdb_index::generation::{router_generations_table, router_models_table};

/// The router tree and the units of every training sample.
#[derive(Clone, Debug)]
pub struct RouterTraining {
    pub model: Vec<u8>,
    pub units: BTreeSet<[u8; 32]>,
}

pub struct RouterSample<'a> {
    pub components: &'a [f32],
    pub units: &'a BTreeSet<[u8; 32]>,
}

impl RouterTraining {
    /// Train on one place's rows and carry every sampled unit into the committed model's provenance.
    pub fn fit(dimensions: usize, samples: &[RouterSample<'_>]) -> Result<Option<Self>> {
        let vectors: Vec<_> = samples.iter().map(|sample| sample.components).collect();
        Ok(RouterModel::train(dimensions, &vectors)?.map(|model| Self {
            model: model.encode(), units: samples.iter().flat_map(|sample| sample.units.iter().copied()).collect(),
        }))
    }
}

#[derive(Clone, Debug)]
pub enum RouterChange {
    Stage { scope: RouterScope, training: RouterTraining },
    Activate { id: RouterGenerationId, coverage: SectionCoverage },
    /// Erases the models of these generations. They can hold a row that is gone. `erase_by` is the deadline of an erase that
    /// waits for this one, where there is one.
    Taint { ids: BTreeSet<RouterGenerationId>, erase_by: Option<Timestamp> },
    Retire { id: RouterGenerationId, erased_at: Version },
}

/// A change prepared against held data, backfill, and erasure state at `basis`.
#[derive(Clone, Debug)]
pub struct RouterCommit {
    pub basis: Cut,
    pub change: RouterChange,
}

impl RouterCommit {
    /// The place that the change serves. An erase of models serves none.
    pub fn scope(&self) -> Option<&RouterScope> {
        match &self.change {
            RouterChange::Stage { scope, .. } => Some(scope),
            RouterChange::Activate { id, .. } | RouterChange::Retire { id, .. } => Some(&id.scope),
            RouterChange::Taint { .. } => None,
        }
    }

    pub fn target(&self) -> Option<&RouterGenerationId> {
        match &self.change {
            RouterChange::Stage { .. } | RouterChange::Taint { .. } => None,
            RouterChange::Activate { id, .. } | RouterChange::Retire { id, .. } => Some(id),
        }
    }

    pub fn retry(&self) -> Result<TxKey> {
        let mut digest = Sha256::new_with_prefix(b"rtdb/router-generation/request/v1\0");
        digest.update(self.basis.to_bytes());
        match &self.change {
            RouterChange::Stage { scope, training } => {
                let scope = serde_json::to_vec(scope).map_err(|_| invalid_record())?;
                digest.update([0]);
                digest.update((scope.len() as u64).to_be_bytes());
                digest.update(scope);
                digest.update(Sha256::digest(&training.model));
                for unit in &training.units { digest.update(unit); }
            }
            RouterChange::Activate { id, coverage } => {
                digest.update([1]);
                digest.update(coverage.held.to_be_bytes());
                digest.update(coverage.missing.to_be_bytes());
                digest.update(coverage.owners.to_be_bytes());
                digest.update(router_key(id)?.as_bytes());
            }
            // Each key is a JSON object, which ends itself. An attempt can state another deadline for the same models.
            RouterChange::Taint { ids, erase_by: _ } => {
                digest.update([2]);
                for id in ids { digest.update(router_key(id)?.as_bytes()); }
            }
            RouterChange::Retire { id, erased_at } => {
                digest.update([3]);
                digest.update(erased_at.0.to_be_bytes());
                digest.update(router_key(id)?.as_bytes());
            }
        }
        Ok(TxKey { namespace: Some(router_namespace()), key: rtdb_value::retry_identity::RetryIdentity::perpetual_digest(digest.finalize().into())? })
    }

    pub fn admission_bytes(&self) -> u64 {
        match &self.change {
            RouterChange::Stage { training, .. } => (training.model.len() as u64).saturating_add((training.units.len() as u64).saturating_mul(32)),
            RouterChange::Activate { .. } | RouterChange::Taint { .. } | RouterChange::Retire { .. } => 0,
        }
    }
}

/// A measured place router, published through the same receipt and model-row transaction as its lifecycle.
#[derive(Clone, Debug)]
pub struct RouterCalibrationCommit {
    pub basis: Cut,
    pub id: RouterGenerationId,
    pub calibration: RouterCalibration,
    pub units: BTreeSet<[u8; 32]>,
    /// The marker of the last restore in place that the measured history holds.
    pub restored: Option<Version>,
}

impl RouterCalibrationCommit {
    /// Its receipt key names the measuring database. A fork that measures the rows it shares with its parent gets the same
    /// calibration, and the parent's receipt, which it inherits, says nothing of its own.
    ///
    /// It names the last restore too. A restore to a cut between an activation and its calibration takes the calibration
    /// back and keeps its receipt, and the next measurement at that activation is the same.
    pub fn retry(&self) -> Result<TxKey> {
        let mut digest = Sha256::new_with_prefix(b"rtdb/router-generation/calibration/v1\0");
        digest.update(self.basis.database_id());
        // No restore has its marker at 0, which lies before the first commit.
        digest.update(self.restored.map_or(0, |marker| marker.0).to_be_bytes());
        digest.update(router_key(&self.id)?.as_bytes());
        digest.update(self.calibration.encode());
        walks::visit(&mut digest, self.units.iter(), |digest: &mut Sha256, unit| digest.update(unit));
        Ok(TxKey { namespace: Some(router_namespace()), key: rtdb_value::retry_identity::RetryIdentity::perpetual_digest(digest.finalize().into())? })
    }

    pub fn admission_bytes(&self) -> u64 {
        (self.calibration.encode().len() as u64).saturating_add((self.units.len() as u64).saturating_mul(32))
    }
}

pub(crate) fn router_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/router-generation/receipt/v1\0").into() }

fn router_key(id: &RouterGenerationId) -> Result<String> {
    serde_json::to_string(id).map_err(|_| invalid_record())
}

/// Range of canonical generation ids for `table`. The table is the first field of the
/// router scope and the scope is the first field of the encoded id.
pub(crate) fn generation_bounds(table: &rtdb_value::id::TableRef) -> Result<(Vec<u8>, Vec<u8>)> {
    let table = serde_json::to_string(table).map_err(|_| invalid_record())?;
    let prefix = format!(r#"{{"scope":{{"table":{table},"#).into_bytes();
    Ok(rtdb_value::index_key::prefix_range(prefix))
}

/// The version at which a generation changed its readers' routing.
pub(crate) fn generation_transition(generation: &RouterGeneration) -> Option<Version> {
    match generation.state() {
        RouterGenerationState::Staged => None,
        RouterGenerationState::Active { activated_at } => Some(activated_at),
        RouterGenerationState::Tainted { tainted_at } => Some(tainted_at),
        RouterGenerationState::Retired { retired_at } => Some(retired_at),
    }
}

/// The scope whose readers a model row reroutes: its calibration sets how many cells an approximate read opens, and no
/// lifecycle row records it. A model staged without one serves no reader before its generation is activated.
pub(crate) fn calibrated_scope(cells: &StructFields<Value>) -> Result<Option<RouterScope>> {
    if cells.get("calibration").is_none() { return Ok(None); }
    model_id(cells).map(|id| Some(id.scope))
}

/// The logical places whose routing changed in this held activity window, by a lifecycle transition or a calibration.
pub async fn changed_router_places(
    head: &HeadState, storage: &Arc<BufferPool>, after: Version, cut: TimedCut, through: Version,
) -> Result<BTreeSet<(rtdb_value::id::TableRef, Vec<u8>)>> {
    use rtdb_fold_persisted::persisted::{ReadKey, prefetch};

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
    if calibrated {
        for event in reads.range(&models, &[], &[])?.iter().flat_map(|(_, events)| events) {
            let StoredOperation::Put(cells) = &event.operation else { continue; };
            let at = event.header().version().transaction_version();
            if (event.position.is_none() || window.contains(at.0)) && let Some(scope) = calibrated_scope(cells)? {
                places.insert((scope.table, scope.place));
            }
        }
    }
    if !transitioned { return Ok(places); }
    for (_, events) in reads.range(&lifecycle, &[], &[])? {
        for event in events {
            let StoredOperation::Put(cells) = &event.operation else { continue; };
            let generation = decode_generation(cells)?;
            if generation_transition(&generation).is_some_and(|at| window.contains(at.0)) {
                let scope = &generation.id().scope;
                places.insert((scope.table.clone(), scope.place.clone()));
            }
        }
    }
    Ok(places)
}

pub fn router_row_id(id: &RouterGenerationId) -> Result<EntityId> {
    Ok(EntityId::String(router_key(id)?))
}

pub(crate) fn generation_cells(generation: &RouterGeneration) -> Result<StructFields<Value>> {
    let (phase, version) = match generation.state() {
        RouterGenerationState::Staged => ("staged", generation.id().staged_at),
        RouterGenerationState::Active { activated_at } => ("active", activated_at),
        RouterGenerationState::Tainted { tainted_at } => ("tainted", tainted_at),
        RouterGenerationState::Retired { retired_at } => ("retired", retired_at),
    };
    Ok(StructFields::from([
        ("_id".into(), Value::Utf8(router_key(generation.id())?)),
        ("phase".into(), Value::Utf8(phase.into())),
        ("version".into(), Value::U64(version.0)),
    ]))
}

pub fn decode_generation(cells: &StructFields<Value>) -> Result<RouterGeneration> {
    let (Some(Value::Utf8(id)), Some(Value::Utf8(phase)), Some(Value::U64(version))) =
        (cells.get("_id"), cells.get("phase"), cells.get("version")) else { return Err(invalid_record()); };
    let id: RouterGenerationId = serde_json::from_str(id).map_err(|_| invalid_record())?;
    let at = Version(*version);
    let state = match phase.as_str() {
        "staged" if id.staged_at == at => RouterGenerationState::Staged,
        "active" => RouterGenerationState::Active { activated_at: at },
        "tainted" => RouterGenerationState::Tainted { tainted_at: at },
        "retired" => RouterGenerationState::Retired { retired_at: at },
        _ => return Err(invalid_record()),
    };
    RouterGeneration::from_record(id, state).map_err(|_| invalid_record())
}

pub(crate) fn training_cells(id: &RouterGenerationId, training: &RouterTraining) -> Result<StructFields<Value>> {
    Ok(StructFields::from([
        ("_id".into(), Value::Utf8(router_key(id)?)),
        ("model".into(), Value::Binary(training.model.clone())),
        ("training_units".into(), Value::Binary(training.units.iter().flatten().copied().collect())),
    ]))
}

pub fn decode_model(cells: &StructFields<Value>) -> Result<RouterModel> {
    let Some(Value::Binary(bytes)) = cells.get("model") else { return Err(invalid_record()); };
    RouterModel::decode(bytes).map_err(|_| invalid_record())
}

pub(crate) fn decode_calibration(cells: &StructFields<Value>, model: &RouterModel) -> Result<Option<RouterCalibration>> {
    match cells.get("calibration") {
        None => Ok(None),
        Some(Value::Binary(bytes)) => RouterCalibration::decode(bytes, model.leaves()).map(Some).map_err(|_| invalid_record()),
        Some(_) => Err(invalid_record()),
    }
}

/// The database whose owner measured the calibration a model row carries, `None` where the row names none.
pub(crate) fn decode_calibrated_in(cells: &StructFields<Value>) -> Result<Option<[u8; 16]>> {
    match cells.get("calibrated_in") {
        None => Ok(None),
        Some(Value::Binary(bytes)) => <[u8; 16]>::try_from(bytes.as_slice()).map(Some).map_err(|_| invalid_record()),
        Some(_) => Err(invalid_record()),
    }
}

/// The model row `row` with `request`'s calibration, measured by the owner of the database `measured_in` on its own rows
/// (SHARD-v2 R57 §3): the row names that database, so a copy a handoff carries to another owner reads as a seed there.
pub(crate) fn calibrated_cells(
    row: &StructFields<Value>, request: &RouterCalibrationCommit, measured_in: [u8; 16],
) -> Result<StructFields<Value>> {
    let Some(Value::Binary(model)) = row.get("model") else { return Err(invalid_record()) };
    let units: BTreeSet<_> = training_units(row)?.chain(request.units.iter().copied()).collect();
    Ok(StructFields::from([
        ("_id".into(), Value::Utf8(router_key(&request.id)?)),
        ("model".into(), Value::Binary(model.clone())),
        ("training_units".into(), Value::Binary(units.into_iter().flatten().collect())),
        ("calibration".into(), Value::Binary(request.calibration.encode())),
        ("calibrated_in".into(), Value::Binary(measured_in.to_vec())),
    ]))
}

pub(crate) fn model_id(cells: &StructFields<Value>) -> Result<RouterGenerationId> {
    let Some(Value::Utf8(id)) = cells.get("_id") else { return Err(invalid_record()); };
    serde_json::from_str(id).map_err(|_| invalid_record())
}

pub(crate) fn training_units(cells: &StructFields<Value>) -> Result<impl Iterator<Item = [u8; 32]> + '_> {
    let Some(Value::Binary(bytes)) = cells.get("training_units") else { return Err(invalid_record()); };
    let (units, trailing) = bytes.as_chunks::<32>();
    if !trailing.is_empty() { return Err(invalid_record()); }
    Ok(units.iter().copied())
}



/// Reads committed lifecycle, model and calibration rows at an admitted cut.
pub async fn committed_vector_routers(
    head: &HeadState, storage: &Arc<BufferPool>, cut: TimedCut, admission: &mut Admission,
) -> Result<Vec<rtdb_index::router::CommittedRouter>> {
    use rtdb_fold_persisted::persisted::{ReadKey, prefetch};

    let lifecycle = router_generations_table();
    if !head.snapshot().contains_table(&lifecycle) { return Ok(Vec::new()); }
    let models = router_models_table();
    let keys = [&lifecycle, &models].into_iter().map(|table| ReadKey::Range {
        table: table.clone(), lo: Vec::new(), hi: Vec::new(),
    }).collect();
    let reads = prefetch(head, storage, &keys, cut, admission).await?;
    use super::derive::RowHistories;
    committed_routers(&reads.catalog_rows(&lifecycle)?, &reads.catalog_rows(&models)?, head.snapshot())
}

pub fn committed_routers(
    lifecycle: &[impl AsRef<[StoredEvent]>], models: &[impl AsRef<[StoredEvent]>], snapshot: &Snapshot,
) -> Result<Vec<CommittedRouter>> {
    let models_table = router_models_table();
    let erasures = snapshot.lineage_erasures();
    let masked = masked_router_sections(erasures);
    let mut admitted = BTreeMap::new();
    for history in models {
        let Some(event) = history.as_ref().first() else { continue };
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let Some(Value::Utf8(id)) = cells.get("_id") else { return Err(invalid_record()); };
        admitted.insert(id.as_str(), (event.iid, cells));
    }
    lifecycle.iter().filter_map(|history| {
        let event = history.as_ref().first()?;
        match &event.operation {
            StoredOperation::Put(cells) => Some((cells, event.system_from)),
            _ => None,
        }
    }).filter_map(|(cells, lifecycle_time)| {
        let result = (|| {
            let generation = decode_generation(cells)?;
            if matches!(generation.state(), RouterGenerationState::Tainted { .. } | RouterGenerationState::Retired { .. }) {
                return Ok(None);
            }
            let id = router_key(generation.id())?;
            let expected = snapshot.iids(&models_table).of(&EntityId::String(id.clone()));
            if masked.contains(&router_section_identity(expected)) { return Ok(None); }
            let (model_iid, cells) = admitted.get(id.as_str()).ok_or_else(invalid_record)?;
            if masked.contains(&router_section_identity(*model_iid)) { return Ok(None); }
            // A fork's locally trained router is not named by an ancestor's model erase marks;
            // closing any training unit in the family erase ledger immediately masks it.
            if training_units(cells)?.any(|unit| erasures.closes_in_memory(&unit)) { return Ok(None); }
            let model = decode_model(cells)?;
            let calibration = decode_calibration(cells, &model)?;
            let calibrated_in = decode_calibrated_in(cells)?;
            if let Some(calibration) = &calibration
                && generation.state() != (RouterGenerationState::Active { activated_at: calibration.activated_at() })
            {
                return Err(invalid_record());
            }
            let scope = &generation.id().scope;
            let key = SectionKey { table: scope.table.clone(), identity: router_section_identity(*model_iid), generation: scope.table_generation };
            Ok(Some(CommittedRouter { generation, model, calibration, calibrated_in, lifecycle_time, key }))
        })();
        result.transpose()
    }).collect()
}
