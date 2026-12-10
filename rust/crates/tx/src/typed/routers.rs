//! The committed lifecycle rows for ordered vector sections.
//! Each owner orders the same transaction behind its own writer and erase-ledger fences.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::index::generation::{Coverage, RouterGeneration, RouterGenerationId, RouterGenerationState, RouterScope};
use rtdb_fold_core::index::router::RouterModel;
use rtdb_fold_core::index::generation::{masked_router_sections, router_section_identity};
use rtdb_fold_core::index::section::SectionKey;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::{coord::{Cut, Version}, error::{Anomaly, Result}, id::EntityId, ordered::StructFields, value::Value};
use sha2::{Digest, Sha256};

use crate::transact::TxKey;

pub use rtdb_fold_core::index::generation::{router_generations_table, router_models_table};

/// The router and its calibration, together with the units of every training and calibration sample.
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
    Activate { id: RouterGenerationId, coverage: Coverage },
    Taint { id: RouterGenerationId },
    Retire { id: RouterGenerationId, erased_at: Version },
}

/// A change prepared against held data, backfill, and erasure state at `basis`.
#[derive(Clone, Debug)]
pub struct RouterCommit {
    pub basis: Cut,
    pub change: RouterChange,
}

impl RouterCommit {
    pub fn scope(&self) -> &RouterScope {
        match &self.change {
            RouterChange::Stage { scope, .. } => scope,
            RouterChange::Activate { id, .. } | RouterChange::Taint { id } | RouterChange::Retire { id, .. } => &id.scope,
        }
    }

    pub fn target(&self) -> Option<&RouterGenerationId> {
        match &self.change {
            RouterChange::Stage { .. } => None,
            RouterChange::Activate { id, .. } | RouterChange::Taint { id } | RouterChange::Retire { id, .. } => Some(id),
        }
    }

    pub fn retry(&self) -> Result<TxKey> {
        let mut digest = Sha256::new_with_prefix(b"rtdb/router-generation/request/v1\0");
        digest.update(self.basis.to_bytes());
        match &self.change {
            RouterChange::Stage { scope, training } => {
                let scope = serde_json::to_vec(scope).map_err(|_| invalid_router_record())?;
                digest.update([0]);
                digest.update((scope.len() as u64).to_be_bytes());
                digest.update(scope);
                digest.update(Sha256::digest(&training.model));
                for unit in &training.units { digest.update(unit); }
            }
            RouterChange::Activate { id, coverage } => {
                digest.update([1]);
                digest.update((coverage.segments).to_be_bytes());
                digest.update((coverage.built).to_be_bytes());
                digest.update(router_key(id)?.as_bytes());
            }
            RouterChange::Taint { id } => {
                digest.update([2]);
                digest.update(router_key(id)?.as_bytes());
            }
            RouterChange::Retire { id, erased_at } => {
                digest.update([3]);
                digest.update(erased_at.0.to_be_bytes());
                digest.update(router_key(id)?.as_bytes());
            }
        }
        Ok(TxKey { namespace: Some(router_namespace()), key: digest.finalize().to_vec() })
    }

    pub fn admission_bytes(&self) -> u64 {
        match &self.change {
            RouterChange::Stage { training, .. } => (training.model.len() as u64).saturating_add((training.units.len() as u64).saturating_mul(32)),
            RouterChange::Activate { .. } | RouterChange::Taint { .. } | RouterChange::Retire { .. } => 0,
        }
    }
}

pub(crate) fn router_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/router-generation/receipt/v1\0").into() }

fn router_key(id: &RouterGenerationId) -> Result<String> {
    serde_json::to_string(id).map_err(|_| invalid_router_record())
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
        (cells.get("_id"), cells.get("phase"), cells.get("version")) else { return Err(invalid_router_record()); };
    let id: RouterGenerationId = serde_json::from_str(id).map_err(|_| invalid_router_record())?;
    let at = Version(*version);
    let state = match phase.as_str() {
        "staged" if id.staged_at == at => RouterGenerationState::Staged,
        "active" => RouterGenerationState::Active { activated_at: at },
        "tainted" => RouterGenerationState::Tainted { tainted_at: at },
        "retired" => RouterGenerationState::Retired { retired_at: at },
        _ => return Err(invalid_router_record()),
    };
    RouterGeneration::from_record(id, state).map_err(|_| invalid_router_record())
}

pub(crate) fn training_cells(id: &RouterGenerationId, training: &RouterTraining) -> Result<StructFields<Value>> {
    Ok(StructFields::from([
        ("_id".into(), Value::Utf8(router_key(id)?)),
        ("model".into(), Value::Binary(training.model.clone())),
        ("training_units".into(), Value::Binary(training.units.iter().flatten().copied().collect())),
    ]))
}

pub fn decode_model(cells: &StructFields<Value>) -> Result<RouterModel> {
    let Some(Value::Binary(bytes)) = cells.get("model") else { return Err(invalid_router_record()); };
    RouterModel::decode(bytes).map_err(|_| invalid_router_record())
}

pub(crate) fn training_units(cells: &StructFields<Value>) -> Result<impl Iterator<Item = [u8; 32]> + '_> {
    let Some(Value::Binary(bytes)) = cells.get("training_units") else { return Err(invalid_router_record()); };
    let (units, trailing) = bytes.as_chunks::<32>();
    if !trailing.is_empty() { return Err(invalid_router_record()); }
    Ok(units.iter().copied())
}

pub(crate) fn invalid_router_record() -> Anomaly {
    Anomaly::from_code(rtdb_fold_core::errors::CORRUPT_SECTION, "An index router has an invalid committed row")
}

/// A learned model as signed section derivation sees it at one captured basis.
pub struct CommittedRouter {
    pub generation: RouterGeneration,
    pub model: RouterModel,
    pub key: SectionKey,
}

impl CommittedRouter {
    pub fn activation(&self) -> Option<Version> {
        match self.generation.state() {
            RouterGenerationState::Active { activated_at } => Some(activated_at),
            RouterGenerationState::Staged | RouterGenerationState::Tainted { .. } | RouterGenerationState::Retired { .. } => None,
        }
    }
}

pub fn committed_routers(
    lifecycle: &[Vec<StoredEvent>], models: &[Vec<StoredEvent>], snapshot: &Snapshot,
) -> Result<Vec<CommittedRouter>> {
    let models_table = router_models_table();
    let masked = masked_router_sections(snapshot.lineage_erasures());
    let mut admitted = BTreeMap::new();
    for history in models {
        let Some(event) = history.first() else { continue };
        let StoredOperation::Put(cells) = &event.operation else { continue };
        let Some(Value::Utf8(id)) = cells.get("_id") else { return Err(invalid_router_record()); };
        admitted.insert(id.as_str(), (event.iid, cells));
    }
    lifecycle.iter().filter_map(|history| match &history.first()?.operation {
        StoredOperation::Put(cells) => Some(cells),
        _ => None,
    }).filter_map(|cells| {
        let result = (|| {
            let generation = decode_generation(cells)?;
            if matches!(generation.state(), RouterGenerationState::Tainted { .. } | RouterGenerationState::Retired { .. }) {
                return Ok(None);
            }
            let id = router_key(generation.id())?;
            let expected = snapshot.iids(&models_table).of(&EntityId::String(id.clone()));
            if masked.contains(&router_section_identity(expected)) { return Ok(None); }
            let (model_iid, cells) = admitted.get(id.as_str()).ok_or_else(invalid_router_record)?;
            if masked.contains(&router_section_identity(*model_iid)) { return Ok(None); }
            let model = decode_model(cells)?;
            let scope = &generation.id().scope;
            let key = SectionKey { table: scope.table.clone(), identity: router_section_identity(*model_iid), generation: scope.table_generation };
            Ok(Some(CommittedRouter { generation, model, key }))
        })();
        result.transpose()
    }).collect()
}
