//! The changes of the committed routers of ordered vector sections, whose rows `rtdb_fold_persisted::router_rows` reads.
//! Each owner orders the same transaction behind its own writer and erase-ledger fences.

use std::collections::BTreeSet;

use rtdb_fold_persisted::router_rows::{router_key, training_units};
use rtdb_index::generation::{RouterGenerationId, RouterScope};
use rtdb_index::{lifecycle::SectionCoverage, router::{RouterCalibration, RouterModel, invalid_record}};
use rtdb_storage_encoding::coord::{Cut, Version};
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::{ordered::StructFields, value::Value, walks}};
use sha2::{Digest, Sha256};

use rtdb_tx_contract::identity::TxKey;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod routers_step;
use routers_step::ChangeKind;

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

fn hash_training(digest: &mut Sha256, scope: &RouterScope, training: &RouterTraining) -> Result<()> {
    let scope = serde_json::to_vec(scope).map_err(|_| invalid_record())?;
    digest.update((scope.len() as u64).to_be_bytes());
    digest.update(scope);
    digest.update(Sha256::digest(&training.model));
    for unit in &training.units { digest.update(unit); }
    Ok(())
}

/// Each key is a JSON object, which ends itself.
fn hash_keys<'i>(digest: &mut Sha256, ids: impl IntoIterator<Item = &'i RouterGenerationId>) -> Result<()> {
    for id in ids { digest.update(router_key(id)?.as_bytes()); }
    Ok(())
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

    fn kind(&self) -> ChangeKind {
        match &self.change {
            RouterChange::Stage { .. } => ChangeKind::Stage,
            RouterChange::Activate { .. } => ChangeKind::Activate,
            RouterChange::Taint { .. } => ChangeKind::Taint,
            RouterChange::Retire { .. } => ChangeKind::Retire,
        }
    }

    pub(crate) fn erases(&self) -> bool { routers_step::router_erases(self.kind()) }

    pub fn retry(&self) -> Result<TxKey> {
        let mut digest = Sha256::new_with_prefix(b"rtdb/router-generation/request/v1\0");
        digest.update(self.basis.to_bytes());
        digest.update([routers_step::request_tag(self.kind())]);
        self.hash_change(&mut digest)?;
        Ok(TxKey { namespace: Some(router_namespace()), key: rtdb_domain::retry_identity::RetryIdentity::perpetual_digest(digest.finalize().into())? })
    }

    fn hash_change(&self, digest: &mut Sha256) -> Result<()> {
        match &self.change {
            RouterChange::Stage { scope, training } => hash_training(digest, scope, training),
            RouterChange::Activate { id, coverage } => {
                digest.update(coverage.held.to_be_bytes());
                digest.update(coverage.missing.to_be_bytes());
                digest.update(coverage.owners.to_be_bytes());
                hash_keys(digest, [id])
            }
            // An attempt can state another deadline for the same models.
            RouterChange::Taint { ids, erase_by: _ } => hash_keys(digest, ids),
            RouterChange::Retire { id, erased_at } => {
                digest.update(erased_at.0.to_be_bytes());
                hash_keys(digest, [id])
            }
        }
    }

    pub fn admission_bytes(&self) -> u64 {
        let (model, units) = match &self.change {
            RouterChange::Stage { training, .. } => (training.model.len(), training.units.len()),
            RouterChange::Activate { .. } | RouterChange::Taint { .. } | RouterChange::Retire { .. } => (0, 0),
        };
        routers_step::carried_bytes(model as u64, units as u64)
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
        digest.update(routers_step::restore_marker(self.restored.map(|marker| marker.0)).to_be_bytes());
        digest.update(router_key(&self.id)?.as_bytes());
        digest.update(self.calibration.encode());
        walks::visit(&mut digest, self.units.iter(), |digest: &mut Sha256, unit| digest.update(unit));
        Ok(TxKey { namespace: Some(router_namespace()), key: rtdb_domain::retry_identity::RetryIdentity::perpetual_digest(digest.finalize().into())? })
    }

    pub fn admission_bytes(&self) -> u64 {
        routers_step::carried_bytes(self.calibration.encode().len() as u64, self.units.len() as u64)
    }
}

pub(crate) fn router_namespace() -> [u8; 32] { Sha256::digest(b"rtdb/router-generation/receipt/v1\0").into() }

pub(crate) fn training_cells(id: &RouterGenerationId, training: &RouterTraining) -> Result<StructFields<Value>> {
    Ok(StructFields::from([
        ("_id".into(), Value::Utf8(router_key(id)?)),
        ("model".into(), Value::Binary(training.model.clone())),
        ("training_units".into(), Value::Binary(training.units.iter().flatten().copied().collect())),
    ]))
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
