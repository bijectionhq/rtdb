use std::collections::{BTreeMap, BTreeSet};

use rtdb_crypt::Kms;
use rtdb_format::journal::{Checkpoint, ObjectId, ObjectKind, Pin, Record};
use rtdb_storage::reclaim::{
    kernel::{Edge, EdgeSet, Epoch, Scope},
    names::ObjectCoordinate,
};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

use crate::{ObjectKey, ObjectStore, VerifiedManifest, objects::{key, require_kind}};

/// The complete retained storage closure captured by the current writer or leader.
pub struct Reachability {
    database: Uuid,
    epoch: u64,
    objects: BTreeSet<ObjectId>,
    checkpoint_files: BTreeSet<ObjectId>,
    pins: BTreeMap<Uuid, Pin>,
    rewrite_files: bool,
    pinned_files: bool,
}

enum ManifestEdge {
    Payload(ObjectId),
    Checkpoint(ObjectId),
}

fn manifest_edges(image: &VerifiedManifest) -> impl Iterator<Item = Result<ManifestEdge>> + '_ {
    let id = image.id;
    let manifest = &image.manifest;
    let payloads = manifest.files.iter().copied().map(|file| {
        require_kind(file, ObjectKind::File)?;
        Ok(ManifestEdge::Payload(file))
    });
    let recovery_base = manifest.recovery_base.iter().map(move |base| {
        let file = base.object;
        if manifest.sql.is_some()
            || manifest.files.contains(&file)
            || (file.epoch, file.seq) >= (id.epoch, id.seq)
        {
            return Err(Anomaly::fault(
                "rtdb.store/checkpoint-dependency",
                "The recovery base must be an earlier, independent checkpoint object",
            ));
        }
        require_kind(file, ObjectKind::File)?;
        Ok(ManifestEdge::Checkpoint(file))
    });
    let sql = manifest.sql.iter().flat_map(move |files| {
        [files.state, files.runs].into_iter().map(move |file| {
            if files.state == files.runs {
                return Err(Anomaly::fault(
                    "rtdb.store/checkpoint-dependency",
                    "A SQL checkpoint needs separate recovery and read objects",
                ));
            }
            if file.epoch != id.epoch || file.seq >= id.seq {
                return Err(Anomaly::fault(
                    "rtdb.store/checkpoint-dependency",
                    "A SQL checkpoint dependency must belong to its writer publication",
                ));
            }
            Ok(ManifestEdge::Checkpoint(file))
        })
    });

    payloads.chain(recovery_base).chain(sql)
}

impl VerifiedManifest {
    /// Reads the selected publication and projects its authenticated references to stored objects.
    /// The ledger uses the manifest's separately authenticated generation for its key edge.
    pub async fn read_reclamation_object_edges(
        store: &dyn ObjectStore,
        kms: &dyn Kms,
        database: Uuid,
        epoch: Epoch,
        id: ObjectId,
    ) -> EdgeSet {
        if id.database != database || id.epoch > epoch {
            return EdgeSet::Unknown(Scope::Database);
        }
        match crate::objects::read_fresh_manifest(store, kms, id).await {
            Ok(manifest) => manifest.reclamation_object_edges(database, epoch),
            Err(_) => EdgeSet::Unknown(Scope::Database),
        }
    }

    fn reclamation_object_edges(&self, database: Uuid, epoch: Epoch) -> EdgeSet {
        match self.reclamation_edges(database, epoch) {
            Ok(edges) => EdgeSet::Known(edges),
            Err(_) => EdgeSet::Unknown(Scope::Database),
        }
    }

    fn reclamation_edges(&self, database: Uuid, epoch: Epoch) -> Result<Vec<Edge>> {
        if self.id.database != database
            || self.id.epoch > epoch
            || self.generation.database != database
        {
            return Err(invalid_manifest_edge(self.id));
        }
        let files = manifest_edges(self).map(|edge| -> Result<ObjectId> {
            let (ManifestEdge::Payload(file) | ManifestEdge::Checkpoint(file)) = edge?;
            require_kind(file, ObjectKind::File)?;
            Ok(file)
        });
        let pins = self.manifest.pins.iter().map(|pin| {
            require_kind(pin.manifest, ObjectKind::Manifest)?;
            Ok(pin.manifest)
        });
        let parent = ObjectCoordinate::Store(self.id).name();
        let mut edges = BTreeMap::new();
        for id in files.chain(pins) {
            let id = id?;
            if id.database != database || id.epoch > epoch {
                return Err(invalid_manifest_edge(id));
            }
            let name = ObjectCoordinate::Store(id).name();
            if (name == parent && id.digest != self.id.digest)
                || edges
                    .insert(name, id.digest)
                    .is_some_and(|digest| digest != id.digest)
            {
                return Err(invalid_manifest_edge(id));
            }
        }
        Ok(edges
            .into_iter()
            .map(|(name, digest)| Edge { name, digest })
            .collect())
    }
}

fn invalid_manifest_edge(id: ObjectId) -> Anomaly {
    Anomaly::fault(
        "rtdb.store/reclamation-edge",
        format!("Invalid manifest dependency {id}"),
    )
}

impl Reachability {
    /// Build from already resolved roots, including every protected pin and retained record's dependencies.
    pub fn from_roots(
        database: Uuid,
        epoch: u64,
        objects: impl IntoIterator<Item = ObjectId>,
    ) -> Result<Self> {
        let mut reachable = Self {
            database,
            epoch,
            objects: BTreeSet::new(),
            checkpoint_files: BTreeSet::new(),
            pins: BTreeMap::new(),
            rewrite_files: false,
            pinned_files: false,
        };
        for id in objects {
            reachable.rewrite_files |= id.kind == ObjectKind::File;
            reachable.include(id)?;
        }
        Ok(reachable)
    }

    /// Resolve retained journal records from floor through a committed head after sealing.
    /// A checkpoint at the floor is the replay base: its pins are the pins held before the floor.
    pub fn from_records<'a>(
        database: Uuid,
        epoch: u64,
        retained: &[Record],
        manifests: impl IntoIterator<Item = &'a VerifiedManifest>,
    ) -> Result<Self> {
        let base = match retained.first() {
            Some(Record::Checkpoint(checkpoint)) => Some(checkpoint),
            _ => None,
        };
        Self::from_retained(database, epoch, base, retained, manifests)
    }

    /// Resolve retained records over an explicit replay base. The base holds
    /// the state before the floor, including its pins. A deferred base is
    /// announced by a later retained record, or not yet retained by a reader
    /// whose head precedes the announcement.
    pub fn from_retained<'a>(
        database: Uuid,
        epoch: u64,
        base: Option<&Checkpoint>,
        retained: &[Record],
        manifests: impl IntoIterator<Item = &'a VerifiedManifest>,
    ) -> Result<Self> {
        let manifests: BTreeMap<_, _> = manifests
            .into_iter()
            .map(|manifest| (manifest.id, manifest))
            .collect();
        let mut reachable = Self::from_roots(database, epoch, [])?;
        if let Some(base) = base {
            let image = reachable.include_checkpoint(&manifests, base)?;
            for pin in &image.manifest.pins {
                reachable.include_pin(&manifests, pin)?;
            }
        }

        for record in retained {
            match record {
                Record::Checkpoint(checkpoint) => {
                    let image = reachable.include_checkpoint(&manifests, checkpoint)?;
                    for pin in &image.manifest.pins {
                        let pinned = reachable.include_manifest(&manifests, pin.manifest)?;
                        reachable.record_pinned_files(pinned);
                    }
                }
                Record::RankedCatalog(catalog) => {
                    let image = reachable.include_manifest(&manifests, catalog.manifest)?;
                    if image.generation.number != catalog.key_generation || !image.manifest.pins.is_empty() {
                        return Err(Anomaly::fault("rtdb.store/ranked-catalog",
                            "Ranked catalogue root has an unexpected generation or pin"));
                    }
                }
                Record::Pin(pin) => reachable.include_pin(&manifests, pin)?,
                Record::Unpin { id } => {
                    reachable.pins.remove(id);
                }
                Record::Tx { objects, .. } => {
                    for &id in objects {
                        match id.kind {
                            ObjectKind::File => {
                                reachable.include(id)?;
                                reachable.rewrite_files = true;
                            }
                            ObjectKind::Manifest => {
                                let image = reachable.include_manifest(&manifests, id)?;
                                reachable.rewrite_files |= !image.manifest.files.is_empty();
                            }
                        }
                    }
                }
                Record::Lease { .. }
                | Record::WriterRelease { .. }
                | Record::HoldingRelease { .. }
                | Record::DeploymentRetirement { .. }
                | Record::Commissioned
                | Record::StorePurgeFloor { .. }
                | Record::StorePurgeReclaim { .. }
                | Record::StoreHold { .. }
                | Record::Hold(_)
                | Record::Unhold { .. }
                | Record::KeyRotate { .. }
                | Record::KeyRetirement { .. }
                | Record::Settle { .. }
                | Record::Refuse { .. } => {}
            }
        }
        Ok(reachable)
    }

    pub fn contains(&self, id: ObjectId) -> bool {
        self.objects.contains(&id)
    }

    pub fn contains_files(&self) -> bool {
        self.files().next().is_some()
    }

    pub fn files(&self) -> impl Iterator<Item = ObjectId> + '_ {
        self.objects.iter().copied().filter(|id| id.kind == ObjectKind::File && !self.checkpoint_files.contains(id))
    }

    pub fn requires_file_rewrite(&self) -> bool {
        self.rewrite_files
    }

    pub fn contains_pinned_files(&self) -> bool {
        self.pinned_files
    }

    /// Active pins reconstructed by `from_records`.
    pub fn pins(&self) -> impl Iterator<Item = &Pin> {
        self.pins.values()
    }

    /// Check the full object closure of a proposed publication against the writer's current view.
    /// Current-epoch entries must come from this writer's allocator and have completed upload.
    pub fn validate_publication(&self, objects: impl IntoIterator<Item = ObjectId>) -> Result<()> {
        for id in objects {
            self.validate_scope(id)?;
            if id.epoch < self.epoch && !self.contains(id) {
                return Err(Anomaly::incorrect(
                    "rtdb.store/unreachable-publication",
                    format!("Publication would reintroduce unreachable object {id}"),
                ));
            }
        }
        Ok(())
    }

    /// Plan against an inventory of canonical keys. Incomplete inventory defers orphan cleanup.
    pub fn plan_gc<'a>(&self, listed: impl IntoIterator<Item = &'a ObjectKey>) -> GcPlan {
        self.plan(listed, |id| id.epoch < self.epoch)
    }

    /// Same-epoch candidates are the exact checkpoints superseded by a certified trim.
    pub fn plan_store_history_gc<'a>(
        &self,
        listed: impl IntoIterator<Item = &'a ObjectKey>,
        retired_checkpoints: &BTreeSet<ObjectId>,
    ) -> Result<GcPlan> {
        let mut keys: BTreeSet<_> = self.plan(listed, |id| id.kind == ObjectKind::Manifest && id.epoch < self.epoch)
            .keys.into_iter().collect();
        for &id in retired_checkpoints {
            if id.database == self.database && id.epoch == self.epoch && id.kind == ObjectKind::Manifest
                && !self.contains(id)
            {
                keys.insert(key(id)?);
            }
        }
        Ok(GcPlan { keys: keys.into_iter().collect() })
    }

    fn plan<'a>(
        &self,
        listed: impl IntoIterator<Item = &'a ObjectKey>,
        eligible: impl Fn(ObjectId) -> bool,
    ) -> GcPlan {
        let keys: BTreeSet<_> = listed
            .into_iter()
            .filter_map(|key| {
                let id = key.as_str().parse::<ObjectId>().ok()?;
                (id.database == self.database && eligible(id) && !self.contains(id))
                    .then(|| key.clone())
            })
            .collect();
        GcPlan {
            keys: keys.into_iter().collect(),
        }
    }

    fn include_checkpoint<'a>(
        &mut self,
        manifests: &BTreeMap<ObjectId, &'a VerifiedManifest>,
        checkpoint: &Checkpoint,
    ) -> Result<&'a VerifiedManifest> {
        let image = self.include_manifest(manifests, checkpoint.manifest)?;
        self.rewrite_files |= !image.manifest.files.is_empty();
        if image.generation.number != checkpoint.key_generation {
            return Err(Anomaly::fault(
                "rtdb.store/checkpoint-generation",
                "Checkpoint and manifest use different key generations",
            ));
        }
        Ok(image)
    }

    fn include_manifest<'a>(
        &mut self,
        manifests: &BTreeMap<ObjectId, &'a VerifiedManifest>,
        id: ObjectId,
    ) -> Result<&'a VerifiedManifest> {
        require_kind(id, ObjectKind::Manifest)?;
        self.validate_scope(id)?;
        let manifest = manifests.get(&id).ok_or_else(|| {
            Anomaly::fault(
                "rtdb.store/missing-manifest",
                format!("Reachability requires manifest {id}"),
            )
        })?;
        if self.objects.insert(id) {
            for edge in manifest_edges(manifest) {
                match edge? {
                    ManifestEdge::Payload(file) => self.include(file)?,
                    ManifestEdge::Checkpoint(file) => {
                        self.include(file)?;
                        self.checkpoint_files.insert(file);
                    }
                }
            }
        }
        Ok(manifest)
    }

    fn include_pin(
        &mut self,
        manifests: &BTreeMap<ObjectId, &VerifiedManifest>,
        pin: &Pin,
    ) -> Result<()> {
        let image = self.include_manifest(manifests, pin.manifest)?;
        self.record_pinned_files(image);
        if self.pins.insert(pin.id, pin.clone()).is_some() {
            return Err(Anomaly::fault(
                "rtdb.store/duplicate-pin",
                format!("Pin {} is already held", pin.id),
            ));
        }
        Ok(())
    }

    fn record_pinned_files(&mut self, image: &VerifiedManifest) {
        let has_files = !image.manifest.files.is_empty();
        self.rewrite_files |= has_files;
        self.pinned_files |= has_files;
    }

    fn include(&mut self, id: ObjectId) -> Result<()> {
        self.validate_scope(id)?;
        self.objects.insert(id);
        Ok(())
    }

    fn validate_scope(&self, id: ObjectId) -> Result<()> {
        if id.database != self.database || id.epoch > self.epoch {
            return Err(Anomaly::fault(
                "rtdb.store/reachability-scope",
                format!("Object {id} is outside the collector scope"),
            ));
        }
        Ok(())
    }
}

/// Idempotent exact-key deletes that may complete after writer handoff.
/// Publication after planning must obey `Reachability::validate_publication`.
pub struct GcPlan {
    keys: Vec<ObjectKey>,
}

impl GcPlan {
    pub fn keys(&self) -> &[ObjectKey] {
        &self.keys
    }

    pub async fn execute(&self, store: &dyn ObjectStore) -> Result<usize> {
        let mut settled = 0;
        for key in &self.keys {
            match store.reclaim_unreachable_object(key).await {
                Ok(true) => settled += 1,
                Ok(false) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(settled)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod reclamation_tests {
    use bytes::Bytes;
    use rtdb_crypt::{Generation, LocalKms};
    use rtdb_format::journal::{Manifest, RecoveryBase, SqlCheckpointFiles};

    use super::*;
    use crate::{MemoryStore, objects::WriterObjects};

    const DATABASE: Uuid = Uuid::from_u128(17);

    fn object(kind: ObjectKind, seq: u64) -> ObjectId {
        ObjectId {
            database: DATABASE,
            kind,
            epoch: 5,
            seq,
            digest: [seq as u8; 32],
        }
    }

    fn manifest(files: Vec<ObjectId>) -> VerifiedManifest {
        VerifiedManifest {
            id: object(ObjectKind::Manifest, 8),
            manifest: Manifest {
                files,
                sql: None,
                recovery_base: None,
                pins: Vec::new(),
                store_holds: Vec::new(),
                journal_holds: Vec::new(),
                payload: Vec::new(),
            },
            generation: Generation {
                database: DATABASE,
                number: 7,
            },
        }
    }

    #[test]
    fn gc_manifest_edges_preserve_payload_checkpoint_and_pin_identities() {
        let payload = object(ObjectKind::File, 1);
        let state = object(ObjectKind::File, 2);
        let runs = object(ObjectKind::File, 3);
        let pinned = object(ObjectKind::Manifest, 4);
        let mut verified = manifest(vec![payload]);
        verified.manifest.sql = Some(SqlCheckpointFiles { state, runs });
        verified.manifest.pins.push(Pin {
            id: Uuid::from_u128(18),
            manifest: pinned,
            until: None,
        });
        let expected = [payload, state, runs, pinned].map(|id| Edge {
            name: ObjectCoordinate::Store(id).name(),
            digest: id.digest,
        });
        let EdgeSet::Known(projection) = verified.reclamation_object_edges(DATABASE, 5) else {
            panic!("the authenticated manifest must supply its edges");
        };
        assert_eq!(projection, expected);
    }

    #[test]
    fn gc_manifest_edges_keep_unknown_scope_for_conflicting_or_foreign_names() {
        let payload = object(ObjectKind::File, 1);
        for invalid in [
            ObjectId {
                digest: [0; 32],
                ..payload
            },
            ObjectId {
                database: Uuid::from_u128(1),
                ..payload
            },
        ] {
            let verified = manifest(vec![payload, invalid]);
            assert_eq!(
                verified.reclamation_object_edges(DATABASE, 5),
                EdgeSet::Unknown(Scope::Database)
            );
        }
        let mut verified = manifest(vec![payload]);
        verified.manifest.pins.push(Pin {
            id: Uuid::from_u128(18),
            manifest: ObjectId {
                digest: [0; 32],
                ..verified.id
            },
            until: None,
        });
        assert_eq!(
            verified.reclamation_object_edges(DATABASE, 5),
            EdgeSet::Unknown(Scope::Database)
        );
    }

    #[tokio::test]
    async fn gc_manifest_edges_authenticate_the_recovery_base_reference() {
        let kms = LocalKms::new(|| 0);
        let mut writer = WriterObjects::new(DATABASE, 5);
        let mut image = manifest(Vec::new());
        let base = ObjectId {
            epoch: 4,
            ..object(ObjectKind::File, 2)
        };
        image.manifest.recovery_base = Some(RecoveryBase {
            object: base,
            replay: Vec::new(),
        });
        kms.create(image.generation).await.unwrap();
        let prepared = writer
            .manifest(&kms, image.generation.number, &image.manifest)
            .await
            .unwrap();
        let id = prepared.id();
        let store = MemoryStore::default();
        prepared.put(&store).await.unwrap();
        assert_eq!(
            VerifiedManifest::read_reclamation_object_edges(&store, &kms, DATABASE, 5, id).await,
            EdgeSet::Known(vec![Edge {
                name: ObjectCoordinate::Store(base).name(),
                digest: base.digest
            }]),
        );
        let foreign = Uuid::from_u128(18);
        assert_eq!(
            VerifiedManifest::read_reclamation_object_edges(&store, &kms, foreign, 5, id).await,
            EdgeSet::Unknown(Scope::Database),
        );
        let counterfeit = MemoryStore::default();
        counterfeit
            .put(&key(id).unwrap(), Bytes::from_static(b"different bytes"))
            .await
            .unwrap();
        assert_eq!(
            VerifiedManifest::read_reclamation_object_edges(&counterfeit, &kms, DATABASE, 5, id)
                .await,
            EdgeSet::Unknown(Scope::Database),
        );
    }
}
