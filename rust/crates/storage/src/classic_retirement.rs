use std::sync::Arc;

use bytes::Bytes;
use rtdb_format::{log::proto::PublishedObjectVersion, keys::{is_compacted_catalog_file, is_compacted_primary_file, is_receipt_l0_file}, search_manifest::is_ranged_run, trie_retirement::InstalledRetirement};
use rtdb_types::{Anomaly, CatalogCut, PhysicalObjectVersion, Result, S3ObjectNamespace};

use crate::{IoRegion, ObjectKey, ObjectStore, sealing::ObjectCipher};

struct TrieDeletionGrant<'a> {
    store: &'a dyn ObjectStore,
    files: Vec<(ObjectKey, Option<PhysicalObjectVersion>)>,
    recovery_gate: Option<Arc<dyn Send + Sync>>,
    remaining: bool,
}

impl<'a> TrieDeletionGrant<'a> {
    async fn authorize(store: &'a dyn ObjectStore, receipt: &ObjectKey, contents: Bytes) -> Result<Option<Self>> {
        if !store.defers_trie_releases() {
            return Err(Anomaly::unsupported("rtdb.storage/trie-release", "This store has no coordinated trie retirement"));
        }
        let installed = InstalledRetirement::decode(receipt.as_str(), &contents)?;
        if store.get_fresh_exact(receipt, contents.len()).await? != contents {
            return Err(Anomaly::incorrect("rtdb.storage/trie-release", "The durable trie retirement receipt differs"));
        }
        let mut selected: Vec<_> = installed.files().iter().collect();
        selected.sort_by_key(|file| file.release_order());
        let files = selected.into_iter().map(|file| {
            let key = ObjectKey::new(&file.key)?;
            let version = file.version.as_ref().filter(|_| file.matches_publication).cloned();
            Ok((key, version))
        }).collect::<crate::Result<Vec<_>>>()?;

        let recovery_gate = if let Some(local) = store.local_maintenance_store() {
            let Some(gate) = local.try_lock_recovery_deletion().await? else { return Ok(None); };
            let cut = installed.cut();
            if files.iter().any(|(file, _)| is_receipt_l0_file(file.as_str()))
                && !local.retained_repair_anchor().await?.is_some_and(|anchor|
                    anchor.boundary.epoch() == cut.replica_epoch && anchor.boundary >= cut.through)
            {
                return Ok(None);
            }
            Some(gate)
        } else { None };

        let exact_paths = files.iter().map(|(key, version)| {
            let path = key.as_str();
            let local_terminal = recovery_gate.is_some() && version.is_none() && is_compacted_primary_file(path);
            (local_terminal || version.is_some() && is_compacted_catalog_file(path)).then_some(path)
        }).collect::<Vec<_>>();
        let permitted = store.close_classic_trie_admission(installed.cut(), &exact_paths).await?;
        if permitted.len() != files.len() {
            return Err(Anomaly::fault("rtdb.storage/trie-release", "The Classic grant returned another candidate set"));
        }
        let mut ready = Vec::new();
        let mut remaining = false;
        for ((key, version), allowed) in files.into_iter().zip(permitted) {
            if allowed && store.classic_trie_retirement_ready(&key, version.as_ref()).await? {
                ready.push((key, version));
            } else {
                remaining = true;
            }
        }
        Ok(Some(Self { store, files: ready, recovery_gate, remaining }))
    }

    async fn erase(self, keys: Option<&dyn ObjectCipher>) -> Result<bool> {
        let complete = !self.remaining;
        let erase = async {
            if let Some(keys) = keys {
                let names: Vec<_> = self.files.iter().map(|(file, _)| file.clone()).collect();
                keys.withdraw_all(&names).await?;
            }
            for (file, version) in self.files {
                self.store.settle_classic_trie(&file, version.as_ref()).await?;
            }
            Ok::<_, Anomaly>(())
        };
        match self.recovery_gate {
            Some(gate) => IoRegion::retaining(gate, erase).await,
            None => erase.await,
        }?;
        Ok(complete)
    }
}

pub(crate) async fn retire_search_run(
    store: &dyn ObjectStore, key: &ObjectKey, publication: Option<&PublishedObjectVersion>,
    cut: Option<CatalogCut>, keys: Option<&dyn ObjectCipher>,
) -> Result<bool> {
    if !store.defers_trie_releases() {
        store.delete(key).await?;
        return Ok(true);
    }
    let Some(cut) = cut else { return Ok(false); };
    let exact = is_ranged_run(key.as_str());
    let (recovery_gate, version) = match store.local_maintenance_store() {
        Some(local) => {
            let Some(gate) = local.try_lock_recovery_deletion().await? else { return Ok(false); };
            (Some(gate), None)
        }
        None if exact => {
            let Some(expected) = publication.filter(|publication| publication.terminal.is_none()) else { return Ok(false); };
            let (Some(bucket), Some(path), Some(version)) = (&expected.bucket, &expected.key, &expected.version)
                else { return Ok(false); };
            let observed = PhysicalObjectVersion {
                namespace: S3ObjectNamespace { bucket: bucket.clone(), endpoint: expected.endpoint.clone(), region: expected.region.clone() },
                key: path.clone(), version: version.clone(),
            };
            if store.s3_publication_address(key).as_ref() != Some(&(observed.namespace.clone(), observed.key.clone())) {
                return Ok(false);
            }
            (None, Some(observed))
        }
        None => return Ok(false),
    };
    if !store.close_classic_trie_admission(cut, &[exact.then_some(key.as_str())]).await?[0]
        || !store.classic_trie_retirement_ready(key, version.as_ref()).await?
    {
        return Ok(false);
    }
    TrieDeletionGrant { store, files: vec![(key.clone(), version)], recovery_gate, remaining: false }.erase(keys).await
}

pub(crate) async fn retire(store: &dyn ObjectStore, receipt: &ObjectKey, contents: Bytes) -> Result<bool> {
    retire_with_keys(store, receipt, contents, None).await
}

pub(crate) async fn retire_with_keys(
    store: &dyn ObjectStore, receipt: &ObjectKey, contents: Bytes, keys: Option<&dyn ObjectCipher>,
) -> Result<bool> {
    let Some(grant) = TrieDeletionGrant::authorize(store, receipt, contents).await? else { return Ok(false); };
    grant.erase(keys).await
}
