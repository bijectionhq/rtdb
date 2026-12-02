use std::{fs, io::{self, Read}, path::{Path, PathBuf}, sync::Arc};

use bytes::Bytes;
use rtdb_crypt::FileKms;
use rtdb_storage::{AppleSync, CELL_STORAGE_NAMESPACE_MARKER, IoRegion, LocalStore, ObjectKey, ObjectStore, ReplayReplicas};
use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProtectedStorage {
    replay_namespace: Uuid,
    vault_namespace: Uuid,
    domains: [Domain; 3],
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct Domain {
    id: Uuid,
    replay: PathBuf,
    vault: PathBuf,
}

impl ProtectedStorage {
    pub fn read(path: &Path) -> Result<Self> {
        if !path.is_absolute() { return Err(invalid("The replica binding must be an absolute path")); }
        let file = fs::File::open(path).map_err(binding_error)?;
        let mut bytes = Vec::new();
        file.take(16_385).read_to_end(&mut bytes).map_err(binding_error)?;
        if bytes.len() > 16_384 { return Err(invalid("The replica binding exceeds its size limit")); }
        let mut binding: Self = serde_json::from_slice(&bytes).map_err(binding_error)?;
        binding.domains.sort_by_key(|domain| domain.id);
        binding.validate()?;
        Ok(binding)
    }

    fn validate(&self) -> Result<()> {
        let [a, b, c] = self.domains.each_ref();
        if self.replay_namespace.is_nil() || self.vault_namespace.is_nil() || a.id.is_nil() || b.id.is_nil() || c.id.is_nil()
            || a.id == b.id || a.id == c.id || b.id == c.id
        {
            return Err(invalid("Protected storage requires three distinct domain identities"));
        }
        let roots = [&a.replay, &a.vault, &b.replay, &b.vault, &c.replay, &c.vault];
        if roots.iter().any(|root| !root.is_absolute() || root.components().any(|part| matches!(part, std::path::Component::ParentDir))) {
            return Err(invalid("Replica mounts must be absolute normalized paths"));
        }
        for (index, root) in roots.iter().enumerate() {
            if roots[..index].iter().any(|other| overlaps(root, other)) {
                return Err(invalid("Replay and vault mounts must own separate directories"));
            }
        }
        Ok(())
    }

    pub fn vault(&self, now: impl Fn() -> i64 + Send + Sync + 'static) -> Result<FileKms> {
        self.validate()?;
        FileKms::open_replicated(self.vault_namespace,
            self.domains.each_ref().map(|domain| (domain.id, domain.vault.clone())), now)
    }

    pub async fn inspect(&self) -> Result<(Uuid, Uuid)> {
        let io = IoRegion::new();
        let result = async {
            self.open_replay(io.clone(), AppleSync::Full).await?;
            let vault = self.vault(|| 0)?.recovery_vault_identity().await?;
            Ok((self.replay_namespace, vault))
        }.await;
        io.close_and_wait().await;
        result
    }

    /// Commission allocated, empty mounts. An interrupted attempt retries the same namespace identities.
    pub async fn commission(&self) -> Result<()> {
        self.validate()?;
        let mounts = self.mounts()?;
        if mounts.iter().any(Option::is_none) { return Err(invalid("Commissioning requires all replica mounts")); }
        let io = IoRegion::new();
        let result = async {
            let marker = ObjectKey::new(CELL_STORAGE_NAMESPACE_MARKER)?;
            for domain in &self.domains {
                let vault = FileKms::open(&domain.vault, || 0)?;
                let store = LocalStore::open_in(&domain.replay, io.clone())?;
                store.put(&marker, Bytes::copy_from_slice(self.replay_namespace.as_bytes())).await?;
                vault.enroll_vault_replica(self.vault_namespace).await?;
            }
            Ok(())
        }.await;
        io.close_and_wait().await;
        result
    }

    pub async fn open_replay(&self, io: Arc<IoRegion>, apple_sync: AppleSync) -> Result<Arc<dyn ObjectStore>> {
        self.validate()?;
        let mounts = self.mounts()?;
        let mut stores = Vec::with_capacity(3);
        for (domain, mounted) in self.domains.iter().zip(mounts) {
            let store = mounted.map(|(replay, _)| {
                LocalStore::open_in(replay, io.clone()).map(|store| Arc::new(store.with_apple_sync(apple_sync)) as Arc<dyn ObjectStore>)
            }).transpose()?;
            stores.push((domain.id, store));
        }
        let stores = stores.try_into().map_err(|_| invalid("Protected storage requires three domain bindings"))?;
        Ok(Arc::new(ReplayReplicas::open_bound(self.replay_namespace, stores).await?))
    }

    fn mounts(&self) -> Result<[Option<(PathBuf, PathBuf)>; 3]> {
        let mut seen: Vec<PathBuf> = Vec::new();
        let mut mounts = [None, None, None];
        for (domain, slot) in self.domains.iter().zip(&mut mounts) {
            let (replay, vault) = (mounted(&domain.replay)?, mounted(&domain.vault)?);
            for root in [&replay, &vault].into_iter().flatten() {
                if seen.iter().any(|prior| overlaps(root, prior)) { return Err(invalid("Replica mounts overlap")); }
                seen.push(root.clone());
            }
            *slot = replay.zip(vault);
        }
        Ok(mounts)
    }
}

fn mounted(path: &Path) -> Result<Option<PathBuf>> {
    match fs::canonicalize(path) {
        Ok(root) if root.is_dir() => Ok(Some(root)),
        Ok(_) => Err(invalid("A replica mount is not a directory")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(binding_error(error)),
    }
}

fn overlaps(a: &Path, b: &Path) -> bool { a.starts_with(b) || b.starts_with(a) }

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::incorrect("rtdb.multi/replica-binding", message) }

fn binding_error(error: impl std::fmt::Display) -> Anomaly { invalid(error.to_string()) }

#[cfg(test)]
mod tests {
    use rtdb_crypt::{Generation, Kms};

    use super::*;

    #[tokio::test]
    async fn protected_storage_reopens_the_same_namespaces_with_a_mount_missing() {
        let directory = tempfile::tempdir().unwrap();
        let config = ProtectedStorage {
            replay_namespace: Uuid::new_v4(),
            vault_namespace: Uuid::new_v4(),
            domains: std::array::from_fn(|index| {
                let root = directory.path().join(format!("pool-{index}"));
                Domain { id: Uuid::from_u128(index as u128 + 1), replay: root.join("replay"), vault: root.join("vault") }
            }),
        };
        for domain in &config.domains {
            fs::create_dir(domain.replay.parent().unwrap()).unwrap();
            fs::create_dir(&domain.replay).unwrap();
            FileKms::create_directory(&domain.vault).unwrap();
        }
        let binding = directory.path().join("binding.json");
        fs::write(&binding, serde_json::to_vec(&config).unwrap()).unwrap();
        let config = ProtectedStorage::read(&binding).unwrap();
        let io = IoRegion::new();
        assert!(config.open_replay(io.clone(), AppleSync::Full).await.is_err());
        config.commission().await.unwrap();
        config.commission().await.unwrap();
        let unrelated = ProtectedStorage { replay_namespace: Uuid::new_v4(), ..config.clone() };
        assert!(unrelated.open_replay(io.clone(), AppleSync::Full).await.is_err());

        let vault = config.vault(|| 0).unwrap();
        let generation = Generation { database: Uuid::new_v4(), number: 1 };
        vault.create(generation).await.unwrap();
        let file = crate::WriterObjects::new(generation.database, 1).file(&vault, generation.number, b"replay").await.unwrap();
        let store = config.open_replay(io.clone(), AppleSync::Full).await.unwrap();
        file.put(store.as_ref()).await.unwrap();
        io.close_and_wait().await;
        drop(store);
        drop(vault);

        let missing = config.domains[0].replay.parent().unwrap();
        fs::rename(missing, directory.path().join("isolated")).unwrap();
        let io = IoRegion::new();
        let cold = config.open_replay(io.clone(), AppleSync::Full).await.unwrap();
        let vault = config.vault(|| 0).unwrap();
        assert_eq!(vault.recovery_vault_identity().await.unwrap(), config.vault_namespace);
        let marker = ObjectKey::new(CELL_STORAGE_NAMESPACE_MARKER).unwrap();
        assert_eq!(cold.get(&marker).await.unwrap().as_ref(), config.replay_namespace.as_bytes());
        let data = crate::read_file(cold.as_ref(), &vault, file.id()).await.unwrap();
        assert_eq!(data.bytes.as_slice(), b"replay");
        assert!(!missing.exists());
        io.close_and_wait().await;
    }
}
