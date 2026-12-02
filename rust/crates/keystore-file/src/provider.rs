use std::{fs, io, path::Path, sync::Arc};

use async_trait::async_trait;
use ring::rand::{SecureRandom, SystemRandom};
use rtdb_crypt::{
    DataKey, Destroyed, DestructionGrant, KeyFailure, KeyService, Qualification, ServiceGeneration,
    condemned_generation,
    key_state::{self, CreateKey, DestroyKey, KeyState},
    unwrap_wrapped_key, wrap_with_key, wrapped_data_key_size,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::slot::{Slot, io_error};

#[derive(Clone)]
pub struct FileKeyService {
    root: Arc<Path>,
    qualification: Qualification,
}

impl FileKeyService {
    pub fn create_directory(path: &Path) -> Result<()> {
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(path) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(io_error(error)),
        }
        Self::open(path, false)?;
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(io_error)
    }

    /// Irreversible destruction requires a vault volume with no snapshots, versions or backups.
    pub fn open(path: &Path, irreversible_destroy: bool) -> Result<Self> {
        let root = path.canonicalize().map_err(io_error)?;
        let metadata = root.metadata().map_err(io_error)?;
        if !metadata.is_dir() {
            return Err(invalid_vault());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if metadata.permissions().mode() & 0o077 != 0 {
                return Err(invalid_vault());
            }
        }
        Ok(Self {
            root: root.into(),
            qualification: Qualification {
                durable: true,
                irreversible_destroy,
            },
        })
    }

    async fn access<T: Send + 'static>(
        &self,
        generation: ServiceGeneration,
        effect: impl FnOnce(Slot<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || effect(Slot::lock(&root, generation)?))
            .await
            .map_err(|error| {
                Anomaly::new(
                    AnomalyCategory::Unavailable,
                    "rtdb.keystore-file/worker",
                    error.to_string(),
                )
            })?
    }
}

#[async_trait]
impl KeyService for FileKeyService {
    fn max_wrapped_key_bytes(&self) -> Option<usize> {
        wrapped_data_key_size()
    }

    fn qualification(&self) -> Qualification {
        self.qualification
    }

    async fn create(&self, generation: ServiceGeneration) -> Result<()> {
        self.access(generation, |slot| match key_state::create(slot.state()?) {
            CreateKey::RefuseDestroyed => Err(KeyFailure::Destroyed.into()),
            CreateKey::AlreadyLive => {
                slot.read_key()?;
                slot.sync()
            }
            CreateKey::Provision => {
                let mut key = DataKey::new([0; 32]);
                SystemRandom::new().fill(&mut *key).map_err(|_| {
                    Anomaly::fault(
                        "rtdb.keystore-file/randomness",
                        "System randomness unavailable",
                    )
                })?;
                slot.write_key(&key)
            }
        })
        .await
    }

    async fn wrap(
        &self,
        generation: ServiceGeneration,
        key: &DataKey,
        context: &[u8],
    ) -> Result<Vec<u8>> {
        let key = key.clone();
        let context = context.to_vec();
        self.access(generation, move |slot| match slot.state()? {
            KeyState::Live => wrap_with_key(&slot.read_key()?, &key, &context),
            KeyState::Destroyed => Err(KeyFailure::Destroyed.into()),
            KeyState::Absent => Err(KeyFailure::Unknown.into()),
        })
        .await
    }

    async fn unwrap(
        &self,
        generation: ServiceGeneration,
        wrapped: &[u8],
        context: &[u8],
    ) -> std::result::Result<DataKey, KeyFailure> {
        let wrapped = wrapped.to_vec();
        let context = context.to_vec();
        self.access(generation, move |slot| {
            Ok(match slot.state()? {
                KeyState::Live => unwrap_wrapped_key(&slot.read_key()?, &wrapped, &context),
                KeyState::Destroyed => Err(KeyFailure::Destroyed),
                KeyState::Absent => Err(KeyFailure::Unknown),
            })
        })
        .await
        .map_err(KeyFailure::Unavailable)?
    }

    async fn destroy(&self, grant: &DestructionGrant) -> Result<Destroyed> {
        let generation = condemned_generation(grant);
        self.access(generation, move |slot| {
            if key_state::destroy(slot.state()?) != DestroyKey::AlreadyDestroyed
                || !slot.destroyed()?
            {
                slot.write_tombstone()?;
                slot.remove_key_files()?;
            }
            Ok(Destroyed { generation })
        })
        .await
    }

    async fn destroyed(&self, generation: ServiceGeneration) -> Result<bool> {
        self.access(generation, |slot| slot.destroyed()).await
    }
}

fn invalid_vault() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.keystore-file/vault",
        "The key vault must be a private directory",
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, ops::RangeInclusive};

    use rtdb_reclaim::{
        EdgeSet, Edges, Incarnation, Name, Position, SourcePosition, SourceWatermarks, Src, State,
        erase::CondemnedKey, grant, install, release_allocation,
    };

    use super::*;

    struct EmptyDatabase(BTreeMap<Src, SourcePosition>);

    impl SourceWatermarks for EmptyDatabase {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for EmptyDatabase {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.0)
        }
    }

    fn condemned(generation: ServiceGeneration) -> CondemnedKey {
        let database = generation.domain;
        let producer = Incarnation([99; 32]);
        let name = Name::Key(generation);
        let initial = install(&State::new(database), 1).unwrap();
        let allocated = initial
            .allocate_key(
                initial.require_installed(1).unwrap(),
                producer,
                database,
                generation.generation,
            )
            .unwrap();
        let released = release_allocation(&allocated, producer, &name).unwrap();
        let (committed, grants) = grant(
            released.require_installed(1).unwrap(),
            &EmptyDatabase(BTreeMap::new()),
            &[name],
        );
        assert!(CondemnedKey::from_committed(&released, grants[0].clone()).is_err());
        CondemnedKey::from_committed(&committed, grants.into_iter().next().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn destruction_resumes_after_the_tombstone_and_clears_a_staged_copy() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("vault");
        FileKeyService::create_directory(&path).unwrap();
        let generation = ServiceGeneration {
            domain: Incarnation([42; 32]),
            generation: 7,
        };
        let vault = FileKeyService::open(&path, false).unwrap();
        assert_eq!(
            vault.qualification(),
            Qualification {
                durable: true,
                irreversible_destroy: false
            }
        );
        vault.create(generation).await.unwrap();
        let clear = DataKey::new([2; 32]);
        let sealed = vault.wrap(generation, &clear, b"slot").await.unwrap();
        assert_eq!(
            &*vault.unwrap(generation, &sealed, b"slot").await.unwrap(),
            &*clear
        );

        let staged = super::super::slot::slot_base(&path, generation).with_extension("staging");
        std::fs::write(&staged, [3; 32]).unwrap();
        Slot::lock(&path, generation)
            .unwrap()
            .write_tombstone()
            .unwrap();
        drop(vault);

        let vault = FileKeyService::open(&path, false).unwrap();
        assert!(matches!(
            vault.unwrap(generation, &sealed, b"slot").await,
            Err(KeyFailure::Destroyed)
        ));
        assert!(!vault.destroyed(generation).await.unwrap());
        let grant = condemned(generation);
        assert_eq!(vault.destroy(&grant).await.unwrap().generation, generation);
        assert!(!staged.exists());
        drop(vault);

        let vault = FileKeyService::open(&path, false).unwrap();
        assert!(vault.destroyed(generation).await.unwrap());
        assert!(vault.create(generation).await.is_err());
        assert_eq!(vault.destroy(&grant).await.unwrap().generation, generation);
    }

    #[tokio::test]
    async fn destruction_of_an_unprovisioned_generation_prevents_late_creation() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("vault");
        FileKeyService::create_directory(&path).unwrap();
        let generation = ServiceGeneration {
            domain: Incarnation([42; 32]),
            generation: 8,
        };
        let vault = FileKeyService::open(&path, false).unwrap();
        let grant = condemned(generation);
        assert!(!vault.destroyed(generation).await.unwrap());
        vault.destroy(&grant).await.unwrap();
        assert!(vault.destroyed(generation).await.unwrap());
        assert!(vault.create(generation).await.is_err());

        let mut other = generation;
        other.domain.0[0] ^= 0x80;
        vault.create(other).await.unwrap();
        assert!(!vault.destroyed(other).await.unwrap());
        assert!(vault.destroyed(generation).await.unwrap());
    }
}
