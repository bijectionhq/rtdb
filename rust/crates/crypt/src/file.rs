use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use async_trait::async_trait;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{DataKey, Generation, Kms, RecoveryKeyHold, UnwrappedKey, aead, erased_under_view};

mod replicas;

#[derive(Clone)]
pub struct FileKms {
    root: Arc<Path>,
    now: Arc<dyn Fn() -> i64 + Send + Sync>,
    replicas: Option<Arc<replicas::Vault>>,
}

impl FileKms {
    pub fn open(path: &Path, now: impl Fn() -> i64 + Send + Sync + 'static) -> Result<Self> {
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
            now: Arc::new(now),
            replicas: None,
        })
    }

    /// Reopen an already commissioned logical vault over independently mounted domains.
    pub fn open_replicated(
        identity: Uuid, domains: [(Uuid, std::path::PathBuf); 3], now: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Result<Self> {
        let vault = replicas::Vault::new(identity, domains)?;
        let root = vault.primary();
        Ok(Self { root, now: Arc::new(now), replicas: Some(Arc::new(vault)) })
    }

    pub fn vault_path(&self) -> &Path {
        &self.root
    }

    pub fn create_directory(path: &Path) -> Result<()> {
        let mut directory = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            directory.mode(0o700);
        }
        match directory.create(path) {
            Ok(()) => File::open(path.parent().ok_or_else(invalid_vault)?)
                .and_then(|parent| parent.sync_all())
                .map_err(io_error),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            Err(error) => Err(io_error(error)),
        }
    }

    pub async fn enroll_recovery_vault(&self) -> Result<Uuid> {
        if let Some(replicas) = &self.replicas {
            return replicas.identity().await;
        }
        self.enroll_vault(None).await
    }

    /// Commission one allocated replica with the logical vault identity before serving it.
    pub async fn enroll_vault_replica(&self, identity: Uuid) -> Result<()> {
        if identity.is_nil() || self.replicas.is_some() { return Err(invalid_vault()); }
        self.enroll_vault(Some(identity)).await.map(drop)
    }

    async fn enroll_vault(&self, expected: Option<Uuid>) -> Result<Uuid> {
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            let path = root.join("recovery-vault-id");
            if let Some(identity) = read_vault_identity(&path)? {
                if expected.is_some_and(|expected| identity != expected) { return Err(invalid_vault()); }
                File::open(root.as_ref()).and_then(|root| root.sync_all()).map_err(io_error)?;
                return Ok(identity);
            }
            let identity = expected.unwrap_or_else(Uuid::new_v4);
            let mut file = tempfile::NamedTempFile::new_in(&root).map_err(io_error)?;
            file.write_all(identity.as_bytes()).map_err(io_error)?;
            file.as_file().sync_all().map_err(io_error)?;
            match file.persist_noclobber(&path) {
                Ok(_) => (),
                Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => (),
                Err(error) => return Err(io_error(error.error)),
            }
            File::open(root.as_ref()).and_then(|root| root.sync_all()).map_err(io_error)?;
            read_vault_identity(&path)?.filter(|identity| expected.is_none_or(|expected| *identity == expected))
                .ok_or_else(invalid_vault)
        }).await.map_err(vault_task_error)?
    }

    pub async fn require_recovery_vault(&self, identity: Uuid) -> Result<()> {
        if let Some(replicas) = &self.replicas {
            if replicas.identity().await? == identity { return Ok(()); }
            return Err(invalid_vault());
        }
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || check_vault_identity(&root, identity))
            .await.map_err(vault_task_error)?
    }

    /// Reads the identity of an enrolled vault.
    pub async fn recovery_vault_identity(&self) -> Result<Uuid> {
        if let Some(replicas) = &self.replicas { return replicas.identity().await; }
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            read_vault_identity(&root.join("recovery-vault-id"))?.ok_or_else(invalid_vault)
        }).await.map_err(vault_task_error)?
    }

    /// Lists generation slots, including tombstones, for a fenced database incarnation.
    pub async fn provisioned_generations(
        &self,
        identity: Uuid,
        database: Uuid,
    ) -> Result<Vec<Generation>> {
        let vault = self.clone();
        tokio::task::spawn_blocking(move || {
            let mut generations = BTreeSet::new();
            for root in vault.retirement_roots(identity)? {
                generations.extend(read_provisioned(root, identity, database)?);
            }
            Ok(generations.into_iter().collect())
        })
        .await
        .map_err(vault_task_error)?
    }

    /// Checks the custody and deadline of an admitted generation set without withdrawing keys.
    pub async fn require_generation_retirement(
        &self, identity: Uuid, generations: &[Generation], unreadable_by: i64,
    ) -> Result<()> {
        let vault = self.clone();
        let generations = generations.to_vec();
        tokio::task::spawn_blocking(move || {
            for root in vault.retirement_roots(identity)? {
                check_vault_identity(&root, identity)?;
                for &generation in &generations {
                    Slot::new(root.clone(), generation).read()?.ok_or_else(unknown_generation)?
                        .require_retirement(unreadable_by)?;
                }
            }
            Ok(())
        }).await.map_err(vault_task_error)?
    }

    fn retirement_roots(&self, identity: Uuid) -> Result<Vec<Arc<Path>>> {
        match &self.replicas {
            Some(replicas) => replicas.retirement_roots(identity),
            None => Ok(vec![self.root.clone()]),
        }
    }

    pub async fn require_recovery_key_custody(&self, hold: RecoveryKeyHold) -> Result<()> {
        validate_hold(hold)?;
        self.access(hold.generation, move |slot, state, _| {
            match state.ok_or_else(unknown_generation)?.custody {
                Custody::Recovery(RecoveryCustody::Held { hold: existing }
                    | RecoveryCustody::Released { hold: existing, .. }
                    | RecoveryCustody::Abandoned { hold: existing }) if existing == hold => slot.sync(),
                _ => Err(conflict("This generation has no matching recovery custody record")),
            }
        }).await
    }

    pub async fn abandon_recovery_key(&self, identity: Uuid, hold: RecoveryKeyHold) -> Result<()> {
        validate_hold(hold)?;
        self.update(hold.generation, move |slot, state, _| {
            check_vault_identity(&slot.root, identity)?;
            match state.map(|state| state.custody) {
                None | Some(Custody::Unrestricted) => (),
                Some(Custody::Recovery(RecoveryCustody::Held { hold: existing }
                    | RecoveryCustody::Released { hold: existing, .. })) if existing == hold => (),
                Some(Custody::Recovery(RecoveryCustody::Abandoned { hold: existing })) if existing == hold =>
                    return slot.sync(),
                _ => return Err(conflict("This generation already has a different custody decision")),
            }
            slot.write_abandoned(hold)
        }).await
    }

    async fn access<T: Send + 'static>(
        &self,
        generation: Generation,
        action: impl FnOnce(&Slot, Option<State>, i64) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.access_slot(generation, false, action).await
    }

    async fn update<T: Send + 'static>(
        &self, generation: Generation, action: impl FnOnce(&Slot, Option<State>, i64) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.access_slot(generation, true, action).await
    }

    async fn access_slot<T: Send + 'static>(
        &self, generation: Generation, update: bool,
        action: impl FnOnce(&Slot, Option<State>, i64) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let vault = self.clone();
        tokio::task::spawn_blocking(move || {
            if let Some(replicas) = &vault.replicas {
                return replicas.access(generation, update, vault.now.as_ref(), action);
            }
            let slot = Slot::new(vault.root, generation);
            let _lock = slot.lock()?;
            let state = slot.read()?;
            action(&slot, state, (vault.now)())
        })
        .await
        .map_err(vault_task_error)?
    }
}

fn read_provisioned(root: Arc<Path>, identity: Uuid, database: Uuid) -> Result<BTreeSet<Generation>> {
    check_vault_identity(&root, identity)?;
    if database.is_nil() {
        return Err(Anomaly::incorrect(
            "rtdb.crypt/key-vault-slot",
            "A generation inventory requires a database incarnation",
        ));
    }
    let database_prefix = database.simple().to_string();
    let hyphenated = database.hyphenated().to_string();
    let mut generations = BTreeSet::new();
    for entry in fs::read_dir(&root).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        let filename = entry.file_name();
        let bytes = filename.as_encoded_bytes();
        if ![&database_prefix, &hyphenated].iter().any(|prefix| {
            bytes
                .get(..prefix.len())
                .is_some_and(|name| name.eq_ignore_ascii_case(prefix.as_bytes()))
        }) {
            continue;
        }
        let name = filename.to_str().ok_or_else(invalid_slot)?;
        let (stem, extension) = name.rsplit_once('.').ok_or_else(invalid_slot)?;
        if extension == "lock" {
            continue;
        }
        let number = stem
            .strip_prefix(database_prefix.as_str())
            .and_then(|tail| tail.strip_prefix('-'))
            .and_then(|number| u64::from_str_radix(number, 16).ok())
            .ok_or_else(invalid_slot)?;
        let generation = Generation { database, number };
        let slot = Slot::new(root.clone(), generation);
        let path = match extension {
            "key" => slot.path,
            "retirement" | "replicated" => slot.path.with_extension(extension),
            _ => return Err(invalid_slot()),
        };
        if entry.path() != path || !entry.file_type().map_err(io_error)?.is_file() {
            return Err(invalid_slot());
        }
        generations.insert(generation);
    }
    for generation in &generations {
        Slot::new(root.clone(), *generation).require_provisioned(*generation)?;
    }
    Ok(generations)
}

fn read_vault_identity(path: &Path) -> Result<Option<Uuid>> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(error)),
    };
    let mut bytes = Vec::with_capacity(17);
    file.take(17).read_to_end(&mut bytes).map_err(io_error)?;
    let identity = Uuid::from_slice(&bytes).map_err(|_| invalid_vault())?;
    if identity.is_nil() { return Err(invalid_vault()); }
    Ok(Some(identity))
}

fn check_vault_identity(root: &Path, identity: Uuid) -> Result<()> {
    if read_vault_identity(&root.join("recovery-vault-id"))? == Some(identity) {
        return Ok(());
    }
    Err(conflict("The recovery must use its original generation vault"))
}

fn vault_task_error(error: tokio::task::JoinError) -> Anomaly {
    Anomaly::fault("rtdb.crypt/key-vault", error.to_string())
}

#[derive(Clone)]
struct State {
    key: Option<DataKey>,
    custody: Custody,
}

impl State {
    fn writable(&self) -> Result<&DataKey> {
        if self.custody.deadline().is_some() {
            return Err(erased_under_view());
        }
        self.key.as_ref().ok_or_else(erased_under_view)
    }

    fn readable(&self, now: i64) -> Result<&DataKey> {
        if self
            .custody
            .deadline()
            .is_some_and(|deadline| now >= deadline)
        {
            return Err(erased_under_view());
        }
        self.key.as_ref().ok_or_else(erased_under_view)
    }

    fn require_retirement(&self, unreadable_by: i64) -> Result<()> {
        if self.key.is_none() { return Ok(()); }
        match self.custody {
            Custody::Recovery(RecoveryCustody::Held { .. }) =>
                Err(conflict("The staged recovery still holds this generation")),
            Custody::Recovery(RecoveryCustody::Abandoned { .. }) => Err(erased_under_view()),
            custody if custody.deadline().is_some_and(|existing| existing != unreadable_by) =>
                Err(conflict("Generation already has a retirement deadline")),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Custody {
    Unrestricted,
    Retiring(i64),
    Expired(i64),
    Recovery(RecoveryCustody),
}

#[derive(Clone, Copy, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum RecoveryCustody {
    Held {
        hold: RecoveryKeyHold,
    },
    Released {
        hold: RecoveryKeyHold,
        unreadable_by: Option<i64>,
    },
    Abandoned {
        hold: RecoveryKeyHold,
    },
}

impl Custody {
    fn deadline(self) -> Option<i64> {
        match self {
            Self::Retiring(unreadable_by) | Self::Expired(unreadable_by) => Some(unreadable_by),
            Self::Recovery(RecoveryCustody::Released { unreadable_by, .. }) => unreadable_by,
            _ => None,
        }
    }
}

struct Slot {
    path: PathBuf,
    root: Arc<Path>,
}

impl Slot {
    fn new(root: Arc<Path>, generation: Generation) -> Self {
        let path = root.join(format!(
            "{}-{:016x}.key",
            generation.database.simple(),
            generation.number
        ));
        Self { path, root }
    }

    fn lock(&self) -> Result<File> {
        let lock = OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(self.path.with_extension("lock")).map_err(io_error)?;
        lock.lock().map_err(io_error)?;
        Ok(lock)
    }

    fn require_provisioned(&self, generation: Generation) -> Result<()> {
        let State { key, custody } = self.read()?.ok_or_else(invalid_slot)?;
        let valid_hold =
            |hold: RecoveryKeyHold| hold.generation == generation && validate_hold(hold).is_ok();
        let valid = match custody {
            Custody::Unrestricted => key.is_some(),
            Custody::Retiring(_) => true,
            Custody::Expired(_) => key.is_none() && self.read_custody()? == Custody::Unrestricted,
            Custody::Recovery(RecoveryCustody::Held { hold }) => key.is_some() && valid_hold(hold),
            Custody::Recovery(RecoveryCustody::Released {
                hold,
                unreadable_by,
            }) => (key.is_some() || unreadable_by.is_some()) && valid_hold(hold),
            Custody::Recovery(RecoveryCustody::Abandoned { hold }) => {
                valid_hold(hold)
                    && match self.read_custody()? {
                        Custody::Unrestricted => true,
                        Custody::Recovery(
                            RecoveryCustody::Held { hold: prior }
                            | RecoveryCustody::Released { hold: prior, .. },
                        ) => prior == hold,
                        _ => false,
                    }
            }
        };
        valid.then_some(()).ok_or_else(invalid_slot)
    }

    fn read(&self) -> Result<Option<State>> {
        let file = match File::open(&self.path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(io_error(error)),
        };
        let mut bytes = Zeroizing::new(Vec::with_capacity(34));
        file.take(1025).read_to_end(&mut bytes).map_err(io_error)?;
        let key = match bytes.as_slice() {
            [0, key @ ..] if key.len() == 32 => {
                Some(DataKey::new(key.try_into().map_err(|_| invalid_slot())?))
            }
            [2] => None,
            [4, deadline @ ..] if deadline.len() == 8 => {
                let deadline = i64::from_be_bytes(deadline.try_into().map_err(|_| invalid_slot())?);
                return Ok(Some(State { key: None, custody: Custody::Expired(deadline) }));
            }
            [3, encoded @ ..] if encoded.len() < 1024 => {
                let hold = serde_json::from_slice(encoded).map_err(|_| invalid_slot())?;
                validate_hold(hold).map_err(|_| invalid_slot())?;
                return Ok(Some(State { key: None, custody: Custody::Recovery(RecoveryCustody::Abandoned { hold }) }));
            }
            _ => return Err(invalid_slot()),
        };
        Ok(Some(State {
            key,
            custody: self.read_custody()?,
        }))
    }

    fn read_custody(&self) -> Result<Custody> {
        let path = self.path.with_extension("retirement");
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Custody::Unrestricted);
            }
            Err(error) => return Err(io_error(error)),
        };
        let mut bytes = Vec::new();
        file.take(1025).read_to_end(&mut bytes).map_err(io_error)?;
        if let Ok(deadline) = bytes.as_slice().try_into() {
            return Ok(Custody::Retiring(i64::from_be_bytes(deadline)));
        }
        if bytes.len() > 1024 {
            return Err(invalid_slot());
        }
        match serde_json::from_slice(&bytes).map_err(|_| invalid_slot())? {
            RecoveryCustody::Abandoned { .. } => Err(invalid_slot()),
            custody => Ok(Custody::Recovery(custody)),
        }
    }

    fn write_retirement(&self, deadline: i64) -> Result<()> {
        self.write(
            &self.path.with_extension("retirement"),
            &deadline.to_be_bytes(),
        )
    }

    fn write_recovery_custody(&self, custody: RecoveryCustody) -> Result<()> {
        let bytes = serde_json::to_vec(&custody).map_err(|_| invalid_slot())?;
        self.write(&self.path.with_extension("retirement"), &bytes)
    }

    fn write_expired(&self, deadline: i64) -> Result<()> {
        let mut bytes = [4; 9];
        bytes[1..].copy_from_slice(&deadline.to_be_bytes());
        self.write(&self.path, &bytes)
    }

    fn write_key(&self, key: &DataKey) -> Result<()> {
        let mut bytes = Zeroizing::new([0; 33]);
        bytes[1..].copy_from_slice(key.as_ref());
        self.write(&self.path, bytes.as_ref())
    }

    fn write_abandoned(&self, hold: RecoveryKeyHold) -> Result<()> {
        let mut bytes = vec![3];
        serde_json::to_writer(&mut bytes, &hold).map_err(|_| invalid_slot())?;
        self.write(&self.path, &bytes)
    }

    fn write(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        let mut file = tempfile::NamedTempFile::new_in(&self.root).map_err(io_error)?;
        file.write_all(bytes).map_err(io_error)?;
        file.as_file().sync_all().map_err(io_error)?;
        file.persist(path).map_err(|error| io_error(error.error))?;
        self.sync()
    }

    fn sync(&self) -> Result<()> {
        File::open(&self.root)
            .and_then(|root| root.sync_all())
            .map_err(io_error)
    }
}

#[async_trait]
impl Kms for FileKms {
    fn protects_replay_keys(&self) -> bool { self.replicas.is_some() }

    fn supports_durable_generation_retirement(&self) -> bool {
        true
    }

    async fn generation_destroyed(&self, generation: Generation) -> Result<bool> {
        if let Some(replicas) = &self.replicas {
            let replicas = replicas.clone();
            return tokio::task::spawn_blocking(move || replicas.destroyed(generation)).await.map_err(vault_task_error)?;
        }
        self.access(generation, |_, state, _| {
            Ok(state.is_some_and(|state| state.key.is_none()))
        })
        .await
    }

    async fn create(&self, generation: Generation) -> Result<()> {
        self.update(generation, |slot, state, _| match state {
            None => slot.write_key(&aead::random_key()?),
            Some(state) => state.writable().map(|_| ()),
        })
        .await
    }

    async fn wrap(&self, generation: Generation, key: &DataKey, context: &[u8]) -> Result<Vec<u8>> {
        let key = key.clone();
        let context = context.to_vec();
        self.access(generation, move |_, state, _| {
            let state = state.ok_or_else(unknown_generation)?;
            aead::seal(state.writable()?, &context, key.as_ref())
        })
        .await
    }

    async fn unwrap(
        &self,
        generation: Generation,
        wrapped: &[u8],
        context: &[u8],
    ) -> Result<DataKey> {
        Ok(self.unwrap_with_retirement(generation, wrapped, context).await?.data_key)
    }

    async fn unwrap_with_retirement(&self, generation: Generation, wrapped: &[u8], context: &[u8]) -> Result<UnwrappedKey> {
        let wrapped = wrapped.to_vec();
        let context = context.to_vec();
        self.access(generation, move |_, state, now| {
            let state = state.ok_or_else(unknown_generation)?;
            let plaintext = aead::open(state.readable(now)?, &context, &wrapped)?;
            let data_key = DataKey::new(plaintext.as_slice().try_into().map_err(|_| invalid_slot())?);
            Ok(UnwrappedKey { data_key, unreadable_by: state.custody.deadline() })
        })
        .await
    }

    async fn retire(&self, generation: Generation, unreadable_by: i64) -> Result<()> {
        self.update(generation, move |slot, state, _| {
            let state = state.ok_or_else(unknown_generation)?;
            state.require_retirement(unreadable_by)?;
            if state.key.is_none() {
                return Ok(());
            }
            match state.custody {
                Custody::Unrestricted => slot.write_retirement(unreadable_by),
                Custody::Recovery(RecoveryCustody::Released {
                    hold,
                    unreadable_by: None,
                }) => slot.write_recovery_custody(RecoveryCustody::Released {
                    hold,
                    unreadable_by: Some(unreadable_by),
                }),
                _ => slot.sync(),
            }
        })
        .await
    }

    async fn check_readable(&self, generation: Generation) -> Result<()> {
        self.access(generation, |_, state, now| {
            state
                .ok_or_else(unknown_generation)?
                .readable(now)
                .map(|_| ())
        })
        .await
    }

    async fn destroy(&self, generation: Generation) -> Result<()> {
        self.update(generation, |slot, state, now| {
            let state = state.ok_or_else(unknown_generation)?;
            if state.key.is_none() {
                return Ok(());
            }
            if state
                .custody
                .deadline()
                .is_some_and(|deadline| now >= deadline)
            {
                return slot.write(&slot.path, &[2]);
            }
            Err(conflict(
                "Key custody must remain through the retirement deadline",
            ))
        })
        .await
    }

    async fn destroy_expired(&self, generation: Generation, unreadable_by: i64) -> Result<()> {
        self.update(generation, move |slot, state, now| {
            let state = state.ok_or_else(unknown_generation)?;
            if state.key.is_none() { return Ok(()); }
            if state.custody != Custody::Unrestricted || now < unreadable_by {
                return Err(conflict("Key custody must remain through the retirement deadline"));
            }
            slot.write_expired(unreadable_by)
        }).await
    }

    async fn retain_recovery_key(&self, hold: RecoveryKeyHold) -> Result<()> {
        validate_hold(hold)?;
        self.update(hold.generation, move |slot, state, _| {
            let state = state.ok_or_else(unknown_generation)?;
            state.writable()?;
            match state.custody {
                Custody::Unrestricted => {
                    slot.write_recovery_custody(RecoveryCustody::Held { hold })
                }
                Custody::Recovery(RecoveryCustody::Held { hold: existing }) if existing == hold => {
                    slot.sync()
                }
                _ => Err(conflict(
                    "This generation already has a different recovery custody decision",
                )),
            }
        })
        .await
    }

    async fn require_recovery_key(&self, hold: RecoveryKeyHold) -> Result<()> {
        validate_hold(hold)?;
        self.access(hold.generation, move |slot, state, _| {
            let state = state.ok_or_else(unknown_generation)?;
            state.writable()?;
            match state.custody {
                Custody::Recovery(RecoveryCustody::Held { hold: existing }) if existing == hold => {
                    slot.sync()
                }
                _ => Err(conflict(
                    "This generation has no matching active recovery hold",
                )),
            }
        })
        .await
    }

    async fn release_recovery_key(&self, hold: RecoveryKeyHold) -> Result<()> {
        validate_hold(hold)?;
        self.update(hold.generation, move |slot, state, _| {
            let state = state.ok_or_else(unknown_generation)?;
            match state.custody {
                Custody::Recovery(RecoveryCustody::Held { hold: existing }) if existing == hold => {
                    slot.write_recovery_custody(RecoveryCustody::Released {
                        hold,
                        unreadable_by: None,
                    })
                }
                Custody::Recovery(RecoveryCustody::Released { hold: existing, .. })
                | Custody::Recovery(RecoveryCustody::Abandoned { hold: existing })
                    if existing == hold =>
                {
                    slot.sync()
                }
                _ => Err(conflict(
                    "This generation has no matching recovery hold to release",
                )),
            }
        })
        .await
    }
}

fn validate_hold(hold: RecoveryKeyHold) -> Result<()> {
    if hold.authority.is_nil()
        || hold.authority_sha256 == [0; 32]
        || hold.operation.is_nil()
        || hold.generation.database.is_nil()
        || hold.installation_sha256 == [0; 32]
    {
        return Err(Anomaly::incorrect(
            "rtdb.crypt/recovery-key-hold",
            "Invalid recovery key hold identity",
        ));
    }
    Ok(())
}

fn invalid_vault() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.crypt/key-vault",
        "The key vault must be a private directory",
    )
}

fn io_error(error: io::Error) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.crypt/key-vault-io",
        error.to_string(),
    )
}

fn invalid_slot() -> Anomaly {
    Anomaly::fault(
        "rtdb.crypt/key-vault-slot",
        "Invalid key generation metadata",
    )
}

fn unknown_generation() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.crypt/unknown-generation",
        "Key custody is unavailable for the requested generation",
    )
}

fn conflict(message: &str) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb.crypt/key-retirement",
        message,
    )
}
