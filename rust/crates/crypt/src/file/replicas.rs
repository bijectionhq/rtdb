use std::{fs::File, io::{self, Read}, path::{Path, PathBuf}, sync::Arc};

use ring::digest::{SHA256, digest};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::{Custody, FileKms, Generation, RecoveryCustody, Slot, State, conflict, invalid_vault, io_error, read_vault_identity};

pub(super) struct Vault {
    identity: Uuid,
    roots: [Arc<Path>; 3],
}

struct LockedSlot {
    slot: Slot,
    _lock: File,
    state: Option<State>,
}

impl Vault {
    pub(super) fn new(identity: Uuid, mut domains: [(Uuid, PathBuf); 3]) -> Result<Self> {
        domains.sort_by_key(|(domain, _)| *domain);
        let [(a, first), (b, second), (c, third)] = domains;
        if identity.is_nil() || a.is_nil() || a == b || b == c
            || first == second || first == third || second == third
            || [&first, &second, &third].iter().any(|root| !root.is_absolute())
        {
            return Err(invalid_vault());
        }
        Ok(Self { identity, roots: [first.into(), second.into(), third.into()] })
    }

    pub(super) fn primary(&self) -> Arc<Path> { self.roots[0].clone() }

    pub(super) async fn identity(self: &Arc<Self>) -> Result<Uuid> {
        let vault = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            vault.available(2)?;
            Ok(vault.identity)
        }).await.map_err(super::vault_task_error)?
    }

    pub(super) fn retirement_roots(&self, identity: Uuid) -> Result<Vec<Arc<Path>>> {
        if identity != self.identity { return Err(invalid_vault()); }
        self.available(3)
    }

    fn available(&self, minimum: usize) -> Result<Vec<Arc<Path>>> {
        let mut available = Vec::new();
        for root in &self.roots {
            let identity = match read_vault_identity(&root.join("recovery-vault-id")) {
                Err(error) if error.category == AnomalyCategory::Unavailable => continue,
                other => other?,
            };
            let Some(identity) = identity else { continue };
            if identity != self.identity { return Err(invalid_vault()); }
            let opened = FileKms::open(root, || 0)?;
            if available.contains(&opened.root) { return Err(invalid_vault()); }
            available.push(opened.root);
        }
        if available.len() < minimum { return Err(unavailable()); }
        Ok(available)
    }

    fn locked(&self, generation: Generation, minimum: usize) -> Result<Vec<LockedSlot>> {
        let mut locked = Vec::new();
        for root in self.available(minimum)? {
            let slot = Slot::new(root, generation);
            let lock = match slot.lock() {
                Err(error) if error.category == AnomalyCategory::Unavailable => continue,
                other => other?,
            };
            super::check_vault_identity(&slot.root, self.identity)?;
            let state = slot.read()?;
            locked.push(LockedSlot { slot, _lock: lock, state });
        }
        if locked.len() < minimum { return Err(unavailable()); }
        Ok(locked)
    }

    pub(super) fn access<T>(
        &self, generation: Generation, update: bool, now: &dyn Fn() -> i64,
        action: impl FnOnce(&Slot, Option<State>, i64) -> Result<T>,
    ) -> Result<T> {
        let slots = self.locked(generation, if update { 3 } else { 2 })?;
        let selected = select(&slots)?;
        let active = &slots[selected];
        if !update {
            if let Some(key) = active.state.as_ref().and_then(|state| state.key.as_ref()) {
                let expected = *digest(&SHA256, key.as_ref()).as_ref().first_chunk::<32>().expect("SHA-256");
                let mut published = false;
                for replica in &slots {
                    if let Some(proof) = read_publication(&replica.slot)? {
                        if proof != expected { return Err(inconsistent()); }
                        published = true;
                    }
                }
                if !published { return Err(unavailable()); }
            }
            return action(&active.slot, active.state.clone(), now());
        }

        let result = action(&active.slot, active.state.clone(), now())?;
        if let Some(state) = active.slot.read()? {
            for replica in &slots {
                if !std::ptr::eq(replica, active) {
                    persist(replica, &state)?;
                }
            }
            // A publication marker is written only after every vault durably owns the same key.
            if let Some(key) = &state.key {
                let proof = digest(&SHA256, key.as_ref());
                for replica in &slots {
                    match read_publication(&replica.slot)? {
                        Some(prior) if prior.as_slice() == proof.as_ref() => (),
                        Some(_) => return Err(inconsistent()),
                        None => replica.slot.write(&replica.slot.path.with_extension("replicated"), proof.as_ref())?,
                    }
                }
            }
        }
        Ok(result)
    }

    pub(super) fn destroyed(&self, generation: Generation) -> Result<bool> {
        Ok(self.locked(generation, 3)?.iter().all(|replica| replica.state.as_ref().is_some_and(|state| state.key.is_none())))
    }
}

fn select(slots: &[LockedSlot]) -> Result<usize> {
    let mut selected = 0;
    for (index, replica) in slots.iter().enumerate().skip(1) {
        let current = slots[selected].state.as_ref();
        let candidate = replica.state.as_ref();
        if advances(current, candidate) { selected = index; }
        else if !advances(candidate, current) { return Err(inconsistent()); }
    }
    if slots.iter().all(|replica| advances(replica.state.as_ref(), slots[selected].state.as_ref())) {
        return Ok(selected);
    }
    Err(inconsistent())
}

fn advances(prior: Option<&State>, next: Option<&State>) -> bool {
    use Custody::{Recovery, Unrestricted};
    use RecoveryCustody::{Abandoned, Held, Released};
    let Some(prior) = prior else { return true };
    let Some(next) = next else { return false };
    match (prior.key.as_ref(), next.key.as_ref()) {
        (Some(a), Some(b)) if a.as_ref() != b.as_ref() => return false,
        (None, Some(_)) => return false,
        _ => (),
    }
    match (prior.custody, next.custody) {
        (a, b) if a == b => true,
        (Unrestricted, _) => true,
        (Recovery(Held { hold: a }), Recovery(Released { hold: b, .. } | Abandoned { hold: b })) => a == b,
        (Recovery(Released { hold: a, unreadable_by: None }), Recovery(Released { hold: b, .. })) => a == b,
        (Recovery(Released { hold: a, .. }), Recovery(Abandoned { hold: b })) => a == b,
        _ => false,
    }
}

fn persist(replica: &LockedSlot, state: &State) -> Result<()> {
    let slot = &replica.slot;
    let previous = replica.state.as_ref();
    if !advances(previous, Some(state)) { return Err(inconsistent()); }
    if let Custody::Recovery(RecoveryCustody::Abandoned { hold }) = state.custody {
        return slot.write_abandoned(hold);
    }
    if previous.map(|state| state.custody) != Some(state.custody) {
        match state.custody {
            Custody::Unrestricted => (),
            Custody::Retiring(deadline) => slot.write_retirement(deadline)?,
            Custody::Expired(deadline) => return slot.write_expired(deadline),
            Custody::Recovery(custody) => slot.write_recovery_custody(custody)?,
        }
    }
    match (&state.key, previous) {
        (Some(key), None) => slot.write_key(key),
        (None, previous) if previous.is_none_or(|previous| previous.key.is_some()) => slot.write(&slot.path, &[2]),
        _ => slot.sync(),
    }
}

fn read_publication(slot: &Slot) -> Result<Option<[u8; 32]>> {
    let file = match File::open(slot.path.with_extension("replicated")) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        other => other.map_err(io_error)?,
    };
    let mut bytes = Vec::with_capacity(33);
    file.take(33).read_to_end(&mut bytes).map_err(io_error)?;
    bytes.try_into().map(Some).map_err(|_| inconsistent())
}

fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.crypt/vault-replicas", "The key vault has insufficient available replicas")
}

fn inconsistent() -> Anomaly {
    conflict("The replicas disagree on immutable key custody")
}

#[cfg(test)]
mod tests {
    use std::{fs, sync::atomic::{AtomicI64, Ordering}};

    use crate::{DataKey, Kms};

    use super::*;

    async fn commissioned(root: &Path) -> (Uuid, [(Uuid, PathBuf); 3]) {
        let identity = Uuid::new_v4();
        let domains = std::array::from_fn(|index| (Uuid::from_u128(index as u128 + 1), root.join(format!("pool-{index}"))));
        for (_, path) in &domains {
            FileKms::create_directory(path).unwrap();
            FileKms::open(path, || 0).unwrap().enroll_vault_replica(identity).await.unwrap();
        }
        (identity, domains)
    }

    #[tokio::test]
    async fn a_cold_vault_can_unwrap_after_losing_each_pool() {
        let directory = tempfile::tempdir().unwrap();
        let (identity, domains) = commissioned(directory.path()).await;
        let generation = Generation { database: Uuid::new_v4(), number: 1 };
        let data = DataKey::new([42; 32]);
        let provisioner = FileKms::open_replicated(identity, domains.clone(), || 0).unwrap();
        provisioner.create(generation).await.unwrap();
        let wrapped = provisioner.wrap(generation, &data, b"checkpoint").await.unwrap();
        drop(provisioner);

        let isolated = directory.path().join("isolated");
        for (_, path) in &domains {
            fs::rename(path, &isolated).unwrap();
            let cold = FileKms::open_replicated(identity, domains.clone(), || 0).unwrap();
            assert_eq!(cold.recovery_vault_identity().await.unwrap(), identity);
            let recovered = cold.unwrap(generation, &wrapped, b"checkpoint").await.unwrap();
            assert_eq!(recovered.as_ref(), data.as_ref());
            assert!(cold.create(Generation { number: 2, ..generation }).await.is_err());
            fs::rename(&isolated, path).unwrap();
        }
    }

    #[tokio::test]
    async fn an_expired_generation_tombstone_repairs_without_conflicting_with_terminal_retirement() {
        let directory = tempfile::tempdir().unwrap();
        let (identity, domains) = commissioned(directory.path()).await;
        let now = Arc::new(AtomicI64::new(9));
        let clock = now.clone();
        let vault = FileKms::open_replicated(identity, domains.clone(), move || clock.load(Ordering::Relaxed)).unwrap();
        let generation = Generation { database: Uuid::new_v4(), number: 0 };
        let data = DataKey::new([42; 32]);
        vault.create(generation).await.unwrap();
        let wrapped = vault.wrap(generation, &data, b"cursor").await.unwrap();

        assert!(vault.destroy_expired(generation, 10).await.is_err());
        vault.unwrap(generation, &wrapped, b"cursor").await.unwrap();
        vault.require_generation_retirement(identity, &[generation], 0).await.unwrap();
        now.store(10, Ordering::Relaxed);
        let first = FileKms::open(&domains[0].1, || 10).unwrap();
        first.destroy_expired(generation, 10).await.unwrap();
        assert!(!vault.generation_destroyed(generation).await.unwrap());
        assert_eq!(vault.provisioned_generations(identity, generation.database).await.unwrap(), [generation]);
        assert!(vault.unwrap(generation, &wrapped, b"cursor").await.is_err());
        vault.require_generation_retirement(identity, &[generation], 0).await.unwrap();
        vault.destroy_expired(generation, 10).await.unwrap();
        vault.destroy_expired(generation, 10).await.unwrap();
        assert!(vault.generation_destroyed(generation).await.unwrap());
        assert_eq!(vault.provisioned_generations(identity, generation.database).await.unwrap(), [generation]);
        vault.require_generation_retirement(identity, &[generation], 0).await.unwrap();
        vault.retire(generation, 0).await.unwrap();
        vault.destroy(generation).await.unwrap();
        assert!(vault.create(generation).await.is_err());

        let already_retiring = Generation { number: 2, ..generation };
        vault.create(already_retiring).await.unwrap();
        vault.retire(already_retiring, 0).await.unwrap();
        assert!(vault.destroy_expired(already_retiring, 10).await.is_err());
        vault.destroy(already_retiring).await.unwrap();
    }

    #[tokio::test]
    async fn an_interrupted_retirement_cannot_be_masked_by_an_old_copy() {
        let directory = tempfile::tempdir().unwrap();
        let (identity, domains) = commissioned(directory.path()).await;
        let now = Arc::new(AtomicI64::new(0));
        let clock = now.clone();
        let vault = FileKms::open_replicated(identity, domains.clone(), move || clock.load(Ordering::Relaxed)).unwrap();
        let generation = Generation { database: Uuid::new_v4(), number: 1 };
        let data = DataKey::new([42; 32]);
        let uncommitted = FileKms::open(&domains[0].1, || 0).unwrap();
        uncommitted.create(generation).await.unwrap();
        assert!(vault.wrap(generation, &data, b"checkpoint").await.is_err());
        vault.create(generation).await.unwrap();
        let wrapped = vault.wrap(generation, &data, b"checkpoint").await.unwrap();

        uncommitted.retire(generation, 10).await.unwrap();
        let isolated = directory.path().join("isolated");
        fs::rename(&domains[2].1, &isolated).unwrap();
        assert!(vault.wrap(generation, &data, b"checkpoint").await.is_err());
        assert!(vault.unwrap(generation, &wrapped, b"checkpoint").await.is_ok());
        now.store(10, Ordering::Relaxed);
        assert!(vault.unwrap(generation, &wrapped, b"checkpoint").await.is_err());
        assert!(vault.destroy(generation).await.is_err());
        fs::rename(&isolated, &domains[2].1).unwrap();

        vault.retire(generation, 10).await.unwrap();
        vault.destroy(generation).await.unwrap();
        assert!(vault.generation_destroyed(generation).await.unwrap());
        for (_, path) in &domains {
            assert!(FileKms::open(path, || 10).unwrap().generation_destroyed(generation).await.unwrap());
        }
        assert!(vault.create(generation).await.is_err());
    }
}
