//! Physical object retirement for pass D's collector (Pass L §3.1, invariant 9).
//!
//! [`ObjectRetirement`] wraps the provider's [`RetirementHandle`], and it is the only way collection deletes a unit, an
//! immutable object or a register. A role that holds none (a writer, a compaction worker) cannot retire an object.

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, ReplaceOutcome, Tag, error::{Error, Result as StorageResult}};
use sha2::{Digest, Sha256};

use crate::unit_store::UnitStore;
use std::sync::Arc;

use rtdb_blob::{EraseOutcome, RetirementHandle, key::ObjectKey};
use rtdb_value::error::{Anomaly, Code, Kind, Result, UnavailableKind};

use crate::{ephemeral::EphemeralCustody, unit_name::{Custody, FamilySpace, KeyFamily}};

/// The error code returned when a provider refuses physical deletion because an object hold is still active.
pub const OBJECT_HELD: Code = Code::new("rtdb.storage/object-held", Kind::Unavailable(UnavailableKind::Unavailable));

/// The collector's right to physically delete retired object keys: every deletion is routed by
/// [`KeyFamily::space`] through the provider's [`RetirementHandle`], refusing active retention holds as `Unavailable`.
#[derive(Clone)]
pub struct ObjectRetirement(Arc<RetirementHandle>);

impl ObjectRetirement {
    pub fn new(handle: Arc<RetirementHandle>) -> Self { Self(handle) }

    /// Physically retires `key` through the provider's [`RetirementHandle`].
    ///
    /// This node's copy of `key` is dropped before and after the provider erases it, as a store's delete drops it.
    /// An object under an active provider hold (`EraseOutcome::Held`) is refused as `Unavailable`
    /// so the collector never counts it as deleted and retries on the next pass.
    pub async fn retire(&self, store: &UnitStore, key: &ObjectKey) -> Result<()> {
        let family = KeyFamily::of(key)?;
        if family.custody() == Custody::Ephemeral {
            return self.retire_lease(&store.ephemeral_custody(), key).await;
        }
        if !self.0.covers_registers(store.admission_mount()) {
            return Err(Error::InvalidKey(key.to_string()).into());
        }
        if family.sealed() && !matches!(
            Admission::read(store, &admission_key(key)?).await?, Some((Admission::Closed, _))
        ) {
            return Err(Anomaly::from_code(OBJECT_HELD, format!("Unit {key} has no settled retirement reservation")));
        }
        store.forget(key).await?;
        store.retire_recovery_copy(key, family).await?;
        self.erase(key, family).await?;
        Ok(store.forget(key).await?)
    }

    /// Physically retires the lease `key` (a record in ephemeral custody) through the provider's [`RetirementHandle`]. A
    /// lease is never cached nor shipped to recovery, so nothing else holds a copy; the erase itself is durable, so a
    /// retired lease never reappears. A key in durable custody is refused: it is retired with its store.
    pub async fn retire_lease(&self, custody: &EphemeralCustody, key: &ObjectKey) -> Result<()> {
        let family = KeyFamily::of(key)?;
        if !custody.covered_by(&self.0) || family.custody() != Custody::Ephemeral { return Err(rtdb_blob::error::Error::InvalidKey(key.to_string()).into()); }
        self.erase(key, family).await?;
        // An all-versions scan can race a conditional fill between listing and deleting the marker.
        match custody.head_fresh(key).await {
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(()),
            Ok(_) => Err(Anomaly::from_code(OBJECT_HELD, format!("Lease {key} remains after retirement"))),
            Err(error) => Err(error.into()),
        }
    }

    /// Erases `key` in its family's space, refusing an active hold as `Unavailable`.
    async fn erase(&self, key: &ObjectKey, family: KeyFamily) -> Result<()> {
        let outcome = match family.space() {
            FamilySpace::Unit => self.0.erase_unit(key).await?,
            FamilySpace::Immutable => self.0.erase_immutable(key).await?,
            FamilySpace::Register => self.0.erase_register(key).await?,
            FamilySpace::Lease => self.0.erase_lease(key).await?,
        };
        match outcome {
            EraseOutcome::Settled => Ok(()),
            EraseOutcome::Held { until } => Err(Anomaly::from_code(
                OBJECT_HELD,
                format!("Object {key} is held until {until:?} and cannot be deleted yet"),
            )),
        }
    }
}

/// One register per physical name in the provider root, shared across databases,
/// root digests and retirement records. Never remove it, even after completion.
/// Changing the bytes on every admission also fences content-derived provider tags.
fn admission_key(object: &ObjectKey) -> StorageResult<ObjectKey> {
    let digest = Sha256::digest(object.as_str().as_bytes());
    ObjectKey::new(format!("collection/object-admission/{digest:x}"))
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
enum Admission {
    Open { revision: u64, sends: u64 },
    Closed,
}

impl Admission {
    fn encode(self, key: &ObjectKey) -> StorageResult<Bytes> {
        serde_json::to_vec(&self).map(Bytes::from).map_err(|_| Error::ConflictingObject(key.to_string()))
    }

    async fn read(store: &UnitStore, key: &ObjectKey) -> StorageResult<Option<(Self, Tag)>> {
        let Some((bytes, tag)) = store.get_tagged(key).await? else { return Ok(None); };
        let state = serde_json::from_slice(&bytes).map_err(|_| Error::ConflictingObject(key.to_string()))?;
        Ok(Some((state, tag)))
    }
}

/// The observation must precede the reach and claim probes. Closing a newer
/// revision would silently authorize deletion against obsolete evidence.
pub struct RetirementProbe {
    mount: rtdb_blob::RegisterSpace,
    object: ObjectKey,
    register: ObjectKey,
    observed: (Admission, Tag),
}

impl RetirementProbe {
    pub async fn begin(store: &UnitStore, object: &ObjectKey) -> StorageResult<Self> {
        if crate::page_view::PageView::parse(object)?.is_some() {
            return Err(Error::InvalidKey(object.to_string()));
        }
        let register = admission_key(object)?;
        let initial = Admission::Open { revision: 0, sends: 0 };
        let observed = match store.create(&register, initial.encode(&register)?).await? {
            CreateOutcome::Created(tag) => (initial, tag),
            CreateOutcome::Occupied => Admission::read(store, &register).await?
                .ok_or_else(|| Error::MissingObject(register.to_string()))?,
        };
        Ok(Self { mount: store.admission_mount().clone(), object: object.clone(), register, observed })
    }

    pub fn object(&self) -> &ObjectKey { &self.object }

    pub fn has_pending_send(&self) -> bool {
        matches!(self.observed.0, Admission::Open { sends, .. } if sends != 0)
    }

    pub async fn close(self, store: &UnitStore) -> StorageResult<bool> {
        let mount = store.admission_mount();
        if self.mount.namespace() != mount.namespace() || self.mount.prefix() != mount.prefix() {
            return Err(Error::InvalidKey(self.object.to_string()));
        }
        match self.observed {
            (Admission::Closed, _) => Ok(true),
            (Admission::Open { sends: 0, .. }, tag) => {
                let bytes = Admission::Closed.encode(&self.register)?;
                Ok(matches!(store.replace(&self.register, &tag, bytes).await?, ReplaceOutcome::Replaced(_)))
            }
            (Admission::Open { .. }, _) => Ok(false),
        }
    }
}

enum Change { Admit, Send, Answer }

/// One permit per physical create. Cancellation, process loss and unknown
/// replies leave the count outstanding. A later successful retry accounts
/// only for its own send, even when it found the expected bytes.
pub(crate) struct PendingCreate<'a> {
    store: &'a UnitStore,
    object: &'a ObjectKey,
}

impl PendingCreate<'_> {
    pub(crate) async fn answer(self) -> StorageResult<()> {
        self.store.change_admission(self.object, Change::Answer).await
    }
}

impl UnitStore {
    pub(crate) async fn begin_create<'a>(&'a self, object: &'a ObjectKey) -> StorageResult<PendingCreate<'a>> {
        self.change_admission(object, Change::Send).await?;
        Ok(PendingCreate { store: self, object })
    }

    /// Every admission, including the first, installs a positive revision.
    /// Readers of the pending hold and the caller race on this same name.
    pub async fn admit_object(&self, object: &ObjectKey) -> StorageResult<()> {
        self.change_admission(object, Change::Admit).await
    }

    async fn change_admission(&self, object: &ObjectKey, change: Change) -> StorageResult<()> {
        let key = admission_key(object)?;
        let conflict = || Error::ConflictingObject(object.to_string());
        let mut backoff = self.cas_backoff();
        loop {
            backoff.wait().await;
            let Some((state, tag)) = Admission::read(self, &key).await? else {
                let sends = match change {
                    Change::Admit => 0,
                    Change::Send => 1,
                    Change::Answer => return Err(conflict()),
                };
                let initial = Admission::Open { revision: 1, sends };
                if matches!(self.create(&key, initial.encode(&key)?).await?, CreateOutcome::Created(_)) {
                    return Ok(());
                }
                continue;
            };
            let Admission::Open { revision, sends } = state else { return Err(conflict()); };
            let sends = match change {
                Change::Admit => sends,
                Change::Send => sends.checked_add(1).ok_or_else(conflict)?,
                Change::Answer => sends.checked_sub(1).ok_or_else(conflict)?,
            };
            let next = Admission::Open { revision: revision.checked_add(1).ok_or_else(conflict)?, sends };
            if matches!(self.replace(&key, &tag, next.encode(&key)?).await?, ReplaceOutcome::Replaced(_)) {
                return Ok(());
            }
        }
    }

    pub(crate) async fn require_open_name(&self, object: &ObjectKey) -> StorageResult<()> {
        let key = admission_key(object)?;
        if let Some((Admission::Closed, _)) = Admission::read(self, &key).await? {
            return Err(Error::ConflictingObject(object.to_string()));
        }
        Ok(())
    }
}
