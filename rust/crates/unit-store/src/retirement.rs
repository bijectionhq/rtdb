//! Physical object retirement for pass D's collector (Pass L §3.1, invariant 9).
//!
//! [`ObjectRetirement`] wraps the provider's [`RetirementHandle`], and it is the only way collection deletes a unit, an
//! immutable object or a register. A role that holds none (a writer, a compaction worker) cannot retire an object.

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
        store.forget(key).await?;
        let family = KeyFamily::of(key)?;
        store.retire_recovery_copy(key, family).await?;
        self.erase(key, family).await?;
        Ok(store.forget(key).await?)
    }

    /// Physically retires the lease `key` (a record in ephemeral custody) through the provider's [`RetirementHandle`]. A
    /// lease is never cached nor shipped to recovery, so nothing else holds a copy; the erase itself is durable, so a
    /// retired lease never reappears. A key in durable custody is refused: it is retired with its store.
    pub async fn retire_lease(&self, _custody: &EphemeralCustody, key: &ObjectKey) -> Result<()> {
        let family = KeyFamily::of(key)?;
        if family.custody() != Custody::Ephemeral { return Err(rtdb_blob::error::Error::InvalidKey(key.to_string()).into()); }
        self.erase(key, family).await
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
