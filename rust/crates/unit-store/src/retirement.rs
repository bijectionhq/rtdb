//! Physical object retirement for pass D's collector (Pass L §3.1, invariant 9).
//!
//! [`ObjectRetirement`] wraps the provider's [`RetirementHandle`], and it is the only way collection deletes a unit, an
//! immutable object or a register. A role that holds none (a writer, a compaction worker) cannot retire an object.

use crate::unit_store::UnitStore;
use std::sync::Arc;

use rtdb_blob::{EraseOutcome, RetirementHandle, key::ObjectKey};
use rtdb_value::error::{Anomaly, Code, Kind, Result, UnavailableKind};

use crate::unit_name::{FamilySpace, KeyFamily};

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
        let outcome = match family.space() {
            FamilySpace::Unit => self.0.erase_unit(key).await?,
            FamilySpace::Immutable => self.0.erase_immutable(key).await?,
            FamilySpace::Register => self.0.erase_register(key).await?,
        };
        match outcome {
            EraseOutcome::Settled => Ok(store.forget(key).await?),
            EraseOutcome::Held { until } => Err(Anomaly::from_code(
                OBJECT_HELD,
                format!("Object {key} is held until {until:?} and cannot be deleted yet"),
            )),
        }
    }
}
