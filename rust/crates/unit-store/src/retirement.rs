//! Physical object retirement routing for pass D's collector (Pass L §3.1, invariant 9).
//!
//! Writers never hold a [`RetirementHandle`]; only the collector does, wrapped here so collection
//! deletes units, immutable objects, and registers through the provider's retirement handle on
//! cloud deployments and through [`delete_missing_ok`] on local/memory stores.

use crate::unit_store::UnitStore;
use std::sync::Arc;

use rtdb_blob::{EraseOutcome, RetirementHandle, key::ObjectKey};
use rtdb_value::error::{Anomaly, Code, Kind, Result, UnavailableKind};

use crate::{ObjectStore, ReservedReads as _, unit_name::{FamilySpace, KeyFamily}};

/// The error code returned when a provider refuses physical deletion because an object hold is still active.
pub const OBJECT_HELD: Code = Code::new("rtdb.storage/object-held", Kind::Unavailable(UnavailableKind::Unavailable));

/// How pass D's collector physically deletes a retired object key.
#[derive(Clone, Default)]
pub enum ObjectRetirement {
    /// Local filesystem or in-memory [`ObjectStore`]: deletes missing-ok directly.
    #[default]
    Store,
    /// Cloud provider leaf: routes every deletion by [`KeyFamily::space`] through the provider's
    /// [`RetirementHandle`], refusing active retention holds as `Unavailable`.
    Provider(Arc<RetirementHandle>),
}

impl ObjectRetirement {
    /// Physically retires `key`, routing through the provider's [`RetirementHandle`] when configured.
    ///
    /// This node's copy of `key` is dropped before and after the provider erases it, as a store's delete drops it.
    /// An object under an active provider hold (`EraseOutcome::Held`) is refused as `Unavailable`
    /// so the collector never counts it as deleted and retries on the next pass.
    pub async fn retire(&self, store: &UnitStore, key: &ObjectKey) -> Result<()> {
        match self {
            Self::Store => crate::passthrough::delete_missing_ok(store, key).await,
            Self::Provider(handle) => {
                store.forget(key).await?;
                let outcome = match KeyFamily::of(key)?.space() {
                    FamilySpace::Unit => handle.erase_unit(key).await?,
                    FamilySpace::Immutable => handle.erase_immutable(key).await?,
                    FamilySpace::Register => handle.erase_register(key).await?,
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
    }
}
