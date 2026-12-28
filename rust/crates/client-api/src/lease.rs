//! A holder chooses a fresh name before placing a pin. Only that holder renews or releases it.
use std::sync::Arc;

use async_trait::async_trait;

use crate::{Anomaly, Cut, DatabaseId, Timestamp, Version, invalid};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PinClass { Read, Durable }

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Pin {
    /// Unique for the lifetime of this principal on this database, including cancelled placements.
    pub id: u64,
    pub after: Version,
    pub until: Timestamp,
    pub class: PinClass,
}

/// The authority and the executor captured before enrollment. Drop may run on another thread.
#[async_trait]
pub trait PinStore: Send + Sync {
    fn database(&self) -> DatabaseId;
    fn fresh_id(&self) -> Result<u64, Anomaly>;
    async fn place(&self, pin: Pin) -> Result<Cut, Anomaly>;
    async fn release(&self, id: u64) -> Result<(), Anomaly>;
    fn release_on_drop(self: Arc<Self>, id: u64);
}

enum Cleanup {
    Placement,
    Recorded,
    InFlight,
    Released,
}

/// An exclusive hold on a historical cut. Use explicit release to observe its result.
/// If cleanup cannot run or the release fails, witnessed expiry still bounds the hold.
#[must_use]
pub struct PinLease {
    store: Arc<dyn PinStore>,
    pin: Pin,
    cleanup: Cleanup,
}

impl PinLease {
    pub(crate) async fn acquire(store: Arc<dyn PinStore>, pin: Pin) -> Result<Self, Anomaly> {
        let lease = Self { store, pin, cleanup: Cleanup::Placement };
        lease.store.place(pin).await?;
        Ok(lease)
    }

    /// The record already owns the pin. Only a committed removal authorizes its release.
    pub fn recorded(store: Arc<dyn PinStore>, pin: Pin) -> Self {
        Self { store, pin, cleanup: Cleanup::Recorded }
    }

    pub fn pin(&self) -> Pin { self.pin }

    pub async fn renew(&mut self, until: Timestamp) -> Result<Cut, Anomaly> {
        if until <= self.pin.until { return Err(invalid("Renewal must extend the pin")); }
        let next = Pin { until, ..self.pin };
        let recorded = self.store.place(next).await?;
        self.pin = next;
        Ok(recorded)
    }

    pub async fn release(mut self) -> Result<(), Anomaly> {
        self.cleanup = Cleanup::Placement;
        self.store.release(self.pin.id).await?;
        self.cleanup = Cleanup::Released;
        Ok(())
    }

    pub(crate) fn database(&self) -> DatabaseId { self.store.database() }

    /// Cancellation after handoff leaves both kinds of pin in storage.
    pub(crate) fn hand_off(&mut self) {
        if matches!(self.cleanup, Cleanup::Placement) { self.cleanup = Cleanup::InFlight; }
    }

    pub(crate) fn settle(&mut self, applied: bool) {
        if matches!((&self.cleanup, applied), (Cleanup::Recorded, true) | (Cleanup::InFlight, false)) {
            self.cleanup = Cleanup::Placement;
        }
    }
}

impl Drop for PinLease {
    fn drop(&mut self) {
        if matches!(self.cleanup, Cleanup::Placement) { Arc::clone(&self.store).release_on_drop(self.pin.id); }
    }
}
