use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use rtdb_value::error::{Anomaly, RouteRefusal};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

/// Held by an admitted request until it finishes; keeps [`WriterWorkGate::wait_drained`] waiting.
pub struct WritePermit(OwnedRwLockReadGuard<()>);

impl WritePermit {
    pub fn into_guard(self) -> OwnedRwLockReadGuard<()> {
        self.0
    }
}

/// Immediate non-blocking answer from [`WriterWorkGate::enter`].
pub enum GateEntry {
    Admitted(WritePermit),
    Closing,
}

#[derive(Default)]
pub struct WriterWorkGate {
    closed: AtomicBool,
    admitted: Arc<RwLock<()>>,
}

impl WriterWorkGate {
    pub(super) fn enter(&self) -> GateEntry {
        let Ok(admitted) = self.admitted.clone().try_read_owned() else {
            return GateEntry::Closing;
        };
        if self.is_closed() {
            return GateEntry::Closing;
        }
        GateEntry::Admitted(WritePermit(admitted))
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn wait_drained(&self) {
        drop(self.admitted.write().await);
    }
}

pub(super) fn closing_anomaly() -> Anomaly {
    Anomaly::route(
        RouteRefusal::WriterClosing,
        "The exact writer is closing to new work",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn owned_writer_gate_closes_and_drains_without_reopening() {
        let gate = WriterWorkGate::default();
        let GateEntry::Admitted(first) = gate.enter() else {
            panic!("gate should admit while open");
        };
        let GateEntry::Admitted(nested) = gate.enter() else {
            panic!("gate should admit concurrent work while open");
        };
        gate.close();
        assert!(matches!(gate.enter(), GateEntry::Closing));
        assert!(gate.admitted.try_write().is_err());
        drop(nested);
        assert!(gate.admitted.try_write().is_err());
        drop(first);
        gate.wait_drained().await;
        assert!(matches!(gate.enter(), GateEntry::Closing));
    }
}
