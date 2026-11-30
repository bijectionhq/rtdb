use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

/// The lifetime gate shared by one owned writer's client and ordinary
/// placement operations. An orderly release uses the already-owned writer.
#[derive(Default)]
pub struct WriterWorkGate {
    closed: AtomicBool,
    admitted: Arc<RwLock<()>>,
}

impl WriterWorkGate {
    pub fn enter(&self) -> Result<OwnedRwLockReadGuard<()>> {
        let admitted = self
            .admitted
            .clone()
            .try_read_owned()
            .map_err(|_| closed())?;
        if self.is_closed() {
            return Err(closed());
        }
        Ok(admitted)
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub async fn wait_drained(&self) {
        drop(self.admitted.write().await);
    }
}

fn closed() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.multi/owned-writer-closing",
        "The exact writer is closing to new work",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn owned_writer_gate_closes_and_drains_without_reopening() {
        let gate = WriterWorkGate::default();
        let first = gate.enter().unwrap();
        let nested = gate.enter().unwrap();
        gate.close();
        assert!(gate.enter().is_err());
        assert!(gate.admitted.try_write().is_err());
        drop(nested);
        assert!(gate.admitted.try_write().is_err());
        drop(first);
        gate.wait_drained().await;
        assert!(gate.enter().is_err());
    }
}
