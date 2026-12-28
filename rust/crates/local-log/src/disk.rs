//! Fault controls for the log's portion of a simulated machine.
use std::{io, sync::Arc};
use bijection_effects::Entropy;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskFaults {
    pub failed_write: u32,
    pub partial_write: u32,
    pub failed_sync: u32,
    pub power_loss: u32,
    pub failed_read: u32,
    pub misdirected: u32,
    pub torn_by_crash: u32,
    pub reordered_by_crash: u32,
}

impl DiskFaults {
    pub const NONE: Self = Self {
        failed_write: 0, partial_write: 0, failed_sync: 0, power_loss: 0, failed_read: 0,
        misdirected: 0, torn_by_crash: 0, reordered_by_crash: 0,
    };

    fn settings(self) -> logkeeper_local::DiskFaults {
        let Self {
            failed_write, partial_write, failed_sync, power_loss, failed_read, misdirected, torn_by_crash, reordered_by_crash,
        } = self;
        logkeeper_local::DiskFaults {
            failed_write, partial_write, failed_sync, power_loss, failed_read, misdirected, torn_by_crash, reordered_by_crash,
        }
    }
}

pub struct LogDisk(pub(crate) Arc<logkeeper_local::FaultDisk>);

impl LogDisk {
    pub fn new(seed: u64, faults: DiskFaults) -> Self {
        Self(Arc::new(logkeeper_local::FaultDisk::new(seed, faults.settings())))
    }
    pub fn set_faults(&self, faults: DiskFaults) { self.0.set_faults(faults.settings()); }
    pub fn set_capacity(&self, bytes: Option<u64>) { self.0.set_capacity(bytes); }
    pub fn lost_power(&self) -> bool { self.0.lost_power() }
    pub fn crash(&self) { self.0.crash(); }
    pub fn finds(&self, bytes: &[u8]) -> bool { self.0.finds(bytes) }
    pub fn draw(&self) -> io::Result<u32> {
        let mut bytes = [0; 4];
        self.0.fill_bytes(&mut bytes).map_err(|_| io::ErrorKind::Other)?;
        Ok(u32::from_le_bytes(bytes))
    }
}
