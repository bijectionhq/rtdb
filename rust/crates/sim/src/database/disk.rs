//! Count the public file operations made through LocalMemory.
use std::io;

use logkeeper_effects::{Entropy, EntropyFailed};
use rtdb_embedded::{DiskFaults, DiskSession, FaultDisk, KeeperDisk, SimDisk};
use parking_lot::Mutex;

use crate::trace::DiskActivity;

pub(super) struct ObservedDisk {
    pub inner: FaultDisk,
    counts: Mutex<DiskActivity>,
}

impl ObservedDisk {
    pub fn new(seed: u64) -> Self {
        Self { inner: FaultDisk::new(seed, DiskFaults::NONE), counts: Mutex::default() }
    }

    pub fn activity(&self) -> DiskActivity { *self.counts.lock() }

    fn observe<T>(&self, count: impl FnOnce(&mut DiskActivity), op: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
        let powered = !self.inner.lost_power();
        let result = op();
        let mut totals = self.counts.lock();
        count(&mut totals);
        totals.faults += u64::from(result.is_err());
        totals.power_losses += u64::from(powered && self.inner.lost_power());
        result
    }
}

impl Entropy for ObservedDisk {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), EntropyFailed> { self.inner.fill_bytes(dest) }
}

impl SimDisk for ObservedDisk {
    fn read(&self, namespace: &str, name: &str) -> io::Result<Option<Vec<u8>>> {
        self.observe(|c| c.reads += 1, || self.inner.read(namespace, name))
    }

    fn list(&self, namespace: &str, prefix: &str, after: Option<&str>, limit: usize) -> io::Result<Vec<String>> {
        self.observe(|c| c.reads += 1, || self.inner.list(namespace, prefix, after, limit))
    }

    fn stage(&self, namespace: &str, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.observe(|c| c.writes += 1, || self.inner.stage(namespace, name, bytes))
    }

    fn publish(&self, namespace: &str, name: &str) -> io::Result<()> {
        self.observe(|c| c.writes += 1, || self.inner.publish(namespace, name))
    }

    fn remove(&self, namespace: &str, name: &str) -> io::Result<()> {
        self.observe(|c| c.writes += 1, || self.inner.remove(namespace, name))
    }

    fn sync(&self, namespace: &str) -> io::Result<()> {
        self.observe(|c| c.syncs += 1, || self.inner.sync(namespace))
    }

    fn discard_staged(&self, namespace: &str) -> io::Result<()> {
        self.observe(|c| c.writes += 1, || self.inner.discard_staged(namespace))
    }

    fn try_lock(&self, namespace: &str) -> Option<DiskSession> { self.inner.try_lock(namespace) }
    fn is_held(&self, session: &DiskSession) -> bool { self.inner.is_held(session) }
    fn crash(&self) { self.inner.crash(); }
    fn lost_power(&self) -> bool { self.inner.lost_power() }
    fn finds(&self, bytes: &[u8]) -> bool { self.inner.finds(bytes) }
    fn keeper_disk(&self) -> &KeeperDisk { self.inner.keeper_disk() }
}
