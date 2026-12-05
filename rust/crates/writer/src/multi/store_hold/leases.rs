use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, MutexGuard, Weak},
};

use rtdb_log::SignedTime;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, position::WireBasis as Basis};
use rtdb_types::store::hold::{StoreVersionHold, StoreVersionHoldKey, StoreWatchReceiver};
use rtdb_types::store_watch_drain::Proof;

pub(in crate::multi) const MAX_LEASE_MICROS: i64 = 3_600_000_000;
type LeaseId = [u8; 16];
type WatchKey = ([u8; 32], LeaseId, [u8; 16]);

#[derive(Clone, Copy)]
pub(super) struct WatchBinding {
    pub reader: [u8; 32],
    pub receipt: LeaseId,
    pub receiver: StoreWatchReceiver,
}

impl WatchBinding {
    fn key(self) -> WatchKey { (self.reader, self.receipt, self.receiver.session) }
}

#[derive(Clone, Copy)]
enum Kind {
    Receipt { reader: [u8; 32], change_history: bool },
    Turn(Option<WatchBinding>),
}

struct Lease {
    basis: Basis,
    floor: Timestamp,
    expires: Timestamp,
    kind: Kind,
}

struct RecoveryGrace {
    floor: Timestamp,
    until: Option<Timestamp>,
}

#[derive(Default)]
struct State {
    leases: BTreeMap<LeaseId, Lease>,
    by_expiry: BTreeSet<(Timestamp, LeaseId)>,
    by_floor: BTreeSet<(Timestamp, LeaseId)>,
    by_position: BTreeSet<(u64, LeaseId)>,
    watches: BTreeMap<WatchKey, BTreeSet<LeaseId>>,
    grace: Option<RecoveryGrace>,
}

impl State {
    fn insert(&mut self, lease: Lease) -> LeaseId {
        let id = loop {
            let id = *uuid::Uuid::new_v4().as_bytes();
            if !self.leases.contains_key(&id) { break id; }
        };
        self.by_expiry.insert((lease.expires, id));
        self.by_floor.insert((lease.floor, id));
        self.by_position.insert((lease.basis.position(), id));
        if let Kind::Turn(Some(watch)) = lease.kind {
            self.watches.entry(watch.key()).or_default().insert(id);
        }
        self.leases.insert(id, lease);
        id
    }

    fn remove(&mut self, id: LeaseId) {
        let Some(lease) = self.leases.remove(&id) else { return };
        self.by_expiry.remove(&(lease.expires, id));
        self.by_floor.remove(&(lease.floor, id));
        self.by_position.remove(&(lease.basis.position(), id));
        if let Kind::Turn(Some(watch)) = lease.kind {
            let key = watch.key();
            if let std::collections::btree_map::Entry::Occupied(mut entry) = self.watches.entry(key) {
                entry.get_mut().remove(&id);
                if entry.get().is_empty() { entry.remove(); }
            }
        }
    }

    fn receipt(&self, key: StoreVersionHoldKey, reader: [u8; 32]) -> Result<(StoreVersionHold, Timestamp)> {
        let lease = self.leases.get(&key.id).filter(|lease| lease.basis == key.basis).ok_or_else(hold_unavailable)?;
        match lease.kind {
            Kind::Receipt { reader: owner, change_history } if owner == reader =>
                Ok((StoreVersionHold { key, expires_at: lease.expires, change_history }, lease.floor)),
            _ => Err(hold_unavailable()),
        }
    }
}

pub(in crate::multi) fn hold_unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.store/hold-unavailable",
        "The Store Version hold is unavailable")
}

#[derive(Default)]
pub(in crate::multi) struct ReaderLeases(Arc<Mutex<State>>);

impl ReaderLeases {
    fn state(&self) -> MutexGuard<'_, State> { self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) }

    pub(in crate::multi) fn recover(&mut self, floor: Timestamp) {
        *self = Self::default();
        self.state().grace = Some(RecoveryGrace { floor, until: None });
    }

    pub(in crate::multi) fn needs_witness(&self) -> bool {
        let state = self.state();
        !state.leases.is_empty() || state.grace.is_some()
    }

    pub(in crate::multi) fn observe(&self, time: SignedTime) {
        let mut state = self.state();
        while let Some(&(expires, id)) = state.by_expiry.first() {
            if expires > time.lower { break; }
            state.remove(id);
        }
        if let Some(grace) = &mut state.grace {
            let until = *grace.until.get_or_insert_with(|| Timestamp(time.upper.0.saturating_add(MAX_LEASE_MICROS)));
            if time.lower >= until { state.grace = None; }
        }
    }

    pub(in crate::multi) fn horizon(&self, history: Timestamp) -> Timestamp {
        let state = self.state();
        let live = state.by_floor.first().map_or(history, |&(floor, _)| floor);
        state.grace.as_ref().map_or(live.min(history), |grace| grace.floor.min(live).min(history))
    }

    pub(in crate::multi) fn check_floor(&self, keep_from: u64) -> Result<()> {
        let state = self.state();
        if state.grace.is_some() || state.by_position.first().is_some_and(|&(position, _)| position < keep_from) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-retention",
                "A Store reader lease still retains history"));
        }
        Ok(())
    }

    pub(super) fn retain(&self, basis: Basis, reader: [u8; 32], expires: Timestamp, change_history: bool, floor: Timestamp) -> StoreVersionHold {
        let id = self.state().insert(Lease { basis, floor, expires, kind: Kind::Receipt { reader, change_history } });
        StoreVersionHold { key: StoreVersionHoldKey { basis, id }, expires_at: expires, change_history }
    }

    pub(super) fn find(&self, key: StoreVersionHoldKey, reader: [u8; 32], upper: Timestamp) -> Result<(StoreVersionHold, Timestamp)> {
        let (receipt, floor) = self.state().receipt(key, reader)?;
        if upper >= receipt.expires_at { return Err(hold_unavailable()); }
        Ok((receipt, floor))
    }

    pub(super) fn release(&self, key: StoreVersionHoldKey, reader: [u8; 32]) -> Result<()> {
        let mut state = self.state();
        state.receipt(key, reader)?;
        state.remove(key.id);
        Ok(())
    }

    pub(super) fn turn(&self, basis: Basis, expires: Timestamp, floor: Timestamp, watch: Option<WatchBinding>) -> LeaseGuard {
        let id = self.state().insert(Lease { basis, expires, floor, kind: Kind::Turn(watch) });
        LeaseGuard { id, leases: Arc::downgrade(&self.0) }
    }

    pub(super) fn contains(&self, guard: &LeaseGuard) -> bool {
        guard.leases.ptr_eq(&Arc::downgrade(&self.0)) && self.state().leases.contains_key(&guard.id)
    }

    pub(super) fn drain(&self, key: StoreVersionHoldKey, reader: [u8; 32], proof: Proof) -> Result<()> {
        let mut state = self.state();
        let Some(turns) = state.watches.get(&(reader, key.id, proof.receiver)) else { return Ok(()) };
        let mut drained = Vec::new();
        for &id in turns {
            let lease = &state.leases[&id];
            if lease.basis == key.basis && let Kind::Turn(Some(watch)) = lease.kind {
                proof.verify(&watch.receiver.drain_key)?;
                drained.push(id);
            }
        }
        for id in drained { state.remove(id); }
        Ok(())
    }
}

pub(super) struct LeaseGuard {
    id: LeaseId,
    leases: Weak<Mutex<State>>,
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if let Some(leases) = self.leases.upgrade() {
            leases.lock().unwrap_or_else(std::sync::PoisonError::into_inner).remove(self.id);
        }
    }
}
