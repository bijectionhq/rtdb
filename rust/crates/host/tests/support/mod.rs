//! Whole-system test support (Pass O §3.2): `decorate`, the one per-handle fault decorator map over any `Providers`,
//! and `CellMedia`, the pairing of one seed's deterministic effects with memory media whose only route to port handles
//! decorates.

#![allow(dead_code)]

use std::sync::Arc;

use rtdb_effects::deterministic::{Consultation, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, TraceEntry};
use rtdb_host::memory::MemoryMedia;
use rtdb_host::providers::{DomainMedia, Keys, OpenedObjects, Providers, StorageMedia};
use rtdb_log::CellLimits;
use rtdb_log::keeper::KeeperBoundary;
use rtdb_log::keeper::faulty::{ArcKeeperPort, Faulty as FaultyKeepers};
use rtdb_log::memory::KeeperSet;
use rtdb_store::faulty::Faulty as FaultyStore;
use rtdb_value::error::Result;

/// Wraps every port handle of `providers` in its decorator consulting `consultation` as `process`.
///
/// Destructures exhaustively, with no `..`, so a new handle stops this compiling until it is decorated or passed through
/// deliberately. Passed through: the effects (the scheduler's own), the identity and its certification (obtained before
/// decoration), the keeper verifier and the client TLS configuration (no port calls), the segment keys, due keys,
/// source credentials and keyrings (no decorator yet), and a provider leaf's objects (no decorator yet).
pub fn decorate(providers: Providers, consultation: &Consultation, process: ProcessIdentity) -> Providers {
    let Providers { effects, identity, certification, registers, log, keeper_verifier, segment_keys, domain, client_tls } = providers;
    let KeeperBoundary { port, placement } = log;
    let DomainMedia { storage, due_keys, credentials } = domain;
    let StorageMedia { domain, objects, keys, keyrings } = storage;
    let objects = match objects {
        OpenedObjects::Store(store) => OpenedObjects::Store(Arc::new(FaultyStore::new(store as Arc<dyn rtdb_store::ObjectStore>, consultation.clone(), process.clone()))),
        OpenedObjects::Provider { opened, retirement } => OpenedObjects::Provider { opened, retirement },
    };
    let keys = match keys {
        Keys::Shared(service) => Keys::Shared(Arc::new(rtdb_keys::FaultyKeyService::new(service, consultation.clone(), process.clone()))),
        Keys::Retiring(retirement) => Keys::Retiring(retirement.faulty(consultation, process.clone())),
    };
    Providers {
        effects,
        identity,
        certification,
        registers: Arc::new(FaultyStore::new(registers, consultation.clone(), process.clone())),
        log: KeeperBoundary::new(Arc::new(FaultyKeepers::new(ArcKeeperPort(port), consultation.clone(), process)), placement),
        keeper_verifier,
        segment_keys,
        domain: DomainMedia { storage: StorageMedia { domain, objects, keys, keyrings }, due_keys, credentials },
        client_tls,
    }
}

/// One seed's deterministic effects paired with memory media built from them. The media stay private: `providers`,
/// the only route to port handles, always decorates, and `keepers` yields the keeper set's lifecycle only.
pub struct CellMedia {
    scheduler: DeterministicEffects,
    media: MemoryMedia,
}

impl CellMedia {
    /// A cell on `seed` under `faults`; a fault-free scenario passes `FaultPlan::empty()`.
    pub fn new(seed: Seed, faults: FaultPlan) -> Result<Self> {
        let scheduler = DeterministicEffects::new(seed, faults)?;
        let media = MemoryMedia::new(scheduler.effects())?;
        Ok(Self { scheduler, media })
    }

    /// The decorated port handles of one process of `pool`, consulting the plan as `process`.
    pub async fn providers(&self, process: ProcessIdentity, pool: &str) -> Result<Providers> {
        Ok(decorate(self.media.providers(pool).await?, &self.scheduler.consultation(), process))
    }

    /// The keeper set's lifecycle handle.
    pub fn keepers(&self) -> &KeeperSet {
        self.media.keepers()
    }

    /// The log limits every process of the cell takes.
    pub fn limits(&self) -> CellLimits {
        self.media.limits()
    }

    /// Runs `future` to completion on the cell's deterministic runtime.
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.scheduler.block_on(future)
    }

    /// The decisions consulted so far, in order.
    pub fn trace(&self) -> Vec<TraceEntry> {
        self.scheduler.trace()
    }
}
