//! Whole-system test support (Pass O §3.2): `decorate`, the one per-handle fault decorator map over any `Providers`,
//! and `CellMedia`, the pairing of one seed's deterministic effects with memory media whose only route to port handles
//! decorates.

#![allow(dead_code)]

use std::sync::Arc;

use rtdb_effects::deterministic::{Consultation, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, TraceEntry};
use rtdb_host::memory::MemoryMedia;
use rtdb_host::providers::{
    ControlProviders, DomainMedia, IngressProviders, Keys, NodeProviders, OpenedObjects, Providers, StorageMedia,
    WorkerProviders,
};
use rtdb_log::CellLimits;
use rtdb_log::keeper::KeeperBoundary;
use rtdb_log::keeper::faulty::{ArcKeeperPort, Faulty as FaultyKeepers};
use rtdb_log::memory::KeeperSet;
use rtdb_net::{Network, faulty::Faulty as FaultyNetwork};
use rtdb_source::faulty::FaultyKind;
use rtdb_store::faulty::Faulty as FaultyStore;
use rtdb_value::error::Result;

fn decorate_storage(storage: StorageMedia, consultation: &Consultation, process: &ProcessIdentity) -> StorageMedia {
    let StorageMedia { domain, objects, keys, keyrings } = storage;
    let objects = match objects {
        OpenedObjects::Store(store) => OpenedObjects::Store(Arc::new(FaultyStore::new(
            store as Arc<dyn rtdb_store::ObjectStore>,
            consultation.clone(),
            process.clone(),
        ))),
        OpenedObjects::Provider { opened, retirement } => OpenedObjects::Provider { opened, retirement },
    };
    let keys = match keys {
        Keys::Shared(service) => Keys::Shared(Arc::new(rtdb_keys::FaultyKeyService::new(
            service,
            consultation.clone(),
            process.clone(),
        ))),
        Keys::Retiring(retirement) => Keys::Retiring(retirement.faulty(consultation, process.clone())),
    };
    StorageMedia { domain, objects, keys, keyrings }
}

/// Wraps every port handle of `providers` in its decorator consulting `consultation` as `process`.
///
/// Destructures exhaustively over every role variant, with no `..`, so a new role or handle stops this compiling until
/// it is decorated or passed through deliberately. Passed through: the effects (the scheduler's own), the identity,
/// trust and certification (obtained before decoration), the keeper verifier, client TLS configuration and observers
/// (no port calls), the segment keys, due keys, source credentials and keyrings (no decorator yet), and a provider
/// leaf's objects (no decorator yet).
pub fn decorate(providers: Providers, consultation: &Consultation, process: ProcessIdentity) -> Providers {
    match providers {
        Providers::Node(NodeProviders {
            effects, identity, certification, registers, log, keeper_verifier, segment_keys, domain, client_tls,
            network, sources, observers,
        }) => {
            let KeeperBoundary { port, placement } = log;
            let DomainMedia { storage, due_keys, credentials } = domain;
            let storage = decorate_storage(storage, consultation, &process);
            let sources = sources
                .into_iter()
                .map(|kind| Arc::new(FaultyKind::new(kind, consultation.clone(), process.clone())) as Arc<dyn rtdb_source::SourceKind>)
                .collect();
            Providers::Node(NodeProviders {
                effects,
                identity,
                certification,
                registers: Arc::new(FaultyStore::new(registers, consultation.clone(), process.clone())),
                log: KeeperBoundary::new(Arc::new(FaultyKeepers::new(ArcKeeperPort(port), consultation.clone(), process.clone())), placement),
                keeper_verifier,
                segment_keys,
                domain: DomainMedia { storage, due_keys, credentials },
                client_tls,
                network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
                sources,
                observers,
            })
        }
        Providers::Worker(WorkerProviders {
            effects, identity, certification, registers, storage, network, observers,
        }) => {
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Worker(WorkerProviders {
                effects,
                identity,
                certification,
                registers: Arc::new(FaultyStore::new(registers, consultation.clone(), process.clone())),
                storage,
                network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
                observers,
            })
        }
        Providers::Ingress(IngressProviders {
            effects, trust, registers, network, observers,
        }) => Providers::Ingress(IngressProviders {
            effects,
            trust,
            registers: Arc::new(FaultyStore::new(registers, consultation.clone(), process.clone())),
            network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
            observers,
        }),
        Providers::Control(ControlProviders {
            effects, identity, certification, registers, network, observers,
        }) => Providers::Control(ControlProviders {
            effects,
            identity,
            certification,
            registers: Arc::new(FaultyStore::new(registers, consultation.clone(), process.clone())),
            network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
            observers,
        }),
    }
}

/// One seed's deterministic effects paired with memory media built from them. The media stay private: the provider
/// methods, the only route to port handles, always decorate, and `keepers` yields the keeper set's lifecycle only.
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

    /// The decorated port handles of one node of `pool`, consulting the plan as `process`.
    pub async fn providers(&self, process: ProcessIdentity, pool: &str) -> Result<Providers> {
        Ok(decorate(self.media.providers(pool).await?, &self.scheduler.consultation(), process))
    }

    /// The decorated port handles of one compaction worker of `pool`, consulting the plan as `process`.
    pub async fn worker_providers(&self, process: ProcessIdentity, pool: &str) -> Result<Providers> {
        Ok(decorate(self.media.worker_providers(pool).await?, &self.scheduler.consultation(), process))
    }

    /// The decorated port handles of an edge (ingress) process, consulting the plan as `process`.
    pub fn ingress_providers(&self, process: ProcessIdentity) -> Providers {
        decorate(self.media.ingress_providers(), &self.scheduler.consultation(), process)
    }

    /// The decorated port handles of a control process, consulting the plan as `process`.
    pub async fn control_providers(&self, process: ProcessIdentity) -> Result<Providers> {
        Ok(decorate(self.media.control_providers().await?, &self.scheduler.consultation(), process))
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
