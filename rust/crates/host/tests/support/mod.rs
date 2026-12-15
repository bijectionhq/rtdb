//! Whole-system test support (Pass O §3.2): `decorate`, the one per-handle fault decorator map over any `Providers`,
//! and `CellMedia`, the pairing of one seed's deterministic effects with memory media whose only route to port handles
//! decorates.

#![allow(dead_code)]

use std::sync::Arc;

use rtdb_effects::deterministic::{Consultation, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, TraceEntry};
use rtdb_host::memory::MemoryMedia;
use rtdb_host::providers::{
    ControlProviders, DomainMedia, FollowerProviders, IngressProviders, Keys, NodeProviders, OpenedObjects, Providers, StorageMedia,
    WorkerProviders,
};
use rtdb_log::CellLimits;
use rtdb_log::keeper::KeeperBoundary;
use rtdb_log::keeper::faulty::{ArcKeeperPort, ArcObjects, Faulty as FaultyKeepers, FaultyRegisters};
use rtdb_log::memory::KeeperSet;
use rtdb_net::{Network, faulty::Faulty as FaultyNetwork};
use rtdb_value::error::Result;

fn decorate_storage(storage: StorageMedia, consultation: &Consultation, process: &ProcessIdentity) -> StorageMedia {
    let StorageMedia { domain, objects, keys, keyrings, key_home, recovery_history } = storage;
    let OpenedObjects { opened, retirement } = objects;
    let objects = OpenedObjects {
        opened: opened.faulty(consultation.clone(), process.clone()),
        retirement,
    };
    let keys = match keys {
        Keys::Shared(service) => Keys::Shared(Arc::new(rtdb_keys::FaultyKeyService::new(
            service,
            consultation.clone(),
            process.clone(),
        ))),
        Keys::Retiring(retirement) => Keys::Retiring(retirement.faulty(consultation, process.clone())),
    };
    StorageMedia { domain, objects, keys, keyrings, key_home, recovery_history }
}

/// Wraps every port handle of `providers` in its decorator consulting `consultation` as `process`.
///
/// Destructures exhaustively over every role variant, with no `..`, so a new role or handle stops this compiling until
/// it is decorated or passed through deliberately. Passed through: the effects (the scheduler's own), the identity,
/// trust and certification (obtained before decoration), the keeper verifier and observers
/// (no port calls), and the segment keys, due keys, keyrings and provider retirement handle
/// (no decorator yet).
pub fn decorate(providers: Providers, consultation: &Consultation, process: ProcessIdentity) -> Providers {
    match providers {
        Providers::Node(NodeProviders {
            effects, cloudwatch, identity, certification, registers, heads, log, keeper_verifier, segment_keys, domain,
            region_recovery, network,
        }) => {
            let KeeperBoundary::Standard { port, placement } = log else {
                panic!("expected an in-process keeper port");
            };
            let DomainMedia { storage, due_keys, session_state } = domain;
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Node(NodeProviders {
                effects,
                cloudwatch,
                identity,
                certification,
                registers: registers.faulty(consultation.clone(), process.clone()),
                heads: Arc::new(FaultyRegisters::new(ArcObjects(heads), consultation.clone(), process.clone())),
                log: KeeperBoundary::standard(Arc::new(FaultyKeepers::new(ArcKeeperPort(port), consultation.clone(), process.clone())), placement),
                keeper_verifier,
                segment_keys,
                domain: DomainMedia { storage, due_keys, session_state },
                region_recovery,
                network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
            })
        }
        Providers::Worker(WorkerProviders {
            effects, identity, certification, registers, storage, network,
        }) => {
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Worker(WorkerProviders {
                effects,
                identity,
                certification,
                registers: registers.faulty(consultation.clone(), process.clone()),
                storage,
                network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
            })
        }
        Providers::Follower(FollowerProviders {
            effects, cloudwatch, identity, certification, registers, heads, log, keeper_verifier, segment_keys, storage,
            due_keys, session_state, network,
        }) => {
            let KeeperBoundary::Standard { port, placement } = log else {
                panic!("expected an in-process keeper port");
            };
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Follower(FollowerProviders {
                effects,
                cloudwatch,
                identity,
                certification,
                registers: registers.faulty(consultation.clone(), process.clone()),
                heads: Arc::new(FaultyRegisters::new(ArcObjects(heads), consultation.clone(), process.clone())),
                log: KeeperBoundary::standard(Arc::new(FaultyKeepers::new(ArcKeeperPort(port), consultation.clone(), process.clone())), placement),
                keeper_verifier,
                segment_keys,
                storage,
                due_keys,
                session_state,
                network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
            })
        }
        Providers::Ingress(IngressProviders {
            effects, trust, http2, registers, network,
        }) => Providers::Ingress(IngressProviders {
            effects,
            trust,
            http2,
            registers: registers.faulty(consultation.clone(), process.clone()),
            network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
        }),
        Providers::Control(ControlProviders {
            effects, identity, certification, registers, heads, region_recovery, network,
        }) => Providers::Control(ControlProviders {
            effects,
            identity,
            certification,
            heads,
            region_recovery,
            registers: registers.faulty(consultation.clone(), process.clone()),
            network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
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
