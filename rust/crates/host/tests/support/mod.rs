//! Whole-system test support (Pass O §3.2): `decorate`, the one per-handle fault decorator map over any `Providers`,
//! and `CellMedia`, the pairing of one seed's deterministic effects with memory media whose only route to port handles
//! decorates.

pub mod backoff;
pub mod history_law;
pub mod log_chaos;

use std::sync::Arc;

use rtdb_effects::Effects;
use rtdb_effects::deterministic::{Consultation, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, TraceEntry};
use rtdb_identity::NodeIdentity;
use rtdb_log::SourceId;
use rtdb_net::{Network, faulty::Faulty as FaultyNetwork};
use rtdb_value::error::Result;
use rustls::pki_types::CertificateDer;

use crate::memory::{LogCluster, MemoryMedia};
use crate::providers::{
    ControlProviders, DomainMedia, FollowerProviders, IngressProviders, Keys, NodeProviders, OpenedObjects, Providers, StorageMedia,
    WorkerProviders,
};
use crate::spec::{LogLimits, ProcessSpec};

fn decorate_storage(storage: StorageMedia, consultation: &Consultation, process: &ProcessIdentity) -> StorageMedia {
    let StorageMedia { domain, opened, objects, keys, keyrings, key_home, recovery_history } = storage;
    let OpenedObjects { opened: opened_objects, retirement } = objects;
    let objects = OpenedObjects {
        opened: opened_objects.faulty(consultation.clone(), process.clone()),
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
    StorageMedia { domain, opened, objects, keys, keyrings, key_home, recovery_history }
}

/// Wraps every port handle of `providers` in its decorator consulting `consultation` as `process`.
///
/// Destructures exhaustively over every role variant, with no `..`, so a new role or handle stops this compiling until
/// it is decorated or passed through deliberately. Passed through: the effects (the scheduler's own), the identity,
/// trust and certification (obtained before decoration), the log directory and the verifier of its signers (the faults of
/// the log are those of [`LogCluster`]), and the pool KEKs, due keys, keyrings, session-state keys and provider retirement handle (no decorator yet).
fn decorate(providers: Providers, consultation: &Consultation, process: ProcessIdentity) -> Providers {
    match providers {
        Providers::Node(NodeProviders {
            effects, cloudwatch, identity, certification, registers, logs, log_identities, pool_keks, domain, region_recovery, network,
        }) => {
            let DomainMedia { storage, due_keys, session_state } = domain;
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Node(NodeProviders {
                effects,
                cloudwatch,
                identity,
                certification,
                registers: registers.faulty(consultation.clone(), process.clone()),
                logs,
                log_identities,
                pool_keks,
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
            effects, cloudwatch, identity, certification, registers, logs, storage, due_keys, session_state, network,
        }) => {
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Follower(FollowerProviders {
                effects,
                cloudwatch,
                identity,
                certification,
                registers: registers.faulty(consultation.clone(), process.clone()),
                logs,
                storage,
                due_keys,
                session_state,
                network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
            })
        }
        Providers::Ingress(IngressProviders {
            effects, identity, certification, clients, registers, network,
        }) => Providers::Ingress(IngressProviders {
            effects,
            identity, certification, clients,
            registers: registers.faulty(consultation.clone(), process.clone()),
            network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
        }),
        Providers::Control(ControlProviders {
            effects, identity, certification, registers, region_recovery, network,
        }) => Providers::Control(ControlProviders {
            effects,
            identity,
            certification,
            region_recovery,
            registers: registers.faulty(consultation.clone(), process.clone()),
            network: Arc::new(FaultyNetwork::new(network, consultation.clone(), process)) as Arc<dyn Network>,
        }),
    }
}

/// The certified identity of a process, whichever role it has.
fn identity_of(providers: &Providers) -> &NodeIdentity {
    match providers {
        Providers::Node(node) => &node.identity,
        Providers::Worker(worker) => &worker.identity,
        Providers::Follower(follower) => &follower.identity,
        Providers::Ingress(ingress) => &ingress.identity,
        Providers::Control(control) => &control.identity,
    }
}

/// One seed's deterministic effects paired with memory media built from them. The media stay private: the provider
/// methods, the only route to port handles, always decorate, and `logs` yields the log cluster's lifecycle and faults only.
pub struct CellMedia {
    scheduler: DeterministicEffects,
    media: MemoryMedia,
    /// The identity that each process was last given, which its links to the keepers are known by.
    identities: parking_lot::Mutex<Vec<(ProcessIdentity, NodeIdentity)>>,
}

impl CellMedia {
    /// A cell on `seed` under `faults`; a fault-free scenario passes `FaultPlan::empty()`.
    pub fn new(seed: Seed, faults: FaultPlan) -> Result<Self> {
        Self::over(DeterministicEffects::new(seed, faults)?)
    }

    /// A cell on `seed` anchored at `epoch` under `faults`.
    pub fn with_epoch(seed: Seed, epoch: bijection_effects::WallTime, faults: FaultPlan) -> Result<Self> {
        Self::over(DeterministicEffects::with_epoch(seed, epoch, faults)?)
    }

    fn over(scheduler: DeterministicEffects) -> Result<Self> {
        let media = MemoryMedia::simulated(scheduler.effects(), scheduler.handle())?;
        Ok(Self { scheduler, media, identities: Default::default() })
    }

    fn decorated(&self, providers: Providers, process: ProcessIdentity) -> Providers {
        let mut identities = self.identities.lock();
        identities.retain(|(known, _)| *known != process);
        identities.push((process.clone(), identity_of(&providers).clone()));
        drop(identities);
        decorate(providers, &self.scheduler.consultation(), process)
    }

    /// The decorated port handles of one node of `pool`, consulting the plan as `process`.
    pub async fn providers(&self, process: ProcessIdentity, pool: &str) -> Result<Providers> {
        Ok(self.decorated(self.media.providers(pool).await?, process))
    }

    /// The decorated port handles of one compaction worker of `pool`, consulting the plan as `process`.
    pub async fn worker_providers(&self, process: ProcessIdentity, pool: &str) -> Result<Providers> {
        Ok(self.decorated(self.media.worker_providers(pool).await?, process))
    }

    /// The decorated port handles of one read follower of `pool`, consulting the plan as `process`.
    pub async fn follower_providers(&self, process: ProcessIdentity, pool: &str) -> Result<Providers> {
        Ok(self.decorated(self.media.follower_providers(pool).await?, process))
    }

    /// The decorated port handles of an edge ingress process, consulting the plan as `process`.
    pub async fn ingress_providers(
        &self,
        process: ProcessIdentity,
        clients: rtdb_identity::ingress::ClientPoolTrust,
    ) -> Result<Providers> {
        Ok(self.decorated(self.media.ingress_providers(clients).await?, process))
    }

    /// The decorated port handles of a control process, consulting the plan as `process`.
    pub async fn control_providers(&self, process: ProcessIdentity) -> Result<Providers> {
        Ok(self.decorated(self.media.control_providers().await?, process))
    }

    /// The scheduler's deterministic effects (virtual monotonic clock, wall clock, and seeded entropy).
    pub fn effects(&self) -> Effects {
        self.scheduler.effects()
    }

    /// The fault consultation handle, supporting runtime partition/heal windows and dynamic policy toggles.
    pub fn consultation(&self) -> Consultation {
        self.scheduler.consultation()
    }

    /// The client-facing root certificate for the cell's memory authority.
    pub fn client_root(&self) -> &CertificateDer<'static> {
        self.media.client_root()
    }

    /// Settings for the Control process that commissions databases in this cell.
    pub fn embedded_control_spec(&self) -> ProcessSpec {
        self.media.embedded_control_spec()
    }

    /// The log cluster of the cell, for its lifecycle and faults.
    pub fn logs(&self) -> &LogCluster {
        self.media.logs()
    }

    /// Cuts the link between `process` and `keeper`, or heals it. It panics for a process that was given no providers.
    #[allow(clippy::expect_used, reason = "A partition of an unknown process would test nothing.")]
    pub fn cut_keeper(&self, process: &ProcessIdentity, keeper: SourceId, cut: bool) {
        let identities = self.identities.lock();
        let (_, identity) = identities.iter().find(|(known, _)| known == process).expect("the process was given providers");
        self.media.logs().cut(identity, keeper, cut);
    }

    /// The log limits every process of the cell takes.
    pub fn limits(&self) -> LogLimits {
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
