//! Whole-system test support (Pass O §3.2): `decorate`, the one per-handle fault decorator map over any `Providers`,
//! and `CellMedia`, the pairing of one seed's deterministic effects with memory media whose only route to port handles
//! decorates.

pub mod backoff;
pub mod history_law;

use std::sync::Arc;

use logkeeper_contract::{
    BoxFuture, HeadVersion, Key32, ListedSegmentKey, LogId, LogRef, ScopeId, SegmentId, SegmentKey, SegmentKeyError,
    SegmentKeyObservationError, SegmentKeyRetirement, SegmentKeys,
};
use rtdb_effects::Effects;
use rtdb_effects::deterministic::{
    CallSite, Consultation, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, TraceEntry,
};
use crate::memory::MemoryMedia;
use crate::providers::{
    ControlProviders, DomainMedia, FollowerProviders, IngressProviders, Keys, NodeProviders, OpenedObjects, Providers, StorageMedia,
    WorkerProviders,
};
use crate::spec::ProcessSpec;
use rtdb_log::CellLimits;
use rtdb_log::keeper::KeeperBoundary;
use rtdb_log::keeper::faulty::{ArcKeeperPort, ArcObjects, Faulty as FaultyKeepers, FaultyRegisters};
use rtdb_log::memory::KeeperSet;
use rtdb_net::{Network, faulty::Faulty as FaultyNetwork};
use rtdb_value::error::Result;
use rustls::pki_types::CertificateDer;

/// Passive deterministic fault decorator over any [`SegmentKeys`] handle.
struct FaultySegmentKeys {
    clock: Arc<dyn logkeeper_effects::Monotonic>,
    inner: Arc<dyn SegmentKeys>,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl FaultySegmentKeys {
    fn new(inner: Arc<dyn SegmentKeys>, consultation: Consultation, process: ProcessIdentity, effects: &Effects) -> Self {
        Self {
            clock: Arc::clone(effects.monotonic()),
            inner,
            consultation,
            process,
        }
    }
}

struct FaultyInventory<'a> {
    keys: &'a FaultySegmentKeys,
    inner: Box<dyn logkeeper_contract::RetirementInventory + 'a>,
}

impl logkeeper_contract::RetirementInventory for FaultyInventory<'_> {
    fn unretired_page(
        &self, log: logkeeper_contract::LogId, after: Option<SegmentId>, limit: usize,
    ) -> BoxFuture<'_, std::result::Result<logkeeper_contract::UnretiredSegmentPage, SegmentKeyObservationError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "unretired_page", log.0.to_string());
            let lose_ack = self.keys.consultation.consult_call_async(&self.keys.process, &site).await
                .map_err(|error| SegmentKeyObservationError::Unavailable(error.to_string()))?;
            let result = self.inner.unretired_page(log, after, limit).await?;
            if lose_ack {
                return Err(SegmentKeyObservationError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost unretired_page ack".into(),
                ));
            }
            Ok(result)
        })
    }
}

impl SegmentKeys for FaultySegmentKeys {
    fn retirement_inventory<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId,
    ) -> std::result::Result<Option<Box<dyn logkeeper_contract::RetirementInventory + 'a>>, SegmentKeyObservationError> {
        let Some(inner) = self.inner.retirement_inventory(scope)? else { return Ok(None) };
        Ok(Some(Box::new(FaultyInventory { keys: self, inner })))
    }

    fn create<'a>(
        &'a self,
        log: &'a LogRef,
        segment: SegmentId,
        expected: HeadVersion,
        key: &'a Key32,
    ) -> BoxFuture<'a, std::result::Result<(), SegmentKeyError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "create", format!("{}/{:?}", log.log.0, segment));
            let lose_ack = self
                .consultation
                .consult_call_async(&self.process, &site)
                .await
                .map_err(|error| SegmentKeyError::Unavailable(error.to_string()))?;
            self.inner.create(log, segment, expected, key).await?;
            if lose_ack {
                return Err(SegmentKeyError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost create ack".into(),
                ));
            }
            Ok(())
        })
    }

    fn get<'a>(
        &'a self,
        log: &'a LogRef,
        segment: SegmentId,
    ) -> BoxFuture<'a, std::result::Result<SegmentKey, SegmentKeyError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "get", format!("{}/{:?}", log.log.0, segment));
            let lose_ack = self
                .consultation
                .consult_call_async(&self.process, &site)
                .await
                .map_err(|error| SegmentKeyError::Unavailable(error.to_string()))?;
            let key = self.inner.get(log, segment).await?;
            if lose_ack {
                return Err(SegmentKeyError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost get ack".into(),
                ));
            }
            Ok(key)
        })
    }

    fn delete<'a>(
        &'a self,
        key: &'a logkeeper_contract::DeadKey,
    ) -> BoxFuture<'a, std::result::Result<(), SegmentKeyError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "delete", format!("{}/{:?}", key.log_ref().log.0, key.segment()));
            let lose_ack = self
                .consultation
                .consult_call_async(&self.process, &site)
                .await
                .map_err(|error| SegmentKeyError::Unavailable(error.to_string()))?;
            self.inner.delete(key).await?;
            if lose_ack {
                return Err(SegmentKeyError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost delete ack".into(),
                ));
            }
            Ok(())
        })
    }

    fn retirement_log<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId, after: Option<logkeeper_contract::LogId>,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::LogId>, logkeeper_contract::SegmentKeyObservationError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "retirement_log", scope.as_str().to_owned());
            let lose_ack = self.consultation.consult_call_async(&self.process, &site).await
                .map_err(|error| SegmentKeyObservationError::Unavailable(error.to_string()))?;
            let result = self.inner.retirement_log(scope, after).await?;
            if lose_ack {
                return Err(SegmentKeyObservationError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost retirement_log ack".into(),
                ));
            }
            Ok(result)
        })
    }

    fn list_page<'a>(
        &'a self, log: logkeeper_contract::LogId, after: Option<logkeeper_contract::SegmentId>, limit: usize, remaining: std::time::Duration,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_contract::ListedSegmentKeyPage, logkeeper_contract::SegmentKeyError>> {
        Box::pin(async move {
            let start = self.clock.now();
            let site = CallSite::new("segment-keys", "list_page", log.0.to_string());
            let lose_ack = self.consultation.consult_call_async(&self.process, &site).await
                .map_err(|error| SegmentKeyError::Unavailable(error.to_string()))?;
            let remaining = remaining.saturating_sub(self.clock.now().saturating_duration_since(start));
            let result = self.inner.list_page(log, after, limit, remaining).await?;
            if lose_ack {
                return Err(SegmentKeyError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost list_page ack".into(),
                ));
            }
            Ok(result)
        })
    }

    fn inspect_live<'a>(
        &'a self, log: logkeeper_contract::LogId, segment: logkeeper_contract::SegmentId,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<logkeeper_contract::ListedSegmentKey>, logkeeper_contract::SegmentKeyError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "inspect_live", format!("{}/{:?}", log.0, segment));
            let lose_ack = self.consultation.consult_call_async(&self.process, &site).await
                .map_err(|error| SegmentKeyError::Unavailable(error.to_string()))?;
            let result = self.inner.inspect_live(log, segment).await?;
            if lose_ack {
                return Err(SegmentKeyError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost inspect_live ack".into(),
                ));
            }
            Ok(result)
        })
    }

    fn retirement_candidates<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId, log: logkeeper_contract::LogId, after: Option<logkeeper_contract::SegmentId>, limit: usize,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<(Vec<logkeeper_contract::SegmentId>, Option<logkeeper_contract::SegmentId>), logkeeper_contract::SegmentKeyObservationError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "retirement_candidates", log.0.to_string());
            let lose_ack = self.consultation.consult_call_async(&self.process, &site).await
                .map_err(|error| SegmentKeyObservationError::Unavailable(error.to_string()))?;
            let result = self.inner.retirement_candidates(scope, log, after, limit).await?;
            if lose_ack {
                return Err(SegmentKeyObservationError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost retirement_candidates ack".into(),
                ));
            }
            Ok(result)
        })
    }

    fn follow_retirement<'a>(
        &'a self,
        scope: &'a ScopeId,
        log: LogId,
        segment: SegmentId,
    ) -> BoxFuture<'a, std::result::Result<bool, SegmentKeyObservationError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "follow_retirement", format!("{}/{:?}", log.0, segment));
            let lose_ack = self
                .consultation
                .consult_call_async(&self.process, &site)
                .await
                .map_err(|error| SegmentKeyObservationError::Unavailable(error.to_string()))?;
            let state = self.inner.follow_retirement(scope, log, segment).await?;
            if lose_ack {
                return Err(SegmentKeyObservationError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost follow_retirement ack".into(),
                ));
            }
            Ok(state)
        })
    }

    fn observe_retirement<'a>(
        &'a self,
        scope: &'a ScopeId,
        log: LogId,
        segment: SegmentId,
    ) -> BoxFuture<'a, std::result::Result<SegmentKeyRetirement, SegmentKeyObservationError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "observe_retirement", format!("{}/{:?}", log.0, segment));
            let lose_ack = self
                .consultation
                .consult_call_async(&self.process, &site)
                .await
                .map_err(|error| SegmentKeyObservationError::Unavailable(error.to_string()))?;
            let state = self.inner.observe_retirement(scope, log, segment).await?;
            if lose_ack {
                return Err(SegmentKeyObservationError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost observe_retirement ack".into(),
                ));
            }
            Ok(state)
        })
    }

    fn list<'a>(
        &'a self,
        log: LogId,
    ) -> BoxFuture<'a, std::result::Result<Vec<ListedSegmentKey>, SegmentKeyError>> {
        Box::pin(async move {
            let site = CallSite::new("segment-keys", "list", format!("{}", log.0));
            let lose_ack = self
                .consultation
                .consult_call_async(&self.process, &site)
                .await
                .map_err(|error| SegmentKeyError::Unavailable(error.to_string()))?;
            let listed = self.inner.list(log).await?;
            if lose_ack {
                return Err(SegmentKeyError::Unavailable(
                    "rtdb.segment-keys/ack-lost: deterministic fault lost list ack".into(),
                ));
            }
            Ok(listed)
        })
    }
}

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
/// trust and certification (obtained before decoration), the keeper verifier and observers
/// (no port calls), and the pool KEKs, the log's key home, due keys, keyrings, session-state keys, control head census and provider retirement handle
/// (no decorator yet).
#[allow(clippy::panic, reason = "The simulation must fail if a keeper port escapes fault injection.")]
fn decorate(providers: Providers, consultation: &Consultation, process: ProcessIdentity) -> Providers {
    match providers {
        Providers::Node(NodeProviders {
            effects, cloudwatch, identity, certification, registers, heads, log, keeper_verifier, segment_keys, pool_keks,
            log_key_home, domain, region_recovery, network,
        }) => {
            let KeeperBoundary::Standard { port, placement } = log else {
                panic!("expected an in-process keeper port");
            };
            let DomainMedia { storage, due_keys, session_state } = domain;
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Node(NodeProviders {
                segment_keys: Arc::new(FaultySegmentKeys::new(segment_keys, consultation.clone(), process.clone(), &effects)),
                effects,
                cloudwatch,
                identity,
                certification,
                registers: registers.faulty(consultation.clone(), process.clone()),
                heads: Arc::new(FaultyRegisters::new(ArcObjects(heads), consultation.clone(), process.clone())),
                log: KeeperBoundary::standard(
                    Arc::new(FaultyKeepers::new(ArcKeeperPort(port), consultation.clone(), process.clone())),
                    placement,
                ),
                keeper_verifier,
                log_key_home,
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
            effects, cloudwatch, identity, certification, registers, heads, log, keeper_verifier, segment_keys, log_key_home,
            storage, due_keys, session_state, network,
        }) => {
            let KeeperBoundary::Standard { port, placement } = log else {
                panic!("expected an in-process keeper port");
            };
            let storage = decorate_storage(storage, consultation, &process);
            Providers::Follower(FollowerProviders {
                segment_keys: Arc::new(FaultySegmentKeys::new(segment_keys, consultation.clone(), process.clone(), &effects)),
                effects,
                cloudwatch,
                identity,
                certification,
                registers: registers.faulty(consultation.clone(), process.clone()),
                heads: Arc::new(FaultyRegisters::new(ArcObjects(heads), consultation.clone(), process.clone())),
                log: KeeperBoundary::standard(
                    Arc::new(FaultyKeepers::new(ArcKeeperPort(port), consultation.clone(), process.clone())),
                    placement,
                ),
                keeper_verifier,
                log_key_home,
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
        let media = MemoryMedia::simulated(scheduler.effects(), logkeeper_contract::ClockBounds::DEFAULT)?;
        Ok(Self { scheduler, media })
    }

    /// A cell on `seed` anchored at `epoch` under `faults`.
    pub fn with_epoch(seed: Seed, epoch: logkeeper_effects::WallTime, faults: FaultPlan) -> Result<Self> {
        Self::with_epoch_and_clock_bounds(seed, epoch, logkeeper_contract::ClockBounds::DEFAULT, faults)
    }

    /// A cell on `seed` anchored at `epoch` with explicit keeper X-7 `clock_bounds` under `faults`.
    pub fn with_epoch_and_clock_bounds(
        seed: Seed,
        epoch: logkeeper_effects::WallTime,
        clock_bounds: logkeeper_contract::ClockBounds,
        faults: FaultPlan,
    ) -> Result<Self> {
        let scheduler = DeterministicEffects::with_epoch(seed, epoch, faults)?;
        let media = MemoryMedia::simulated(scheduler.effects(), clock_bounds)?;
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

    /// The decorated port handles of one read follower of `pool`, consulting the plan as `process`.
    pub async fn follower_providers(&self, process: ProcessIdentity, pool: &str) -> Result<Providers> {
        Ok(decorate(self.media.follower_providers(pool).await?, &self.scheduler.consultation(), process))
    }

    /// The decorated port handles of an edge ingress process, consulting the plan as `process`.
    pub async fn ingress_providers(
        &self,
        process: ProcessIdentity,
        clients: rtdb_identity::ingress::ClientPoolTrust,
    ) -> Result<Providers> {
        Ok(decorate(self.media.ingress_providers(clients).await?, &self.scheduler.consultation(), process))
    }

    /// The decorated port handles of a control process, consulting the plan as `process`.
    pub async fn control_providers(&self, process: ProcessIdentity) -> Result<Providers> {
        Ok(decorate(self.media.control_providers().await?, &self.scheduler.consultation(), process))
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

    /// Forks a quiescent cell's entire distributed simulation state (virtual clock continuity,
    /// fault scheduler, 6 live `SimKeeperStore`s + `SimDisk` durable/unflushed WAL state, sealed
    /// `MemoryBlobStore` objects, cell registers, `KeyHome` buckets, and `LocalKeyService`) onto
    /// an independent branch seeded by `branch_seed` with zero replay from step 0.
    pub fn fork_snapshot(&self, branch_seed: Seed, faults: Option<FaultPlan>) -> Result<Self> {
        let scheduler = self.scheduler.fork_snapshot(branch_seed, faults)?;
        let media = self.media.fork_snapshot(scheduler.effects())?;
        Ok(Self { scheduler, media })
    }
}
