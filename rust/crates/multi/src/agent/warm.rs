use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::{Duration, Instant}};

use parking_lot::Mutex;
use rtdb_directory::{DeploymentRecord, PlacementResources, WarmPlacement};
use rtdb_flight_sql::ExactReplicaAttachment;
use rtdb_storage::{IoClass, IoRegion, MemoryStore, cache::BufferPool};
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::NodeAgent;
use crate::{
    application::{ApplicationResidence, HoldingPlacement, ResidenceRegistration, not_held},
    placement_capacity::{CapacityGrant, Ledger},
};

const REFRESH_INTERVAL: Duration = Duration::from_millis(250);
const REPLAY_TIMEOUT: Duration = Duration::from_secs(2);
const KEEP_FOR: Duration = Duration::from_secs(30);

struct WarmReplica {
    installation: Uuid,
    residence: ApplicationResidence,
    storage: Arc<BufferPool>,
    demand: PlacementResources,
    through: Option<u64>,
    expires: Instant,
    _reservation: CapacityGrant,
}

pub(super) struct WarmReplicas {
    memory: Arc<Ledger>,
    replicas: Mutex<BTreeMap<String, WarmReplica>>,
}

impl WarmReplicas {
    pub(super) fn new(bytes: NonZeroUsize) -> Self {
        Self {
            memory: Ledger::new(PlacementResources { memory_bytes: bytes.get() as u64, ..PlacementResources::default() }),
            replicas: Mutex::default(),
        }
    }

    pub(super) fn matches(&self, name: &str, predicate: impl FnOnce(&ApplicationResidence) -> bool) -> bool {
        self.replicas.lock().get(name).is_some_and(|replica| predicate(&replica.residence))
    }

    pub(super) fn status(&self, name: &str, flight_endpoint: Option<String>) -> Option<crate::control::WarmReplicaStatus> {
        let replicas = self.replicas.lock();
        let replica = replicas.get(name).filter(|replica| replica.expires > Instant::now())?;
        Some(crate::control::WarmReplicaStatus {
            instance: replica.residence.registration.as_ref()?.instance(),
            through: replica.through?,
            flight_endpoint,
        })
    }

    pub(super) fn exact_attachment(&self, name: &str, installation: Uuid, instance: Uuid) -> Option<ExactReplicaAttachment> {
        let replicas = self.replicas.lock();
        let replica = replicas.get(name).filter(|replica| replica.expires > Instant::now() && replica.through.is_some())?;
        if replica.installation != installation || replica.residence.registration.as_ref()?.instance() != instance {
            return None;
        }
        let (memory, cpu) = replica.residence.driver.query_budget();
        Some(ExactReplicaAttachment {
            database: name.to_owned(),
            installation,
            instance,
            driver: replica.residence.driver.clone(),
            storage: Arc::clone(&replica.storage),
            memory,
            cpu,
        })
    }

    // The deployment turn keeps close, refresh and promotion from using the same residence concurrently.
    pub(super) async fn close(&self, name: &str) -> Result<()> {
        let replica = self.replicas.lock().remove(name);
        let Some(mut replica) = replica else { return Ok(()); };
        replica.expires = Instant::now();
        let closed = async {
            replica.residence.driver.drain_residence().await?;
            replica.residence.drain_provider_io().await;
            replica.residence.release_registration().await
        }.await;
        if closed.is_err() { self.replicas.lock().insert(name.to_owned(), replica); }
        closed
    }
}

impl NodeAgent {
    pub(crate) fn has_warm_replicas(&self) -> bool { self.warm.is_some() }

    pub(crate) fn exact_replica(&self, name: &str, installation: Uuid, instance: Uuid) -> Option<ExactReplicaAttachment> {
        if self.lease.lost().is_cancelled() { return None; }
        self.warm.as_ref()?.exact_attachment(name, installation, instance)
    }

    pub(super) async fn take_warm_residence(
        &self, record: &DeploymentRecord, demand: Option<PlacementResources>,
    ) -> Option<ApplicationResidence> {
        let warm = self.warm.as_ref()?;
        let replica = {
            let mut replicas = warm.replicas.lock();
            let replica = replicas.get(&record.name)?;
            if Some(replica.demand) != demand || replica.through.is_none() || replica.expires <= Instant::now() { return None; }
            replicas.remove(&record.name)?
        };
        if self.application.confirm_warm(record, &replica.residence).await.is_err() {
            let mut replica = replica;
            replica.expires = Instant::now();
            warm.replicas.lock().insert(record.name.clone(), replica);
            return None;
        }
        let mut residence = replica.residence;
        residence.placement = HoldingPlacement::new(record);
        Some(residence)
    }

    async fn warm_open(&self, warm: &WarmReplicas, record: &DeploymentRecord, demand: PlacementResources) -> Result<WarmReplica> {
        let installation = Uuid::parse_str(&record.id).map_err(|_| not_held())?;
        let reservation = warm.memory.reserve(PlacementResources { memory_bytes: demand.memory_bytes, ..PlacementResources::default() })?;
        let address = self.lease.record().control_address.ok_or_else(not_held)?;
        let registration = ResidenceRegistration::enroll_warm(self.directory.clone(), record, address).await?.ok_or_else(not_held)?;
        let memory = self.node.memory().scope_with_limit(demand.memory_bytes as usize);
        match self.application.open_warm(record, memory, demand).await {
            Ok(mut residence) => {
                residence.registration = Some(registration);
                let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 0));
                Ok(WarmReplica { installation, residence, storage, demand, through: None, expires: Instant::now() + KEEP_FOR, _reservation: reservation })
            }
            Err(error) => {
                registration.release().await?;
                Err(error)
            }
        }
    }

    async fn refresh_warm(&self, warm: &WarmReplicas, placement: WarmPlacement) -> Result<()> {
        let WarmPlacement { record, demand } = placement;
        let turn = self.turn(&record.name);
        let Some(_turn) = turn.try_lock() else { return Ok(()); };
        if self.holdings.lock().contains_key(&record.name) { return warm.close(&record.name).await; }
        let existing = {
            let replicas = warm.replicas.lock();
            replicas.get(&record.name).map(|replica| (
                replica.demand == demand && replica.expires > Instant::now(),
                replica.residence.driver.clone(),
                replica.residence.registration.as_ref().map(ResidenceRegistration::instance),
                replica.residence.warm_binding,
            ))
        };
        let driver = match existing {
            Some((true, driver, Some(instance), Some(opened))) => {
                if let Err(error) = self.application.confirm_warm_binding(&record, instance, opened).await {
                    warm.close(&record.name).await?;
                    return Err(error);
                }
                driver
            }
            Some(_) => {
                warm.close(&record.name).await?;
                return Ok(());
            }
            None => {
                let replica = self.warm_open(warm, &record, demand).await?;
                let driver = replica.residence.driver.clone();
                warm.replicas.lock().insert(record.name.clone(), replica);
                driver
            }
        };
        let replayed = IoRegion::in_class(IoClass::Replay, tokio::time::timeout(REPLAY_TIMEOUT, async {
            driver.replay_follower().await?;
            Ok::<_, rtdb_types::Anomaly>(driver.watch_applied().await.position())
        })).await;
        if let Ok(Ok(through)) = replayed
            && let Some(replica) = warm.replicas.lock().get_mut(&record.name)
        {
            replica.through = Some(through);
            replica.expires = Instant::now() + KEEP_FOR;
        }
        Ok(())
    }

    pub(crate) async fn run_warm_replicas(&self, cancellation: CancellationToken) {
        let Some(warm) = &self.warm else { return; };
        let lost = self.lease.lost();
        let member = self.member();
        let mut after = None;
        let mut ticker = tokio::time::interval(REFRESH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => break,
                _ = lost.cancelled() => break,
                _ = ticker.tick() => {}
            }
            let now = Instant::now();
            if self.lease.record().state != rtdb_directory::MemberState::Eligible {
                self.close_warm_residences().await;
                continue;
            }
            let expired: Vec<_> = warm.replicas.lock().iter().filter(|(_, replica)| replica.expires <= now)
                .map(|(name, _)| name.clone()).take(8).collect();
            for name in expired {
                let turn = self.turn(&name);
                if let Some(_turn) = turn.try_lock() { let _ = warm.close(&name).await; }
            }
            if self.execution_memory_pressured() { continue; }
            match self.directory.warm_placements(&member, after.as_deref()).await {
                Ok(page) => {
                    after = page.after;
                    for placement in page.placements {
                        if cancellation.is_cancelled() || lost.is_cancelled() { break; }
                        if let Err(error) = self.refresh_warm(warm, placement).await {
                            tracing::debug!(target: "rtdb_multi::failover", %member, %error, "Could not refresh a warm replica");
                        }
                    }
                }
                Err(error) => tracing::debug!(target: "rtdb_multi::failover", %member, %error, "Could not list warm placements"),
            }
        }
        self.close_warm_residences().await;
    }

    pub(super) async fn relieve_warm_memory(&self, protected: Option<&str>, target_bytes: usize) {
        let Some(warm) = &self.warm else { return; };
        let names: Vec<_> = warm.replicas.lock().keys().filter(|name| Some(name.as_str()) != protected)
            .take(super::PRESSURE_PARKS_PER_PASS).cloned().collect();
        for name in names {
            if self.node.memory().used_bytes() <= target_bytes { break; }
            let turn = self.turn(&name);
            if let Some(_turn) = turn.try_lock() { let _ = warm.close(&name).await; }
        }
    }

    pub(super) async fn close_warm_residences(&self) {
        let Some(warm) = &self.warm else { return; };
        let names: Vec<_> = warm.replicas.lock().keys().cloned().collect();
        for name in names {
            let turn = self.turn(&name);
            let _turn = turn.lock().await;
            if let Err(error) = warm.close(&name).await {
                tracing::debug!(target: "rtdb_multi::failover", %name, %error, "Could not release a warm replica");
            }
        }
    }
}
