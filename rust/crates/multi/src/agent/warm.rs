use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc, time::{Duration, Instant}};

use parking_lot::Mutex;
use futures::{StreamExt, stream};
use rtdb_directory::{DeploymentRecord, PlacementResources, WarmPlacement};
use rtdb_flight_sql::ExactReplicaAttachment;
use rtdb_storage::{IoClass, IoRegion, MemoryStore, cache::BufferPool};
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::NodeAgent;
use crate::{
    application::{ApplicationResidence, FundingResidence, HoldingPlacement, ResidenceRegistration, not_held},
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
    commissioning: bool,
    _reservation: CapacityGrant,
}

pub(super) struct WarmReplicas {
    memory: Arc<Ledger>,
    replicas: Mutex<BTreeMap<String, WarmReplica>>,
}

impl WarmReplicas {
    pub(super) fn funding_residence(&self, name: &str, installation: Uuid, directory_epoch: u64) -> Option<FundingResidence> {
        let replicas = self.replicas.lock();
        let replica = replicas.get(name).filter(|replica| {
            replica.installation == installation && replica.residence.placement.epoch() == directory_epoch && replica.ready()
        })?;
        replica.residence.funding_residence()
    }

    pub(super) fn new(bytes: NonZeroUsize) -> Self {
        Self {
            memory: Ledger::new(PlacementResources { memory_bytes: bytes.get() as u64, ..PlacementResources::default() }),
            replicas: Mutex::default(),
        }
    }

    pub(super) fn matches(&self, name: &str, predicate: impl FnOnce(&ApplicationResidence) -> bool) -> bool {
        self.replicas.lock().get(name).is_some_and(|replica| predicate(&replica.residence))
    }

    fn protected(&self, name: &str) -> bool {
        self.replicas.lock().get(name).is_some_and(WarmReplica::protected)
    }

    pub(super) fn status(&self, name: &str, flight_endpoint: Option<String>) -> Option<crate::control::WarmReplicaStatus> {
        let replicas = self.replicas.lock();
        let replica = replicas.get(name).filter(|replica| replica.ready())?;
        Some(crate::control::WarmReplicaStatus {
            instance: replica.residence.registration.as_ref()?.instance(),
            through: replica.through?,
            flight_endpoint,
        })
    }

    pub(super) fn exact_attachment(&self, name: &str, installation: Uuid, instance: Uuid) -> Option<ExactReplicaAttachment> {
        let replicas = self.replicas.lock();
        let replica = replicas.get(name).filter(|replica| replica.ready())?;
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
            if replica.residence.driver.application_funding().is_some() && !replica.residence.driver.application_funding_closed() {
                replica.residence.driver.shutdown_writer().await?;
            }
            replica.residence.drain_provider_io().await;
            replica.residence.release_registration().await
        }.await;
        if closed.is_err() { self.replicas.lock().insert(name.to_owned(), replica); }
        closed
    }
}

impl WarmReplica {
    fn funded(&self) -> bool { self.residence.driver.application_funding().is_some() }

    fn protected(&self) -> bool { self.commissioning || self.funded() }

    fn ready(&self) -> bool {
        self.through.is_some() && if self.funded() {
            !self.residence.driver.application_funding_closed()
        } else {
            self.commissioning || self.expires > Instant::now()
        }
    }
}

impl NodeAgent {
    pub(crate) fn has_warm_replicas(&self) -> bool { self.warm.is_some() }

    pub(crate) fn exact_replica(&self, name: &str, installation: Uuid, instance: Uuid) -> Option<ExactReplicaAttachment> {
        let warm = self.warm.as_ref()?;
        if self.lease.lost().is_cancelled() && !warm.matches(name, |residence| residence.driver.application_funding().is_some()) {
            return None;
        }
        warm.exact_attachment(name, installation, instance)
    }

    pub(super) async fn take_warm_residence(
        &self, record: &DeploymentRecord, demand: Option<PlacementResources>,
    ) -> Option<ApplicationResidence> {
        let warm = self.warm.as_ref()?;
        let replica = {
            let mut replicas = warm.replicas.lock();
            let replica = replicas.get(&record.name)?;
            if replica.protected() || Some(replica.demand) != demand || !replica.ready() { return None; }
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
                Ok(WarmReplica { installation, residence, storage, demand, through: None, expires: Instant::now() + KEEP_FOR, commissioning: false, _reservation: reservation })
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
        if warm.protected(&record.name) { return Ok(()); }
        if self.options.application_grants
            && let Ok(installation) = record.id.parse()
            && let Some(candidate) = warm.funding_residence(&record.name, installation, record.epoch)
            && self.reconcile_funding(&record, candidate).await?
        {
            return Ok(());
        }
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
                _ = lost.cancelled() => {
                    self.close_unfunded_warm_residences().await;
                    return;
                }
                _ = ticker.tick() => {}
            }
            let now = Instant::now();
            if self.lease.record().state != rtdb_directory::MemberState::Eligible {
                self.close_unfunded_warm_residences().await;
                continue;
            }
            let expired: Vec<_> = warm.replicas.lock().iter().filter(|(_, replica)| !replica.protected() && replica.expires <= now)
                .map(|(name, _)| name.clone()).take(8).collect();
            for name in expired {
                let turn = self.turn(&name);
                if let Some(_turn) = turn.try_lock() && !warm.protected(&name) { let _ = warm.close(&name).await; }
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

    pub(crate) async fn run_funded_standbys(self: Arc<Self>, cancellation: CancellationToken) {
        let Some(warm) = &self.warm else { return; };
        let mut ticker = tokio::time::interval(REFRESH_INTERVAL);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while cancellation.run_until_cancelled(ticker.tick()).await.is_some() {
            let candidates: Vec<_> = warm.replicas.lock().iter().filter(|(_, replica)| replica.funded() || replica.ready())
                .map(|(name, _)| name.clone()).collect();
            let advance = stream::iter(candidates).for_each_concurrent(8, |name| {
                let agent = Arc::clone(&self);
                async move {
                    let Some(warm) = &agent.warm else { return; };
                    if let Err(error) = agent.advance_standby(warm, &name).await {
                        tracing::debug!(target: "rtdb_multi::failover", %name, code = %error.code, "Funded standby renewal deferred");
                    }
                }
            });
            if cancellation.run_until_cancelled(advance).await.is_none() { return; }
        }
    }

    async fn advance_standby(&self, warm: &WarmReplicas, name: &str) -> Result<()> {
        let turn = self.turn(name);
        let Some(_turn) = turn.try_lock() else { return Ok(()); };
        let unarmed = warm.replicas.lock().get(name).filter(|replica| !replica.funded() && replica.ready())
            .map(|replica| (replica.installation, replica.residence.placement.epoch(), replica.residence.funding_residence()));
        if let Some((installation, epoch, Some(residence))) = unarmed {
            let record = self.record(name).await?;
            let commissioning = record.id == installation.to_string() && record.epoch == epoch
                && self.protects_commissioning_standby(&record, &residence).await?;
            if let Some(replica) = warm.replicas.lock().get_mut(name) { replica.commissioning = commissioning; }
            if record.id != installation.to_string() || record.epoch != epoch { return Err(not_held()); }
            if !self.reconcile_funding(&record, residence).await? { return Ok(()); }
        }
        let Some((driver, demand)) = warm.replicas.lock().get(name)
            .filter(|replica| replica.funded()).map(|replica| (replica.residence.driver.clone(), replica.demand))
        else { return Ok(()); };
        let admission = tokio::time::timeout(REPLAY_TIMEOUT, driver.confirm_application_serving()).await;
        if driver.application_funding_closed() { return warm.close(name).await; }
        admission.map_err(|_| not_held())??;
        let replay = self.reserve_placed_open()?;
        let capacity = self.capacity_ledger.as_ref().ok_or_else(not_held)?.reserve(demand)?;
        let assignment = rtdb_db::Assigned { preferred: None, known: false };
        let role = tokio::time::timeout(REPLAY_TIMEOUT, driver.tick(&assignment)).await.map_err(|_| not_held())??;
        if !matches!(role, rtdb_db::Role::Writer(_)) { return Ok(()); }
        let (installation, directory_epoch) = warm.replicas.lock().get(name)
            .map(|replica| (replica.installation, replica.residence.placement.epoch())).ok_or_else(not_held)?;
        let attached = self.node.attach_multi(name.to_owned(), driver, rtdb_node::ApplicationPlacement {
            installation, directory_epoch,
        }, replay).await?;
        let replica = warm.replicas.lock().remove(name).expect("the placement turn protects the funded residence");
        self.attach_funded_standby(name, replica.residence, &attached, capacity);
        Ok(())
    }

    pub(super) async fn relieve_warm_memory(&self, protected: Option<&str>, target_bytes: usize) {
        let Some(warm) = &self.warm else { return; };
        let names: Vec<_> = warm.replicas.lock().iter().filter(|(name, replica)| Some(name.as_str()) != protected && !replica.protected())
            .take(super::PRESSURE_PARKS_PER_PASS).map(|(name, _)| name.clone()).collect();
        for name in names {
            if self.node.memory().used_bytes() <= target_bytes { break; }
            let turn = self.turn(&name);
            if let Some(_turn) = turn.try_lock() && !warm.protected(&name) { let _ = warm.close(&name).await; }
        }
    }

    pub(super) async fn close_warm_residences(&self) {
        self.close_selected_warm_residences(true).await;
    }

    async fn close_unfunded_warm_residences(&self) {
        self.close_selected_warm_residences(false).await;
    }

    async fn close_selected_warm_residences(&self, include_funded: bool) {
        let Some(warm) = &self.warm else { return; };
        let names: Vec<_> = warm.replicas.lock().iter().filter(|(_, replica)| include_funded || !replica.protected())
            .map(|(name, _)| name.clone()).collect();
        for name in names {
            let turn = self.turn(&name);
            let _turn = turn.lock().await;
            if !include_funded && warm.protected(&name) { continue; }
            if let Err(error) = warm.close(&name).await {
                tracing::debug!(target: "rtdb_multi::failover", %name, %error, "Could not release a warm replica");
            }
        }
    }
}
