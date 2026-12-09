//! The read follower process (`rtdb run` with a `follower` process section): it serves the pool reads its pool's
//! nodes relay to it (Bijection audit 7 S7). It writes, holds and moves no database.
//!
//! A follower runs only under a certificate the issuance function issued to a read follower (`PoolRole::Follower`,
//! checked at assembly), and advertises `MemberRole::Follower` in its pool's membership; a node places a database's reads on the
//! pool's followers by rendezvous (`PoolView::followers`) and relays each read over the peer protocol's adapter
//! exchange. Only a read bounded by its own min cut or exact position is relayed here. The follower serves it from a
//! followed handle (`rtdb_cell::pool_reads::PoolReads`): a replica folds the database's log through Logkeeper, and the
//! read is answered at an admitted cut at or above its min cut, or at its exact position, once the replica has applied
//! it, or refused `rtdb/basis-ahead`. Its scope check reads the database's own log, never a seat. Writes, change feeds
//! and linearizable reads (head reads and reads bound to a writer epoch) stay on the writer's node: a follower refuses
//! them.
//!
//! Its pool sizes its followers from their own read load (Bijection R13): each follower counts the bounded reads
//! relayed to it ([`BoundedReadLoad`]) and publishes the count as the pool's shared series [`FOLLOWER_BOUNDED_READS`],
//! tagged with its cell and pool only, through its configured metric exporter; the pool's follower service tracks its
//! average per follower between its pool class's floor and ceiling (`rtdb-pool`). Scaled in, a follower drains
//! ([`drain`]): it takes no new relayed read, advertises itself draining, and finishes the reads in flight.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::membership::agent::{MembershipAgent, MembershipConfig, StatelessDrain};
use rtdb_cell::pool_reads::{PoolReads, PoolReadsParts};
use rtdb_cell::records::{ControlRecords, MemberRole};
use rtdb_cell::registers::Registers;
use rtdb_cell::zone_peers;
use rtdb_edge::front::FlightIngress;
use rtdb_edge::relay::{FollowerHandler, FollowerRelays, PoolNodes};
use rtdb_identity::Certified;
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result};
use tokio::net::TcpListener;

use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::HostHandle;
use crate::logkeeper_logs::LogkeeperLogs;
use crate::process::{PoolFlight, PoolSeat, followed_attachment, follower_opener, staged_session_state_keyring};
use crate::providers::FollowerProviders;
use crate::spec::FollowerSections;
use crate::{PlacedOptions, ServerDriver};

/// The series a read follower publishes its bounded read load as: a counter of the reads relayed to it, each one
/// bounded by its own min cut or exact position, published per metric step (CloudWatch `rtdb.follower.bounded_reads.count`,
/// unit Count) and tagged `cell` and `pool` only, so the metric store averages it over the pool's followers.
pub(crate) const FOLLOWER_BOUNDED_READS: &str = "rtdb.follower.bounded_reads";

/// How long a follower's drain may take: inside its task's 30-second stop timeout (`rtdb-pool`), with time to stop after.
pub(crate) const FOLLOWER_DRAIN_WITHIN: Duration = Duration::from_secs(20);

/// The bounded reads relayed to this follower: the read load its pool's follower service scales on. Only a bounded
/// read, which a follower can serve, has a [`ReplicaRead`](rtdb_cell::database_handle::ReplicaRead), so a
/// linearizable read never counts.
#[derive(Debug, Default)]
pub(crate) struct BoundedReadLoad(AtomicU64);

impl BoundedReadLoad {
    pub(crate) fn count(&self, _read: &rtdb_cell::database_handle::ReplicaRead) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn total(&self) -> u64 { self.0.load(Ordering::Relaxed) }
}

/// Publishes `load` as [`FOLLOWER_BOUNDED_READS`] of `cell` and `pool`: a series every follower of the pool shares, so
/// it carries no node id.
pub(crate) fn register_bounded_read_load(
    registry: &rtdb_metrics::Registry, cell: &Cell, pool: &Pool, load: Arc<BoundedReadLoad>,
) -> Result<rtdb_metrics::MetricRegistration> {
    registry.register_observed_counters(
        vec![rtdb_metrics::ObservedSeries {
            name: FOLLOWER_BOUNDED_READS,
            tags: BTreeMap::from([("cell".into(), cell.as_str().to_owned()), ("pool".into(), pool.as_str().to_owned())]),
        }],
        Arc::new(move || vec![load.total()]),
        rtdb_metrics::MetricScope::Shared,
    )
}

/// A follower's drain, on `SIGTERM` (its service scaling in): it takes no new relayed read, advertises itself draining
/// so its pool's nodes place no read on it, and waits for the relayed reads in flight to finish. Its driver bounds it
/// by [`FOLLOWER_DRAIN_WITHIN`]; its member record is withdrawn when its membership agent stops.
pub(crate) async fn drain(relays: &FollowerRelays, member: &MembershipAgent) {
    relays.close();
    member.update_role(|role| {
        if let MemberRole::Follower { draining, .. } = role {
            *draining = true;
        }
    });
    let _ = member.renew_once().await;
    relays.drained().await;
}

/// A follower's pool ingress: every bounded read is served here, from a followed handle; writes, change feeds and
/// linearizable reads, which the data service sends to the writer, are refused.
struct FollowerAdapter {
    pool: String,
    memory: Arc<MemoryBudget>,
    /// Set once the storage domain is open, after the serving engine that routes reads here.
    reads: OnceLock<PoolReads>,
    load: Arc<BoundedReadLoad>,
}

impl std::fmt::Debug for FollowerAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("FollowerAdapter").field("pool", &self.pool).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_data_api::AdapterIngress for FollowerAdapter {
    fn pool(&self) -> &str { &self.pool }

    async fn reader(
        &self, name: &str, principal: &rtdb_auth::Principal, _: rtdb_session::admission::origin::RequestOrigin,
        read: rtdb_cell::database_handle::ReplicaRead,
    ) -> Result<rtdb_data_api::ReaderTarget> {
        self.load.count(&read);
        let reads = self.reads.get()
            .ok_or_else(|| Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The follower is starting"))?;
        let db_id = reads.admit(name, principal.user_id()).await?;
        Ok(rtdb_data_api::ReaderTarget::Replica(followed_attachment(reads, db_id, &read, &self.pool, &self.memory).await?))
    }

    async fn writer(
        &self, _: &str, _: &rtdb_auth::Principal, _: rtdb_session::admission::origin::RequestOrigin, _: rtdb_data_api::WriterPurpose,
    ) -> Result<rtdb_data_api::WriterTarget> {
        Err(Anomaly::from_code(crate::errors::FOLLOWER_READS_ONLY, "A read follower serves bounded reads only; writes, change feeds and linearizable reads go to the database's writer"))
    }
}

/// The follower's pool's current nodes, by their member records: only they relay reads here.
struct MemberNodes {
    pool: Pool,
    records: ControlRecords,
    wall: Arc<dyn rtdb_effects::WallClock>,
}

#[async_trait::async_trait]
impl PoolNodes for MemberNodes {
    async fn admits_pool_node(&self, peer: &Certified) -> bool {
        let now = self.wall.now().as_millis().max(0);
        self.records.admits_pool_node(&self.pool, now, peer).await
    }
}

/// Assembles a read follower under one [`HostDriver`]: its log tier, its serving engine with the pool data service,
/// its read-only storage domain, its member record and its peer listener. It serves once its listener is bound and its
/// member record names its peer address.
pub(crate) async fn start_follower(sections: FollowerSections, providers: FollowerProviders) -> Result<(HostHandle, HostDriver)> {
    let FollowerProviders {
        effects, identity, certification, registers: store, log, keeper_verifier, segment_keys, storage, due_keys,
        session_state, network: _network, observers: _observers,
    } = providers;
    let FollowerSections {
        mut configuration, allocation_limit_bytes, memory, limits, scale, peer, advertise_host, zone, cache_dir,
        member_ttl, max_followed,
    } = sections;
    let pool = rtdb_cell::peer::own_pool(&identity.scope())?;
    let cell = Cell::new(identity.scope().cell.to_string());
    let node = NodeId::new(identity.node().to_string());
    let registers = Registers::new(store.clone());
    let logs = LogkeeperLogs::over(&identity, log, store.clone(), limits, scale, keeper_verifier, segment_keys, &effects)?;
    if let Err(error) = logs.refresh_keepers().await {
        tracing::warn!(code = %error.code.name, "The keeper hints could not be read at startup; the follower retries");
    }
    let heads = rtdb_cell_api::heads::route::NodeHeads::new(rtdb_cell::head_access::HeadAccess::new(
        registers.clone(), logs.clone(), Some((pool.clone(), logs.pool_feed())), cell.clone(),
    ));
    configuration = configuration.with_adapter_heads(Arc::clone(&heads));
    configuration.trust_roots = Some(heads.clone());
    // The storage domain is opened from the configuration as given, before the follower's own adjustments below.
    let storage_configuration = configuration.clone();
    // The serving engine is reached only through the peer relay.
    if let Some(server) = configuration.server.as_mut() { server.host = "127.0.0.1".into(); server.ssl = None; }
    if let Some(flight) = configuration.flight_sql.as_mut() { flight.host = "127.0.0.1".into(); }
    if configuration.disk_cache.is_none() {
        configuration.disk_cache = Some(crate::config::DiskCacheSettings { path: cache_dir, maximum_bytes: Some(1 << 30), maximum_ratio: 0.5 });
    }
    // A follower compacts nothing: the writer's node or the pool's workers do.
    configuration.compactor.threads = 0;
    configuration.node_options(allocation_limit_bytes)?;
    let cache_root = configuration.disk_cache.as_ref().map(|cache| cache.path.clone());
    let load = Arc::new(BoundedReadLoad::default());
    let adapter = Arc::new(FollowerAdapter {
        pool: pool.as_str().to_owned(), memory: Arc::clone(&memory), reads: OnceLock::new(), load: Arc::clone(&load),
    });
    let pool_data = rtdb_data_api::PoolData { ingress: adapter.clone(), heads: Arc::clone(&heads), successor: None };
    let placed = PlacedOptions { pool_data: Some(pool_data), ..Default::default() };
    let session_state = staged_session_state_keyring(&session_state).await?;
    let (server, server_driver) = Box::pin(ServerDriver::open_placed_application(
        configuration, allocation_limit_bytes, Arc::clone(&memory), placed, session_state, effects.clone(),
    )).await?;
    let opened = async {
        let own_log = logs.lifecycle_logs().pools.of(&pool)?;
        let parent_roots = logs.lifecycle_logs().parent_roots
            .unwrap_or_else(|| Arc::new(rtdb_fold_persisted::placed_roots::ParentRoots::cached()));
        let opener = follower_opener(
            &storage_configuration, storage, &memory, server.disk_cache(), &effects,
            PoolSeat { registers: &registers, pool: &pool, node: &node, cell: cell.clone() },
            parent_roots,
        )?;
        let grants = rtdb_cell::grant_roots::GrantSource::new(registers.shared().clone(), cell.clone(), pool.clone());
        let roots = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(effects.monotonic()), grants, due_keys);
        let rotations = rtdb_cell::grant_roots::GrantRotations::new(registers.shared().clone(), cell.clone(), pool.clone());
        heads.attach_pool_watch(pool.to_string(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), roots.freshness());
        Ok::<_, Anomaly>((own_log, opener, roots, rotations))
    }.await;
    let opened = opened.and_then(|opened| {
        register_bounded_read_load(server.metrics(), &cell, &pool, load).map(|registration| (opened, registration))
    });
    let ((own_log, opener, roots, rotations), load_registration) = match opened {
        Ok(opened) => opened,
        Err(error) => {
            server.shutdown();
            return Err(error);
        }
    };
    let _ = adapter.reads.set(PoolReads::new(PoolReadsParts {
        cell, pool: pool.clone(), registers: registers.clone(), log: own_log, opener, max_followed,
    }));
    let flight = server.flight().map(|handle| Arc::new(PoolFlight(handle.clone())) as Arc<dyn FlightIngress>);
    let listener = TcpListener::bind(peer).await.map_err(io)?;
    let peer_address = listener.local_addr().map_err(io)?;
    let addr = rtdb_cell::peer::advertised(peer_address, advertise_host.as_deref())?;
    let cache = match (server.disk_cache(), cache_root) {
        (Some(_), Some(root)) => Some(zone_peers::cache_lifetime(&root)?.hyphenated().to_string()),
        _ => None,
    };
    let Supervision { mut driver, commands, lifecycle } = HostDriver::supervise();
    let cancellation = driver.cancellation();
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move { roots.follow(rotations, cancellation).await; Ok(()) });
    }
    {
        let (logs, cancellation) = (Arc::clone(&logs), cancellation.clone());
        driver.spawn(async move { logs.run_keepers(cancellation).await; Ok(()) });
    }
    driver.spawn(server_driver.run());
    let member = Arc::new(MembershipAgent::new(
        Arc::clone(effects.wall()),
        pool.clone(),
        node.clone(),
        zone,
        MemberRole::Follower {
            addr: addr.clone(),
            cache,
            schemas: rtdb_fold_persisted::catalog::roots::host_inventory().advertised(),
            draining: false,
        },
        MembershipConfig::new(member_ttl, MEMBER_DISPLACED_PARK)?,
        ControlRecords::new(store),
        Arc::new(StatelessDrain),
    ));
    let relays = FollowerRelays::new();
    {
        let (relays, member) = (Arc::clone(&relays), Arc::clone(&member));
        driver.drain_with(FOLLOWER_DRAIN_WITHIN, Box::pin(async move { drain(&relays, &member).await; }));
    }
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            let _ = member.run(|| false, cancellation).await;
            Ok(())
        });
    }
    let roots_rotated = {
        let heads = Arc::clone(&heads);
        Arc::new(move |version| heads.roots_rotated(version)) as Arc<dyn Fn(u64) + Send + Sync>
    };
    let pool_nodes = Arc::new(MemberNodes { pool: pool.clone(), records: registers.control_records(), wall: Arc::clone(effects.wall()) });
    let handler = Arc::new(FollowerHandler { pool_nodes, flight, roots_rotated, relays });
    driver.spawn(rtdb_cell::peer::serve(listener, identity, Arc::clone(effects.wall()), handler, cancellation.clone()));
    {
        let server = server.clone();
        driver.stop_with(move || server.shutdown());
    }
    driver.hold(certification);
    driver.hold(load_registration);
    {
        let monotonic = Arc::clone(effects.monotonic());
        let node_id = node.as_str().to_owned();
        driver.ready_with(Box::pin(async move {
            loop {
                let record = registers.control_records().read_member(&pool, &node).await?;
                if record.is_some_and(|record| record.addr() == addr && !record.draining()) {
                    return Ok(Addresses { peer: Some(peer_address), node: Some(node_id), ..Addresses::default() });
                }
                monotonic.sleep(MEMBERSHIP_POLL).await;
            }
        }));
    }
    Ok((HostHandle::new(commands, lifecycle, None), driver))
}

/// How long a displaced follower may take to stop admitting reads before it exits.
const MEMBER_DISPLACED_PARK: Duration = Duration::from_secs(5);

/// How often a starting follower reads its member record until it names the follower's peer address.
const MEMBERSHIP_POLL: Duration = Duration::from_millis(100);

fn io(error: std::io::Error) -> Anomaly {
    Anomaly::from_code(crate::errors::MULTI_LISTENER, error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell::database_handle::ReadConsistency;
    use rtdb_data_api::AdapterIngress;
    use rtdb_observe::{CatalogMetric, CatalogMetrics};
    use rtdb_session::admission::origin::RequestOrigin;

    fn principal() -> Arc<rtdb_auth::Principal> {
        rtdb_auth::Principal::configured(
            rtdb_auth::AccountIdentity::Local(rtdb_auth::UserName::new("xtdb").unwrap()),
            rtdb_auth::AccessPolicy::from_config(None),
            &MemoryBudget::new(1 << 20),
        )
        .unwrap()
    }

    fn relayed() -> RequestOrigin {
        RequestOrigin { proof: rtdb_crypto::ConnectionProof::Anonymous, remote: None, relayed: true }
    }

    fn bounded(writer_epoch: Option<u64>, at: Option<u64>, min_cut: Option<u64>) -> Option<rtdb_cell::database_handle::ReplicaRead> {
        match ReadConsistency::of(writer_epoch, at, min_cut) {
            ReadConsistency::Bounded(read) => Some(read),
            ReadConsistency::Linearizable => None,
        }
    }

    fn published(registry: &rtdb_metrics::Registry) -> Vec<(BTreeMap<String, String>, f64)> {
        registry.metrics().unwrap().rows().iter().filter_map(|row| match row {
            CatalogMetric::Counter { name, tags, count } if name == FOLLOWER_BOUNDED_READS => Some((tags.clone(), *count)),
            _ => None,
        }).collect()
    }

    #[tokio::test]
    async fn a_follower_publishes_only_the_bounded_reads_relayed_to_it_as_its_pools_shared_series() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(13),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let registry = rtdb_metrics::Registry::new("follower-1", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        let load = Arc::new(BoundedReadLoad::default());
        let _registration = register_bounded_read_load(&registry, &Cell::new("cell-a"), &Pool::new("app"), Arc::clone(&load)).unwrap();
        let adapter = FollowerAdapter { pool: "app".into(), memory, reads: OnceLock::new(), load };
        let principal = principal();

        let shapes = [(None, None, Some(7)), (None, Some(5), None), (None, None, None), (Some(3), None, Some(7)), (Some(3), Some(5), None)];
        let reads: Vec<_> = shapes.into_iter().filter_map(|(epoch, at, min_cut)| bounded(epoch, at, min_cut)).collect();
        assert_eq!(reads.len(), 2, "only a read naming its own cut and no writer epoch is bounded");
        for read in reads {
            let _ = adapter.reader("db", &principal, relayed(), read).await;
        }
        for purpose in [rtdb_data_api::WriterPurpose::Serving, rtdb_data_api::WriterPurpose::Erasure] {
            assert!(adapter.writer("db", &principal, relayed(), purpose).await.is_err());
        }

        let expected = BTreeMap::from([("cell".to_owned(), "cell-a".to_owned()), ("pool".to_owned(), "app".to_owned())]);
        assert_eq!(published(&registry), vec![(expected, 2.0)]);
    }

    #[tokio::test]
    async fn a_scaled_in_follower_advertises_draining_refuses_new_relays_and_finishes_those_in_flight() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (pool, node) = (Pool::new("app"), NodeId::new("follower-1"));
        let member = MembershipAgent::new(
            rtdb_effects::system::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            MemberRole::Follower { addr: "10.0.0.7:3001".into(), cache: None, schemas: Default::default(), draining: false },
            MembershipConfig::new(Duration::from_secs(15), MEMBER_DISPLACED_PARK).unwrap(),
            records.clone(),
            Arc::new(StatelessDrain),
        );
        member.renew_once().await;
        let now = rtdb_effects::system::wall().now().as_millis();
        assert!(records.read_member(&pool, &node).await.unwrap().unwrap().is_follower(now, None));

        let relays = FollowerRelays::new();
        let in_flight = relays.admit().expect("an admitting follower takes a relayed read");
        let mut drained = Box::pin(drain(&relays, &member));
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut drained).await.is_err(), "a drain waits for the relayed read in flight");
        assert!(relays.admit().is_none(), "a draining follower takes no new relayed read");
        let record = records.read_member(&pool, &node).await.unwrap().unwrap();
        assert!(record.draining() && !record.is_follower(now, None), "a draining follower is no longer placed on");

        drop(in_flight);
        drained.await;
        assert_eq!(relays.admission(), rtdb_edge::relay::RelayAdmission::Draining { in_flight: 0 });
    }
}
