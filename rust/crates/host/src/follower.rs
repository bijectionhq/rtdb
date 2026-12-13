//! The read follower process (`rtdb run` with a `follower` process section): it serves the pool reads its pool's
//! nodes relay to it (Bijection audit 7 S7). It writes, holds and moves no database.
//!
//! A follower runs only under a certificate the issuance function issued to a read follower (`PoolRole::Follower`,
//! checked at assembly), and advertises `MemberRole::Follower` in its pool's membership; a node places a database's reads on the
//! pool's followers by rendezvous (`PoolView::followers`) and relays each read over the peer protocol's adapter
//! exchange. A read carrying a client bound or a writer-certified cut is relayed here. The follower serves it from a
//! followed handle (`rtdb_cell::pool_reads::PoolReads`): a replica folds the database's log through Logkeeper, and the
//! read is answered at an admitted cut at or above its min cut, or at its exact position, once the replica has applied
//! it, or refused `rtdb/basis-ahead`. Its scope check reads the database's own log.
//! A certified head read always uses its exact cut.
//!
//! Its pool sizes its followers from the read demand its nodes publish (Bijection R13b, `crate::read_demand`), between
//! its pool class's floor, zero, and ceiling (`rtdb-pool`); a follower counts nothing. Scaled in, a follower drains
//! ([`drain`]): it takes no new relayed read, advertises itself draining, and finishes the reads in flight.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::membership::agent::{MembershipAgent, MembershipConfig, StatelessDrain};
use rtdb_cell::pool_reads::{PoolReads, PoolReadsParts};
use rtdb_cell::records::{ControlRecords, MemberRole};
use rtdb_cell::registers::Registers;
use rtdb_cell::zone_peers;
use rtdb_cell::peer::node::{AdapterIngress, FollowerHandler, FollowerRelays, PoolNodes};
use rtdb_identity::Certified;
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::database_runtime::{self, PoolRuntime};
use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::HostHandle;
use crate::logkeeper_logs::LogkeeperLogs;
use crate::process::{PoolFlight, PoolSeat, followed_attachment, follower_opener, staged_session_state_keyring};
use crate::providers::FollowerProviders;
use crate::spec::FollowerSections;
use crate::{HostedOptions, ServerDriver};

/// How long a follower's drain may take: inside its task's 30-second stop timeout (`rtdb-pool`), with time to stop after.
pub(crate) const FOLLOWER_DRAIN_WITHIN: Duration = Duration::from_secs(20);

/// A follower's drain, on `SIGTERM` (its service scaling in): it takes no new relayed read, advertises itself draining
/// so its pool's nodes place no read on it, and waits for the relayed reads in flight to finish. Its driver bounds it
/// by [`FOLLOWER_DRAIN_WITHIN`]; its member record is withdrawn when its membership agent stops.
pub(crate) async fn drain(relays: &FollowerRelays, member: &MembershipAgent) {
    relays.close();
    member.set_draining(true);
    let _ = member.renew_once().await;
    relays.drained().await;
}

/// A follower's pool ingress serves caller-bounded and writer-certified reads from followed handles.
struct FollowerAdapter {
    pool: String,
    memory: Arc<MemoryBudget>,
    /// Set once the storage domain is open, after the serving engine that routes reads here.
    reads: OnceLock<PoolReads>,
}

impl std::fmt::Debug for FollowerAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("FollowerAdapter").field("pool", &self.pool).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_adapter_server::data::adapter::AdapterIngress for FollowerAdapter {
    fn pool(&self) -> &str { &self.pool }

    async fn reader(
        &self, name: &str, principal: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin,
        read: rtdb_database::ReplicaRead,
    ) -> Result<rtdb_adapter_server::data::adapter::ReaderTarget> {
        let reads = self.reads.get()
            .ok_or_else(|| Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The follower is starting"))?;
        let (db_id, access) = reads.admit(name, principal.user_id()).await?;
        Ok(rtdb_adapter_server::data::adapter::ReaderTarget::Replica(followed_attachment(reads, db_id, &read, &self.pool, &self.memory, access).await?))
    }

    async fn writer(
        &self, _: &str, _: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin, purpose: rtdb_adapter_server::data::adapter::WriterPurpose,
    ) -> Result<rtdb_adapter_server::data::adapter::WriterTarget> {
        if matches!(purpose, rtdb_adapter_server::data::adapter::WriterPurpose::Speculative) {
            return Err(rtdb_writer::adapter_submit::not_seat());
        }
        Err(Anomaly::from_code(crate::errors::FOLLOWER_READS_ONLY, "A read follower serves caller-bounded and writer-certified reads"))
    }

    async fn recheck_certified_read(
        &self, name: &str, database: rtdb_value::coord::DatabaseId, principal: &rtdb_auth::Principal,
    ) -> Result<()> {
        let reads = self.reads.get()
            .ok_or_else(|| Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The follower is starting"))?;
        let (current, _) = reads.admit(name, principal.user_id()).await?;
        if current != database {
            return Err(Anomaly::gone("The certified database no longer serves under this name"));
        }
        Ok(())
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
    async fn admits_pool_node(&self, peer: &Certified) -> Result<bool> {
        let now = self.wall.now().as_millis().max(0);
        self.records.admits_pool_node(&self.pool, now, peer).await
    }
}

/// Assembles a read follower under one [`HostDriver`]: its log tier, its serving engine with the pool data service,
/// its read-only storage domain, its member record and its peer listener. It serves once its listener is bound and its
/// member record names its peer address.
pub(crate) async fn start_follower(sections: FollowerSections, providers: FollowerProviders) -> Result<(HostHandle, HostDriver)> {
    let FollowerProviders {
        effects, identity, certification, registers: store, heads, log, keeper_verifier, segment_keys, storage, due_keys,
        session_state, network,
    } = providers;
    let FollowerSections {
        mut configuration, allocation_limit_bytes, memory, limits, scale, peer, advertise_host, zone, cache_dir,
        member_ttl, max_followed,
    } = sections;
    let pool = rtdb_cell::peer::own_pool(&identity.scope())?;
    let cell = Cell::new(identity.scope().cell.to_string());
    let node = NodeId::new(identity.node().to_string());
    let registers = Registers::new(store.clone()).with_unprovisioned_access(configuration.unprovisioned_attachments);
    let records = registers.control_records();
    records.require_versioned_terminal_evidence(&cell).await?;
    let runtime = database_runtime::install();
    let logs = LogkeeperLogs::over(&identity, &storage.domain, log, heads, records, limits, scale, keeper_verifier,
        segment_keys, Arc::clone(&storage.key_home), None, runtime.frame_facts(), &effects)?;
    if let Err(error) = logs.refresh_keepers().await {
        tracing::warn!(code = %error.code.name, "The keeper hints could not be read at startup; the follower retries");
    }
    let heads = rtdb_adapter_server::cell::heads::route::NodeHeads::new(rtdb_cell::head_access::HeadAccess::new(
        registers.clone(), logs.clone(), Some((pool.clone(), logs.pool_feed())), cell.clone(),
    ), runtime.cut_verifier(), runtime.frame_facts());
    configuration = configuration.with_adapter_heads(Arc::clone(&heads));
    configuration.trust_roots = Some(heads.clone());
    // The storage domain is opened from the configuration as given, before the follower's own adjustments below.
    let storage_configuration = configuration.clone();
    // The serving engine is reached only through the peer relay.
    if let Some(server) = configuration.server.as_mut() { server.host = std::net::Ipv6Addr::LOCALHOST.to_string(); server.ssl = None; }
    if let Some(flight) = configuration.flight_sql.as_mut() { flight.host = std::net::Ipv6Addr::LOCALHOST.to_string(); }
    if configuration.disk_cache.is_none() {
        configuration.disk_cache = Some(crate::config::DiskCacheSettings { path: cache_dir, maximum_bytes: Some(1 << 30), maximum_ratio: 0.5 });
    }
    // A follower compacts nothing: the writer's node or the pool's workers do.
    configuration.compactor.threads = 0;
    configuration.node_options(allocation_limit_bytes)?;
    let cache_root = configuration.disk_cache.as_ref().map(|cache| cache.path.clone());
    let adapter = Arc::new(FollowerAdapter { pool: pool.as_str().to_owned(), memory: Arc::clone(&memory), reads: OnceLock::new() });
    let pool_data = rtdb_adapter_server::data::service::PoolData { ingress: adapter.clone(), heads: Arc::clone(&heads), successor: None };
    let placed = HostedOptions { pool_data: Some(pool_data), key_home: Some(Arc::clone(&storage.key_home)), ..Default::default() };
    let session_state = staged_session_state_keyring(&session_state).await?;
    let (server, server_driver) = Box::pin(ServerDriver::open_hosted_application(
        configuration, allocation_limit_bytes, Arc::clone(&memory), placed, session_state, effects.clone(), network.clone(),
    )).await?;
    let opened = async {
        let own_log = logs.lifecycle_logs().pools.of(&pool).await?;
        let parent_roots = logs.lifecycle_logs().parent_roots
            .unwrap_or_else(|| Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached()));
        let opener = follower_opener(
            &storage_configuration, storage, &memory, server.disk_cache(), &effects,
            PoolSeat { registers: &registers, pool: &pool, node: &node, cell: cell.clone() },
            parent_roots,
            crate::resources::reclaim_incidents(server.metrics())?,
            &runtime,
        )?;
        let grants = rtdb_cell::grant_roots::GrantSource::new(registers.shared().clone(), cell.clone(), pool.clone());
        let roots = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(effects.monotonic()), grants, due_keys);
        let rotations = rtdb_cell::grant_roots::GrantRotations::new(registers.shared().clone(), cell.clone(), pool.clone());
        heads.attach_pool_watch(pool.to_string(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), roots.freshness());
        Ok::<_, Anomaly>((own_log, opener, roots, rotations))
    }.await;
    let (own_log, opener, roots, rotations) = match opened {
        Ok(opened) => opened,
        Err(error) => {
            server.shutdown();
            return Err(error);
        }
    };
    let installed = runtime.connect_follower(PoolRuntime {
        network: &network, identity: &identity, registers: &registers, log: &own_log, pool: &pool, effects: &effects,
    })?;
    let (opener, home) = match installed {
        Some(install) => (opener.reattached(|ports| ports.database_runtimes = install.runtimes), Some(install.home)),
        None => (opener, None),
    };
    let _ = adapter.reads.set(PoolReads::new(PoolReadsParts {
        cell, pool: pool.clone(), registers: registers.clone(), log: own_log, opener, max_followed, home,
        unprovisioned_access: storage_configuration.unprovisioned_attachments,
    }));
    let flight = server.flight().map(|handle| Arc::new(PoolFlight(handle.clone())) as Arc<dyn AdapterIngress>);
    let listener = network.bind(peer.into()).await?;
    let peer_address = listener.local_addr();
    let addr = rtdb_cell::peer::advertised(&peer_address, advertise_host.as_deref())?;
    let cache = match (server.disk_cache(), cache_root) {
        (Some(_), Some(root)) => Some(zone_peers::cache_lifetime(&root)?.as_uuid().hyphenated().to_string()),
        _ => None,
    };
    let Supervision { mut driver, commands, lifecycle } = HostDriver::supervise();
    let cancellation = driver.cancellation();
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move { roots.follow(rotations, cancellation).await; Ok(()) });
    }
    {
        let routes = heads.route_view_follower();
        let clock = Arc::clone(effects.monotonic());
        let cancellation = cancellation.clone();
        driver.spawn(async move { routes.run(clock, cancellation).await; Ok(()) });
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
            schemas: runtime.schemas()?.advertised(),
            draining: false,
        },
        MembershipConfig::new(member_ttl, MEMBER_DISPLACED_PARK)?,
        ControlRecords::new(store),
        Arc::new(StatelessDrain),
    )?);
    let relays = FollowerRelays::new();
    {
        let (relays, member) = (Arc::clone(&relays), Arc::clone(&member));
        driver.drain_with(FOLLOWER_DRAIN_WITHIN, Box::pin(async move { drain(&relays, &member).await; }));
    }
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move {
            let _ = member.run(cancellation).await;
            Ok(())
        });
    }
    let roots_rotated = {
        let heads = Arc::clone(&heads);
        Arc::new(move |version| heads.roots_rotated(version)) as Arc<dyn Fn(u64) + Send + Sync>
    };
    let pool_nodes = Arc::new(MemberNodes { pool: pool.clone(), records: registers.control_records(), wall: Arc::clone(effects.wall()) });
    let handler = Arc::new(FollowerHandler { pool_nodes, flight, roots_rotated, relays });
    driver.spawn(rtdb_cell::peer::serve(listener, effects.monotonic().clone(), identity, Arc::clone(effects.wall()), handler, cancellation.clone()));
    {
        let server = server.clone();
        driver.stop_with(move || server.shutdown());
    }
    driver.hold(certification);
    {
        let monotonic = Arc::clone(effects.monotonic());
        let node_id = node.as_str().to_owned();
        driver.ready_with(Box::pin(async move {
            loop {
                let record = registers.control_records().read_member(&pool, &node).await?.map(|tagged| tagged.value);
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


#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_adapter_server::data::adapter::AdapterIngress;
    use rtdb_grpc::origin::RequestOrigin;

    fn principal() -> Arc<rtdb_auth::Principal> {
        rtdb_auth::Principal::configured(
            rtdb_auth::AccountIdentity::Local(rtdb_auth::UserName::new("rtdb").unwrap()),
            rtdb_auth::AccessPolicy::new(
                rtdb_trust::rights::RightSet::only(rtdb_trust::rights::Right::Read).with(rtdb_trust::rights::Right::Write),
                Default::default(),
            ),
            &MemoryBudget::new(1 << 20),
        )
        .unwrap()
    }

    fn relayed() -> RequestOrigin {
        RequestOrigin { relayed: true, ..RequestOrigin::default() }
    }

    #[tokio::test]
    async fn a_follower_refuses_every_writer_call() {
        let adapter = FollowerAdapter { pool: "app".into(), memory: MemoryBudget::new(1 << 22), reads: OnceLock::new() };
        let principal = principal();
        for purpose in [rtdb_adapter_server::data::adapter::WriterPurpose::Serving, rtdb_adapter_server::data::adapter::WriterPurpose::Erasure] {
            assert!(adapter.writer("db", &principal, relayed(), purpose).await.is_err());
        }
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
            MemberRole::Follower { addr: "[fd00::7]:3001".into(), cache: None, schemas: Default::default(), draining: false },
            MembershipConfig::new(Duration::from_secs(15), MEMBER_DISPLACED_PARK).unwrap(),
            records.clone(),
            Arc::new(StatelessDrain),
        ).unwrap();
        member.renew_once().await;
        let now = rtdb_effects::system::wall().now().as_millis();
        assert!(records.read_member(&pool, &node).await.unwrap().unwrap().value.is_follower(now, None));

        let relays = FollowerRelays::new();
        let in_flight = relays.admit().expect("an admitting follower takes a relayed read");
        let mut drained = Box::pin(drain(&relays, &member));
        assert!(tokio::time::timeout(Duration::from_millis(50), &mut drained).await.is_err(), "a drain waits for the relayed read in flight");
        assert!(relays.admit().is_none(), "a draining follower takes no new relayed read");
        let record = records.read_member(&pool, &node).await.unwrap().unwrap().value;
        assert!(record.draining() && !record.is_follower(now, None), "a draining follower is no longer placed on");

        drop(in_flight);
        drained.await;
        assert_eq!(relays.admission(), rtdb_cell::peer::node::RelayAdmission::Draining { in_flight: 0 });
    }
}
