//! The read follower process (`rtdb run` with a `follower` process section): it serves the pool reads its pool's
//! nodes relay to it. It writes, holds and moves no database.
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
//! Its pool sizes its followers from the read demand its nodes publish (`crate::read_demand`), between
//! its pool class's floor, zero, and ceiling (`rtdb-pool`); a follower counts nothing. Scaled in, a follower drains
//! ([`drain`]): it takes no new relayed read, advertises itself draining, and finishes the reads in flight.

use rtdb_adapter_server::cell::heads::{collaborators::CellHeadsCollaborators, route::{NodeHeads, PoolWatch}};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_membership::membership::agent::{MembershipAgent, MembershipConfig, StatelessDrain};
use rtdb_cell::pool_reads::{PoolReads, PoolReadsParts};
use rtdb_cell_records::records::{ControlRecords, MemberRole};
use rtdb_cell_due::due_store::DueStore;
use rtdb_cell::zone_peers;
use rtdb_cell::peer::served_claims::ServedByPool;
use rtdb_cell::peer::node::{AdapterIngress, FollowerHandler, FollowerRelays, PoolNodes};
use rtdb_identity::Certified;
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::database_runtime;
use crate::driver::{Addresses, HostDriver, Supervision};
use crate::handle::HostHandle;
use crate::logkeeper_logs::LogkeeperLogs;
use crate::process::{PoolGrpc, PoolSeat, followed_attachment, follower_opener, staged_session_state_keyring};
use crate::providers::FollowerProviders;
use crate::spec::FollowerSections;
use crate::{HostedOptions, ServerDriver};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod follower_step;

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
    node: NodeId,
    pool: String,
    memory: Arc<MemoryBudget>,
    /// Set once the storage domain is open, after the serving engine that routes reads here.
    reads: OnceLock<PoolReads>,
}

impl FollowerAdapter {
    fn new(node: NodeId, pool: String, memory: Arc<MemoryBudget>) -> Self {
        Self { node, pool, memory, reads: OnceLock::new() }
    }
}

impl std::fmt::Debug for FollowerAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("FollowerAdapter").field("pool", &self.pool).finish_non_exhaustive()
    }
}

#[async_trait::async_trait]
impl rtdb_adapter_server::data::adapter::AdapterIngress for FollowerAdapter {
    fn pool(&self) -> &str { &self.pool }

    fn serving_node(&self) -> Option<String> { Some(self.node.as_str().to_owned()) }

    async fn reader(
        &self, name: &str, principal: &rtdb_auth::Principal, _: rtdb_grpc::origin::RequestOrigin,
        read: rtdb_attachment::read_bound::ReplicaRead,
    ) -> Result<rtdb_adapter_server::data::adapter::ReaderTarget> {
        let reads = self.reads.get()
            .ok_or_else(|| Anomaly::from_code(crate::errors::ADAPTER_STARTING, "The follower is starting"))?;
        let (db_id, access) = reads.admit(name, principal.tenant_member(), principal.capability()).await?;
        let attachment = followed_attachment(reads, db_id, &read, &self.pool, &self.memory, access).await?;
        Ok(rtdb_adapter_server::data::adapter::ReaderTarget::Replica { attachment, hold: None })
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
        let (current, _) = reads.admit(name, principal.tenant_member(), principal.capability()).await?;
        if !follower_step::still_names(current.uuid().as_u128(), database.uuid().as_u128()) {
            return Err(Anomaly::gone("The certified database no longer serves under this name"));
        }
        Ok(())
    }
}

/// The follower's pool's current nodes, by their member records: only they relay reads here.
struct MemberNodes {
    cell: Cell,
    pool: Pool,
    records: ControlRecords,
    wall: Arc<dyn logkeeper_effects::WallClock>,
}

#[async_trait::async_trait]
impl PoolNodes for MemberNodes {
    async fn admits_pool_node(&self, peer: &Certified) -> Result<bool> {
        rtdb_cell_membership::membership::Membership::admits_data_peer(&self.records, &self.cell, &self.pool, self.wall.as_ref(), peer).await
    }
}

/// The port through which a process that writes nothing asks the nodes of its pool to keep its served claims.
pub(crate) fn served_by_pool(
    network: &Arc<dyn rtdb_net::Network>, identity: &rtdb_identity::NodeIdentity, effects: &rtdb_effects::Effects,
    records: ControlRecords, cell: &Cell, pool: &Pool,
) -> Result<Arc<ServedByPool>> {
    let dialer = rtdb_cell::peer::Dialer::new(network.clone(), identity.clone(), SERVED_CLAIM_DIAL, Arc::clone(effects.wall()))?;
    Ok(ServedByPool::new(dialer, records, cell.clone(), pool.clone()))
}

/// Assembles a read follower under one [`HostDriver`]: its log tier, its serving engine with the pool data service,
/// its read-only storage domain, its member record and its peer listener. It serves once its listener is bound and its
/// member record names its peer address.
pub(crate) async fn start_follower(sections: FollowerSections, providers: FollowerProviders, supervision: Supervision) -> Result<(HostHandle, HostDriver)> {
    let FollowerProviders {
        effects, cloudwatch, identity, certification, registers: store, heads, log, keeper_verifier, segment_keys, log_key_home,
        storage, due_keys, session_state, network,
    } = providers;
    let FollowerSections {
        mut configuration, allocation_limit_bytes, memory, limits, scale, peer, advertise_host, zone, cache_dir,
        member_ttl, max_followed,
    } = sections;
    let pool = rtdb_cell::peer::own_pool(&identity.scope())?;
    let cell = Cell::new(identity.scope().cell.to_string());
    let node = NodeId::new(identity.node().to_string());
    let registers = DueStore::on(
        rtdb_cell_records::registers::Registers::new(store.clone()), effects.entropy().clone(), Some(storage.database_secrets(&effects)),
    );
    let records = registers.control_records();
    records.require_versioned_terminal_evidence(&cell).await?;
    let runtime = database_runtime::install();
    // A follower writes nothing, so nodes of its pool keep what it serves, and it does not start until one can.
    let claims = served_by_pool(&network, &identity, &effects, records.clone(), &cell, &pool)?;
    let opened_media = storage.opened.clone();
    let logs = LogkeeperLogs::over(&identity, &storage.domain, log, heads, records, limits, scale, keeper_verifier,
        segment_keys, None, None, runtime.frame_facts(), &effects, Some(claims.clone()))?;
    if let Err(error) = logs.refresh_keepers().await {
        tracing::warn!(code = %error.code.name, "The keeper hints could not be read at startup; the follower retries");
    }
    claims.open().await?;
    let grants = rtdb_cell_records::grant_roots::GrantSource::new(registers.directory().shared().clone(), cell.clone(), pool.clone());
    let roots = rtdb_trust::trust_roots::follower::TrustRootFollower::with_proof_clock(
        crate::proof_clock::of(effects.monotonic(), Some(logs.wall_gap())), grants, due_keys,
    );
    let heads = NodeHeads::new(rtdb_cell::head_access::HeadAccess::new(
        registers.clone(), logs.clone(), Some((pool.clone(), logs.pool_feed())), cell.clone(),
    ), runtime.frame_facts(), CellHeadsCollaborators {
        pool_watch: Some(PoolWatch::new(
            pool.to_string(), Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), roots.freshness(),
        )),
        census_client_roots: configuration.census_client_roots.clone(),
        ..Default::default()
    });
    configuration = configuration.with_adapter_heads(Arc::clone(&heads)).with_cloudwatch(cloudwatch);
    configuration.cell_trust = Some(crate::config::CellTrust {
        realm: rtdb_domain::names::CellName::try_from(cell.as_str().to_owned())?, roots: heads.clone(),
    });
    // The storage domain is opened from the configuration as given, before the follower's own adjustments below.
    let storage_configuration = configuration.clone();
    // A follower is reached only through the peer relay, which carries gRPC alone.
    configuration.pgwire = None;
    if configuration.disk_cache.is_none() {
        configuration.disk_cache = Some(crate::config::DiskCacheSettings { path: cache_dir, maximum_bytes: Some(1 << 30), maximum_ratio: 0.5 });
    }
    // A follower compacts nothing: the writer's node or the pool's workers do.
    configuration.compactor.threads = 0;
    configuration.node_options(allocation_limit_bytes)?;
    let cache_root = configuration.disk_cache.as_ref().map(|cache| cache.path.clone());
    let adapter = Arc::new(FollowerAdapter::new(node.clone(), pool.as_str().to_owned(), Arc::clone(&memory)));
    let pool_data = rtdb_adapter_server::data::service::PoolData { ingress: adapter.clone(), heads: Arc::clone(&heads) };
    let placed = HostedOptions { pool_data: Some(pool_data), key_homes: vec![storage.key_home.clone(), log_key_home], ..Default::default() };
    let session_state = staged_session_state_keyring(&session_state).await?;
    let ((server, mut server_driver), ()) = Box::pin(ServerDriver::open_hosted_application_with(
        configuration, allocation_limit_bytes, Arc::clone(&memory), session_state, effects.clone(), network.clone(),
        crate::metric_export::Process::placed(crate::metric_export::Role::Follower, &identity),
        |_, _, _| Ok((placed, ())),
    )).await?;
    let opened = async {
        let lifecycle = logs.lifecycle_logs();
        let own_log = lifecycle.pools.of(&pool).await?;
        let parent_roots = crate::process::root_resolver(&lifecycle)?;
        let opener = follower_opener(
            &storage_configuration, storage, &memory, server.disk_cache(), &effects,
            PoolSeat { replication: own_log.verifier.now().replication(), registers: &registers, pool: &pool, node: &node, cell: cell.clone() },
            parent_roots,
            crate::resources::reclaim_incidents(server.metric_registry())?,
            &runtime,
        )?;
        Ok::<_, Anomaly>((own_log, opener))
    }.await;
    let (own_log, opener) = match opened {
        Ok(opened) => opened,
        Err(error) => {
            server.shutdown();
            return Err(error);
        }
    };
    heads.bind_seal_history(rtdb_cell_records::seal_history::SealHistory::new(
        opener.buffers().object_store().clone(), opener.domain_name().into(),
    ));
    // A follower's one cut-view opener, for its family member reads; its bound is the databases it may follow at once.
    let views = rtdb_cell::cut_views::CutViews::new(
        pool.clone(), own_log, opener.clone(), Arc::clone(&opener.settings().memory),
        follower_step::view_bytes(opener.settings().cache_bytes), max_followed,
    );
    let _ = adapter.reads.set(PoolReads::new(PoolReadsParts {
        cell: cell.clone(), registers: registers.clone(), views, max_followed,
    }));
    let grpc = server.grpc().map(|handle| Arc::new(PoolGrpc(handle.clone())) as Arc<dyn AdapterIngress>);
    let listener = network.bind(peer.into()).await?;
    let peer_address = listener.local_addr();
    let addr = rtdb_cell::peer::advertised(&peer_address, advertise_host.as_deref())?;
    let cache = follower_step::told_cache(server.disk_cache().is_some(), cache_root)
        .map(|root| zone_peers::cache_lifetime(&root, effects.entropy().as_ref())).transpose()?
        .map(|lifetime| lifetime.as_uuid().hyphenated().to_string());
    let Supervision { mut driver, commands, lifecycle } = supervision;
    driver.register_probe(&server)?;
    let cancellation = driver.cancellation();
    {
        let cancellation = cancellation.clone();
        driver.spawn(async move { roots.follow(cancellation).await; Ok(()) });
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
    driver.watch(server_driver.export());
    driver.spawn(server_driver.run());
    let member = Arc::new(MembershipAgent::new(
        effects.entropy().as_ref(),
        Arc::clone(effects.monotonic()),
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
        identity.role(),
        MembershipConfig::new(member_ttl, MEMBER_DISPLACED_PARK)?,
        ControlRecords::new(store),
        Arc::new(StatelessDrain),
    )?.with_opened(opened_media));
    let relays = FollowerRelays::new();
    {
        let (relays, member) = (Arc::clone(&relays), Arc::clone(&member));
        driver.drain_with(FOLLOWER_DRAIN_WITHIN, Box::pin(async move { drain(&relays, &member).await; }));
    }
    {
        let (entering, cancellation) = (Arc::clone(&member), cancellation.clone());
        driver.enter_with(async move { entering.enter(&cancellation).await });
    }
    {
        let cancellation = cancellation.clone();
        driver.spawn(member.run(cancellation));
    }
    let roots_rotated = {
        let heads = Arc::clone(&heads);
        Arc::new(move |version| heads.roots_rotated(version)) as Arc<dyn Fn(u64) + Send + Sync>
    };
    let pool_nodes = Arc::new(MemberNodes { cell: cell.clone(), pool: pool.clone(), records: registers.control_records(), wall: Arc::clone(effects.wall()) });
    let controls = rtdb_cell::peer::control_entries::ControlEntries::new(
        registers.control_records(), cell.clone(), Arc::clone(effects.wall()), Arc::clone(effects.monotonic()),
    );
    let handler = Arc::new(FollowerHandler { pool_nodes, grpc, roots_rotated, controls, relays });
    let accepts = driver.count_accepts(&server, "peer")?;
    driver.spawn(rtdb_cell::peer::serve(listener, accepts, effects.monotonic().clone(), identity, Arc::clone(effects.wall()), handler, cancellation.clone()));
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
                if record.is_some_and(|record| follower_step::member_serves(record.addr() == addr, record.draining())) {
                    return Ok(Addresses { peer: Some(peer_address), node: Some(node_id), ..Addresses::default() });
                }
                monotonic.sleep(MEMBERSHIP_POLL).await;
            }
        }));
    }
    Ok((HostHandle::new(commands, lifecycle, None), driver))
}

const SERVED_CLAIM_DIAL: Duration = Duration::from_secs(2);

/// How long a displaced follower may take to stop admitting reads before it exits.
const MEMBER_DISPLACED_PARK: Duration = Duration::from_secs(5);

/// How often a starting follower reads its member record until it names the follower's peer address.
const MEMBERSHIP_POLL: Duration = Duration::from_millis(100);


#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_adapter_server::data::adapter::AdapterIngress;
    use rtdb_grpc::origin::RequestOrigin;

    async fn principal() -> Arc<rtdb_auth::Principal> {
        use rtdb_auth::{AuthConfig, Authenticator, Secret};
        let auth = Authenticator::open(AuthConfig::SingleRootUser { password: Secret::new("fixture") },
            MemoryBudget::new(1 << 20), rtdb_effects::system::monotonic(), None).await.unwrap();
        auth.verify_password("rtdb", "fixture").await.unwrap()
    }

    fn relayed() -> RequestOrigin {
        RequestOrigin { relayed: true, ..RequestOrigin::default() }
    }

    #[tokio::test]
    async fn a_follower_refuses_every_writer_call() {
        let adapter = FollowerAdapter::new(
            NodeId::new("follower".to_owned()),
            "app".into(),
            MemoryBudget::new(1 << 22),
        );
        let principal = principal().await;
        for purpose in [rtdb_adapter_server::data::adapter::WriterPurpose::Serving, rtdb_adapter_server::data::adapter::WriterPurpose::Erasure] {
            assert!(adapter.writer("db", &principal, relayed(), purpose).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_scaled_in_follower_advertises_draining_refuses_new_relays_and_finishes_those_in_flight() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (pool, node) = (Pool::new("app"), NodeId::new("follower-1"));
        let member = MembershipAgent::new(
            rtdb_effects::system::entropy().as_ref(),
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
            pool.clone(),
            node.clone(),
            "z1".into(),
            MemberRole::Follower { addr: "[fd00::7]:3001".into(), cache: None, schemas: Default::default(), draining: false },
            rtdb_identity::PoolRole::Follower,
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
