//! The control plane's side of the zone peer cache (storage `peer_cache`): which of the zone's nodes and workers
//! serve their disk caches, the identity each cache is ranked by, and the verified listener this process serves its
//! own cache on.
//!
//! The peer cache is a pure hint. A peer answers only from its own caches and every byte it returns is checked against
//! the object's published digests, so a stale roster, a wrong zone or a forged member item costs a slower read, never a
//! wrong one.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use rtdb_columnar::MemoryBudget;
use rtdb_directory::{Domain, MemberItem, MemberState, Millis, NodeId as MemberNode, Pool, Read, Table};
use rtdb_identity::{NodeIdentity, Role, admit_roles};
use rtdb_server::config::PeerCacheSettings;
use rtdb_storage::disk_cache::DiskCache;
use rtdb_storage::peer_cache::{NodeId, ZonePeers};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::candidates::now_ms;

/// The default `--peer-cache-port` of nodes and workers: after the peer listener (3001) and the jobs listener (3002).
pub const PEER_CACHE_PORT: u16 = 3003;

/// How long the zone's peer list is reused before the roster is read again, as `RosterWorkers` does for jobs.
const PEERS_FRESH: Duration = Duration::from_secs(5);

/// The file, inside the disk cache's directory, that keeps the cache's lifetime across restarts. The disk cache leaves
/// names it does not own alone.
const CACHE_LIFETIME: &str = ".rtdb-cache-id";

/// The peer cache's identity of a member whose cache lifetime (or, failing that, node id) is `id`.
///
/// `Uuid::as_u128` is big-endian, so `NodeId`'s order, its `{:032x}` form that `PeerFetch` ranks by, and the UUID's
/// own hyphenated text that `candidates::rank` breaks ties on all sort the same way.
pub fn peer_node(id: Uuid) -> NodeId { NodeId(id.as_u128()) }

/// The lifetime of the disk cache at `root`: the UUID kept next to its regions, or a new one kept there now.
///
/// The process's node id is its ECS task id, fixed by the issuance function, so it cannot outlive the task. This id
/// outlives the process whenever the cache directory does, and `rank` orders members by it, so a restart that keeps
/// its NVMe cache keeps its place in every placement and peer order. Call it only with the cache open: the cache's
/// exclusive lock on `root` keeps a second process from advertising the same id.
pub fn cache_lifetime(root: &Path) -> Result<Uuid> {
    let path = root.join(CACHE_LIFETIME);
    match std::fs::read_to_string(&path) {
        Ok(text) => match Uuid::try_parse(text.trim()) {
            Ok(id) => return Ok(id),
            Err(_) => tracing::warn!(path = %path.display(), "The disk cache's lifetime file is malformed; starting a new lifetime"),
        },
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io(error)),
    }
    let id = Uuid::new_v4();
    let staged = root.join(format!("{CACHE_LIFETIME}.tmp"));
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&staged).map_err(io)?;
        file.write_all(id.hyphenated().to_string().as_bytes()).map_err(io)?;
        file.sync_all().map_err(io)?;
    }
    std::fs::rename(&staged, &path).map_err(io)?;
    Ok(id)
}

/// The zone's peers from the P4 roster: the node and worker members of this process's pool (`member#<pool>#…`) and the
/// workers of its storage domain (`worker#<domain>#…`) that are in its zone, `Serving`, unexpired by this process's
/// clock and advertise a peer-cache address. Read eventually consistently and reused for `PEERS_FRESH`; a stale list is
/// served while one refresh runs in the background, because `ZonePeers::peers` is called on the read path and never
/// waits.
pub struct RosterPeers {
    table: Arc<dyn Table>,
    pool: Pool,
    domain: Domain,
    zone: String,
    this: Weak<Self>,
    snapshot: parking_lot::Mutex<Snapshot>,
    refreshing: AtomicBool,
}

#[derive(Default)]
struct Snapshot {
    read_at: Option<Instant>,
    peers: Vec<(NodeId, SocketAddr, Millis)>,
}

impl RosterPeers {
    pub fn new(table: Arc<dyn Table>, pool: Pool, domain: Domain, zone: String) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            table, pool, domain, zone, this: this.clone(), snapshot: parking_lot::Mutex::default(), refreshing: AtomicBool::new(false),
        })
    }

    /// Reads the roster now. A failed read keeps the previous list until the next refresh.
    pub async fn refresh(&self) {
        match self.read().await {
            Ok(peers) => *self.snapshot.lock() = Snapshot { read_at: Some(Instant::now()), peers },
            Err(error) => {
                tracing::debug!(code = %error.code, "Could not read the zone's peer caches; keeping the previous list");
                self.snapshot.lock().read_at = Some(Instant::now());
            }
        }
    }

    async fn read(&self) -> Result<Vec<(NodeId, SocketAddr, Millis)>> {
        let members = self.table.query_members(&self.pool, Read::Eventual).await?;
        let workers = self.table.query_workers(&self.domain, Read::Eventual).await?;
        let mut peers: BTreeMap<NodeId, (SocketAddr, Millis)> = BTreeMap::new();
        for (node, versioned) in members.into_iter().chain(workers) {
            let Some((id, addr)) = self.peer(&node, &versioned.value) else { continue };
            let expires_at = versioned.value.expires_at;
            peers.entry(id).and_modify(|entry| if entry.1 < expires_at { *entry = (addr, expires_at) }).or_insert((addr, expires_at));
        }
        Ok(peers.into_iter().map(|(id, (addr, expires_at))| (id, addr, expires_at)).collect())
    }

    /// The peer-cache identity and address of one member item, if it is a serving peer of this zone.
    fn peer(&self, node: &MemberNode, item: &MemberItem) -> Option<(NodeId, SocketAddr)> {
        if item.zone != self.zone || item.state != MemberState::Serving { return None; }
        let addr = item.peer_cache.as_deref()?.parse().ok()?;
        let id = Uuid::try_parse(item.rank_id(node)).ok()?;
        Some((peer_node(id), addr))
    }
}

impl ZonePeers for RosterPeers {
    fn peers(&self) -> Vec<(NodeId, SocketAddr)> {
        let (stale, peers): (bool, Vec<(NodeId, SocketAddr)>) = {
            let snapshot = self.snapshot.lock();
            let now = now_ms();
            let stale = snapshot.read_at.is_none_or(|at| at.elapsed() >= PEERS_FRESH);
            (stale, snapshot.peers.iter().filter(|(_, _, expires_at)| *expires_at > now).map(|(id, addr, _)| (*id, *addr)).collect())
        };
        if stale
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
            && let Some(this) = self.this.upgrade()
            && !self.refreshing.swap(true, Ordering::AcqRel)
        {
            runtime.spawn(async move {
                this.refresh().await;
                this.refreshing.store(false, Ordering::Release);
            });
        }
        peers
    }
}

/// What one process brings to its zone's peer cache.
pub struct PeerCache<'a> {
    pub identity: &'a NodeIdentity,
    pub table: Arc<dyn Table>,
    pub domain: Domain,
    pub zone: String,
    pub settings: &'a PeerCacheSettings,
    pub cache: Arc<DiskCache>,
    /// The cache's lifetime, from [`cache_lifetime`].
    pub lifetime: Uuid,
    pub memory: &'a Arc<MemoryBudget>,
    /// Where the verified peer-cache listener binds.
    pub bind: SocketAddr,
    pub advertise_host: Option<&'a str>,
}

/// Joins the zone's peer cache unless `peerCache.enabled` is false: `cache` asks the zone's peers before its provider,
/// and serves them on `bind` until `cancellation`. Both directions use the job protocol's mTLS with this process's
/// certificate, admitting only `node` and `worker` certificates of its own cell. Answers the address to advertise as
/// the member item's `peer_cache`.
pub async fn join(peer: PeerCache<'_>, cancellation: CancellationToken, tasks: &mut JoinSet<Result<()>>) -> Result<Option<String>> {
    if !peer.settings.enabled { return Ok(None); }
    let pool = crate::candidates::own_pool(&peer.identity.scope())?;
    let admitted = || admit_roles(peer.identity.scope().cell, &[Role::Node, Role::Worker]);
    let peers = RosterPeers::new(peer.table, pool, peer.domain, peer.zone);
    peers.refresh().await;
    let client = peer.identity.client_config(admitted())?;
    rtdb_server::peer_cache::attach_peer_cache(peer.settings, &peer.cache, peer_node(peer.lifetime), peers, client, peer.memory)?;
    let server = peer.identity.server_config(admitted())?;
    let listener = TcpListener::bind(peer.bind).await.map_err(io)?;
    let advertised = crate::process::advertised(listener.local_addr().map_err(io)?, peer.advertise_host)?;
    if advertised.parse::<SocketAddr>().is_err() {
        tracing::warn!(%advertised, "The peer cache is advertised by name; zone peers reach only IP:PORT addresses");
    }
    tasks.spawn(rtdb_server::peer_cache::serve_peer_cache(listener, server, peer.cache, cancellation));
    Ok(Some(advertised))
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/peer-cache", error.to_string()) }
