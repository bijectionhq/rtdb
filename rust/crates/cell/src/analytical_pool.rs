//! Disaggregated stateless analytical reader pool advertisement, routing, and cut-pinned opening.
//!
//! Object roles (per `rtdb-object-boundaries`):
//! - [`AnalyticalReaderEndpoint`], [`AnalyticalPoolRole`], [`AnalyticalPoolSnapshot`]: immutable values.
//! - [`AnalyticalReaderDirectory`]: **Monitor Object** publishing atomic snapshots of live, undrained
//!   stateless analytical reader endpoints for parallel Flight SQL `GetFlightInfo` planning.
//!
//! A reader opens every read as a cut view through the pool's one opener, [`crate::cut_views::CutViews`].

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use rtdb_cell_membership::membership::PoolView;
use rtdb_cell_registers::records::{MemberRecord, MemberRole};
use rtdb_database::serving::ServingRole;
use rtdb_domain::names::NodeId;
use rtdb_store::register::Pool;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod analytical_pool_step;

use analytical_pool_step::Refusal;

/// One advertised stateless analytical Flight SQL reader endpoint inside a pool.
#[derive(Clone, Debug, PartialEq)]
pub struct AnalyticalReaderEndpoint {
    pub node: NodeId,
    /// Arrow Flight endpoint URI (for example `grpc+tls://reader-1.pool.internal:50051`).
    pub uri: String,
    pub zone: String,
    /// Load in `[0.0, 1.0]`; higher headroom (`1.0 - utilization`) ranks ahead in rendezvous selection.
    pub utilization: f64,
    pub draining: bool,
}

impl AnalyticalReaderEndpoint {
    /// Builds a validated analytical reader endpoint, rejecting empty URIs or non-finite/out-of-range utilization.
    pub fn new(node: NodeId, uri: impl Into<String>, zone: impl Into<String>, utilization: f64) -> Result<Self> {
        let uri = uri.into();
        // No range holds a NaN, and this one holds no infinity.
        let loaded = (0.0..=1.0).contains(&utilization);
        if let Some(refusal) = analytical_pool_step::endpoint_refusal(!uri.trim().is_empty(), loaded) {
            return Err(refused(refusal));
        }
        Ok(Self {
            node,
            uri,
            zone: zone.into(),
            utilization,
            draining: false,
        })
    }

    pub fn headroom(&self) -> f64 {
        (1.0 - self.utilization).clamp(0.0, 1.0)
    }

    pub fn is_eligible(&self) -> bool {
        !self.draining
    }
}

fn refused(refusal: Refusal) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), match refusal {
        Refusal::Address => "Analytical reader endpoint URI must be non-empty",
        Refusal::Load => "Analytical reader utilization must lie in [0.0, 1.0]",
    })
}

/// Sealed analytical pool role held by a process.
#[derive(Clone, Debug, PartialEq)]
pub enum AnalyticalPoolRole {
    /// Plans parallel analytical queries and assigns slices to live stateless analytical readers.
    Coordinator,
    /// Stateless read-only analytical reader holding no writer tenure and no Logkeeper write seat.
    StatelessReader {
        endpoint: AnalyticalReaderEndpoint,
        max_memory_bytes: usize,
        cache_bytes: usize,
    },
}

impl AnalyticalPoolRole {
    /// Returns the corresponding sealed [`ServingRole`] for this pool role.
    pub fn serving_role(&self) -> ServingRole {
        match self {
            Self::Coordinator => ServingRole::ReadWrite,
            Self::StatelessReader { .. } => ServingRole::StatelessAnalytical,
        }
    }

    /// Whether this role is a stateless read-only analytical reader (no writer seat, writes refused).
    pub fn is_stateless_reader(&self) -> bool {
        matches!(self, Self::StatelessReader { .. })
    }

    /// Refuses any write or writer-seat acquisition on a stateless analytical reader role.
    pub fn require_writer_capable(&self) -> Result<()> {
        if self.is_stateless_reader() {
            return Err(Anomaly::from_code(
                rtdb_adapter_feeds::errors::FOLLOWER_SOURCE,
                "Stateless analytical reader role holds no writer tenure and refuses writes",
            ));
        }
        Ok(())
    }
}

/// Immutable published snapshot of a pool's advertised stateless analytical reader endpoints.
#[derive(Clone, Debug, PartialEq)]
pub struct AnalyticalPoolSnapshot {
    pub pool: Pool,
    pub generation: u64,
    pub endpoints: Vec<AnalyticalReaderEndpoint>,
}

impl AnalyticalPoolSnapshot {
    /// Deterministically ranks live, undrained analytical reader endpoints for `database_id`
    /// using headroom-weighted rendezvous hashing and returns up to `max_endpoints` endpoints.
    pub fn select_endpoints(&self, database_id: DatabaseId, max_endpoints: u32) -> Vec<AnalyticalReaderEndpoint> {
        let mut eligible: Vec<(f64, [u8; 32], &AnalyticalReaderEndpoint)> = self
            .endpoints
            .iter()
            .filter(|endpoint| endpoint.is_eligible())
            .map(|endpoint| {
                let hash = rendezvous_hash(database_id, endpoint.node);
                let unit = hash_unit_f64(&hash);
                let weight = endpoint.headroom().max(0.01);
                let score = weight * unit;
                (score, hash, endpoint)
            })
            .collect();
        eligible.sort_by(|left, right| {
            right
                .0
                .total_cmp(&left.0)
                .then_with(|| right.1.cmp(&left.1))
                .then_with(|| left.2.node.cmp(&right.2.node))
        });
        let taken = analytical_pool_step::taken(max_endpoints, eligible.len());
        eligible
            .into_iter()
            .take(taken)
            .map(|(_, _, endpoint)| endpoint.clone())
            .collect()
    }

    /// Returns endpoint URIs assigned to `slice_count` parallel tickets for `database_id`,
    /// round-robin across the deterministic rendezvous ranking of live, undrained readers.
    pub fn assign_slice_uris(&self, database_id: DatabaseId, slice_count: u32) -> Vec<String> {
        let selected = self.select_endpoints(database_id, slice_count);
        (0..slice_count)
            .filter_map(|slice| selected.get(analytical_pool_step::reader_of_slice(slice, selected.len())?))
            .map(|endpoint| endpoint.uri.clone())
            .collect()
    }
}

/// Monitor Object publishing atomic snapshots of a pool's stateless analytical reader endpoints.
pub struct AnalyticalReaderDirectory {
    pool: Pool,
    state: Mutex<DirectoryState>,
    published: watch::Sender<Arc<AnalyticalPoolSnapshot>>,
}

struct DirectoryState {
    generation: u64,
    endpoints: BTreeMap<NodeId, AnalyticalReaderEndpoint>,
}

impl AnalyticalReaderDirectory {
    pub fn new(pool: Pool) -> Self {
        let initial = Arc::new(AnalyticalPoolSnapshot {
            pool: pool.clone(),
            generation: 0,
            endpoints: Vec::new(),
        });
        let (published, _) = watch::channel(initial);
        Self {
            pool,
            state: Mutex::new(DirectoryState {
                generation: 0,
                endpoints: BTreeMap::new(),
            }),
            published,
        }
    }

    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    /// Current immutable endpoint snapshot.
    pub fn snapshot(&self) -> Arc<AnalyticalPoolSnapshot> {
        Arc::clone(&self.published.borrow())
    }

    /// Subscribes to atomic endpoint snapshot updates (Monitor Object wait port).
    pub fn watch(&self) -> watch::Receiver<Arc<AnalyticalPoolSnapshot>> {
        self.published.subscribe()
    }

    /// Advertises or updates a stateless analytical reader endpoint and publishes a new snapshot.
    pub fn register(&self, endpoint: AnalyticalReaderEndpoint) -> Arc<AnalyticalPoolSnapshot> {
        let mut state = self.state.lock();
        state.endpoints.insert(endpoint.node, endpoint);
        self.publish_locked(&mut state)
    }

    /// Marks an advertised endpoint draining so new `GetFlightInfo` plans stop routing slices to it.
    pub fn set_draining(&self, node: NodeId, draining: bool) -> Arc<AnalyticalPoolSnapshot> {
        let mut state = self.state.lock();
        if let Some(entry) = state.endpoints.get_mut(&node) {
            entry.draining = draining;
        }
        self.publish_locked(&mut state)
    }

    /// Withdraws an endpoint from the directory and publishes a new snapshot.
    pub fn withdraw(&self, node: NodeId) -> Arc<AnalyticalPoolSnapshot> {
        let mut state = self.state.lock();
        state.endpoints.remove(&node);
        self.publish_locked(&mut state)
    }

    /// Projects live `MemberRole::AnalyticalReader` advertisements from a published [`PoolView`] into analytical
    /// reader endpoints under `uri_scheme` (for example `"grpc+tls"`); a draining reader stays listed but ineligible.
    /// A read follower is never an analytical endpoint: it serves the reads its pool's nodes relay to it.
    pub fn sync_from_pool_view(
        &self,
        view: &PoolView,
        now_millis: i64,
        uri_scheme: &str,
    ) -> Arc<AnalyticalPoolSnapshot> {
        let mut state = self.state.lock();
        state.endpoints.clear();
        if view.is_fresh(now_millis) {
            let advertised = view.records().iter().filter_map(|record| advertised_endpoint(record, now_millis, uri_scheme));
            state.endpoints.extend(advertised.map(|endpoint| (endpoint.node, endpoint)));
        }
        self.publish_locked(&mut state)
    }

    /// Convenience selector delegating to the latest published snapshot.
    pub fn select_endpoints(&self, database_id: DatabaseId, max_endpoints: u32) -> Vec<AnalyticalReaderEndpoint> {
        self.snapshot().select_endpoints(database_id, max_endpoints)
    }

    fn publish_locked(&self, state: &mut DirectoryState) -> Arc<AnalyticalPoolSnapshot> {
        state.generation = analytical_pool_step::next_generation(state.generation);
        let snapshot = Arc::new(AnalyticalPoolSnapshot {
            pool: self.pool.clone(),
            generation: state.generation,
            endpoints: state.endpoints.values().cloned().collect(),
        });
        let _ = self.published.send_replace(Arc::clone(&snapshot));
        snapshot
    }
}

/// The endpoint that a member advertises, where it is an analytical reader that is still listed.
fn advertised_endpoint(record: &MemberRecord, now_millis: i64, uri_scheme: &str) -> Option<AnalyticalReaderEndpoint> {
    let MemberRole::AnalyticalReader { addr, draining, .. } = &record.role else { return None };
    if !analytical_pool_step::is_listed(record.expires_at_millis, now_millis) {
        return None;
    }
    let (uri, load) = (endpoint_uri(addr, uri_scheme), record.utilization.clamp(0.0, 1.0));
    let endpoint = AnalyticalReaderEndpoint::new(node_of(record)?, uri, record.zone.clone(), load).ok()?;
    Some(AnalyticalReaderEndpoint { draining: *draining, ..endpoint })
}

fn endpoint_uri(addr: &str, uri_scheme: &str) -> String {
    if addr.contains("://") { addr.to_owned() } else { format!("{uri_scheme}://{addr}") }
}

fn node_of(record: &MemberRecord) -> Option<NodeId> {
    let stated = record.node.as_str().parse::<uuid::Uuid>().ok().and_then(|id| NodeId::new(id).ok());
    analytical_pool_step::member_id(stated, NodeId::new(record.instance).ok())
}

fn rendezvous_hash(database_id: DatabaseId, node: NodeId) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/analytical-reader-rendezvous/v1\0");
    hash.update(database_id.0);
    hash.update(node.as_uuid().as_bytes());
    hash.finalize().into()
}

fn hash_unit_f64(digest: &[u8; 32]) -> f64 {
    let [a, b, c, d, e, f, g, h, ..] = *digest;
    let raw = u64::from_be_bytes([a, b, c, d, e, f, g, h]);
    // Map to (0, 1] so zero-score ties never collapse weight differences.
    analytical_pool_step::rank_numerator(raw) as f64 / ((1u64 << 53) as f64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_registers::records::MemberRecord;
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    fn node(n: u128) -> NodeId {
        NodeId::new(Uuid::from_u128(n)).unwrap()
    }

    #[test]
    fn analytical_pool_role_seals_stateless_reader_and_refuses_writes() {
        let ep = AnalyticalReaderEndpoint::new(node(1), "grpc+tls://r1:50051", "us-east-1a", 0.25).unwrap();
        let reader = AnalyticalPoolRole::StatelessReader {
            endpoint: ep,
            max_memory_bytes: 64 << 20,
            cache_bytes: 32 << 20,
        };
        assert!(reader.is_stateless_reader());
        assert_eq!(reader.serving_role(), ServingRole::StatelessAnalytical);
        assert_eq!(
            reader.require_writer_capable().unwrap_err().code,
            rtdb_adapter_feeds::errors::FOLLOWER_SOURCE,
        );

        let coord = AnalyticalPoolRole::Coordinator;
        assert!(!coord.is_stateless_reader());
        assert_eq!(coord.serving_role(), ServingRole::ReadWrite);
        assert!(coord.require_writer_capable().is_ok());
    }

    #[test]
    fn analytical_directory_ranks_live_endpoints_and_excludes_draining_or_withdrawn() {
        let dir = AnalyticalReaderDirectory::new(Pool::new("analytics"));
        let mut rx = dir.watch();
        assert_eq!(rx.borrow().generation, 0);

        let e1 = AnalyticalReaderEndpoint::new(node(1), "grpc+tls://r1:50051", "az-a", 0.1).unwrap();
        let e2 = AnalyticalReaderEndpoint::new(node(2), "grpc+tls://r2:50051", "az-b", 0.2).unwrap();
        let e3 = AnalyticalReaderEndpoint::new(node(3), "grpc+tls://r3:50051", "az-c", 0.3).unwrap();
        dir.register(e1);
        dir.register(e2);
        dir.register(e3);
        assert_eq!(rx.borrow_and_update().generation, 3);

        let db = DatabaseId::from(Uuid::from_u128(42));
        let first_pass = dir.select_endpoints(db, 3);
        let second_pass = dir.select_endpoints(db, 3);
        assert_eq!(first_pass, second_pass);
        assert_eq!(first_pass.len(), 3);

        let uris = dir.snapshot().assign_slice_uris(db, 5);
        assert_eq!(uris.len(), 5);

        // Draining node 2 removes it immediately from routing.
        dir.set_draining(node(2), true);
        let after_drain = dir.select_endpoints(db, 3);
        assert_eq!(after_drain.len(), 2);
        assert!(after_drain.iter().all(|ep| ep.node != node(2)));

        // Withdrawing node 1 leaves only node 3.
        dir.withdraw(node(1));
        let after_withdraw = dir.select_endpoints(db, 3);
        assert_eq!(after_withdraw.len(), 1);
        assert_eq!(after_withdraw[0].node, node(3));
    }

    #[test]
    fn directory_syncs_only_analytical_readers_from_pool_view() {
        let now = 1_000i64;
        let members = vec![
            MemberRecord {
                node: rtdb_store::register::NodeId::new(node(10).to_string()),
                instance: Uuid::from_u128(10),
                revision: None,
                zone: "az-a".into(),
                role: MemberRole::AnalyticalReader {
                    addr: "reader-1.internal:50051".into(),
                    cache: None,
                    schemas: Default::default(),
                    draining: false,
                },
                expires_at_millis: now + 5_000,
                utilization: 0.15,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            },
            MemberRecord {
                node: rtdb_store::register::NodeId::new(node(11).to_string()),
                instance: Uuid::from_u128(11),
                revision: None,
                zone: "az-b".into(),
                role: MemberRole::AnalyticalReader {
                    addr: "reader-2.internal:50051".into(),
                    cache: None,
                    schemas: Default::default(),
                    draining: true,
                },
                expires_at_millis: now + 5_000,
                utilization: 0.10,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            },
            MemberRecord {
                node: rtdb_store::register::NodeId::new(node(12).to_string()),
                instance: Uuid::from_u128(12),
                revision: None,
                zone: "az-a".into(),
                role: MemberRole::Node {
                    writer_key: [1; 32],
                    addr: "writer-1.internal:50051".into(),
                    client: None,
                    serves_cache: false,
                    cache: None,
                    schemas: Default::default(),
                    draining: false,
                },
                expires_at_millis: now + 5_000,
                utilization: 0.05,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            },
            MemberRecord {
                node: rtdb_store::register::NodeId::new(node(13).to_string()),
                instance: Uuid::from_u128(13),
                revision: None,
                zone: "az-a".into(),
                role: MemberRole::Follower {
                    addr: "follower-1.internal:50051".into(),
                    cache: None,
                    schemas: Default::default(),
                    draining: false,
                },
                expires_at_millis: now + 5_000,
                utilization: 0.0,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            },
        ];
        let view = PoolView::published(&Pool::new("p1"), 1, now, now + 10_000, members);
        let dir = AnalyticalReaderDirectory::new(Pool::new("p1"));
        let snap = dir.sync_from_pool_view(&view, now, "grpc+tls");

        // Both readers appear in the snapshot, the writer node and the read follower are excluded, and only the
        // undrained reader is eligible.
        assert_eq!(snap.endpoints.len(), 2);
        let eligible = snap.select_endpoints(DatabaseId::from(Uuid::from_u128(99)), 4);
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible[0].node, node(10));
        assert_eq!(eligible[0].uri, "grpc+tls://reader-1.internal:50051");
    }
}
