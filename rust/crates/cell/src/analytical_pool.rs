//! Disaggregated stateless analytical reader pool advertisement, routing, and cut-pinned opening.
//!
//! Object roles (per `rtdb-object-boundaries`):
//! - [`AnalyticalReaderEndpoint`], [`AnalyticalPoolRole`], [`AnalyticalPoolSnapshot`]: immutable values.
//! - [`AnalyticalReaderDirectory`]: **Monitor Object** publishing atomic snapshots of live, undrained
//!   stateless analytical reader endpoints for parallel Flight SQL `GetFlightInfo` planning.
//! - [`StatelessAnalyticalOpener`]: **Passive Object** opening cut-pinned [`StatelessAnalyticalReader`]
//!   views directly from shared sealed object storage (`UnitStore` + `rtdb-read-tiers`) under an
//!   isolated analytical [`MemoryBudget`] with no writer tenure and no Logkeeper write seat.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell_membership::membership::PoolView;
use rtdb_cell_records::records::MemberRole;
use rtdb_database::{
    read_capture::StatelessAnalyticalReader,
    serving::{HostedDatabase, ServingRole},
};
use rtdb_domain::names::NodeId;
use rtdb_log::PoolLog;
use rtdb_store::register::Pool;
use rtdb_value::{
    coord::{DatabaseId, TimedCut},
    error::{Anomaly, IncorrectKind, Kind, Result},
    labels::ReaderScope,
};
use rtdb_writer::DatabaseOpener;
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::followers::open_pool_follower;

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
        if uri.trim().is_empty() {
            return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Analytical reader endpoint URI must be non-empty",
            ));
        }
        if !utilization.is_finite() || !(0.0..=1.0).contains(&utilization) {
            return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Analytical reader utilization must lie in [0.0, 1.0]",
            ));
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
                rtdb_database::errors::FOLLOWER_SOURCE,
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
        if max_endpoints == 0 {
            return Vec::new();
        }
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
        eligible
            .into_iter()
            .take(max_endpoints as usize)
            .map(|(_, _, endpoint)| endpoint.clone())
            .collect()
    }

    /// Returns endpoint URIs assigned to `slice_count` parallel tickets for `database_id`,
    /// round-robin across the deterministic rendezvous ranking of live, undrained readers.
    pub fn assign_slice_uris(&self, database_id: DatabaseId, slice_count: u32) -> Vec<String> {
        if slice_count == 0 {
            return Vec::new();
        }
        let selected = self.select_endpoints(database_id, slice_count);
        if selected.is_empty() {
            return Vec::new();
        }
        (0..slice_count as usize)
            .map(|idx| selected[idx % selected.len()].uri.clone())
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
            for record in view.records() {
                if let MemberRole::AnalyticalReader { addr, draining, .. } = &record.role
                    && record.expires_at_millis > now_millis
                {
                    let uri = if addr.contains("://") {
                        addr.clone()
                    } else {
                        format!("{uri_scheme}://{addr}")
                    };
                    let node_id = record
                        .node
                        .as_str()
                        .parse::<uuid::Uuid>()
                        .ok()
                        .and_then(|id| NodeId::new(id).ok())
                        .or_else(|| NodeId::new(record.instance).ok());
                    if let Some(node_id) = node_id
                        && let Ok(mut endpoint) = AnalyticalReaderEndpoint::new(
                            node_id,
                            uri,
                            record.zone.clone(),
                            record.utilization.clamp(0.0, 1.0),
                        )
                    {
                        endpoint.draining = *draining;
                        state.endpoints.insert(node_id, endpoint);
                    }
                }
            }
        }
        self.publish_locked(&mut state)
    }

    /// Convenience selector delegating to the latest published snapshot.
    pub fn select_endpoints(&self, database_id: DatabaseId, max_endpoints: u32) -> Vec<AnalyticalReaderEndpoint> {
        self.snapshot().select_endpoints(database_id, max_endpoints)
    }

    fn publish_locked(&self, state: &mut DirectoryState) -> Arc<AnalyticalPoolSnapshot> {
        state.generation = state.generation.saturating_add(1);
        let snapshot = Arc::new(AnalyticalPoolSnapshot {
            pool: self.pool.clone(),
            generation: state.generation,
            endpoints: state.endpoints.values().cloned().collect(),
        });
        let _ = self.published.send_replace(Arc::clone(&snapshot));
        snapshot
    }
}

/// Passive Object opening stateless read-only analytical readers at pinned cuts directly from
/// shared S3/`UnitStore` + `rtdb-read-tiers` without acquiring writer tenure or a write seat.
///
/// Every read opens its own view, and at most `max_views` views are open at once across clones: a view past the
/// bound is refused `ANALYTICAL_VIEWS_FULL` rather than queued, and its permit is released when the read drops it.
#[derive(Clone)]
pub struct StatelessAnalyticalOpener {
    pool: Pool,
    log: PoolLog,
    opener: DatabaseOpener,
    analytical_memory: Arc<MemoryBudget>,
    cache_bytes: usize,
    catch_up_timeout: Duration,
    views: Arc<Semaphore>,
}

impl StatelessAnalyticalOpener {
    pub fn new(
        pool: Pool,
        log: PoolLog,
        opener: DatabaseOpener,
        analytical_memory: Arc<MemoryBudget>,
        cache_bytes: usize,
        max_views: usize,
    ) -> Self {
        Self {
            pool,
            log,
            opener,
            analytical_memory,
            cache_bytes: cache_bytes.max(1 << 20),
            catch_up_timeout: Duration::from_secs(10),
            views: Arc::new(Semaphore::new(max_views.clamp(1, Semaphore::MAX_PERMITS))),
        }
    }

    pub fn with_catch_up_timeout(mut self, timeout: Duration) -> Self {
        self.catch_up_timeout = timeout;
        self
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.analytical_memory
    }

    pub fn cache_bytes(&self) -> usize {
        self.cache_bytes
    }

    /// Opens a per-read [`HostedDatabase`] view sealed in [`ServingRole::StatelessAnalytical`] (never a writer
    /// seat) with the permit that counts it against `max_views`. The caller holds both for the read alone.
    pub async fn open_hosted_readonly(&self, db_id: DatabaseId) -> Result<(HostedDatabase, OwnedSemaphorePermit)> {
        let permit = Arc::clone(&self.views).try_acquire_owned().map_err(|_| Anomaly::from_code(
            rtdb_cell_records::errors::ANALYTICAL_VIEWS_FULL,
            "The stateless analytical reader holds its bound of per-read views",
        ))?;
        let (handle, _) = open_pool_follower(&self.pool, &self.log, &self.opener, db_id).await?;
        let hosted = HostedDatabase::new(Arc::new(handle), Arc::clone(&self.analytical_memory))
            .with_serving_role(ServingRole::StatelessAnalytical);
        Ok((hosted, permit))
    }

    /// Opens a cut-pinned [`StatelessAnalyticalReader`] directly from shared sealed storage
    /// under this opener's isolated analytical [`MemoryBudget`] and `cache_bytes`, enforcing
    /// live family erasure masks and the caller's explicit IFC [`ReaderScope`].
    pub async fn open_at_cut(
        &self,
        db_id: DatabaseId,
        cut: TimedCut,
        reader_scope: ReaderScope,
    ) -> Result<StatelessAnalyticalReader> {
        let (hosted, _view) = self.open_hosted_readonly(db_id).await?;
        let until = hosted
            .handle()
            .monotonic()
            .now()
            .saturating_add(self.catch_up_timeout);
        let head = hosted.handle().admitted_head(cut.basis.position(), until).await?;
        let admission = hosted
            .handle()
            .admit_replica_read(Some(cut.basis.position()))
            .await?;
        let masked = admission.mask(&head);
        let isolated = hosted.files().isolated_for_analytics(self.cache_bytes);
        StatelessAnalyticalReader::open_at_cut(
            masked,
            isolated,
            cut,
            Arc::clone(&self.analytical_memory),
            reader_scope,
        )
        .await
    }

    /// Opens a cut-pinned [`StatelessAnalyticalReader`] and its admitted [`rtdb_database::held_read::HeldRead`]
    /// directly from shared sealed storage under this opener's isolated analytical [`MemoryBudget`]
    /// and `cache_bytes`, enforcing live family erasure masks and the caller's explicit IFC [`ReaderScope`].
    ///
    /// When `basis` is `Some(cut)`, waits up to `catch_up_timeout` for the replica to reach `cut`
    /// and pins the reader to that exact cut; when `basis` is `None`, opens at the latest coalesced head.
    pub async fn open_at_basis(
        &self,
        db_id: DatabaseId,
        basis: Option<rtdb_value::coord::Cut>,
        reader_scope: ReaderScope,
    ) -> Result<(StatelessAnalyticalReader, rtdb_database::held_read::HeldRead)> {
        if let Some(cut) = basis
            && cut.database_id() != db_id.0
        {
            return Err(Anomaly::from_code(
                rtdb_database::errors::FOREIGN_BASIS,
                "The basis belongs to another database id",
            ));
        }
        let (hosted, _view) = self.open_hosted_readonly(db_id).await?;
        let (head, admission, selector) = match basis {
            Some(cut) => {
                let until = hosted
                    .handle()
                    .monotonic()
                    .now()
                    .saturating_add(self.catch_up_timeout);
                let head = hosted.handle().admitted_head(cut.position(), until).await?;
                let admission = hosted
                    .handle()
                    .admit_replica_read(Some(cut.position()))
                    .await?;
                (head, admission, rtdb_database::read_selector::ReadSelector::exact(cut))
            }
            None => {
                let head = (*hosted.handle().coalesced_head().await?).clone();
                let admission = hosted.handle().admit_replica_read(None).await?;
                (head, admission, rtdb_database::read_selector::ReadSelector::latest())
            }
        };
        let masked = admission.mask(&head);
        let isolated = hosted.files().isolated_for_analytics(self.cache_bytes);
        let admitted = rtdb_database::read_capture::admit(&masked, &isolated, selector).await?;
        admission.require_cut(admitted.cut().basis.position())?;
        let reader = match basis {
            Some(_) => {
                let read_cut = admitted.cut();
                let timed_cut = TimedCut {
                    basis: read_cut.basis,
                    system_time: read_cut.recorded_time.unwrap_or(masked.cut().system_time),
                };
                StatelessAnalyticalReader::open_at_cut(
                    masked,
                    isolated,
                    timed_cut,
                    Arc::clone(&self.analytical_memory),
                    reader_scope,
                )
                .await?
            }
            None => StatelessAnalyticalReader::from_head_cut(
                masked,
                isolated,
                Arc::clone(&self.analytical_memory),
                reader_scope,
            ),
        };
        Ok((reader, rtdb_database::held_read::HeldRead::from(admitted)))
    }
}

fn rendezvous_hash(database_id: DatabaseId, node: NodeId) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/analytical-reader-rendezvous/v1\0");
    hash.update(database_id.0);
    hash.update(node.as_uuid().as_bytes());
    hash.finalize().into()
}

fn hash_unit_f64(digest: &[u8; 32]) -> f64 {
    let raw = u64::from_be_bytes(digest[..8].try_into().expect("8-byte prefix"));
    // Map to (0, 1] so zero-score ties never collapse weight differences.
    ((raw >> 11) as f64 + 1.0) / ((1u64 << 53) as f64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_records::records::MemberRecord;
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
            rtdb_database::errors::FOLLOWER_SOURCE,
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
            },
            MemberRecord {
                node: rtdb_store::register::NodeId::new(node(11).to_string()),
                instance: Uuid::from_u128(11),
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
            },
            MemberRecord {
                node: rtdb_store::register::NodeId::new(node(12).to_string()),
                instance: Uuid::from_u128(12),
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
            },
            MemberRecord {
                node: rtdb_store::register::NodeId::new(node(13).to_string()),
                instance: Uuid::from_u128(13),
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
            },
        ];
        let view = PoolView::published(1, now, now + 10_000, members);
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

    #[tokio::test]
    async fn stateless_analytical_opener_opens_cut_without_writer_seat_and_refuses_writes() {
        use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};
        use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
        use rtdb_value::{id::{EntityId, TableRef}, value::Value};

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x701);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;

        let write = GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            client_admission_tag: None,
            write_admission: None,
            anchor: Default::default(),
            key: rtdb_value::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            otherwise: Effects::default(),
            requires: vec![],
            then: RowEffect::Put {
                table: TableRef::new("public", "analytics_t"),
                rows: vec![Row {
                    id: EntityId::Integer(1),
                    valid: None,
                    cells: [("k".into(), TxCell::Value(Value::Utf8("v".into())))].into(),
                }],
                if_absent: false,
            }
            .into(),
        };
        let committed = writer.transact(write).await.unwrap();
        let cut = TimedCut {
            basis: committed.basis,
            system_time: committed.system_time,
        };

        let scope = CellLogs::scope();
        let analytical_memory = MemoryBudget::new(4 << 20);
        let opener = StatelessAnalyticalOpener::new(
            Pool::new(scope.pool.name.as_str()),
            cell.logs().observer_pool(),
            cell.storage().clone(),
            Arc::clone(&analytical_memory),
            2 << 20,
            2,
        );

        let (hosted, _view) = opener.open_hosted_readonly(db_id).await.unwrap();
        assert!(hosted.is_stateless_analytical());
        assert_eq!(hosted.require_writable().unwrap_err().code, rtdb_database::errors::FOLLOWER_SOURCE);
        assert_eq!(hosted.local_writer_epoch().await, None);
        let second = opener.open_hosted_readonly(db_id).await.unwrap();
        let refused = opener.open_hosted_readonly(db_id).await.err().expect("a third concurrent view is refused");
        assert_eq!(refused.code, rtdb_cell_records::errors::ANALYTICAL_VIEWS_FULL);
        drop(second);

        let reader = opener
            .open_at_cut(db_id, cut, ReaderScope::Unrestricted)
            .await
            .unwrap();
        assert_eq!(reader.database_id(), db_id.0);
        assert_eq!(reader.cut(), cut);
        assert!(reader.head().contains_table(&TableRef::new("public", "analytics_t")));

        let (basis_reader, basis_read) = opener
            .open_at_basis(db_id, Some(committed.basis), ReaderScope::PublicOnly)
            .await
            .unwrap();
        assert_eq!(basis_reader.cut().basis, committed.basis);
        assert_eq!(basis_read.cut().basis, committed.basis);
        assert_eq!(basis_reader.reader_scope(), &ReaderScope::PublicOnly);

        let (latest_reader, latest_read) = opener
            .open_at_basis(db_id, None, ReaderScope::Unrestricted)
            .await
            .unwrap();
        assert_eq!(latest_reader.database_id(), db_id.0);
        assert_eq!(latest_read.cut().basis, committed.basis);

        let foreign_cut = rtdb_value::coord::Cut::new([0xff; 16], committed.basis.position());
        let foreign_err = opener
            .open_at_basis(db_id, Some(foreign_cut), ReaderScope::Unrestricted)
            .await
            .err()
            .expect("foreign database id must be refused");
        assert_eq!(foreign_err.code, rtdb_database::errors::FOREIGN_BASIS);
    }
}
