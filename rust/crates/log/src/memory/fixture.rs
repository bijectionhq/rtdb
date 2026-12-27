//! In-process keeper cell with a manually advanced clock and injectable network faults.

use std::collections::BTreeMap;
use super::*;
use bytes::Bytes;
use bijection_object_store::Objects;
use parking_lot::Mutex;
use {logkeeper_contract::LogId, logkeeper_proto::{SegmentKeyRetirement, SegmentKeys}};
use rtdb_domain::placement::{DbRef, Scope};

/// The data pool `pool` of `cell`, in the one storage domain of the tests.
pub fn named(cell: &str, pool: &str) -> Scope {
    let name = str::to_owned;
    Scope {
        cell: name(cell).try_into().expect("a valid cell name"),
        pool: PoolId::new(name("domain").try_into().expect("a valid domain name"), name(pool).try_into().expect("a valid pool name")),
    }
}

/// Registers whose writes of the armed key all fail before they land, as if the process ended there.
#[derive(Default)]
pub struct CutBeforeWrite {
    inner: logkeeper_testkit::MemoryRegisters,
    pub armed: std::sync::Mutex<Option<String>>,
}

impl Objects for CutBeforeWrite {
    fn get<'a>(&'a self, key: &'a str)
        -> logkeeper_proto::BoxFuture<'a, std::result::Result<Option<(Bytes, bijection_object_store::Tag)>, bijection_object_store::RegisterError>>
    {
        Objects::get(&self.inner, key)
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: bijection_object_store::Condition)
        -> logkeeper_proto::BoxFuture<'a, std::result::Result<bijection_object_store::Tag, bijection_object_store::RegisterError>>
    {
        if self.armed.lock().unwrap().as_deref() == Some(key) {
            return Box::pin(std::future::ready(Err(bijection_object_store::RegisterError::Failed("the process ended here".into()))));
        }
        Objects::put_if(&self.inner, key, bytes, condition)
    }
}

/// How far a [`KeeperCell`] keeper's reading may move on before the cell restarts it, so that its next signature is an
/// incarnation's first and may jump: within an incarnation, [`logkeeper_proto::MAX_WITNESS_STEP`] bounds a step.
const RESTART_STEP: i64 = 5 * 60 * 1_000_000;

/// The default keeper count of a [`KeeperCell`], one per zone.
const CELL_KEEPERS: usize = 3;

/// Passive: one cell's heads and segments over in-process keepers, as the cell's numbered nodes call them, on a
/// keeper wall clock the test sets (Pass O §3.2: the in-memory log is the real tier over Logkeeper's in-process
/// keepers).
///
/// Node `n` writes under the key `[n; 32]`. Every node shares the cell's head registers and segment key home, so a node
/// reads and fails over what another wrote. The keepers' clocks only move forward, as a real keeper's signed time does
/// (`law::witness_time`); a test sets them with [`KeeperCell::set_time`] or [`KeeperCell::set_interval`]. A writer is
/// failed over through [`KeeperCell::silence`]: its node's calls on that segment stop reaching the keepers, and the
/// keepers judge it silent once a timer has waited `q`.
#[derive(Clone)]
pub struct KeeperCell {
    shared: Arc<CellShared>,
}

struct Partition {
    at: logkeeper_contract::Lsn,
    append: Vec<KeeperId>,
    fence: Vec<KeeperId>,
}

type Partitions = Arc<Mutex<BTreeMap<logkeeper_contract::SegmentId, Partition>>>;

struct CellShared {
    node_ports: logkeeper::NodePorts,
    keepers: KeeperSet,
    ports: KeeperPorts,
    scope: Scope,
    quiet: std::time::Duration,
    /// The keepers' unskewed wall clock, in µs.
    wall: Arc<std::sync::atomic::AtomicI64>,
    /// The witnessed interval last set, and each keeper's skew under it.
    clocks: Mutex<CellClocks>,
    registers: Arc<logkeeper_testkit::MemoryRegisters>,
    segment_keys: Arc<dyn SegmentKeys>,
    partitions: Partitions,
    /// Segments whose writer's calls no longer reach the keepers, by the writer's key.
    silenced: Arc<Mutex<BTreeMap<logkeeper_contract::SegmentId, KeyDigest>>>,
    /// Who keeps the claims of each node that serves, one per node as a process has one.
    claims: Mutex<BTreeMap<NodeId, crate::served::ClaimKeeper>>,
    /// The members whose media are gone, as the segments that they stored name them.
    replaced: Mutex<Vec<Member>>,
}

/// The key with which the operator of every keeper cell signs that a store was destroyed.
fn operator() -> logkeeper_contract::Signer { logkeeper_contract::Signer::from_seed(&[42; 32]) }

struct CellClocks {
    lower: i64,
    upper: i64,
    keepers: BTreeMap<KeeperId, KeeperClock>,
}

/// One keeper incarnation's clock: its constant offset from the cell's wall clock, and its reading when it started.
#[derive(Clone, Copy)]
struct KeeperClock {
    offset: i64,
    started: i64,
}

/// The cell's one key home as its keepers ask it. It answers for both buckets, because it calls a key retired only once
/// both hold the marker.
fn home_copies(keys: &Arc<dyn SegmentKeys>, scope: ScopeId) -> KeyCopies {
    let copy = Arc::new(HomeCopy { keys: Arc::clone(keys), scope });
    KeyCopies::new(copy.clone(), copy)
}

/// The copies of a key home stored as local files under `root` (`primary/`, `secondary/`). They answer on the first poll,
/// as Logkeeper's in-memory keepers need.
pub fn file_key_copies(root: &std::path::Path) -> KeyCopies {
    KeyCopies::new(Arc::new(FileCopy(root.join("primary"))), Arc::new(FileCopy(root.join("secondary"))))
}

struct FileCopy(PathBuf);

impl KeyCopy for FileCopy {
    fn note<'a>(&'a self, object: &'a str) -> BoxFuture<'a, std::result::Result<KeyNote, Unread>> {
        let Some(file) = logkeeper_objects_fs::object_file(logkeeper_proto::SEGMENT_TREE, object) else {
            return Box::pin(std::future::ready(Err(Unread::Denied)));
        };
        let held = fs::read(self.0.join(file));
        Box::pin(async move { held.map(|body| KeyNote::of_body(object.as_bytes(), &body)).map_err(|_| Unread::Denied) })
    }
}

struct HomeCopy {
    keys: Arc<dyn SegmentKeys>,
    scope: ScopeId,
}

impl HomeCopy {
    fn named(&self, object: &str) -> Option<(LogId, SegmentId)> {
        let path = object.strip_prefix(&logkeeper_proto::key_home_prefix(self.scope.as_str()))?;
        let (log, segment) = path.strip_prefix("log/")?.split_once("/seg/")?;
        let number = |hex: &str| u128::from_str_radix(hex, 16).ok();
        Some((LogId(number(log)?), SegmentId(number(segment)?)))
    }
}

impl KeyCopy for HomeCopy {
    fn note<'a>(&'a self, object: &'a str) -> BoxFuture<'a, std::result::Result<KeyNote, Unread>> {
        Box::pin(async move {
            let (log, segment) = self.named(object).ok_or(Unread::Denied)?;
            match self.keys.observe_retirement(&self.scope, log, segment).await {
                Ok(SegmentKeyRetirement::Retired) => {
                    Ok(KeyNote::new(logkeeper_objects::KEY_TOMBSTONE_LEN, Some(object.to_owned())))
                }
                Ok(_) => Ok(KeyNote::new(0, None)),
                Err(_) => Err(Unread::Unavailable),
            }
        })
    }
}

fn quiet_ms(quiet: std::time::Duration) -> u64 {
    u64::try_from(quiet.as_millis()).expect("the keepers' quiet period fits in milliseconds")
}

fn seeded_signer(keeper: KeeperId) -> Result<Signer> {
    let mut seed = [0; 32];
    seed[..16].copy_from_slice(&keeper.0.to_be_bytes());
    Ok(Signer::from_seed(&seed))
}

pub use logkeeper_keeper::WalSyncTotals;

/// A measurement never keeps a stopped store alive or crosses a restart.
pub struct WalSample(BTreeMap<KeeperId, (Weak<KeeperStore>, WalSyncTotals)>);

impl WalSample {
    /// Sum replica-local work. A quorum can finish before the last replica.
    pub fn since(&self, before: &Self) -> Option<WalSyncTotals> {
        let mut delta = WalSyncTotals::default();
        for (id, (store, end)) in &self.0 {
            let (start_store, start) = before.0.get(id)?;
            if !store.ptr_eq(start_store) { return None; }
            delta.syncs = delta.syncs.checked_add(end.syncs.checked_sub(start.syncs)?)?;
            delta.elapsed_ns = delta.elapsed_ns.checked_add(end.elapsed_ns.checked_sub(start.elapsed_ns)?)?;
            delta.append_syncs = delta.append_syncs.checked_add(end.append_syncs.checked_sub(start.append_syncs)?)?;
            delta.groups = delta.groups.checked_add(end.groups.checked_sub(start.groups)?)?;
            delta.records = delta.records.checked_add(end.records.checked_sub(start.records)?)?;
            delta.failures = delta.failures.checked_add(end.failures.checked_sub(start.failures)?)?;
        }
        Some(delta)
    }
}

impl KeeperCell {
    pub fn keeper_set(&self) -> &KeeperSet {
        &self.shared.keepers
    }

    pub fn wal_sample(&self) -> Option<WalSample> {
        let shared = self.shared.keepers.disk_shared()?;
        let mut stores = BTreeMap::new();
        for (&id, slot) in &shared.slots {
            let current = slot.read();
            let store = current.as_ref()?;
            stores.insert(id, (Arc::downgrade(store), store.segments.wal_sync_totals()));
        }
        Some(WalSample(stores))
    }


    /// Three keepers in three zones of cell `cell`, pool `pool`, judging a writer silent after `quiet`, their clocks at `[0, 0]`.
    ///
    /// A test has one clock for them, the one it sets with [`Self::set_time`]. Their elapsed time follows it, and the time that a
    /// test waits or needs counts only within what Logkeeper allows a slow wall clock (`keeper_time`). They answer on the
    /// caller's task and keep their files in memory, so a paused runtime never waits for a disk.
    pub fn new(quiet: std::time::Duration, segment_keys: Arc<dyn SegmentKeys>) -> Result<Self> {
        let host = logkeeper::NodePorts::host();
        Self::simulated(quiet, segment_keys, host.monotonic, host.entropy)
    }

    /// [`Self::new`] on the timers and the entropy of a deterministic runtime.
    pub fn simulated(
        quiet: std::time::Duration,
        segment_keys: Arc<dyn SegmentKeys>,
        monotonic: Arc<dyn bijection_effects::Monotonic>,
        entropy: Arc<dyn bijection_effects::Entropy>,
    ) -> Result<Self> {
        Self::simulated_cluster(CELL_KEEPERS, CELL_KEEPERS, quiet, segment_keys, monotonic, entropy)
    }

    /// Simulated keepers distributed round-robin across the requested zones.
    pub fn simulated_cluster(
        keeper_count: usize,
        zones: usize,
        quiet: std::time::Duration,
        segment_keys: Arc<dyn SegmentKeys>,
        monotonic: Arc<dyn bijection_effects::Monotonic>,
        entropy: Arc<dyn bijection_effects::Entropy>,
    ) -> Result<Self> {
        let wall = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let ports = logkeeper::NodePorts { monotonic, entropy, wall: rtdb_effects::manual::SharedWall::over(wall.clone()) };
        let scope = named("cell", "pool");
        let sim = SimulatedKeepers::open(
            scope.cell.clone(), keeper_count, zones, quiet_ms(quiet), logkeeper_law::ClockBounds::DEFAULT,
            ports.monotonic.clone(), ports.wall.clone(), super::keeper_time::KeeperTime::Set, ports.entropy.clone(), seeded_signer,
        )?;
        let keepers = KeeperSet { backend: KeeperBackend::Simulated(Arc::clone(&sim)) };
        Ok(Self::over(keepers, KeeperPorts { backend: KeeperBackend::Simulated(sim) }, scope, quiet, segment_keys, ports, wall))
    }

    /// Three keepers that write their files to a disk on threads of their own, for a measurement of that work. They count the
    /// time of the host, so the caller has to move their clock along with it ([`Self::set_time`]). No other test takes them.
    pub fn on_disk(scratch_parent: &std::path::Path, quiet: std::time::Duration, segment_keys: Arc<dyn SegmentKeys>) -> Result<Self> {
        let wall = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let ports = logkeeper::NodePorts { wall: rtdb_effects::manual::SharedWall::over(wall.clone()), ..logkeeper::NodePorts::host() };
        let scope = named("cell", "pool");
        let (keepers, boundary) = open_keepers(
            scratch_parent, scope.cell.clone(), CELL_KEEPERS, CELL_KEEPERS, quiet_ms(quiet), logkeeper_law::ClockBounds::DEFAULT,
            ports.wall.clone(), ports.monotonic.clone(), ports.entropy.clone(), seeded_signer,
        )?;
        Ok(Self::over(keepers, boundary, scope, quiet, segment_keys, ports, wall))
    }

    fn over(
        keepers: KeeperSet, ports: KeeperPorts, scope: Scope, quiet: std::time::Duration, segment_keys: Arc<dyn SegmentKeys>,
        node_ports: logkeeper::NodePorts, wall: Arc<std::sync::atomic::AtomicI64>,
    ) -> Self {
        keepers.read_keys(home_copies(&segment_keys, log_address::scope_id(&scope.pool.domain)));
        let clocks = keepers.members().into_iter().map(|member| (member.keeper, KeeperClock { offset: 0, started: 0 })).collect();
        Self {
            shared: Arc::new(CellShared {
                node_ports,
                keepers,
                ports,
                scope,
                quiet,
                wall,
                clocks: Mutex::new(CellClocks { lower: 0, upper: 0, keepers: clocks }),
                registers: Arc::new(logkeeper_testkit::MemoryRegisters::new()),
                segment_keys,
                partitions: Arc::default(),
                silenced: Arc::default(),
                claims: Mutex::default(),
                replaced: Mutex::default(),
            }),
        }
    }

    /// The key node `node` writes under.
    pub fn key(node: u8) -> KeyDigest {
        [node; 32]
    }

    /// The cell and pool every database of this cell lives in.
    pub fn scope(&self) -> Scope {
        self.shared.scope.clone()
    }

    /// How long the keepers wait on a silent writer: the cell's `q`.
    pub fn quiet(&self) -> std::time::Duration {
        self.shared.quiet
    }

    /// The verifier of the keepers' identities, as the cell CA's.
    pub fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        self.shared.keepers.verifier()
    }

    /// The stored bytes of the head register of `db`, as a copy of the registers holds them.
    pub async fn head_bytes(&self, db: &DbRef) -> Option<bytes::Bytes> {
        let key = logkeeper_proto::locator::head_key(&log_address::log_ref(db));
        bijection_object_store::Objects::get(self.shared.registers.as_ref(), &key).await.expect("registers in memory answer").map(|(bytes, _)| bytes)
    }

    pub fn segment_keys(&self) -> Arc<dyn SegmentKeys> {
        Arc::clone(&self.shared.segment_keys)
    }

    /// A fresh log client of node `node`, as a process that starts has. It never reuses a witnessed interval, so a clock the test sets is read at once.
    pub fn handle(&self, node: u8) -> logkeeper::Log {
        self.handle_on(node, self.shared.registers.clone())
    }

    /// Who keeps what `node` serves. Every log of the node shares it: a second keeper would fence the node's served log under
    /// the first, whose next answer then has no claim.
    pub fn claims(&self, node: NodeId) -> crate::served::ClaimKeeper {
        self.shared.claims.lock().entry(node).or_insert_with(|| {
            let log = Arc::new(self.handle(u8::try_from(node.0).expect("a cell's nodes are numbered in a byte")));
            let served = crate::served::node_served_log(self.shared.scope.cell.clone(), self.shared.scope.pool.clone(), node);
            crate::served::ClaimKeeper::Own(Arc::new(rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
                log.clone(), log.clone(), served, self.verifier(), log.monotonic().clone(), logkeeper_law::ClockBounds::DEFAULT,
            )))
        }).clone()
    }

    pub fn scoped_handle(&self, node: u8) -> (Arc<logkeeper::Log>, Arc<crate::scoped_head::ScopedHeadRegisters>) {
        let registers = Arc::new(crate::scoped_head::ScopedHeadRegisters::new(self.shared.registers.clone()));
        let log = Arc::new(self.handle_on(node, registers.clone()));
        registers.bind_log(&log, self.scope(), crate::scoped_head::LogRecords::Frames).unwrap();
        let cell = self.clone();
        registers.bind_staging(Box::new(move |staged| {
            let log = Arc::new(cell.handle_on(node, staged).without_maintenance());
            Box::pin(std::future::ready(Ok(log)))
        })).unwrap();
        (log, registers)
    }

    fn handle_on(&self, node: u8, registers: Arc<dyn bijection_object_store::Objects>) -> logkeeper::Log {
        let key = Self::key(node);
        let crate::keeper::KeeperBoundary::Standard { port, .. } =
            self.shared.ports.boundary(key, NodeId(u128::from(node)), self.shared.scope.pool.clone()) else {
                unreachable!("in-process keepers use the standard boundary");
            };
        let port: Arc<dyn KeeperPort> = Arc::new(Silenceable {
            inner: port,
            partitions: Arc::clone(&self.shared.partitions),
            silenced: Arc::clone(&self.shared.silenced),
        });
        let mut config = logkeeper::LogConfig::new(self.shared.quiet);
        config.operator_key = Some(operator().public_key());
        logkeeper::Log::new(
            port,
            registers,
            Arc::clone(&self.shared.segment_keys),
            logkeeper::KeeperSet::new(self.shared.keepers.members()),
            log_address::cluster(&self.shared.scope.cell),
            log_address::group_id(&self.shared.scope.pool),
            config,
            self.verifier(),
            self.shared.node_ports.clone(),
        )
        .expect("the keeper cell's log configuration is valid")
    }

    /// Route one atomic append and the subsequent fence independently.
    pub fn partition_segment(
        &self, segment: logkeeper_contract::SegmentId, at: logkeeper_contract::Lsn,
        append: Vec<KeeperId>, fence: Vec<KeeperId>,
    ) {
        self.shared.partitions.lock().insert(segment, Partition { at, append, fence });
    }

    /// Stops `writer`'s calls on `segment` reaching the keepers, and waits until the keepers judge it silent, so any
    /// node may fence the segment: what a writer that lost its node leaves behind.
    pub async fn silence(&self, segment: logkeeper_contract::SegmentId, writer: KeyDigest) {
        self.shared.silenced.lock().insert(segment, writer);
        self.shared.node_ports.monotonic.sleep(self.shared.quiet * 2).await;
    }

    /// The keepers' witnessed interval, as last set.
    pub fn interval(&self) -> (i64, i64) {
        let clocks = self.shared.clocks.lock();
        (clocks.lower, clocks.upper)
    }

    /// Sets every keeper's clock to `micros`.
    pub fn set_time(&self, micros: i64) {
        self.set_interval(micros, micros);
    }

    /// Sets the keepers' clocks so their witnessed interval is `[lower, upper]`: keepers 1 and 3 read `lower`, keeper
    /// 2 runs `upper - lower` ahead.
    ///
    /// # Panics
    ///
    /// If `lower > upper`, or if either bound lies before the one last set: a keeper never signs a time below its last.
    pub fn set_interval(&self, lower: i64, upper: i64) {
        assert!(lower <= upper, "keeper interval lower bound must not exceed upper bound");
        let mut clocks = self.shared.clocks.lock();
        self.set_interval_locked(&mut clocks, lower, upper);
    }

    /// Advances the witnessed interval to at least `micros`, preserving any later clock readings.
    pub fn reach_time(&self, micros: i64) {
        let mut clocks = self.shared.clocks.lock();
        let lower = clocks.lower.max(micros);
        let upper = clocks.upper.max(micros);
        self.set_interval_locked(&mut clocks, lower, upper);
    }

    /// Lets the keepers' time pass every write that a writer whose wall clock reads `wall` has sent, so that an erase sent next
    /// has its stamp. A write takes its time ahead of the keepers by what a seat allows for their clocks, less than a second and
    /// a half, and an erase is refused as pending until that time has passed.
    pub fn pass_writes(&self, wall: i64) {
        let upper = self.interval().1;
        self.reach_time(upper.max(wall).saturating_add(2_000_000));
    }

    fn set_interval_locked(&self, clocks: &mut CellClocks, lower: i64, upper: i64) {
        assert!(
            lower >= clocks.lower && upper >= clocks.upper,
            "keeper time never runs backward: [{lower}, {upper}] lies before [{}, {}]",
            clocks.lower,
            clocks.upper,
        );
        self.shared.wall.store(lower, std::sync::atomic::Ordering::SeqCst);
        for member in self.shared.keepers.members() {
            let offset = if member.keeper == KeeperId(2) { upper - lower } else { 0 };
            let reading = lower + offset;
            let current = clocks.keepers.get(&member.keeper).copied().unwrap_or(KeeperClock { offset: 0, started: 0 });
            if current.offset != offset || reading - current.started > RESTART_STEP {
                self.restart(member.keeper, KeeperMedia::Retained, offset);
                clocks.keepers.insert(member.keeper, KeeperClock { offset, started: reading });
            }
        }
        clocks.lower = lower;
        clocks.upper = upper;
    }

    /// Replaces `keeper` with one over fresh media under the same identity, whose clock reads `micros`: a keeper that
    /// lost its disk, and with it every segment it held and the last time it signed, so it may witness a time before
    /// the cell's. The other keepers keep the segments' quorum. The next [`KeeperCell::set_interval`] restarts it over
    /// its media on the cell's clock.
    pub fn replace_keeper(&self, keeper: KeeperId, micros: i64) {
        let mut clocks = self.shared.clocks.lock();
        let offset = micros - clocks.lower;
        self.shared.replaced.lock().extend(self.shared.keepers.members().into_iter().filter(|member| member.keeper == keeper));
        self.restart(keeper, KeeperMedia::Fresh, offset);
        clocks.keepers.insert(keeper, KeeperClock { offset, started: micros });
    }

    /// Replaces every keeper as [`KeeperCell::replace_keeper`] does, each clock reading `micros`: the cell's witnessed
    /// time falls back to `micros`. Every segment is lost with them, so no database may be awake.
    pub fn replace_keepers(&self, micros: i64) {
        for member in self.shared.keepers.members() {
            self.replace_keeper(member.keeper, micros);
        }
    }

    /// Has the operator sign that every store which a replacement took over from was destroyed, and keeps each word for the
    /// logs of the cell. Until then Logkeeper takes none of them for gone.
    pub async fn attest_replaced_stores(&self) {
        let cluster = log_address::cluster(&self.shared.scope.cell);
        let replaced = self.shared.replaced.lock().clone();
        let log = self.handle(u8::MAX);
        for member in replaced {
            let word = logkeeper_proto::StoreDestroyed::sign(cluster.clone(), member.keeper, member.store, &operator());
            log.attest_store_destroyed(&word).await.expect("registers in memory keep a word of the cell's operator");
        }
    }

    fn restart(&self, keeper: KeeperId, media: KeeperMedia, offset_micros: i64) {
        let keepers = &self.shared.keepers;
        let skew = Skew { offset_micros, ..Skew::NONE };
        keepers.stop(keeper);
        let result = keepers.start(keeper, media, skew);
        #[cfg(any(test, feature = "sim"))]
        if media == KeeperMedia::Retained
            && let Err(error) = &result
            && error.code == crate::errors::KEEPER_OPEN
            && keepers.has_injected_disk_faults(keeper)
        {
            // X-10 counts this store as lost. Its replacement cannot answer for the old incarnation.
            tracing::warn!(keeper = keeper.0, %error, "Replacing unreadable simulated keeper media");
            keepers.start(keeper, KeeperMedia::Fresh, skew).expect("a replacement keeper starts");
            return;
        }
        result.expect("an in-process keeper restarts");
    }
}

/// One node's keeper port, refusing that node's calls on the segments the cell silenced for its key.
struct Silenceable {
    inner: Arc<dyn KeeperPort>,
    partitions: Partitions,
    silenced: Arc<Mutex<BTreeMap<logkeeper_contract::SegmentId, KeyDigest>>>,
}

impl Silenceable {
    fn silences(&self, keeper: KeeperId, request: &SegRequest) -> bool {
        let Some(segment) = request.segment() else { return false };
        // Silence writer-liveness traffic on the failed-over segment without blocking future
        // read/genesis replay if the same node later regains writership and walks its predecessor.
        if matches!(request, SegRequest::Append { .. } | SegRequest::Beacon { .. } | SegRequest::Stamp { .. })
            && self.silenced.lock().get(&segment) == Some(&self.inner.key())
        {
            return true;
        }
        let partitions = self.partitions.lock();
        let Some(partition) = partitions.get(&segment) else { return false };
        match request {
            SegRequest::Append { at, .. } if *at == partition.at => !partition.append.contains(&keeper),
            SegRequest::Fence { .. } => !partition.fence.contains(&keeper),
            _ => false,
        }
    }
}

impl KeeperPort for Silenceable {
    fn key(&self) -> KeyDigest {
        self.inner.key()
    }

    fn node(&self) -> NodeId {
        self.inner.node()
    }

    fn sign(&self, kind: logkeeper_contract::SignKind, bytes: &[u8])
        -> std::io::Result<logkeeper_contract::IdentitySignature>
    {
        self.inner.sign(kind, bytes)
    }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        if self.silences(keeper, &request) {
            return Box::pin(async { Err(PortError::Unreachable) });
        }
        self.inner.call(keeper, request)
    }

    fn call_member<'a>(&'a self, member: &Member, request: SegRequest, progress: &'a logkeeper_proto::ReplyProgress) -> BoxFuture<'a, std::result::Result<SegReply, PortError>> {
        if self.silences(member.keeper, &request) {
            return Box::pin(async { Err(PortError::Unreachable) });
        }
        self.inner.call_member(member, request, progress)
    }
}

#[cfg(test)]
mod keeper_cell_tests {
    use std::time::Duration;

    use {logkeeper_proto::{Birth, Clock, Head, Heads, Next}, logkeeper_contract::LogRef};

    use super::*;

    fn cell() -> KeeperCell {
        KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap()
    }

    fn log_named(cell: &KeeperCell, database: u128) -> LogRef {
        log_address::log_ref(&cell.scope().db(uuid::Uuid::from_u128(database)))
    }

    #[test]
    fn wal_samples_exclude_cross_incarnation_counts() {
        let cell = KeeperCell::on_disk(&std::env::temp_dir(), Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let start = cell.wal_sample().unwrap();
        assert_eq!(start.since(&start), Some(WalSyncTotals::default()));
        cell.replace_keepers(0);
        assert!(cell.wal_sample().unwrap().since(&start).is_none());
    }

    #[test]
    fn only_the_target_batch_can_spend_a_lost_sync_completion() {
        use {logkeeper_contract::{Lsn, Record}, logkeeper_proto::SealEnvelope};
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

        let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async {
        let cell = KeeperCell::simulated(
            Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
            effects.monotonic().clone(), effects.entropy().clone(),
        ).unwrap();
        let log = cell.handle(1);
        let db = log_named(&cell, 1);
        let born = log.birth(&db, Birth::empty(db.log, [1; 32])).await.unwrap();
        let sealed = log.seal(SealEnvelope::new(&db, born.version, Next::Open {
            checkpoint: None, last_allowed: None,
        })).await.unwrap();
        let writer = sealed.into_parts().1.unwrap();
        let segment = writer.segment().id;
        let keepers = &cell.shared.keepers;
        let record = |n: u8| Record::new(vec![n; usize::from(n)], [n; 32]);
        assert!(keepers.arm_append_cut(segment, Lsn(3), SimWalCut::AfterSync));
        writer.send(Lsn(1), vec![record(1)]).unwrap().await.unwrap();
        assert!(!keepers.has_append_cut());
        let pending = writer.send(Lsn(2), vec![record(2), record(3)]).unwrap();
        let expected = pending.expectation();
        let appended = pending.await.unwrap();
        let verified = appended.verify(writer.segment(), &expected, cell.verifier().as_ref()).unwrap();
        assert!(!keepers.arm_append_cut(segment, Lsn(4), SimWalCut::Write));
        assert!(keepers.has_append_cut());
        let mut attempt = keepers.take_append_cut().unwrap();
        assert_eq!(attempt.hit, Some(SimWalCut::AfterSync));
        assert_eq!(attempt.first, Lsn(2));
        assert_eq!(attempt.ticket.as_ref().unwrap().first_new(), Lsn(2));
        assert_eq!(attempt.synced_offset(Lsn(1)), None);
        assert_eq!(attempt.synced_offset(Lsn(2)), Some(0));
        assert_eq!(attempt.synced_offset(Lsn(3)), Some(1));
        assert_eq!(attempt.synced_offset(Lsn(4)), None);
        assert_eq!(attempt.commitments, vec![[2; 32], [3; 32]]);
        assert_eq!(attempt.retained_charges, [2, 3]);
        assert_eq!(attempt.seal.chain, verified.chain());
        attempt.member.store.0 ^= 1;
        assert_eq!(attempt.synced_offset(Lsn(3)), None);
        attempt.member.store.0 ^= 1;
        attempt.commitments.swap(0, 1);
        assert_eq!(attempt.synced_offset(Lsn(3)), None);
        attempt.commitments.swap(0, 1);
        attempt.first = Lsn(1);
        assert_eq!(attempt.synced_offset(Lsn(2)), None);
        assert!(!keepers.has_append_cut());
        assert!(keepers.take_append_cut().is_none());
        keepers.crash_unfsynced(attempt.member.keeper, Skew::NONE).unwrap();
        assert!(keepers.members().contains(&attempt.member));
        });
    }

    #[tokio::test]
    async fn a_seat_uses_the_keeper_cells_clock_for_segment_genesis() {
        let cell = cell();
        let log = cell.handle(1);
        for (database, micros, issued_ms) in [(1, 0, 1), (2, 5_000, 5)] {
            cell.set_time(micros);
            let db = log_named(&cell, database);
            let born = log.birth(&db, Birth::empty(db.log, [1; 32])).await.unwrap();
            let head = log.seal(logkeeper_proto::SealEnvelope::new(&db, born.version, Next::Open { checkpoint: None, last_allowed: None })).await.unwrap().into_head();
            let Head::Open { genesis, .. } = head.value else { panic!("expected an open head") };
            assert_eq!(genesis.issued_ms(), issued_ms);
            assert_eq!(genesis.header().issued_ms(), issued_ms);
        }
    }

    #[tokio::test]
    async fn a_set_interval_is_what_the_keepers_witness_next() {
        let cell = cell();
        let log = cell.handle(1);
        cell.set_interval(5_000, 9_000);
        let witnessed = log.witness(&log_address::group_ref(&cell.scope())).await.unwrap();
        assert_eq!((witnessed.time.lo, witnessed.time.hi), (5_000, 9_000));
        cell.set_time(20 * 60 * 1_000_000);
        let witnessed = log.witness(&log_address::group_ref(&cell.scope())).await.unwrap();
        assert_eq!((witnessed.time.lo, witnessed.time.hi), (20 * 60 * 1_000_000, 20 * 60 * 1_000_000), "a jump past the witness step restarts the keepers");
    }

    /// Neither a slow machine nor the jumps of a paused runtime move the wall clock that a test holds still. The keepers sign on,
    /// and every step that the test makes is one they accept.
    #[tokio::test(start_paused = true)]
    async fn keepers_sign_whatever_time_a_test_takes_and_wherever_it_sets_the_clock() {
        let cell = cell();
        let log = cell.handle(1);
        let mut set = 10;
        for step in [1_000, 1_500_000, 61_000_000, 1] {
            for wait in [0, 3, 3, 3_600] {
                tokio::time::sleep(Duration::from_secs(wait)).await;
                let witnessed = log.witness(&log_address::group_ref(&cell.scope())).await.unwrap();
                assert!(witnessed.time.lo <= set && witnessed.answers.len() >= 2);
            }
            set += step;
            cell.set_time(set);
            let witnessed = log.witness(&log_address::group_ref(&cell.scope())).await.unwrap();
            assert_eq!((witnessed.time.lo, witnessed.time.hi), (set, set));
        }
    }

    /// A wait of a test silences a writer although the wall clock stands still.
    #[tokio::test(start_paused = true)]
    async fn a_silenced_writer_loses_its_segment_while_the_wall_stands_still() {
        let cell = cell();
        let db = log_named(&cell, 1);
        let hot = |version| logkeeper_proto::SealEnvelope::new(&db, version, Next::Open { checkpoint: None, last_allowed: None });
        let first = cell.handle(1);
        let born = first.birth(&db, Birth::empty(db.log, [1; 32])).await.unwrap();
        let (mut head, mut writer) = first.seal(hot(born.version)).await.unwrap().into_parts();
        let mut handles = vec![first];
        for node in 2..8 {
            let segment = writer.as_ref().unwrap().segment().id;
            cell.silence(segment, KeeperCell::key(node - 1)).await;
            let next = cell.handle(node);
            (head, writer) = next.seal(hot(head.version)).await.unwrap().into_parts();
            handles.push(next);
        }
        assert_eq!(cell.interval(), (0, 0));
    }

    #[tokio::test]
    async fn a_replaced_keeper_witnesses_its_own_earlier_clock() {
        let cell = cell();
        let log = cell.handle(1);
        cell.set_time(50_000);
        cell.replace_keeper(KeeperId(1), 20_000);
        let witnessed = log.witness(&log_address::group_ref(&cell.scope())).await.unwrap();
        assert_eq!((witnessed.time.lo, witnessed.time.hi), (20_000, 50_000));
        cell.set_time(60_000);
        let witnessed = log.witness(&log_address::group_ref(&cell.scope())).await.unwrap();
        assert_eq!((witnessed.time.lo, witnessed.time.hi), (60_000, 60_000));
    }

    #[test]
    #[should_panic(expected = "keeper time never runs backward")]
    fn keeper_time_never_runs_backward() {
        let cell = cell();
        cell.set_time(10_000);
        cell.set_time(9_000);
    }
}
