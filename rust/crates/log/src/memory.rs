//! In-process Logkeeper keeper set (`KeeperSet`) with lifecycle ONLY (`stop`, `start` over
//! `Retained` or `Fresh` media with constant `Skew`) and separate private-to-`MemoryMedia`
//! [`KeeperPorts`] handle (Pass O §2, §3.2, N7, N10(c), X9, X9-v).

use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
};

use logkeeper::{KeeperPort, PortError};
use logkeeper_contract::{
    BoxFuture, Caller, CellId, IdentityVerifier, KeeperId, KeyDigest, Member, NodeId, PoolId,
    Scope, Zone,
};
use logkeeper_keeper::{Held, KeeperIdentity, SegmentStore, StoreSettings};
use logkeeper_proto::{SegReply, SegRequest};
use logkeeper_testkit::TestIdentities;
use parking_lot::Mutex;
use rtdb_effects::{Skew, Skewed, WallClock, WallTime};
use rtdb_value::error::{Anomaly, Result};
use tempfile::TempDir;

use crate::keeper::{KeeperBoundary, Placement};

/// Whether a restarted keeper reopens its persisted media or boots empty under the same identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeeperMedia {
    Retained,
    Fresh,
}

struct SharedKeepers {
    _root_guard: TempDir,
    root: PathBuf,
    cell: CellId,
    quiet_ms: u64,
    members: Vec<Member>,
    identities: Arc<TestIdentities>,
    wall: Arc<dyn WallClock>,
    slots: Mutex<HashMap<KeeperId, Option<SegmentStore>>>,
}

impl SharedKeepers {
    fn open_one(&self, member: &Member, media: KeeperMedia, skew: Skew) -> Result<SegmentStore> {
        let dir = self.root.join(member.keeper.0.to_string());
        if media == KeeperMedia::Fresh && dir.exists() {
            fs::remove_dir_all(&dir).map_err(|err| {
                Anomaly::from_code(crate::errors::KEEPER_MEDIA, format!("Could not wipe keeper {} media: {err}", member.keeper.0))
            })?;
        }
        fs::create_dir_all(&dir).map_err(|err| {
            Anomaly::from_code(crate::errors::KEEPER_MEDIA, format!("Could not create keeper {} media dir: {err}", member.keeper.0))
        })?;
        open_segment_store(
            &dir,
            member,
            &self.cell,
            self.quiet_ms,
            &self.identities,
            Arc::clone(&self.wall),
            skew,
        )
    }
}

fn open_segment_store(
    dir: &Path,
    member: &Member,
    cell: &CellId,
    quiet_ms: u64,
    identities: &Arc<TestIdentities>,
    wall: Arc<dyn WallClock>,
    skew: Skew,
) -> Result<SegmentStore> {
    let identity = KeeperIdentity::signed(
        member.zone.clone(),
        Some(cell.clone()),
        Arc::new(identities.issue(member.keeper)),
        identities.clone(),
    );
    let settings = StoreSettings::new(identity, quiet_ms);
    let clock = Skewed::new(wall, skew);
    SegmentStore::open_with_clock(dir, settings, Arc::new(move || clock.now().as_micros())).map_err(
        |err| {
            Anomaly::from_code(crate::errors::KEEPER_OPEN, format!("Could not open in-process keeper {}: {err}", member.keeper.0))
        },
    )
}

/// Lifecycle-only Monitor Object over Logkeeper's in-process keepers (Pass O §2, X9-v).
///
/// Deliberately exposes NO method returning a [`KeeperPort`] or [`KeeperBoundary`], so test
/// support (`CellMedia::keepers()`) can never leak an undecorated port handle.
pub struct KeeperSet {
    shared: Arc<SharedKeepers>,
}

impl KeeperSet {
    pub fn members(&self) -> Vec<Member> {
        self.shared.members.clone()
    }

    pub fn verifier(&self) -> Arc<dyn IdentityVerifier> {
        Arc::clone(&self.shared.identities) as Arc<dyn IdentityVerifier>
    }

    /// Stops `keeper`, dropping its running store while keeping its media directory intact. Its held reads decide
    /// again at once, as a stopping keeper ends them, and find it stopped. Returns `true` if `keeper` was running.
    pub fn stop(&self, keeper: KeeperId) -> bool {
        let stopped = self.shared.slots.lock().get_mut(&keeper).and_then(Option::take);
        stopped.inspect(SegmentStore::end_holds).is_some()
    }

    /// Starts `keeper` over `Retained` or `Fresh` media under the same identity, anchoring a
    /// fresh constant `Skew` against this keeper set's `Effects` wall clock (X9-v).
    /// Takes no `WallClock`.
    pub fn start(&self, keeper: KeeperId, media: KeeperMedia, skew: Skew) -> Result<()> {
        let member = self
            .shared
            .members
            .iter()
            .find(|m| m.keeper == keeper)
            .cloned()
            .ok_or_else(|| {
                Anomaly::from_code(crate::errors::UNKNOWN_KEEPER, format!("Unknown in-process keeper {}", keeper.0))
            })?;
        let store = self.shared.open_one(&member, media, skew)?;
        self.shared.slots.lock().insert(keeper, Some(store));
        Ok(())
    }
}

/// Separate port-minting capability returned beside [`KeeperSet`] from [`in_process`] and held
/// privately inside `rtdb-host::MemoryMedia`.
#[derive(Clone)]
pub struct KeeperPorts {
    shared: Arc<SharedKeepers>,
}

impl KeeperPorts {
    pub fn verifier(&self) -> Arc<dyn IdentityVerifier> {
        Arc::clone(&self.shared.identities) as Arc<dyn IdentityVerifier>
    }

    pub fn members(&self) -> Vec<Member> {
        self.shared.members.clone()
    }

    /// Builds one process's [`KeeperBoundary`] over this in-process keeper set.
    pub fn boundary(&self, key: KeyDigest, node: NodeId, pool: PoolId) -> KeeperBoundary {
        let port: Arc<dyn KeeperPort> = Arc::new(InProcessKeeperPort {
            shared: Arc::clone(&self.shared),
            caller: Caller {
                key,
                node,
                scope: Scope {
                    cell: self.shared.cell.clone(),
                    pool,
                },
            },
        });
        KeeperBoundary::new(port, Placement::Static(self.shared.members.clone()))
    }
}

struct InProcessKeeperPort {
    shared: Arc<SharedKeepers>,
    caller: Caller,
}

impl KeeperPort for InProcessKeeperPort {
    fn key(&self) -> KeyDigest {
        self.caller.key
    }

    fn node(&self) -> NodeId {
        self.caller.node
    }

    /// A held request ([`SegRequest::hold_bound`]) is held as a keeper connection holds it: decided, then
    /// decided again on each of the store's wake-ups until its bound runs out, when it is decided without waiting.
    /// Nothing polls, and dropping the call drops the wake-up.
    fn call(
        &self,
        keeper: KeeperId,
        request: SegRequest,
    ) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async move {
            let Some(bound) = request.hold_bound() else {
                return self.decide(keeper, |store, caller| store.step(caller, request));
            };
            let deadline = tokio::time::Instant::now() + bound;
            loop {
                let asked = request.clone();
                match self.decide(keeper, |store, caller| store.hold(caller, asked))? {
                    Held::Answer(reply) => return Ok(reply),
                    Held::Wait(wake) => {
                        if tokio::time::timeout_at(deadline, wake).await.is_err() {
                            return self.decide(keeper, |store, caller| store.step(caller, request));
                        }
                    }
                }
            }
        })
    }
}

impl InProcessKeeperPort {
    /// One decision of `keeper`'s running store, refused `Unreachable` while it is stopped.
    fn decide<T>(
        &self,
        keeper: KeeperId,
        decision: impl FnOnce(&SegmentStore, &Caller) -> std::io::Result<T>,
    ) -> std::result::Result<T, PortError> {
        let slots = self.shared.slots.lock();
        let store = slots
            .get(&keeper)
            .and_then(Option::as_ref)
            .ok_or(PortError::Unreachable)?;
        decision(store, &self.caller).map_err(|_| PortError::Unreachable)
    }
}

/// Opens an in-process Logkeeper keeper set with `keeper_count` keepers spread round-robin across
/// `zone_count` zones, starting every keeper at [`Skew::NONE`] on `wall` (Pass O §3.2, X9-v).
pub fn in_process(
    cell: CellId,
    keeper_count: usize,
    zone_count: usize,
    quiet_ms: u64,
    wall: Arc<dyn WallClock>,
) -> Result<(KeeperSet, KeeperPorts)> {
    if keeper_count == 0 || zone_count == 0 {
        return Err(Anomaly::from_code(crate::errors::INVALID_KEEPERS, "In-process keeper set requires at least one keeper and one zone"));
    }
    let root_guard = tempfile::tempdir().map_err(|err| {
        Anomaly::from_code(crate::errors::KEEPER_MEDIA, format!("Could not create keeper tempdir: {err}"))
    })?;
    let root = root_guard.path().to_path_buf();
    let identities = Arc::new(TestIdentities::new());
    let mut members = Vec::with_capacity(keeper_count);
    for idx in 0..keeper_count {
        let keeper = KeeperId(u128::try_from(idx + 1).expect("keeper index fits u128"));
        let zone_idx = (idx % zone_count) + 1;
        let zone = Zone::new(format!("zone-{zone_idx}")).expect("valid zone name");
        members.push(Member { keeper, zone });
    }
    let mut slots = HashMap::with_capacity(keeper_count);
    for member in &members {
        let dir = root.join(member.keeper.0.to_string());
        fs::create_dir_all(&dir).map_err(|err| {
            Anomaly::from_code(crate::errors::KEEPER_MEDIA, format!("Could not create keeper dir: {err}"))
        })?;
        let store = open_segment_store(
            &dir,
            member,
            &cell,
            quiet_ms,
            &identities,
            Arc::clone(&wall),
            Skew::NONE,
        )?;
        slots.insert(member.keeper, Some(store));
    }
    let shared = Arc::new(SharedKeepers {
        _root_guard: root_guard,
        root,
        cell,
        quiet_ms,
        members,
        identities,
        wall,
        slots: Mutex::new(slots),
    });
    Ok((
        KeeperSet {
            shared: Arc::clone(&shared),
        },
        KeeperPorts { shared },
    ))
}

/// How far a [`KeeperCell`] keeper's reading may move on before the cell restarts it, so that its next signature is an
/// incarnation's first and may jump: within an incarnation, [`logkeeper_contract::MAX_WITNESS_STEP`] bounds a step.
const RESTART_STEP: i64 = 5 * 60 * 1_000_000;

/// The keepers of a [`KeeperCell`]: three, one per zone.
const CELL_KEEPERS: usize = 3;

/// Passive: one cell's heads and segments over three in-process keepers, as the cell's numbered nodes call them, on a
/// keeper wall clock the test sets (Pass O §3.2: the in-memory log is the real tier over Logkeeper's in-process
/// keepers).
///
/// Node `n` writes under the key `[n; 32]`. Every node shares the cell's head registers and segment key home, so a node
/// reads and fails over what another wrote. The keepers' clocks only move forward, as a real keeper's signed time does
/// (`law::witness_time`); a test sets them with [`KeeperCell::set_time`] or [`KeeperCell::set_interval`]. A writer is
/// failed over through [`KeeperCell::silence`]: its node's calls on that segment stop reaching the keepers, and the
/// keepers judge it silent after `q` of real time, which their store measures.
#[derive(Clone)]
pub struct KeeperCell {
    shared: Arc<CellShared>,
}

struct CellShared {
    keepers: KeeperSet,
    ports: KeeperPorts,
    scope: Scope,
    quiet: std::time::Duration,
    /// The keepers' unskewed wall clock, in µs.
    wall: Arc<std::sync::atomic::AtomicI64>,
    /// The witnessed interval last set, and each keeper's skew under it.
    clocks: Mutex<CellClocks>,
    registers: Arc<logkeeper::MemoryRegisters>,
    segment_keys: Arc<logkeeper_testkit::MemorySegmentKeys>,
    /// Segments whose writer's calls no longer reach the keepers, by the writer's key.
    silenced: Arc<Mutex<HashMap<logkeeper_contract::SegmentId, KeyDigest>>>,
}

struct CellClocks {
    lower: i64,
    upper: i64,
    keepers: HashMap<KeeperId, KeeperClock>,
}

/// One keeper incarnation's clock: its constant offset from the cell's wall clock, and its reading when it started.
#[derive(Clone, Copy)]
struct KeeperClock {
    offset: i64,
    started: i64,
}

impl KeeperCell {
    /// Three keepers in three zones of cell `cell`, pool `pool`, judging a writer silent after `quiet`, their clocks
    /// at `[0, 0]`.
    pub fn new(quiet: std::time::Duration) -> Result<Self> {
        let scope = Scope {
            cell: CellId::new("cell").expect("a valid cell name"),
            pool: PoolId::new("pool").expect("a valid pool name"),
        };
        let quiet_ms = u64::try_from(quiet.as_millis()).expect("the keepers' quiet period fits in milliseconds");
        let wall = Arc::new(std::sync::atomic::AtomicI64::new(0));
        let (keepers, ports) = in_process(
            scope.cell.clone(),
            CELL_KEEPERS,
            CELL_KEEPERS,
            quiet_ms,
            rtdb_effects::manual::SharedWall::over(Arc::clone(&wall)),
        )?;
        let clocks = keepers.members().into_iter().map(|member| (member.keeper, KeeperClock { offset: 0, started: 0 })).collect();
        Ok(Self {
            shared: Arc::new(CellShared {
                keepers,
                ports,
                scope,
                quiet,
                wall,
                clocks: Mutex::new(CellClocks { lower: 0, upper: 0, keepers: clocks }),
                registers: Arc::new(logkeeper::MemoryRegisters::new()),
                segment_keys: Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
                silenced: Arc::default(),
            }),
        })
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
    pub fn verifier(&self) -> Arc<dyn IdentityVerifier> {
        self.shared.keepers.verifier()
    }

    pub fn segment_keys(&self) -> Arc<dyn logkeeper_contract::SegmentKeys> {
        Arc::clone(&self.shared.segment_keys) as Arc<dyn logkeeper_contract::SegmentKeys>
    }

    /// A fresh log client of node `node`, fetching the roots its checkpoints name through `roots`, as a process that
    /// starts does. It never reuses a witnessed interval, so a clock the test sets is read at once.
    pub fn handle(&self, node: u8, roots: Arc<dyn logkeeper_contract::RootFetch>) -> logkeeper::Log {
        let key = Self::key(node);
        let boundary = self.shared.ports.boundary(key, NodeId(u128::from(node)), self.shared.scope.pool.clone());
        let port: Arc<dyn KeeperPort> = Arc::new(Silenceable {
            inner: boundary.port,
            silenced: Arc::clone(&self.shared.silenced),
        });
        let mut config = logkeeper::LogConfig::new(self.shared.quiet);
        config.witness_reuse = std::time::Duration::ZERO;
        let wall = Arc::clone(&self.shared.wall);
        logkeeper::Log::new(
            port,
            Arc::clone(&self.shared.registers) as Arc<dyn logkeeper::RegisterStore>,
            Arc::clone(&self.shared.segment_keys) as Arc<dyn logkeeper_contract::SegmentKeys>,
            logkeeper::KeeperSet::new(self.shared.keepers.members()),
            self.shared.scope.cell.clone(),
            self.shared.scope.pool.clone(),
            config,
            self.verifier(),
            roots,
        )
        .expect("the keeper cell's log configuration is valid")
        .with_wall_clock(move || {
            let micros = wall.load(std::sync::atomic::Ordering::SeqCst);
            WallTime::from_micros(micros).to_system_time().expect("keeper cell time fits the system clock")
        })
    }

    /// Stops `writer`'s calls on `segment` reaching the keepers, and waits until the keepers judge it silent, so any
    /// node may fence the segment: what a writer that lost its node leaves behind.
    pub async fn silence(&self, segment: logkeeper_contract::SegmentId, writer: KeyDigest) {
        self.shared.silenced.lock().insert(segment, writer);
        tokio::time::sleep(self.shared.quiet * 2).await;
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

    fn restart(&self, keeper: KeeperId, media: KeeperMedia, offset_micros: i64) {
        self.shared.keepers.stop(keeper);
        self.shared
            .keepers
            .start(keeper, media, Skew { offset_micros, ..Skew::NONE })
            .expect("an in-process keeper restarts");
    }
}

/// One node's keeper port, refusing that node's calls on the segments the cell silenced for its key.
struct Silenceable {
    inner: Arc<dyn KeeperPort>,
    silenced: Arc<Mutex<HashMap<logkeeper_contract::SegmentId, KeyDigest>>>,
}

impl KeeperPort for Silenceable {
    fn key(&self) -> KeyDigest {
        self.inner.key()
    }

    fn node(&self) -> NodeId {
        self.inner.node()
    }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        let key = self.inner.key();
        let silent = request
            .segment()
            .is_some_and(|segment| self.silenced.lock().get(&segment) == Some(&key));
        if silent {
            return Box::pin(async { Err(PortError::Unreachable) });
        }
        self.inner.call(keeper, request)
    }
}

#[cfg(test)]
mod keeper_cell_tests {
    use std::time::Duration;

    use logkeeper_contract::{Birth, Clock, DbId, DbRef, Head, Heads, Next, NoRoots};

    use super::*;

    fn cell() -> KeeperCell {
        KeeperCell::new(Duration::from_millis(100)).unwrap()
    }

    #[tokio::test]
    async fn a_seat_uses_the_keeper_cells_clock_for_segment_genesis() {
        let cell = cell();
        let log = cell.handle(1, Arc::new(NoRoots));
        let Scope { cell: name, pool } = cell.scope();
        for (database, micros, issued_ms) in [(1, 0, 1), (2, 5_000, 5)] {
            cell.set_time(micros);
            let db = DbRef { cell: name.clone(), pool: pool.clone(), db: DbId(database) };
            let born = log.birth(&db, Birth::empty(db.db, bytes::Bytes::from_static(b"empty"))).await.unwrap();
            let head = log.seal(&db, born.version, Next::Hot { checkpoint: None }).await.unwrap().into_head();
            let Head::Hot { genesis, .. } = head.value else { panic!("expected a hot head") };
            assert_eq!(genesis.nonce >> 64, issued_ms);
        }
    }

    #[tokio::test]
    async fn a_set_interval_is_what_the_keepers_witness_next() {
        let cell = cell();
        let log = cell.handle(1, Arc::new(NoRoots));
        cell.set_interval(5_000, 9_000);
        let witnessed = log.bounded_time(&cell.scope()).await.unwrap();
        assert_eq!((witnessed.time.lo, witnessed.time.hi), (5_000, 9_000));
        cell.set_time(20 * 60 * 1_000_000);
        let witnessed = log.bounded_time(&cell.scope()).await.unwrap();
        assert_eq!((witnessed.time.lo, witnessed.time.hi), (20 * 60 * 1_000_000, 20 * 60 * 1_000_000), "a jump past the witness step restarts the keepers");
    }

    #[tokio::test]
    async fn a_replaced_keeper_witnesses_its_own_earlier_clock() {
        let cell = cell();
        let log = cell.handle(1, Arc::new(NoRoots));
        cell.set_time(50_000);
        cell.replace_keeper(KeeperId(1), 20_000);
        let witnessed = log.bounded_time(&cell.scope()).await.unwrap();
        assert_eq!((witnessed.time.lo, witnessed.time.hi), (20_000, 50_000));
        cell.set_time(60_000);
        let witnessed = log.bounded_time(&cell.scope()).await.unwrap();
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

#[cfg(test)]
mod held_read_tests {
    use std::time::Duration;

    use logkeeper_contract::{AdvanceStream, FeedKey, FeedKeyRange, MAX_ADVANCE_HOLD_MS};
    use logkeeper_proto::{AdvanceHold, SegRefusal};

    use super::*;

    fn held_position(cell: &CellId, pool: &PoolId) -> SegRequest {
        let stream = AdvanceStream {
            scope: Scope { cell: cell.clone(), pool: pool.clone() },
            range: FeedKeyRange { start: FeedKey::new(vec![0]).unwrap(), end: None },
            birth: 1,
        };
        SegRequest::AdvancePosition {
            stream, view: 1, hold: Some(AdvanceHold { generation: 1, seq: 0, bound_ms: MAX_ADVANCE_HOLD_MS }),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_read_the_keeper_cannot_hold_is_answered_at_once_not_at_its_bound() {
        let cell = CellId::new("cell").unwrap();
        let pool = PoolId::new("pool").unwrap();
        let (keepers, ports) = in_process(cell.clone(), 3, 3, 1_000, rtdb_effects::system::wall()).unwrap();
        let keeper = keepers.members()[0].keeper;
        let port = ports.boundary([1; 32], NodeId(1), pool.clone()).port;
        let started = tokio::time::Instant::now();
        let reply = port.call(keeper, held_position(&cell, &pool)).await.unwrap();
        assert!(matches!(reply, SegReply::Refused(SegRefusal::Unavailable | SegRefusal::NotFound | SegRefusal::NotInScope)), "{reply:?}");
        assert!(started.elapsed() < Duration::from_millis(u64::from(MAX_ADVANCE_HOLD_MS)), "an unowned stream is not held");
    }

    #[tokio::test]
    async fn a_held_read_on_a_stopped_keeper_is_unreachable() {
        let cell = CellId::new("cell").unwrap();
        let pool = PoolId::new("pool").unwrap();
        let (keepers, ports) = in_process(cell.clone(), 3, 3, 1_000, rtdb_effects::system::wall()).unwrap();
        let keeper = keepers.members()[0].keeper;
        let port = ports.boundary([1; 32], NodeId(1), pool.clone()).port;
        assert!(keepers.stop(keeper));
        assert_eq!(port.call(keeper, held_position(&cell, &pool)).await, Err(PortError::Unreachable));
    }
}
