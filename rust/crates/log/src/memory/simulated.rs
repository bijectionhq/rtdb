//! Virtual-clock in-process Logkeeper keeper set (`SimulatedKeepers`): each keeper runs Logkeeper's production keeper
//! store ([`SimKeeperStore`]: `Segments`, `CommitterCore`, `Wal`, `Checkpoint`, `SlotStore`, maintenance and the durable
//! time signer) over its own calm [`SimDisk`], synchronously on the caller's task over the supplied [`Effects`]
//! monotonic and wall clocks, with zero background OS threads, zero `spawn_blocking`, and zero real-time
//! `Instant::now()` calls. This file owns only the leaf: the disks, the clocks, the identities and the port.

use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::{Arc, OnceLock},
};

use logkeeper::{KeeperPort, PortError};
use logkeeper_contract::{
    BatchSeal, Digest32, Lsn, SegmentId, BoxFuture, Caller, ClockBounds, ClusterId, IdentitySignature, EvidenceVerifier, KeeperId,
    KeyDigest, Member, NodeId, Role, SignKind, Signer, StoreIncarnation,
};
use logkeeper_keeper::{
    ClockReading, Held, KeeperIdentity, RetiredKey, SegmentKeyName, SimAppendTicket, SimDisk, SimDiskFaults,
    SimDiskStats, SimKeeperConfig, SimKeeperStore, SimWalMode, StoreMint,
};
use logkeeper_proto::{SegRefusal, SegReply, SegRequest};
use parking_lot::{Mutex, RwLock};
use logkeeper_effects::{Entropy, Monotonic, Skew, Skewed, Tick, WallClock};
use rtdb_domain::{names::CellName, placement::PoolId};
use rtdb_effects::Effects;
use rtdb_value::error::{Anomaly, Result};

use super::keeper_time::{Elapsed, KeeperTime};
use super::{KeeperBackend, KeeperSet, KeyReads, SimWalCut, KeeperMedia, KeeperPublicKeys, KeeperSigningKey, WriterIdentity, scoped_message};
use crate::{keeper::{KeeperBoundary, Placement}, log_address};

/// The size of a preallocated log file of a simulated keeper. It holds the largest append, as the files of a real keeper do:
/// a keeper that cannot take a record stops, and its writer then takes no further append.
const PREALLOCATED_LOG: u64 = 20 << 20;
const _: () = assert!(PREALLOCATED_LOG >= logkeeper_contract::MAX_APPEND_BYTES as u64 + (4 << 20));

/// The first matching wire attempt, including refusals. Only a disk hit
/// identifies a physical cut. A local sync says nothing about a quorum.
#[derive(Clone, Debug)]
pub struct AppendCut {
    pub member: Member,
    pub segment: SegmentId,
    pub first: Lsn,
    pub seal: BatchSeal,
    pub commitments: Vec<Digest32>,
    /// Stored frame charges in wire order, including any overlapping prefix.
    pub retained_charges: Vec<u64>,
    pub hit: Option<SimWalCut>,
    pub ticket: Option<SimAppendTicket>,
}

impl AppendCut {
    /// Offset in the original wire batch, even when the Accepted frame
    /// contains only its new suffix. Bind the wire vector to the seal from
    /// the moved group before exporting any local observation.
    pub fn synced_offset(&self, position: Lsn) -> Option<usize> {
        let ticket = self.ticket.as_ref()?;
        if self.hit != Some(SimWalCut::AfterSync)
            || !ticket.synced_member(&self.member, self.segment, &self.seal, position)
            || self.seal.previous_last.0.checked_add(1) != Some(self.first.0)
            || !self.seal.matches_plain_commits(self.commitments.iter().copied())
        {
            return None;
        }
        usize::try_from(position.0.checked_sub(self.first.0)?).ok()
    }
}

#[derive(Clone)]
enum Schedule {
    Idle,
    Armed(SegmentId, Lsn, SimWalCut),
    Observed(Box<AppendCut>),
}

impl KeeperSet {
    /// Only faults delivered to this keeper's current media count as evidence for replacement.
    pub fn has_injected_disk_faults(&self, keeper: KeeperId) -> bool {
        let KeeperBackend::Simulated(sim) = &self.backend else { return false };
        let Some(slot) = sim.slots.get(&keeper) else { return false };
        let stats = slot.lock().disk.stats();
        stats.read_faults > 0 || stats.write_faults > 0 || stats.partial_write_faults > 0
            || stats.sync_faults > 0 || stats.misdirected_reads > 0 || stats.misdirected_writes > 0
    }

    /// Override one current disk without changing the profile inherited by replacement media.
    pub fn set_replica_disk_faults(&self, keeper: KeeperId, faults: SimDiskFaults) -> bool {
        let KeeperBackend::Simulated(sim) = &self.backend else { return false };
        let Some(slot) = sim.slots.get(&keeper) else { return false };
        slot.lock().disk.set_faults(faults);
        true
    }

    /// Interrupt checkpoint publication on a private copy so recovery must read the closed WAL
    /// and the slot images. Prove the same image opens cleanly before testing damaged copies.
    pub fn verify_corrupt_controls(&self, keeper: KeeperId) -> Result<logkeeper_keeper::SimCorruptReport> {
        let KeeperBackend::Simulated(sim) = &self.backend else {
            return Err(Anomaly::from_code(crate::errors::KEEPER_MEDIA, "Corruption controls require simulated media"));
        };
        let (disk, mut cfg) = {
            let slot = sim.slots.get(&keeper).ok_or_else(|| {
                Anomaly::from_code(crate::errors::UNKNOWN_KEEPER, format!("Unknown simulated keeper {}", keeper.0))
            })?.lock();
            (Arc::new(slot.disk.clone_snapshot()), slot.cfg.clone())
        };
        let now = sim.now_ms(&mut sim.slots[&keeper].lock());
        let wall_us = sim.wall.now().as_micros();
        let open_error = |err: io::Error| Anomaly::from_code(crate::errors::KEEPER_OPEN, err.to_string());
        // Rotate even when the last live append already triggered a checkpoint.
        cfg.segment_bytes = 0;
        let mut store = SimKeeperStore::open(Arc::clone(&disk), cfg.clone(), now, wall_us).map_err(open_error)?;
        disk.schedule_checkpoint(SimWalCut::Rename);
        let turn = store.tick_maintenance(now, wall_us, ClockReading::Synced { wall_us, max_error_us: 0 });
        drop(store);
        if disk.take_wal_cut() != Some(SimWalCut::Rename) || turn.is_ok() {
            return Err(Anomaly::from_code(crate::errors::KEEPER_MEDIA, "Checkpoint publication missed the rename cut"));
        }
        let clean = Arc::new(disk.clone_snapshot());
        drop(SimKeeperStore::open(clean, cfg.clone(), now, wall_us).map_err(open_error)?);
        SimKeeperStore::verify_corrupt_controls(&disk, &cfg, now, wall_us, None)
            .map_err(|error| Anomaly::from_code(crate::errors::KEEPER_MEDIA, error))
    }

    /// Lose data calls to every member except one, preserving time witnesses.
    /// Already lost calls never resume. Clear after crashing the original writer
    /// and keepers, before a successor may need to repair the predecessor.
    pub fn isolate_writes(&self, route: Option<(SegmentId, KeeperId)>) -> bool {
        let KeeperBackend::Simulated(sim) = &self.backend else { return false };
        *sim.isolated.lock() = route;
        true
    }

    /// Select one physical position. Never overwrite an unread observation.
    pub fn arm_append_cut(&self, segment: SegmentId, at: Lsn, cut: SimWalCut) -> bool {
        let KeeperBackend::Simulated(sim) = &self.backend else { return false };
        let mut schedule = sim.schedule.lock();
        if !matches!(*schedule, Schedule::Idle) {
            return false;
        }
        *schedule = Schedule::Armed(segment, at, cut);
        true
    }

    /// Observe the physical interruption before waiting for a client outcome.
    /// A matched refusal without I/O leaves this false.
    pub fn has_append_cut(&self) -> bool {
        let KeeperBackend::Simulated(sim) = &self.backend else { return false };
        matches!(&*sim.schedule.lock(), Schedule::Observed(attempt) if attempt.hit.is_some())
    }

    /// Disarm even on a miss, so a later retry cannot satisfy this inquiry.
    pub fn take_append_cut(&self) -> Option<AppendCut> {
        let KeeperBackend::Simulated(sim) = &self.backend else { return None };
        match std::mem::replace(&mut *sim.schedule.lock(), Schedule::Idle) {
            Schedule::Observed(attempt) => Some(*attempt),
            Schedule::Idle | Schedule::Armed(..) => None,
        }
    }

    /// Run one idle maintenance turn against the named incarnation.
    /// The two results distinguish failure of the turn from reaching the
    /// checkpoint barrier. A turn need not publish a checkpoint.
    pub fn checkpoint_turn(&self, member: &Member, cut: SimWalCut) -> Option<(io::Result<()>, Option<SimWalCut>)> {
        let KeeperBackend::Simulated(sim) = &self.backend else { return None };
        let mut slot = sim.slots.get(&member.keeper)?.lock();
        if !sim.members.read().contains(member) {
            return None;
        }
        let now = sim.now_ms(&mut slot);
        let running = slot.running.as_mut()?;
        let wall_us = running.clock.now().as_micros();
        running.store.disk().schedule_checkpoint(cut);
        let turn = running.store.tick_maintenance(now, wall_us, ClockReading::Synced { wall_us, max_error_us: 0 });
        Some((turn, running.store.disk().take_wal_cut()))
    }
}

/// One keeper process: its store over its disk, on its skewed wall clock.
struct RunningKeeper {
    process: Arc<()>,
    store: SimKeeperStore,
    clock: Skewed<Arc<dyn WallClock>>,
}

/// One keeper's media and, while it runs, its process.
struct KeeperSlot {
    running: Option<RunningKeeper>,
    /// If a runtime `SimDisk` fault crashed this keeper (`WalFailed`), stores the skew under which
    /// the supervisor restarts it from its crashed/torn disk on the next call.
    crashed_skew: Option<Skew>,
    /// The keeper's media: retained across a stop, a start over `Retained` media and a crash; replaced by `Fresh`.
    disk: Arc<SimDisk>,
    /// The store configuration its next process opens with (its incarnation's mint among it).
    cfg: SimKeeperConfig,
    /// The elapsed time it counts beside a wall clock that a test sets.
    elapsed: Option<Elapsed>,
}

pub(super) struct SimulatedKeepers {
    cluster: ClusterId,
    /// Each keeper with the store it runs now: a keeper started over `Fresh` media is a new store
    /// (STORE-INCARNATION) and replaces its entry, as on the disk backend.
    members: RwLock<Vec<Member>>,
    writer_authority: Arc<Signer>,
    verifier: Arc<KeeperPublicKeys>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    origin: OnceLock<Tick>,
    entropy: Arc<dyn Entropy>,
    schedule: Mutex<Schedule>,
    isolated: Mutex<Option<(SegmentId, KeeperId)>>,
    default_disk_faults: Mutex<SimDiskFaults>,
    keys: KeyReads,
    slots: BTreeMap<KeeperId, Mutex<KeeperSlot>>,
    /// The bytes of every record a keeper was asked to store, once a test asked for them.
    appended: OnceLock<Mutex<BTreeSet<bytes::Bytes>>>,
}

impl SimulatedKeepers {
    pub(super) fn open(
        cell: CellName,
        keeper_count: usize,
        zone_count: usize,
        quiet_ms: u64,
        clock_bounds: ClockBounds,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        time: KeeperTime,
        entropy: Arc<dyn Entropy>,
        mut signer_for: impl FnMut(KeeperId) -> Result<Signer>,
    ) -> Result<Arc<Self>> {
        if keeper_count == 0 || zone_count == 0 {
            return Err(Anomaly::from_code(
                crate::errors::INVALID_KEEPERS,
                "In-process keeper set requires at least one keeper and one zone",
            ));
        }
        let mut members = Vec::with_capacity(keeper_count);
        for idx in 0..keeper_count {
            let keeper = KeeperId(u128::try_from(idx + 1).expect("keeper index fits u128"));
            let zone_idx = (idx % zone_count) + 1;
            let zone = logkeeper_contract::Zone::new(format!("euw1-az{zone_idx}"))
                .expect("valid in-process AZ ID");
            members.push(Member {
                keeper,
                zone,
                store: StoreIncarnation::volatile(keeper),
            });
        }
        let signers: BTreeMap<_, _> = members
            .iter()
            .map(|member| {
                let keeper = member.keeper;
                Ok((
                    keeper,
                    Arc::new(KeeperSigningKey {
                        keeper,
                        signer: signer_for(keeper)?,
                    }),
                ))
            })
            .collect::<Result<_>>()?;
        let writer_authority = Arc::new(signer_for(KeeperId(0))?);
        let verifier = Arc::new(KeeperPublicKeys {
            keepers: members
                .iter()
                .map(|member| {
                    (
                        member.keeper,
                        (
                            signers[&member.keeper].signer.public_key(),
                            member.zone.clone(),
                        ),
                    )
                })
                .collect(),
            writer_authority: writer_authority.public_key(),
        });

        let cluster = log_address::cluster(&cell);
        let mut slots = BTreeMap::new();
        for (idx, member) in members.iter().enumerate() {
            let identity = KeeperIdentity::signed(
                member.zone.clone(),
                Some(cluster.clone()),
                signers[&member.keeper].clone(),
                verifier.clone(),
            );
            let mut cfg = SimKeeperConfig::new(identity, quiet_ms);
            cfg.capacity = 1 << 20;
            cfg.clock_bounds = clock_bounds;
            cfg.mint = StoreMint::Given(member.store);
            // Alternate buffered and preallocated 4 KiB O_DIRECT WAL modes across keepers so
            // simulated crashes exercise both buffered tail tears and multi-sector O_DIRECT tears.
            if idx % 2 == 1 {
                cfg.wal_mode = SimWalMode::Prealloc { prealloc_bytes: PREALLOCATED_LOG };
            }
            slots.insert(
                member.keeper,
                Mutex::new(KeeperSlot {
                    running: None,
                    crashed_skew: None,
                    disk: Arc::new(SimDisk::new(disk_seed(member.store), SimDiskFaults::calm())),
                    cfg,
                    elapsed: match time {
                        KeeperTime::Virtual => None,
                        KeeperTime::Set => Some(Elapsed::starting(&monotonic, &wall)),
                    },
                }),
            );
        }
        let shared = Arc::new(Self {
            cluster,
            members: RwLock::new(members),
            writer_authority,
            verifier,
            monotonic,
            wall,
            origin: OnceLock::new(),
            entropy,
            schedule: Mutex::new(Schedule::Idle),
            isolated: Mutex::new(None),
            default_disk_faults: Mutex::new(SimDiskFaults::calm()),
            keys: KeyReads::default(),
            slots,
            appended: OnceLock::new(),
        });
        for &keeper in shared.slots.keys() {
            shared.start(keeper, KeeperMedia::Retained, Skew::NONE)?;
        }
        Ok(shared)
    }

    pub(super) fn open_with_effects(
        cell: CellName,
        keeper_count: usize,
        zone_count: usize,
        quiet_ms: u64,
        clock_bounds: ClockBounds,
        effects: &Effects,
    ) -> Result<Arc<Self>> {
        Self::open(
            cell,
            keeper_count,
            zone_count,
            quiet_ms,
            clock_bounds,
            Arc::clone(effects.monotonic()),
            Arc::clone(effects.wall()),
            KeeperTime::Virtual,
            Arc::clone(effects.entropy()),
            |_| {
                let mut seed = [0; 32];
                effects.entropy().fill_bytes(&mut seed).map_err(|_| rtdb_value::errors::entropy_failed())?;
                let signer = Signer::from_seed(&seed);
                seed.fill(0);
                Ok(signer)
            },
        )
    }

    pub(super) fn keys(&self) -> &KeyReads {
        &self.keys
    }

    /// Fork between simulation turns, with no outstanding calls or advance waiters. The fork reads no key bucket until
    /// it is given its own ([`KeeperSet::read_keys`]), so a branch never sees the key home of another.
    /// The caller supplies independent clocks and entropy at the same instant and cursor.
    pub(super) fn fork_snapshot(&self, effects: &Effects) -> Result<Arc<Self>> {
        let mut slots = BTreeMap::new();
        for (&keeper, slot) in &self.slots {
            let slot = slot.lock();
            let (running, disk) = match &slot.running {
                Some(live) => {
                    let store = live.store.fork_snapshot_with_entropy(effects.entropy().clone())
                        .map_err(|err| Anomaly::from_code(
                            crate::errors::KEEPER_OPEN,
                            format!("Could not fork simulated keeper {}: {err}", keeper.0),
                        ))?;
                    let disk = store.disk().clone();
                    let clock = Skewed::new(effects.wall().clone(), live.clock.skew());
                    (Some(RunningKeeper { process: Arc::new(()), store, clock }), disk)
                }
                None => (None, Arc::new(slot.disk.fork_snapshot())),
            };
            slots.insert(keeper, Mutex::new(KeeperSlot {
                running,
                crashed_skew: slot.crashed_skew,
                disk,
                cfg: slot.cfg.clone(),
                elapsed: slot.elapsed.as_ref().map(|elapsed| elapsed.on(effects.monotonic(), effects.wall())),
            }));
        }
        Ok(Arc::new(Self {
            cluster: self.cluster.clone(),
            members: RwLock::new(self.members()),
            writer_authority: self.writer_authority.clone(),
            verifier: self.verifier.clone(),
            monotonic: effects.monotonic().clone(),
            wall: effects.wall().clone(),
            origin: self.origin.clone(),
            entropy: effects.entropy().clone(),
            schedule: Mutex::new(self.schedule.lock().clone()),
            isolated: Mutex::new(*self.isolated.lock()),
            default_disk_faults: Mutex::new(*self.default_disk_faults.lock()),
            keys: KeyReads::default(),
            slots,
            appended: self.appended.get().map_or_else(OnceLock::new, |parts| OnceLock::from(Mutex::new(parts.lock().clone()))),
        }))
    }

    pub(super) fn files_holding(&self, needle: &[u8]) -> Vec<String> {
        self.slots.iter()
            .filter_map(|(keeper, slot)| slot.lock().disk.scan_all_files_for(needle).map(|place| format!("keeper {} {place}", keeper.0)))
            .collect()
    }

    pub(super) fn keep_appended(&self) { self.appended.get_or_init(Mutex::default); }

    pub(super) fn appended(&self) -> Vec<bytes::Bytes> {
        self.appended.get().map(|kept| kept.lock().iter().cloned().collect()).unwrap_or_default()
    }

    fn now_ms(&self, slot: &mut KeeperSlot) -> u64 {
        if let Some(elapsed) = &mut slot.elapsed { return elapsed.read(&self.monotonic, &self.wall); }
        if let Some(elapsed) = self.monotonic.through_suspend() {
            return u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        }
        let origin = *self.origin.get_or_init(|| self.monotonic.now());
        u64::try_from(
            self.monotonic
                .now()
                .saturating_duration_since(origin)
                .as_millis(),
        )
        .unwrap_or(u64::MAX)
    }

    /// Opens `slot`'s store from its disk as a new process on a wall clock skewed by `skew`.
    /// Temporarily suspends runtime disk fault injection during `SimKeeperStore::open` so a
    /// freshly crashed/torn disk can execute WAL recovery cleanly, then restores the configured
    /// fault posture.
    fn run(&self, keeper: KeeperId, slot: &mut KeeperSlot, skew: Skew) -> Result<()> {
        let clock = Skewed::new(Arc::clone(&self.wall), skew);
        let now_ms = self.now_ms(slot);
        let faults_enabled = self.default_disk_faults.lock().enabled;
        slot.disk.set_faults_enabled(false);
        let opened = SimKeeperStore::open_with_entropy(
            Arc::clone(&slot.disk),
            slot.cfg.clone(),
            now_ms,
            clock.now().as_micros(),
            self.entropy.clone(),
        );
        slot.disk.set_faults_enabled(faults_enabled);
        let store = opened.map_err(|err| {
            Anomaly::from_code(
                crate::errors::KEEPER_OPEN,
                format!("Could not open simulated keeper {}: {err}", keeper.0),
            )
        })?;
        slot.running = Some(RunningKeeper { process: Arc::new(()), store, clock });
        slot.crashed_skew = None;
        // A process that has just started compares its clock with no earlier signature.
        if let Some(elapsed) = &mut slot.elapsed { elapsed.signed(); }
        Ok(())
    }

    pub(super) fn set_disk_faults(&self, faults: SimDiskFaults) {
        *self.default_disk_faults.lock() = faults;
        for slot in self.slots.values() {
            slot.lock().disk.set_faults(faults);
        }
    }

    pub(super) fn set_disk_faults_enabled(&self, enabled: bool) {
        self.default_disk_faults.lock().enabled = enabled;
        for (&keeper, slot) in &self.slots {
            let mut guard = slot.lock();
            guard.disk.set_faults_enabled(enabled);
            if !enabled
                && guard.running.is_none()
                && let Some(skew) = guard.crashed_skew
            {
                if let Err(err) = self.run(keeper, &mut guard, skew) {
                    tracing::error!(keeper = keeper.0, %err, "Failed to reopen crashed simulated keeper after disabling disk faults");
                }
            }
        }
    }

    pub(super) fn disk_stats(&self) -> SimDiskStats {
        let mut total = SimDiskStats::default();
        for slot in self.slots.values() {
            total.add(&slot.lock().disk.stats());
        }
        total
    }

    pub(super) fn members(&self) -> Vec<Member> {
        self.members.read().clone()
    }

    pub(super) fn verifier(&self) -> Arc<dyn EvidenceVerifier> {
        self.verifier.clone()
    }

    pub(super) fn stop(&self, keeper: KeeperId) -> bool {
        let Some(slot) = self.slots.get(&keeper) else {
            return false;
        };
        let mut guard = slot.lock();
        let was_live = guard.running.take().is_some() || guard.crashed_skew.take().is_some();
        was_live
    }

    pub(super) fn start(&self, keeper: KeeperId, media: KeeperMedia, skew: Skew) -> Result<()> {
        let slot = self.slots.get(&keeper).ok_or_else(|| {
            Anomaly::from_code(
                crate::errors::UNKNOWN_KEEPER,
                format!("Unknown in-process keeper {}", keeper.0),
            )
        })?;
        let mut guard = slot.lock();
        if guard.running.is_some() || guard.crashed_skew.is_some() {
            return Err(Anomaly::from_code(
                crate::errors::KEEPER_OPEN,
                "The in-process keeper is already running",
            ));
        }
        if media == KeeperMedia::Fresh {
            // New media is a new store: an incarnation its predecessor never had, as the disk backend mints it.
            let next = match guard.cfg.mint {
                StoreMint::Given(store) => StoreIncarnation(store.0.wrapping_add(1 << 64)),
                _ => StoreIncarnation::volatile(keeper),
            };
            guard.cfg.mint = StoreMint::Given(next);
            let faults = *self.default_disk_faults.lock();
            guard.disk = Arc::new(SimDisk::new(disk_seed(next), faults));
            if let Some(entry) = self.members.write().iter_mut().find(|entry| entry.keeper == keeper) {
                entry.store = next;
            }
        }
        self.run(keeper, &mut guard, skew)
    }

    /// Simulates an abrupt power-loss crash of `keeper` (`SimDisk::crash`: what its store had not synced is lost) and
    /// an immediate restart from its disk, re-anchoring at `skew`. Returns how many changes the store had decided but
    /// not yet synced (deferred commit notes among them), all lost in the crash.
    pub(super) fn crash_unfsynced(&self, keeper: KeeperId, skew: Skew) -> Result<usize> {
        let slot = self.slots.get(&keeper).ok_or_else(|| {
            Anomaly::from_code(
                crate::errors::UNKNOWN_KEEPER,
                format!("Unknown in-process keeper {}", keeper.0),
            )
        })?;
        let mut guard = slot.lock();
        guard.crashed_skew = None;
        let lost = guard
            .running
            .take()
            .map_or(0, |running| running.store.unsynced());
        guard.disk.crash();
        self.run(keeper, &mut guard, skew)?;
        Ok(lost)
    }

    pub(super) fn boundary(
        self: &Arc<Self>,
        key: KeyDigest,
        node: NodeId,
        pool: PoolId,
    ) -> KeeperBoundary {
        let port: Arc<dyn KeeperPort> = Arc::new(SimulatedKeeperPort {
            shared: Arc::clone(self),
            caller: Caller {
                key,
                node,
                cluster: self.cluster.clone(),
                role: Role::Writer(log_address::group_id(&pool)),
            },
        });
        KeeperBoundary::standard(port, Placement::Static(self.members()))
    }

    fn admit_process(&self, keeper: KeeperId) -> std::result::Result<Arc<()>, PortError> {
        let slot = self.slots.get(&keeper).ok_or(PortError::Unreachable)?;
        let mut guard = slot.lock();
        if guard.running.is_none() {
            let Some(skew) = guard.crashed_skew else {
                return Err(PortError::Unreachable);
            };
            if let Err(err) = self.run(keeper, &mut guard, skew) {
                tracing::error!(keeper = keeper.0, %err, "Failed to reopen crashed simulated keeper");
                return Err(PortError::Unreachable);
            }
        }
        guard
            .running
            .as_ref()
            .map(|running| running.process.clone())
            .ok_or(PortError::Unreachable)
    }

    /// A keeper whose disk failed stops there and restarts from its torn disk on the next call.
    fn crash_on_disk_fault(slot: &mut KeeperSlot) -> PortError {
        if let Some(failed) = slot.running.take() {
            slot.disk.crash();
            slot.crashed_skew = Some(failed.clock.skew());
        }
        PortError::Unreachable
    }

    /// Drops the segment whose key `keeper` read as retired, in the process that asked for it.
    fn drop_retired(
        &self, process: &Arc<()>, caller: &Caller, keeper: KeeperId, key: RetiredKey<SegmentKeyName>,
    ) -> std::result::Result<SegReply, PortError> {
        let mut guard = self.slots.get(&keeper).ok_or(PortError::Unreachable)?.lock();
        let now_ms = self.now_ms(&mut guard);
        let Some(running) = guard.running.as_mut().filter(|running| Arc::ptr_eq(process, &running.process)) else {
            return Err(PortError::Unreachable);
        };
        let wall_us = running.clock.now().as_micros();
        let reading = ClockReading::Synced { wall_us, max_error_us: 0 };
        match running.store.drop_retired(caller, key, now_ms, wall_us, reading) {
            Ok(reply) => Ok(reply),
            Err(_) => Err(Self::crash_on_disk_fault(&mut guard)),
        }
    }

    /// Takes the checkpoint that `keeper`'s interval would start, which leaves its files without the dropped records.
    fn checkpoint(&self, process: &Arc<()>, keeper: KeeperId) -> std::result::Result<(), PortError> {
        let mut guard = self.slots.get(&keeper).ok_or(PortError::Unreachable)?.lock();
        let now_ms = self.now_ms(&mut guard);
        let Some(running) = guard.running.as_mut().filter(|running| Arc::ptr_eq(process, &running.process)) else {
            return Err(PortError::Unreachable);
        };
        let wall_us = running.clock.now().as_micros();
        match running.store.checkpoint(now_ms, wall_us) {
            Ok(()) => Ok(()),
            Err(_) => Err(Self::crash_on_disk_fault(&mut guard)),
        }
    }

    /// Lets a keeper sign its time before its count of elapsed time leads the wall clock too far, as the witnesses that the nodes
    /// of a cell keep asking for do.
    fn sign_in_time(&self, slot: &mut KeeperSlot, caller: &Caller, now_ms: u64) -> std::result::Result<(), PortError> {
        let KeeperSlot { running: Some(running), elapsed: Some(elapsed), .. } = slot else { return Ok(()) };
        if !elapsed.needs_signature() { return Ok(()); }
        let wall_us = running.clock.now().as_micros();
        let request = SegRequest::Witness { cluster: self.cluster.clone(), nonce: [0; 32] };
        match running.store.step(caller, request, now_ms, wall_us, ClockReading::Synced { wall_us, max_error_us: 0 }) {
            Ok(SegReply::Witnessed(_)) => elapsed.signed(),
            Ok(_) => {}
            Err(_) => return Err(Self::crash_on_disk_fault(slot)),
        }
        Ok(())
    }

    fn step(
        &self,
        process: &Arc<()>,
        caller: &Caller,
        keeper: KeeperId,
        request: SegRequest,
        hold_until: Option<Tick>,
    ) -> std::result::Result<Held, PortError> {
        let slot = self.slots.get(&keeper).ok_or(PortError::Unreachable)?;
        let mut guard = slot.lock();
        if !guard.running.as_ref().is_some_and(|running| Arc::ptr_eq(process, &running.process)) {
            return Err(PortError::Unreachable);
        }
        let now_ms = self.now_ms(&mut guard);
        self.sign_in_time(&mut guard, caller, now_ms)?;
        let Some(running) = guard.running.as_mut() else {
            return Err(PortError::Unreachable);
        };
        if let (Some(kept), SegRequest::Append { records, .. }) = (self.appended.get(), &request) {
            kept.lock().extend(records.iter().map(|record| record.bytes.clone()));
        }
        let wall_us = running.clock.now().as_micros();
        let reading = ClockReading::Synced {
            wall_us,
            max_error_us: 0,
        };
        // Maintenance may persist earlier deferred notes or rotate the WAL.
        // Keep its fault points separate from the incoming append's ticket.
        if running.store.tick_maintenance(now_ms, wall_us, reading).is_err() {
            return Err(Self::crash_on_disk_fault(&mut guard));
        }
        if hold_until.is_some_and(|deadline| self.monotonic.now() < deadline) {
            return match running.store.hold(caller, request, now_ms, wall_us, reading) {
                Ok(held) => Ok(held),
                Err(_) => Err(Self::crash_on_disk_fault(&mut guard)),
            };
        }
        if let SegRequest::Append { segment, at, records, seal, .. } = &request {
            let mut schedule = self.schedule.lock();
            if let Schedule::Armed(target, position, cut) = *schedule
                && target == *segment && seal.holds(position)
                && seal.previous_last.0.checked_add(1) == Some(at.0)
                && seal.last.0.checked_sub(seal.previous_last.0) == u64::try_from(records.len()).ok()
            {
                let member = self.members.read().iter().find(|m| m.keeper == keeper)
                    .cloned().ok_or(PortError::Unreachable)?;
                let (segment, first, seal) = (*segment, *at, *seal);
                let commitments = records.iter().map(|record| record.plain_commit).collect();
                let retained_charges = records.iter()
                    .map(|record| crate::segment_log::retained_charge(record.bytes.len())).collect();
                let (reply, hit, ticket) = running.store.step_with_wal_cut(caller, request, now_ms, wall_us, reading, cut);
                let attempt = AppendCut {
                    member, segment, first, seal, commitments, retained_charges, hit, ticket,
                };
                *schedule = Schedule::Observed(Box::new(attempt));
                return match reply {
                    Ok(reply) => Ok(Held::Answer(reply)),
                    Err(_) => Err(Self::crash_on_disk_fault(&mut guard)),
                };
            }
        }
        match running.store.step(caller, request, now_ms, wall_us, reading) {
            Ok(reply) => Ok(Held::Answer(reply)),
            Err(_) => Err(Self::crash_on_disk_fault(&mut guard)),
        }
    }
}

/// A deterministic disk seed per store incarnation.
fn disk_seed(store: StoreIncarnation) -> u64 {
    (store.0 as u64) ^ ((store.0 >> 64) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

struct SimulatedKeeperPort {
    shared: Arc<SimulatedKeepers>,
    caller: Caller,
}

impl KeeperPort for SimulatedKeeperPort {
    fn key(&self) -> KeyDigest {
        self.caller.key
    }

    fn node(&self) -> NodeId {
        self.caller.node
    }

    fn sign(&self, kind: SignKind, bytes: &[u8]) -> io::Result<IdentitySignature> {
        let group = self
            .caller
            .group()
            .expect("an in-process port is scoped to an owner group");
        let identity = serde_json::to_vec(&WriterIdentity {
            key: self.caller.key,
            node: self.caller.node.0,
            cluster: self.caller.cluster.as_str().to_owned(),
            scope: group.scope.as_str().to_owned(),
            group: group.group.as_str().to_owned(),
        })
        .map_err(io::Error::other)?;
        let signature = self
            .shared
            .writer_authority
            .sign(kind, &scoped_message(&identity, bytes));
        IdentitySignature::new(vec![identity], logkeeper_contract::ED25519, signature.to_vec())
    }

    fn call_member<'a>(
        &'a self,
        member: &Member,
        request: SegRequest,
        _progress: &'a logkeeper::ReplyProgress,
    ) -> BoxFuture<'a, std::result::Result<SegReply, PortError>> {
        if !self.shared.verifier.routes(member) {
            return Box::pin(async { Err(PortError::Unreachable) });
        }
        self.call(member.keeper, request)
    }

    fn call(
        &self,
        keeper: KeeperId,
        request: SegRequest,
    ) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        Box::pin(async move {
            if let SegRequest::Append { segment, .. } | SegRequest::Repair { segment, .. } = &request {
                let route = *self.shared.isolated.lock();
                if route.is_some_and(|(target, survivor)| *segment == target && keeper != survivor) {
                    return std::future::pending().await;
                }
            }
            // Admission precedes the scheduling point. Retained restarts
            // replace the process even when the store identity is unchanged.
            let process = self.shared.admit_process(keeper)?;
            if rtdb_buggify::buggify!("log.memory.yield_on_keeper_step", 60_000) {
                self.shared.monotonic.yield_now().await;
            }
            let clock = self.shared.monotonic.as_ref();
            if let Some(bound) = request.hold_bound() {
                let deadline = clock.now().saturating_add(bound);
                while clock.now() < deadline {
                    match self.shared.step(&process, &self.caller, keeper, request.clone(), Some(deadline))? {
                        // Every test would wait out the same checkpoint interval.
                        Held::Answer(SegReply::Refused(SegRefusal::Erasing)) => {
                            self.shared.checkpoint(&process, keeper)?;
                            break;
                        }
                        Held::Answer(reply) => return Ok(reply),
                        Held::Key(name) => {
                            let Some(key) = self.shared.keys.retired(name).await else {
                                return Ok(SegReply::Refused(SegRefusal::KeyNotRetired));
                            };
                            match self.shared.drop_retired(&process, &self.caller, keeper, key)? {
                                SegReply::Refused(SegRefusal::Erasing) => {}
                                reply => return Ok(reply),
                            }
                        }
                        Held::Wait(wake) => tokio::select! {
                            biased;
                            () = clock.sleep_until(deadline) => break,
                            _ = wake => {}
                        },
                    }
                }
            }
            match self.shared.step(&process, &self.caller, keeper, request, None)? {
                Held::Answer(reply) => Ok(reply),
                Held::Wait(_) | Held::Key(_) => unreachable!("a step without registration cannot wait"),
            }
        })
    }
}

#[test]
fn simulated_member_delivery_requires_the_certified_zone() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let effects = det.effects();
    det.block_on(async {
    let cell = super::KeeperCell::simulated(
        std::time::Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
        effects.monotonic().clone(), effects.entropy().clone(),
    ).unwrap();
    let keepers = cell.keeper_set();
    let KeeperBackend::Simulated(sim) = &keepers.backend else { unreachable!() };
    let KeeperBoundary::Standard { port, .. } = sim.boundary([1; 32], NodeId(1), super::named("cell", "pool").pool)
        else { unreachable!() };
    let members = keepers.members();
    let wrong = Member { zone: members[1].zone.clone(), ..members[0].clone() };
    let request = SegRequest::Witness { cluster: sim.cluster.clone(), nonce: [1; 32] };
    assert!(matches!(port.call_member(&wrong, request.clone(), &logkeeper::ReplyProgress::default()).await, Err(PortError::Unreachable)));
    assert!(port.call_member(&members[0], request, &logkeeper::ReplyProgress::default()).await.is_ok());
    });
}

#[test]
fn clock_restart_replaces_only_the_faulted_unreadable_store() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let effects = det.effects();
    let cell = super::KeeperCell::simulated(
        std::time::Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
        effects.monotonic().clone(), effects.entropy().clone(),
    ).unwrap();
    let keepers = cell.keeper_set();
    let KeeperBackend::Simulated(sim) = &keepers.backend else { unreachable!() };
    let before = keepers.members();
    let keeper = KeeperId(2);
    assert!(keepers.stop(keeper));
    let (disk, cfg) = {
        let slot = sim.slots[&keeper].lock();
        (Arc::clone(&slot.disk), slot.cfg.clone())
    };
    disk.set_faults(SimDiskFaults { enabled: true, fail_on_read_ppm: 1000, ..SimDiskFaults::calm() });
    assert!(!keepers.has_injected_disk_faults(keeper));
    assert!(SimKeeperStore::open(disk.clone(), cfg, 0, 0).is_err());
    assert!(keepers.has_injected_disk_faults(keeper));
    assert!(!keepers.has_injected_disk_faults(KeeperId(1)));
    cell.set_interval(0, 1);
    assert_eq!(keepers.members(), before);

    assert!(keepers.stop(keeper));
    assert!(disk.corrupt_misdirected_io());
    cell.set_interval(0, 2);
    let after = keepers.members();
    assert_ne!(after[1].store, before[1].store);
    assert!(sim.verifier.routes(&before[1]));
    assert!(sim.verifier.routes(&after[1]));
    assert!(!sim.verifier.routes(&Member { zone: after[0].zone.clone(), ..after[1].clone() }));
    assert_eq!(after[0], before[0]);
    assert_eq!(after[2], before[2]);
    assert!(!keepers.has_injected_disk_faults(keeper));
    assert!(sim.admit_process(keeper).is_ok());
}

#[test]
fn fork_snapshot_replays_signed_replies_and_isolates_media() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let cell = super::named("cell", "pool").cell;
    let cluster = log_address::cluster(&cell);
    let caller = Caller {
        key: [1; 32], node: NodeId(1), cluster: cluster.clone(), role: Role::Writer(logkeeper_testkit::test_group("pool")),
    };
    let original = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let branch = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let open = |driver: &DeterministicEffects| {
        let _entered = driver.handle().enter();
        super::in_process_simulated(cell.clone(), 3, 3, 1000, ClockBounds::DEFAULT, &driver.effects()).unwrap()
    };
    let (_, ports) = open(&original);
    let KeeperBackend::Simulated(source) = &ports.backend else { unreachable!() };
    let replay = |sim: &SimulatedKeepers, nonce| {
        [KeeperId(1), KeeperId(2)].map(|keeper| {
            let process = sim.admit_process(keeper).unwrap();
            let request = SegRequest::Witness { cluster: cluster.clone(), nonce: [nonce; 32] };
            let Held::Answer(reply @ SegReply::Witnessed(_)) = sim.step(&process, &caller, keeper, request, None).unwrap()
                else { panic!("expected signed witness") };
            logkeeper_proto::wire::encode_reply(&reply)
        })
    };
    original.block_on(async { replay(source, 1) });
    assert!(source.stop(KeeperId(3)));
    // Replay key generation and store initialization to align the independent entropy cursor.
    drop(open(&branch));
    let (_, fork_ports) = ports.fork_snapshot(&branch.effects()).unwrap();
    let KeeperBackend::Simulated(fork) = &fork_ports.backend else { unreachable!() };
    assert_eq!(source.disk_stats(), fork.disk_stats());
    for nonce in [2, 3] {
        let step = |driver: &DeterministicEffects, sim: &SimulatedKeepers| {
            driver.block_on(async {
                tokio::time::advance(std::time::Duration::from_millis(1)).await;
                replay(sim, nonce)
            })
        };
        assert_eq!(step(&original, source), step(&branch, fork));
    }
    let before = source.disk_stats();
    let entered = branch.handle().enter();
    fork.start(KeeperId(3), KeeperMedia::Retained, Skew::NONE).unwrap();
    assert!(source.admit_process(KeeperId(3)).is_err());
    assert!(fork.stop(KeeperId(1)));
    assert!(fork.slots[&KeeperId(1)].lock().disk.corrupt_witness());
    assert!(fork.start(KeeperId(1), KeeperMedia::Retained, Skew::NONE).is_err());
    fork.start(KeeperId(1), KeeperMedia::Fresh, Skew::NONE).unwrap();
    assert_ne!(source.members()[0].store, fork.members()[0].store);
    assert_eq!(source.disk_stats(), before);
    drop(entered);
    let _entered = original.handle().enter();
    assert!(source.stop(KeeperId(1)));
    source.start(KeeperId(1), KeeperMedia::Retained, Skew::NONE).unwrap();
}

#[test]
fn idle_witness_requests_do_not_sync_either_wal_mode() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let cell = super::named("cell", "pool").cell;
    let cluster = log_address::cluster(&cell);
    let sim = SimulatedKeepers::open_with_effects(cell, 2, 2, 1000, ClockBounds::DEFAULT, &det.effects()).unwrap();
    let caller = Caller {
        key: [1; 32], node: NodeId(1), cluster: cluster.clone(), role: Role::Writer(logkeeper_testkit::test_group("pool")),
    };
    let before = sim.disk_stats();
    for member in sim.members() {
        let process = sim.admit_process(member.keeper).unwrap();
        for nonce in [1, 2] {
            let request = SegRequest::Witness { cluster: cluster.clone(), nonce: [nonce; 32] };
            assert!(matches!(sim.step(&process, &caller, member.keeper, request, None), Ok(Held::Answer(_))));
        }
    }
    let after = sim.disk_stats();
    assert_eq!(after.syncs, before.syncs);
    assert_eq!(after.dir_syncs, before.dir_syncs);
}

#[test]
fn a_retained_restart_rejects_an_already_admitted_attempt() {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

    let det = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap();
    let cell = super::named("cell", "pool").cell;
    let cluster = log_address::cluster(&cell);
    let sim = SimulatedKeepers::open_with_effects(cell, 1, 1, 1000, ClockBounds::DEFAULT, &det.effects()).unwrap();
    let member = sim.members().remove(0);
    let old = sim.slots[&member.keeper].lock().running.as_ref().unwrap().process.clone();
    let caller = Caller {
        key: [1; 32], node: NodeId(1), cluster: cluster.clone(), role: Role::Writer(logkeeper_testkit::test_group("pool")),
    };
    sim.crash_unfsynced(member.keeper, Skew::NONE).unwrap();
    assert_eq!(sim.members(), vec![member.clone()]);
    let request = SegRequest::Witness { cluster, nonce: [1; 32] };
    assert!(matches!(sim.step(&old, &caller, member.keeper, request, None), Err(PortError::Unreachable)));
}
