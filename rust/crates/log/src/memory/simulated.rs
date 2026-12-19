//! Virtual-clock in-process Logkeeper keeper set (`SimulatedKeepers`): runs Logkeeper's real
//! [`Segments`] state machine and [`TimeSigner`] synchronously on the caller's task over the
//! supplied [`Effects`] monotonic and wall clocks, with zero background OS threads, zero
//! `spawn_blocking`, and zero real-time `Instant::now()` calls.

use std::{
    collections::HashMap,
    io,
    sync::{Arc, OnceLock},
};

use logkeeper::{KeeperPort, PortError};
use logkeeper_contract::{
    BoxFuture, Caller, CellId, ClockBounds, IdentitySignature, IdentityVerifier, KeeperId,
    KeyDigest, Member, NodeId, PoolId, Role, SignKind, Signer, StoreIncarnation,
};
use logkeeper_keeper::{ClockReading, KeeperIdentity, Segments, TimeSigner};
use logkeeper_proto::{Event, SegRefusal, SegReply, SegRequest};
use parking_lot::Mutex;
use rtdb_effects::{Effects, Monotonic, Skew, Skewed, Tick, WallClock};
use rtdb_value::error::{Anomaly, Result};

use super::{KeeperMedia, KeeperPublicKeys, KeeperSigningKey, WriterIdentity, scoped_message};
use crate::keeper::{KeeperBoundary, Placement};

struct RunningKeeper {
    segments: Segments,
    witness: TimeSigner,
    clock: Skewed<Arc<dyn WallClock>>,
}

struct KeeperSlot {
    running: Option<RunningKeeper>,
    /// All events accepted into this keeper's WAL since last Fresh wipe.
    wal: Vec<Event>,
    /// Prefix of `wal` guaranteed fsynced to durable storage (a lone `SealNoted` is deferred
    /// until the next durable event or `Stamp`, matching `KeeperStore`'s K7 deferral rule).
    synced: usize,
    /// Last signed time persisted in the keeper's witness reservation (retained across Retained
    /// restarts, cleared on Fresh media).
    last_signed: Option<i64>,
}

impl KeeperSlot {
    fn new() -> Self {
        Self {
            running: None,
            wal: Vec::new(),
            synced: 0,
            last_signed: None,
        }
    }
}

pub(super) struct SimulatedKeepers {
    cell: CellId,
    quiet_ms: u64,
    clock_bounds: ClockBounds,
    members: Vec<Member>,
    signers: HashMap<KeeperId, Arc<KeeperSigningKey>>,
    writer_authority: Signer,
    verifier: Arc<dyn IdentityVerifier>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    origin: OnceLock<Tick>,
    slots: HashMap<KeeperId, Mutex<KeeperSlot>>,
}

impl SimulatedKeepers {
    pub(super) fn open(
        cell: CellId,
        keeper_count: usize,
        zone_count: usize,
        quiet_ms: u64,
        clock_bounds: ClockBounds,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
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
        let signers: HashMap<_, _> = members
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
        let writer_authority = signer_for(KeeperId(0))?;
        let verifier: Arc<dyn IdentityVerifier> = Arc::new(KeeperPublicKeys {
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

        let mut slots = HashMap::with_capacity(keeper_count);
        let shared = Self {
            cell,
            quiet_ms,
            clock_bounds,
            members,
            signers,
            writer_authority,
            verifier,
            monotonic,
            wall,
            origin: OnceLock::new(),
            slots: HashMap::new(),
        };
        for member in &shared.members {
            let mut slot = KeeperSlot::new();
            let running = shared.build_running(member, None, Skew::NONE, 0, &[])?;
            slot.running = Some(running);
            slots.insert(member.keeper, Mutex::new(slot));
        }
        Ok(Arc::new(Self { slots, ..shared }))
    }

    pub(super) fn open_with_effects(
        cell: CellId,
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
            |_| {
                let mut seed = [0; 32];
                effects.entropy().fill_bytes(&mut seed)?;
                let signer = Signer::from_seed(&seed);
                seed.fill(0);
                Ok(signer)
            },
        )
    }

    fn now_ms(&self) -> u64 {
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

    fn build_running(
        &self,
        member: &Member,
        last_signed: Option<i64>,
        skew: Skew,
        now_ms: u64,
        wal: &[Event],
    ) -> Result<RunningKeeper> {
        let identity = KeeperIdentity::signed(
            member.zone.clone(),
            Some(self.cell.clone()),
            self.signers[&member.keeper].clone(),
            Arc::clone(&self.verifier),
        );
        let mut segments = Segments::new(identity.clone(), self.quiet_ms, 1 << 20);
        for event in wal {
            segments.replay(event.clone(), now_ms).map_err(|refusal| {
                Anomaly::from_code(
                    crate::errors::KEEPER_OPEN,
                    format!(
                        "Could not replay simulated keeper {} WAL: {refusal:?}",
                        member.keeper.0
                    ),
                )
            })?;
        }
        let witness = TimeSigner::new(identity, last_signed)
            .with_clock_bounds(self.clock_bounds)
            .without_boot_clock();
        let clock = Skewed::new(Arc::clone(&self.wall), skew);
        Ok(RunningKeeper {
            segments,
            witness,
            clock,
        })
    }

    pub(super) fn members(&self) -> Vec<Member> {
        self.members.clone()
    }

    pub(super) fn verifier(&self) -> Arc<dyn IdentityVerifier> {
        Arc::clone(&self.verifier)
    }

    pub(super) fn stop(&self, keeper: KeeperId) -> bool {
        let Some(slot) = self.slots.get(&keeper) else {
            return false;
        };
        let mut guard = slot.lock();
        if let Some(running) = guard.running.take() {
            guard.last_signed = running.witness.last();
            true
        } else {
            false
        }
    }

    pub(super) fn start(&self, keeper: KeeperId, media: KeeperMedia, skew: Skew) -> Result<()> {
        let member = self
            .members
            .iter()
            .find(|m| m.keeper == keeper)
            .cloned()
            .ok_or_else(|| {
                Anomaly::from_code(
                    crate::errors::UNKNOWN_KEEPER,
                    format!("Unknown in-process keeper {}", keeper.0),
                )
            })?;
        let mut guard = self.slots[&keeper].lock();
        if guard.running.is_some() {
            return Err(Anomaly::from_code(
                crate::errors::KEEPER_OPEN,
                "The in-process keeper is already running",
            ));
        }
        if media == KeeperMedia::Fresh {
            guard.wal.clear();
            guard.synced = 0;
            guard.last_signed = None;
        } else {
            guard.synced = guard.wal.len();
        }
        let now_ms = self.now_ms();
        let running = self.build_running(&member, guard.last_signed, skew, now_ms, &guard.wal)?;
        guard.running = Some(running);
        Ok(())
    }

    /// Simulates an abrupt power-loss crash of `keeper` and immediate restart from only its
    /// fsynced WAL prefix (`synced`), discarding any deferred un-fsynced volatile commit notes
    /// (`Event::SealNoted`) accumulated since the last sync, and re-anchoring at `skew`.
    /// Returns the number of un-fsynced WAL events lost in the crash.
    pub(super) fn crash_unfsynced(&self, keeper: KeeperId, skew: Skew) -> Result<usize> {
        let member = self
            .members
            .iter()
            .find(|m| m.keeper == keeper)
            .cloned()
            .ok_or_else(|| {
                Anomaly::from_code(
                    crate::errors::UNKNOWN_KEEPER,
                    format!("Unknown in-process keeper {}", keeper.0),
                )
            })?;
        let mut guard = self.slots[&keeper].lock();
        if let Some(running) = guard.running.take() {
            guard.last_signed = running.witness.last();
        }
        let lost = guard.wal.len().saturating_sub(guard.synced);
        let synced = guard.synced;
        guard.wal.truncate(synced);
        let now_ms = self.now_ms();
        let running = self.build_running(&member, guard.last_signed, skew, now_ms, &guard.wal)?;
        guard.running = Some(running);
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
                cell: self.cell.clone(),
                role: Role::Pool(pool),
            },
        });
        KeeperBoundary::standard(port, Placement::Static(self.members.clone()))
    }

    fn step(
        &self,
        caller: &Caller,
        keeper: KeeperId,
        request: SegRequest,
    ) -> std::result::Result<SegReply, PortError> {
        let slot = self.slots.get(&keeper).ok_or(PortError::Unreachable)?;
        let mut guard = slot.lock();
        let Some(running) = guard.running.as_mut() else {
            return Err(PortError::Unreachable);
        };
        let now_ms = self.now_ms();
        let wall_us = running.clock.now().as_micros();
        match request {
            SegRequest::Witness { cell, nonce } => {
                let reading = ClockReading::Synced {
                    wall_us,
                    max_error_us: 0,
                };
                Ok(running
                    .witness
                    .witness_reading(caller, &cell, &nonce, now_ms, reading))
            }
            SegRequest::Owner(_) => Ok(SegReply::Refused(SegRefusal::NotFound)),
            request => {
                let stamp = matches!(request, SegRequest::Stamp { .. });
                let (reply, events) =
                    running
                        .segments
                        .step(caller, now_ms, wall_us, &mut running.witness, request);
                let note_only = matches!(events.as_slice(), [Event::SealNoted { .. }]);
                guard.wal.extend(events);
                if stamp || !note_only {
                    guard.synced = guard.wal.len();
                }
                Ok(reply)
            }
        }
    }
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
        let pool = self
            .caller
            .pool()
            .expect("an in-process port is scoped to a data pool");
        let identity = serde_json::to_vec(&WriterIdentity {
            key: self.caller.key,
            node: self.caller.node.0,
            cell: self.caller.cell.as_str().to_owned(),
            domain: pool.domain.as_str().to_owned(),
            pool: pool.name.as_str().to_owned(),
        })
        .map_err(io::Error::other)?;
        let signature = self
            .shared
            .writer_authority
            .sign(kind, &scoped_message(&identity, bytes));
        IdentitySignature::new(vec![identity], logkeeper_contract::ED25519, signature.to_vec())
    }

    fn call_member(
        &self,
        member: &Member,
        request: SegRequest,
    ) -> BoxFuture<'_, std::result::Result<SegReply, PortError>> {
        if !self.shared.members.contains(member) {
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
            if rtdb_effects::buggify!("log.memory.yield_on_keeper_step", 60_000) {
                rtdb_effects::yield_now().await;
            }
            self.shared.step(&self.caller, keeper, request)
        })
    }
}
