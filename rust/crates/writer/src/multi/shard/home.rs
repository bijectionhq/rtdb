//! Home in stage 1 (SHARD-v1 §0, §3, V6, V9): the sequencer for every shard, the global records, the placement map,
//! and the one appender of home's log.
//!
//! Home is a Monitor Object: its state sits behind one lock that no `await` holds, and an append runs outside it. The
//! submission that finds no append running leads one: it takes every queued submission, of every shard, checks each
//! batch's epochs, merges their frames in version order and appends them as one group, then answers each batch
//! (group commit). Later submissions queue behind it and the leader drains them too.
//!
//! Frames reach home's log in version order. A frame whose version a group already passed is a hole now, and its
//! batch is refused [`SHARD_STALE`](super::SHARD_STALE): its shard re-admits the work. That order keeps every frame's
//! `version − lsn` at or above the stream offset `d`, which the frame header encodes unsigned (§11 F2), and it keeps
//! every stream's versions increasing through the log (V1).
//!
//! V6: a grant to a shard other than home waits while any global record of the visible class is uncommitted: one home
//! began itself ([`Home::begin_global`]), or a version granted to home's own transaction that may write one. Home's own
//! grants never wait. Each committed global record is shipped with the next grant to every shard.
//!
//! V9: a grant or a frame whose `(shard, epoch)` is not the placement map's current one, or whose home epoch is not
//! home's, is refused [`SHARD_STALE`](super::SHARD_STALE). A shard's failover is a unilateral `Place` that bumps its
//! epoch ([`Home::fence`]); the old epoch's unwritten versions are holes that need no record.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU32, sync::{Arc, Mutex}};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{Record, shard::{PlaceRange, ShardId, ShardRecord}};
use rtdb_fold_persisted::meta::{FoldMeta, PlaceOwner, PlacedRange, ShardPlacement, place_effect};
use rtdb_log::{frame_header::{FrameCoordinates, FrameStream}, segment_log::Epoch};
use rtdb_tx::replay::StreamMap;
use rtdb_value::{error::{Anomaly, Result}, id::Place, position::Version, timestamp::Timestamp};
use tokio::sync::{oneshot, watch};

use super::super::sequencer::{GlobalGate, GrantRequest, Predecessor, Seat, Sequencer, Slots};
use super::home_log::{HomeLog, LoggedFrame};
use super::port::{
    Bound, CommittedFrame, FrameBatch, Forwarded, GlobalRecord, GrantAsk, Granted, ShardGrant, ShardPort, stale,
};

/// Home's runtime for one database: shard 0, the owner of `HOME` and of every global record.
pub struct Home {
    log: Arc<dyn HomeLog>,
    stream: StreamMap,
    state: Mutex<HomeState>,
    /// The number of global records committed, which a gated grant waits on.
    globals_committed: watch::Sender<u64>,
}

struct HomeState {
    sequencer: Sequencer,
    /// The time of the last grant handed out: the database-wide predecessor (SHARD-v1 §5).
    previous: Option<Timestamp>,
    /// The fold metadata home keeps of its own global records: the placement map.
    meta: FoldMeta,
    /// The highest version appended to home's log.
    appended: Version,
    /// Versions granted and neither appended nor released, by shard.
    outstanding: BTreeMap<ShardId, BTreeSet<Version>>,
    /// Home's versions that hold a global record, or may, and have not committed: the V6 gate.
    armed: BTreeSet<Version>,
    /// Committed global records, in version order, until every shard has applied them.
    globals: Vec<GlobalRecord>,
    /// The highest global record each shard has applied, as its last grant ask said.
    globals_applied: BTreeMap<ShardId, Version>,
    /// Each shard's committed frames that it has not yet said it applied.
    forwarded: BTreeMap<ShardId, Vec<CommittedFrame>>,
    /// Submissions waiting for the next group.
    queue: Vec<Queued>,
    appending: bool,
}

struct Queued {
    batch: FrameBatch,
    reply: oneshot::Sender<Result<Option<Bound>>>,
}

/// A global record home began and has not yet appended: until [`PendingGlobal::commit`] or a drop, no grant to
/// another shard passes its version (V6).
pub struct PendingGlobal {
    home: Arc<Home>,
    version: Version,
    record: Option<Record>,
}

impl PendingGlobal {
    pub fn version(&self) -> Version { self.version }

    /// Appends the record at its version and ships it to every shard with their next grant.
    pub async fn commit(mut self) -> Result<Bound> {
        let record = self.record.take().ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A global record commits once"))?;
        let epoch = self.home.home_epoch();
        let batch = FrameBatch {
            shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch,
            frames: vec![super::port::ShardFrame { version: self.version, record }], released: Vec::new(),
        };
        self.home.submit(batch).await?
            .ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A global record's submission appends it"))
    }
}

impl Drop for PendingGlobal {
    fn drop(&mut self) {
        if self.record.is_some() {
            self.home.release(ShardId::HOME, &[self.version]);
        }
    }
}

impl Home {
    /// Home over `log` under the writer epoch `home_epoch`, after the version `last` its log already holds, with the
    /// fold metadata `meta` of its head (its placement map) and its stream map `stream`.
    pub fn new(log: Arc<dyn HomeLog>, stream: StreamMap, home_epoch: Epoch, last: Version, meta: FoldMeta) -> Arc<Self> {
        Arc::new(Self {
            log,
            stream,
            state: Mutex::new(HomeState {
                sequencer: Sequencer::home(home_epoch, last),
                previous: None,
                meta,
                appended: last,
                outstanding: BTreeMap::new(),
                armed: BTreeSet::new(),
                globals: Vec::new(),
                globals_applied: BTreeMap::new(),
                forwarded: BTreeMap::new(),
                queue: Vec::new(),
                appending: false,
            }),
            globals_committed: watch::channel(0).0,
        })
    }

    pub fn home_epoch(&self) -> Epoch { self.lock().sequencer.home_epoch() }

    /// The placement map as of home's committed global records.
    pub fn placement(&self) -> ShardPlacement { self.lock().meta.shard_placement().clone() }

    /// The shard that owns `place` and its epoch: the edge routes by it (SHARD-v1 §3 step 1).
    pub fn route(&self, place: Place) -> PlaceOwner { self.lock().meta.shard_placement().owner(place) }

    /// Takes the next version for a global record of home's own stream, and gates every other shard's grants on it
    /// until it commits.
    pub fn begin_global(self: &Arc<Self>, record: Record) -> Result<PendingGlobal> {
        let mut state = self.lock();
        let epoch = state.sequencer.home_epoch();
        let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
        let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
        // A control record takes a version but no time (SHARD-v1 §5).
        let version = self.take(&mut state, seat, GlobalGate::Owner, &ask, false)?[0].version;
        state.armed.insert(version);
        Ok(PendingGlobal { home: Arc::clone(self), version, record: Some(record) })
    }

    /// Gives `places` to `shard` under `epoch` with a global `Place` record (SHARD-v1 §9 step 3).
    pub async fn place(self: &Arc<Self>, places: Vec<PlaceRange>, shard: ShardId, epoch: u64) -> Result<Bound> {
        self.begin_global(Record::Shard(ShardRecord::Place { places, shard, epoch }))?.commit().await
    }

    /// Fences `shard` after its writer died (SHARD-v1 §9, stage 1): a unilateral `Place` of every place it owns to the
    /// same shard under `epoch + 1`. From its commit home refuses the old epoch's frames, and the old epoch's unwritten
    /// versions are holes. Returns the new epoch.
    pub async fn fence(self: &Arc<Self>, shard: ShardId) -> Result<u64> {
        let (places, epoch) = {
            let state = self.lock();
            let placement = state.meta.shard_placement();
            let epoch = placement.epoch(shard).filter(|_| shard != ShardId::HOME)
                .ok_or_else(|| Anomaly::incorrect(rtdb_fold_persisted::meta::PLACEMENT_INVALID, "Only a placed shard other than home is fenced"))?;
            (placement.ranges_of(shard), epoch)
        };
        let next = epoch.checked_add(1).ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A shard's epoch is exhausted"))?;
        let places = places.iter().map(place_range).collect();
        self.place(places, shard, next).await?;
        Ok(next)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HomeState> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    /// Whether `(shard, epoch)` and `home_epoch` are current (V9).
    fn current(state: &HomeState, shard: ShardId, epoch: u64, home_epoch: Epoch) -> bool {
        let home = state.sequencer.home_epoch();
        home_epoch == home && if shard == ShardId::HOME {
            epoch == home.0
        } else {
            state.meta.shard_placement().epoch(shard) == Some(epoch)
        }
    }

    /// Grants `asks` to `seat` and takes the grant at once, so no other shard is granted the same versions (V1).
    /// A grant that assigns no time (a control record's) leaves the database-wide predecessor where it was.
    fn take(&self, state: &mut HomeState, seat: Seat, gate: GlobalGate, asks: &[GrantRequest], timed: bool)
        -> Result<Vec<super::super::sequencer::Grant>>
    {
        let after = Predecessor { next_lsn: self.log.next(), time: state.previous };
        let grants = state.sequencer.grant_to(seat, self.stream, after, gate, asks)?;
        if let Some(last) = grants.last() {
            state.sequencer.took(last.last());
        }
        if let Some(time) = grants.iter().rev().find_map(|grant| grant.time.ok()).filter(|_| timed) {
            state.previous = Some(time);
        }
        let outstanding = state.outstanding.entry(seat.shard).or_default();
        for grant in &grants {
            outstanding.insert(grant.version);
            outstanding.extend(grant.terminal);
        }
        Ok(grants)
    }

    /// Releases versions `shard` was granted and leaves unwritten; a released global version opens the gate.
    fn release(&self, shard: ShardId, versions: &[Version]) {
        let opened = {
            let mut state = self.lock();
            if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                for version in versions {
                    outstanding.remove(version);
                }
            }
            let before = state.armed.len();
            if shard == ShardId::HOME {
                for version in versions {
                    state.armed.remove(version);
                }
            }
            state.armed.len() != before
        };
        if opened {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
    }

    /// Drains the submission queue, one group at a time, until it is empty.
    async fn lead(&self) {
        loop {
            let queued = {
                let mut state = self.lock();
                if state.queue.is_empty() {
                    state.appending = false;
                    return;
                }
                std::mem::take(&mut state.queue)
            };
            self.append_group(queued).await;
        }
    }

    /// Checks each queued batch, appends every accepted frame in version order as one group, and answers each batch.
    async fn append_group(&self, queued: Vec<Queued>) {
        let mut accepted = Vec::with_capacity(queued.len());
        let mut frames = Vec::new();
        {
            let mut state = self.lock();
            for Queued { batch, reply } in queued {
                let verdict = Self::admit_batch(&state, &batch);
                if let Err(error) = verdict {
                    drop(reply.send(Err(error)));
                    continue;
                }
                if let Some(outstanding) = state.outstanding.get_mut(&batch.shard) {
                    for version in &batch.released {
                        outstanding.remove(version);
                    }
                }
                if batch.shard == ShardId::HOME {
                    for version in &batch.released {
                        state.armed.remove(version);
                    }
                }
                if batch.frames.is_empty() {
                    drop(reply.send(Ok(None)));
                    continue;
                }
                let index = accepted.len();
                for frame in &batch.frames {
                    frames.push((frame.version, index, frame.record.clone()));
                }
                accepted.push((batch, reply));
            }
        }
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        if frames.is_empty() {
            return;
        }
        frames.sort_by_key(|(version, ..)| *version);
        let first = self.log.next();
        let logged = frames.iter().enumerate().map(|(offset, (version, index, record))| {
            let at = Lsn(first.0 + offset as u64);
            let (batch, _) = &accepted[*index];
            coordinates(batch, *version, at).map(|coordinates| LoggedFrame { coordinates, record: record.clone() })
        }).collect::<Result<Vec<_>>>();
        let appended = match logged {
            Ok(logged) => self.log.append(logged).await,
            Err(error) => Err(error),
        };
        let seal = match appended {
            Ok(seal) => seal,
            Err(error) => {
                // Nothing of the group is known appended: every batch learns the outcome is unknown.
                for (_, reply) in accepted {
                    drop(reply.send(Err(error.clone())));
                }
                return;
            }
        };
        let mut bounds: Vec<Option<Bound>> = vec![None; accepted.len()];
        let mut committed_globals = false;
        {
            let mut state = self.lock();
            for (offset, (version, index, record)) in frames.into_iter().enumerate() {
                let lsn = Lsn(first.0 + offset as u64);
                let shard = accepted[index].0.shard;
                state.appended = state.appended.max(version);
                if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                    outstanding.remove(&version);
                }
                if shard == ShardId::HOME {
                    let armed = state.armed.remove(&version);
                    // A record that cannot be classified without its settled effects gates as a global one.
                    let global = rtdb_tx::log_entry::gates_shard_grants(&record, None).unwrap_or(true);
                    if let Record::Shard(ShardRecord::Place { places, shard, epoch }) = &record {
                        match state.meta.apply(place_effect(places, *shard, *epoch, version.0)) {
                            Ok(meta) => state.meta = meta,
                            Err(error) => tracing::error!(%error, "Home's log holds a Place its placement map refuses"),
                        }
                    }
                    if global {
                        state.globals.push(GlobalRecord { version, record: record.clone() });
                    }
                    committed_globals |= armed || global;
                }
                state.forwarded.entry(shard).or_default().push(CommittedFrame { version, lsn, record });
                bounds[index] = Some(Bound { lsn, seal, through: version });
            }
        }
        if committed_globals {
            self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
        for ((_, reply), bound) in accepted.into_iter().zip(bounds) {
            drop(reply.send(Ok(bound)));
        }
    }

    /// V9 and the version order: a batch is appended only while its epochs are current, every frame holds a version
    /// its shard was granted and has not written, and no frame lies at or below a version home's log already holds.
    fn admit_batch(state: &HomeState, batch: &FrameBatch) -> Result<()> {
        if !Self::current(state, batch.shard, batch.epoch, batch.home_epoch) {
            return Err(stale("The frame's shard epoch or home epoch is no longer current"));
        }
        let outstanding = state.outstanding.get(&batch.shard);
        let mut previous = None;
        for frame in &batch.frames {
            if previous.is_some_and(|previous| frame.version <= previous) {
                return Err(Anomaly::fault("rtdb/transaction-order", "A shard's frames follow its versions"));
            }
            previous = Some(frame.version);
            if frame.version <= state.appended {
                return Err(stale("A later append passed the frame's version, which is a hole now"));
            }
            if !outstanding.is_some_and(|outstanding| outstanding.contains(&frame.version)) {
                return Err(stale("The frame's version was not granted to its shard, or was released"));
            }
        }
        Ok(())
    }
}

/// The coordinates of `batch`'s frame at `version`, landing at `at`: home's stream, or the shard with its epochs, and
/// the version as an offset from `at`, which the version order keeps at or above the stream offset.
fn coordinates(batch: &FrameBatch, version: Version, at: Lsn) -> Result<FrameCoordinates> {
    let stream = match NonZeroU32::new(batch.shard.0) {
        None => FrameStream::Home,
        Some(shard) => FrameStream::Shard { shard, epoch: batch.epoch, home_epoch: batch.home_epoch.0 },
    };
    let offset = version.0.checked_sub(at.0).ok_or_else(|| Anomaly::fault("rtdb/stream-misaligned",
        format!("A frame at version {} would land above it, at log position {}", version.0, at.0)))?;
    Ok(FrameCoordinates { stream, offset, ordinal: 0 })
}

/// The record's form of a placement map range.
fn place_range(range: &PlacedRange) -> PlaceRange {
    match *range {
        PlacedRange::Home => PlaceRange::Home,
        PlacedRange::Prefixes { start, end } => PlaceRange::Prefixes { start: start.to_be_bytes(), end: end.map(u32::to_be_bytes) },
    }
}

#[async_trait::async_trait]
impl ShardPort for Home {
    async fn grant(&self, ask: GrantAsk) -> Result<Granted> {
        let requests = ask.asks.iter().map(|ask| GrantRequest {
            floor: ask.floor, time: ask.time, slots: Slots::of(ask.framed),
        }).collect::<Vec<_>>();
        let mut committed = self.globals_committed.subscribe();
        loop {
            {
                let mut state = self.lock();
                if !Self::current(&state, ask.shard, ask.epoch, ask.home_epoch) {
                    return Err(stale("The grant's shard epoch or home epoch is no longer current"));
                }
                state.globals_applied.insert(ask.shard, ask.globals_through);
                if let Some(frames) = state.forwarded.get_mut(&ask.shard) {
                    frames.retain(|frame| frame.version > ask.applied_through);
                }
                let gate = if ask.shard == ShardId::HOME {
                    GlobalGate::Owner
                } else {
                    GlobalGate::Shard { uncommitted: state.armed.first().copied() }
                };
                if gate == GlobalGate::Owner || state.armed.is_empty() {
                    let seat = Seat { shard: ask.shard, epoch: ask.epoch };
                    let grants = self.take(&mut state, seat, gate, &requests, true)?;
                    if ask.shard == ShardId::HOME {
                        for (grant, ask) in grants.iter().zip(&ask.asks) {
                            if ask.global {
                                state.armed.insert(grant.version);
                            }
                        }
                    }
                    let globals = state.globals.iter().filter(|global| global.version > ask.globals_through).cloned().collect();
                    // A global record stays until every placed shard other than home has applied it; with none,
                    // nothing is left to ship it to.
                    let oldest = state.meta.shard_placement().shards()
                        .map(|shard| state.globals_applied.get(&shard).copied().unwrap_or(Version(0)))
                        .min().unwrap_or(state.appended);
                    state.globals.retain(|global| global.version > oldest);
                    let grants = grants.into_iter().map(|grant| ShardGrant {
                        version: grant.version, terminal: grant.terminal, time: grant.time,
                        shard: grant.shard, epoch: grant.epoch, home_epoch: grant.home_epoch,
                    }).collect();
                    return Ok(Granted { grants, globals });
                }
            }
            // V6: wait for the gate's global records to commit or be released.
            if committed.changed().await.is_err() {
                return Err(Anomaly::fault("rtdb/transaction-order", "Home stopped while a grant waited on a global record"));
            }
        }
    }

    async fn submit(&self, batch: FrameBatch) -> Result<Option<Bound>> {
        let (reply, answer) = oneshot::channel();
        let lead = {
            let mut state = self.lock();
            state.queue.push(Queued { batch, reply });
            !std::mem::replace(&mut state.appending, true)
        };
        if lead {
            self.lead().await;
        }
        answer.await.map_err(|_| Anomaly::fault("rtdb/transaction-order", "Home dropped a submission it queued"))?
    }

    async fn forwarded(&self, shard: ShardId, after: Version, globals_after: Version) -> Result<Forwarded> {
        let state = self.lock();
        let frames = state.forwarded.get(&shard).into_iter().flatten().filter(|frame| frame.version > after).cloned().collect();
        let globals = state.globals.iter().filter(|global| global.version > globals_after).cloned().collect();
        Ok(Forwarded { frames, globals })
    }
}
