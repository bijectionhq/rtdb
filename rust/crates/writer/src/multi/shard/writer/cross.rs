//! Cross-shard transactions on a shard writer (SHARD-v1 §6, stage 1): the writer that admitted a transaction is its
//! coordinator.
//!
//! - **Reads anywhere at `v − 1`** (§6.2, §6.3 step 3). A decision at version `v` reads its own shard at its head and
//!   every other shard exactly at `v − 1`: once that shard is complete through `v − 1` (V5), its writer's published head
//!   plus the frames home forwards for its stream through `v − 1`, read by MVCC at `v − 1` where the head lies above
//!   it ([`PeerContext::state_at`]). A single-shard write whose claim or reads reach another shard runs through
//!   today's pipeline with these reads, and needs no slot: it writes only its own stream.
//! - **Writes on several shards** (§6.3). The participants are the shards owning the places of the rows the request
//!   writes, and the coordinator. The coordinator asks home a framed grant `(v, v + 1)` naming them, which opens the
//!   slot; it decides at `(v, t)` with the reads above, splits the decision into one share per participant, waits until
//!   every participant's `Slot` is durable, and appends `Settle{v + 1}`: the commit point. A write that lands on a shard
//!   with no slot settles refused, and the retry names the shards the decision wrote; after two such misses it names
//!   every shard (§6.3 step 4). Home appends each participant's `Apply` or `Void`; the coordinator folds its own before
//!   it answers, so its receipt row is in its state.
//! - **An unknown outcome** of the `Settle` is resolved definitely, as a lost append is (V9): home fences the
//!   coordinator's epoch, which is its installed end (O-M2), and reads its stream back; the slot is then committed iff
//!   the `Settle` landed before the fence, and a voided one is re-admitted under the fence's epoch as a definite `Stale`.
//!
//! Holds and taint are carried empty and inert in stage 1: a participant takes no version above an open slot until its
//! ending lands (home's [`SlotLedger`](super::super::slots)), so no later work of its can see or miss the slot's writes.
//!
//! A definition, a custody change or any other operation only home runs is a global record (V6), never a cross-shard
//! transaction, and a timed global is one record judged at ordering, which an expired deadline refuses and ships nothing: both stay refused
//! [`SHARD_CROSS_SHARD`](super::super::SHARD_CROSS_SHARD) where they reach another shard. At N = 1 no writer has peers,
//! every key is its own, and none of this runs.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::log_record::{Record, shard::{Hold, Share, ShardId, ShardOutcome, ShardRecord}};
use rtdb_fold_persisted::{catalog::Admission, head::HeadState, persisted::{ReadKey, ReadSet, prefetch}};
use rtdb_keys::claims::{Claim, ClaimVerifier};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_tx::transact::{Decision, Effect, Receipt, GuardedWrite, TransactState, TransactionRecord};
use crate::speculation::SpeculativeHead;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Version, coord::Cut as Basis, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use super::super::super::writer::{FEATURES, resolve_rounds};
use super::super::claims::SHARD_CROSS_SHARD;
use super::super::exact::fold_exact;
use super::super::port::{Ask, FrameBatch, Granted, ShardFrame, ShardPort, SlotAsk, is_definite, is_stale, moved, stale};
use super::super::read::{READ_PATIENCE, SHARD_INCOMPLETE, ShardReader};
use super::super::slots::SlotEnd;
use super::entry::{Kind, Ready};
use super::{READMISSIONS, ShardWriter, home_only, row_places};

/// The first and the longest pause between two queries of a shard's completeness.
const FIRST_PAUSE: Duration = Duration::from_millis(1);
const LONGEST_PAUSE: Duration = Duration::from_millis(50);

/// How many times a peer's published head may move while its forwarded frames are read before the read gives up.
const HEAD_RACES: usize = 16;

/// How many write misses (§6.3 step 4) a cross-shard transaction retries with the shards its decision wrote before its
/// grant names every shard.
const MISSES_BEFORE_ALL: usize = 2;

/// What a coordinator reads the other shards of its database through (SHARD-v1 §6.3 step 3): each running shard
/// writer's read side. The shard runtime registers every writer it runs.
pub trait PeerReads: Send + Sync {
    /// The read side of `shard`'s running writer, `None` while no writer of it runs here.
    fn peer(&self, shard: ShardId) -> Option<ShardReader>;
}

/// The peer reads of one decision at version `before + 1`: every shard other than `own` read exactly at `before`.
pub(super) struct PeerContext<'a> {
    pub(super) own: ShardId,
    pub(super) peers: &'a Arc<dyn PeerReads>,
    pub(super) port: &'a Arc<dyn ShardPort>,
    pub(super) before: Version,
    /// The decision's granted time: every version at or below `before` took an earlier one (V1).
    pub(super) time: Option<Timestamp>,
    pub(super) memory: Arc<MemoryBudget>,
}

impl PeerContext<'_> {
    /// `shard`'s state exactly at `before`, and the cut to read it at (§6.2): once the shard is complete through
    /// `before` (V5), its writer's published head plus the frames of its stream home forwards above that head, a share
    /// folding at its slot. Where the head lies above `before`, it is read by MVCC at `before`, under the decision's
    /// time. The writer's own grant requests are not waited on: a participant's writer may be waiting on this very slot.
    async fn state_at(&self, shard: ShardId) -> Result<(TransactState, Cut)> {
        let reader = self.peers.peer(shard).ok_or_else(|| not_running(shard))?;
        let complete = async {
            let mut pause = FIRST_PAUSE;
            while !self.port.completeness(shard, self.before).await? {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
            Ok::<(), Anomaly>(())
        };
        tokio::time::timeout(READ_PATIENCE, complete).await.map_err(|_| {
            Anomaly::new(AnomalyCategory::Busy, SHARD_INCOMPLETE, "A shard a cross-shard decision reads was not complete below its version in time")
                .with_context("shard", shard.0.into())
                .with_context("version", self.before.0.into())
        })??;
        for _ in 0..HEAD_RACES {
            let head = reader.head().ok_or_else(|| not_running(shard))?;
            let after = Version(head.cut().basis.position());
            let forwarded = self.port.forwarded(shard, after, Version(u64::MAX)).await?;
            // The writer trims what home forwards only above a head it published first: an unchanged head means every
            // frame above it is still forwarded.
            if reader.head().is_none_or(|now| now.cut() != head.cut()) {
                continue;
            }
            let mut state = TransactState::new(head, Arc::clone(&self.memory));
            fold_exact(&mut state, &forwarded.frames, &[], self.before, shard).await?;
            let cut = state.cut();
            let at = if cut.basis.position() <= self.before.0 {
                cut
            } else {
                let time = self.time.ok_or_else(|| Anomaly::fault("rtdb/transaction-order", "A decision reading a later head has its granted time"))?;
                Cut { basis: Basis::new(cut.basis.database_id(), self.before.0), system_time: Timestamp(time.0.saturating_sub(1)) }
            };
            return Ok((state, at));
        }
        Err(Anomaly::new(AnomalyCategory::Busy, SHARD_INCOMPLETE, "A shard's head kept moving while a cross-shard decision read it")
            .with_context("shard", shard.0.into()))
    }
}

/// The peer reads of shard `own`'s decision granted `version` at `time`, `None` without peers: it borrows the writer's
/// peers and port beside its pipeline, which the decision takes mutably.
pub(super) fn peer_context<'a>(
    peers: Option<&'a Arc<dyn PeerReads>>, port: &'a Arc<dyn ShardPort>, own: ShardId, version: Version, time: Option<Timestamp>,
    memory: Arc<MemoryBudget>,
) -> Option<PeerContext<'a>> {
    Some(PeerContext { own, peers: peers?, port, before: Version(version.0.saturating_sub(1)), time, memory })
}

fn not_running(shard: ShardId) -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, SHARD_INCOMPLETE, "No writer of a shard a cross-shard decision reads runs here")
        .with_context("shard", shard.0.into())
}

/// The shard each key of `keys` is read on by `head`'s placement map (§6.3 step 3): a point at its row's place, a
/// receipt at its anchor's, a range, a seek or a count of a placed table on every shard, since its `_id` keys lie at every
/// place, and anything of a home table, and a batch time of this stream's own, on the shard that owns it. The time of
/// a claim's cut is read on every shard (§13 A4), so the database's time at it is the newest of theirs.
fn split_keys(head: &HeadState, keys: BTreeSet<ReadKey>, own: ShardId) -> BTreeMap<ShardId, BTreeSet<ReadKey>> {
    let placement = head.meta.shard_placement();
    let placed = |table: &rtdb_value::id::TableRef| !head.snapshot().placement(table).is_home();
    let every: BTreeSet<ShardId> = placement.shards().chain([ShardId::HOME, own]).collect();
    let mut split: BTreeMap<ShardId, BTreeSet<ReadKey>> = BTreeMap::new();
    for key in keys {
        let shards: Vec<ShardId> = match &key {
            ReadKey::Point { table, iid } if placed(table) => {
                let mut prefix = [0; 4];
                prefix.copy_from_slice(&iid.0[..4]);
                vec![placement.owner(rtdb_value::id::Place::At(prefix)).shard]
            }
            ReadKey::Range { table, .. } | ReadKey::Seek { table, .. } | ReadKey::Count { table, .. } if placed(table) => every.iter().copied().collect(),
            ReadKey::Receipt { anchor, .. } => vec![placement.owner(*anchor).shard],
            ReadKey::CutTime { .. } => every.iter().copied().collect(),
            ReadKey::BatchTime { .. } => vec![own],
            ReadKey::Point { .. } | ReadKey::Range { .. } | ReadKey::Seek { .. } | ReadKey::Count { .. } => vec![placement.owner(rtdb_value::id::Place::Home).shard],
        };
        for shard in shards {
            split.entry(shard).or_default().insert(key.clone());
        }
    }
    split
}

/// Today's read rounds (`resolve_rounds`), each round's keys read where they lie (§6.3 step 3): this shard's own at its
/// head, every other shard's exactly at the version below the decision's ([`PeerContext`]). Without peers, and at
/// N = 1, it is `resolve_rounds` itself.
pub(super) async fn resolve_across(
    pipeline: &mut SpeculativeHead, buffers: &Arc<BufferPool>, peers: Option<PeerContext<'_>>, request: &GuardedWrite,
    admission: &mut Admission, mut decide: impl FnMut(&mut SpeculativeHead, &ReadSet) -> Result<Decision>,
) -> Result<Decision> {
    let Some(peers) = peers else {
        return resolve_rounds(pipeline, buffers, request, None, admission, decide).await;
    };
    let head = pipeline.read_head(request)?;
    let cut = head.cut();
    let mut keys = pipeline.read_keys(request, None);
    let mut reads: Option<ReadSet> = None;
    let mut foreign: BTreeMap<ShardId, (TransactState, Cut)> = BTreeMap::new();
    loop {
        let mut split = split_keys(&head, keys, peers.own);
        let own = split.remove(&peers.own).unwrap_or_default();
        let mut round = prefetch(&head, buffers, &own, cut, admission).await?;
        round.read_across(peers.before.0);
        for (shard, keys) in split {
            if !foreign.contains_key(&shard) {
                let state = peers.state_at(shard).await?;
                foreign.insert(shard, state);
            }
            if let Some((state, at)) = foreign.get(&shard) {
                round.adopt(prefetch(state.head(), buffers, &keys, *at, admission).await?)?;
            }
        }
        let set = match reads.take() {
            Some(mut reads) => {
                reads.merge(round)?;
                reads
            }
            None => round,
        };
        let decided = pipeline.within_room(admission.staging_room(), |pipeline| decide(pipeline, &set))?;
        reads = Some(set);
        match decided {
            Decision::NeedReads(more) => keys = more,
            decided @ Decision::Append { .. } => {
                admission.hold_staged(pipeline.newest_staged_bytes())?;
                return Ok(decided);
            }
            decided => return Ok(decided),
        }
    }
}

/// How one attempt at a cross-shard transaction ended.
enum Attempted {
    /// Its `Settle` committed it: its receipt.
    Committed(Receipt),
    /// Its decision appended nothing, and its slot settled refused: the decision's answer.
    Answered(Result<Receipt>),
    /// Its decision wrote on shards its grant named no slot for (§6.3 step 4): the shards it wrote.
    Missed(BTreeSet<ShardId>),
}

/// What a cross-shard decision came to.
enum Decided {
    /// It writes: each participant's share, and the transaction's receipt.
    Writes { shares: Vec<Share>, receipt: Receipt },
    Answered(Result<Receipt>),
    Missed(BTreeSet<ShardId>),
}

impl ShardWriter {
    /// Sends this writer's reads of the other shards through `peers` from now on (SHARD-v1 §6.3 step 3); the shard
    /// runtime calls it before the writer runs. A writer without peers reads its own places only.
    pub(crate) fn read_peers(&mut self, peers: Arc<dyn PeerReads>) { self.peers = Some(peers); }

    /// The shards a cross-shard transaction of `ready` takes slots on (SHARD-v1 §6.1): this writer and every shard
    /// owning a place of a row it writes, by this writer's placement map. `None` while it writes only this shard's
    /// places, or this writer has no peers to read the others through, or it is not plain row work.
    pub(super) fn cross_participants(&self, ready: &Ready<'_>) -> Option<BTreeSet<ShardId>> {
        self.peers.as_ref()?;
        if !matches!(ready.kind, Kind::Plain | Kind::Granted { .. }) {
            return None;
        }
        let placement = self.head().meta.shard_placement();
        let mut shards: BTreeSet<ShardId> = row_places(&ready.transact, self.head()).into_iter()
            .map(|place| placement.owner(place).shard).collect();
        if shards.iter().all(|shard| *shard == self.shard) {
            return None;
        }
        shards.insert(self.shard);
        Some(shards)
    }

    /// Runs `ready`, which writes on the shards `participants` beside this one, as a cross-shard transaction (SHARD-v1
    /// §6.3) and answers it. A definite `Stale` re-admits it after catching up, as a batch's does; a write miss retries
    /// it naming the shards its decision wrote, and every shard after two misses.
    pub(super) async fn transact_cross(&mut self, ready: &Ready<'_>, participants: BTreeSet<ShardId>) -> Result<Receipt> {
        let mut participants = participants;
        let mut readmissions = 0;
        let mut misses = 0;
        loop {
            match self.cross_attempt(ready, &participants).await {
                Ok(Attempted::Committed(receipt)) => return Ok(receipt),
                Ok(Attempted::Answered(reply)) => return reply,
                Ok(Attempted::Missed(wrote)) => {
                    misses += 1;
                    participants.extend(wrote);
                    if misses >= MISSES_BEFORE_ALL {
                        let placement = self.head().meta.shard_placement();
                        participants.extend(placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()));
                        participants.insert(ShardId::HOME);
                    }
                    if misses > MISSES_BEFORE_ALL {
                        return Err(Anomaly::fault("rtdb/transaction-order", "A cross-shard transaction granted every shard wrote on another"));
                    }
                }
                Err(error) => {
                    self.pipeline.withdraw();
                    self.uncertain |= !is_definite(&error);
                    let retry = is_stale(&error) && readmissions < READMISSIONS && match self.catch_up().await {
                        Ok(()) => !self.fenced(),
                        Err(_) => false,
                    };
                    if !retry {
                        return Err(error);
                    }
                    readmissions += 1;
                }
            }
        }
    }

    /// Admission of a cross-shard transaction (§3 step 2): its anchor is this shard's, it is row work, it takes no
    /// terminal, and its bytes fit this shard's `U`. Its rows on other shards are the transaction's, not misroutes.
    fn admit_cross(&self, request: &GuardedWrite) -> Result<Admission> {
        if request.validates_only() {
            return Err(Anomaly::unsupported(super::super::port::SHARD_UNSUPPORTED, "A shard writer runs no validation; it answers at a read"));
        }
        let placement = self.head().meta.shard_placement();
        let owner = placement.owner(request.anchor);
        if owner.shard != self.shard {
            return Err(moved(placement.version(), owner.shard));
        }
        if home_only(request) {
            return Err(Anomaly::unsupported(SHARD_CROSS_SHARD,
                "A definition, custody change or other operation only home runs is a global record, never a cross-shard transaction"));
        }
        // SHARD-v1 §13 A3: a timed write is refused across shards, permanently. Since Pass E a timed write is one
        // record judged at ordering, so `window.before` is what makes a write timed.
        if request.window.before.is_some() {
            return Err(Anomaly::unsupported(SHARD_CROSS_SHARD,
                "A timed write runs on one shard; across shards it is refused (SHARD-v1 A3)"));
        }
        let head = self.pipeline.durable().head();
        let max_l0 = request.tables().iter().map(|table| head.catalog().l0_count(table)).max().unwrap_or(0);
        self.unpublished.admit(request.admission_bytes()?, max_l0)
    }

    /// One attempt (§6.3 steps 1 to 6): the slot's grant, the decision at `(v, t)` reading every shard at `v − 1`, the
    /// shares, the wait for every `Slot`, the `Settle`, and this shard's own ending folded. Once the slot is granted,
    /// every way out settles it, refused where it does not commit.
    async fn cross_attempt(&mut self, ready: &Ready<'_>, participants: &BTreeSet<ShardId>) -> Result<Attempted> {
        self.settle().await?;
        let request: &GuardedWrite = &ready.transact;
        let mut admission = self.admit_cross(request)?;
        let floor = (self.clock)();
        ready.kind.check_grant(floor)?;
        let claims: Vec<Claim> = request.claims().cloned().collect();
        let opened = self.claims.open(claims).await;
        let transaction = transaction_id(request);
        let _requested = self.progress.request();
        let ask = Ask::of(request, floor, false);
        let granted = self.port.grant_slot(SlotAsk {
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: Version(self.pipeline.durable().cut().basis.position()), ask, transaction,
            participants: participants.iter().map(|shard| (*shard, Hold::default())).collect(),
        }).await?;
        // Every exit from here settles the slot refused (§6): a participant's Slot stays held until its ending lands.
        if let Err(error) = self.take_granted(&granted).await {
            return Err(self.refuse_granted(&granted, transaction, error).await);
        }
        let grant = match granted.grants.first().copied() {
            Some(grant) => grant,
            // No grant names no slot: home granted nothing to settle.
            None => return Err(Anomaly::fault("rtdb/transaction-order", "A grant answers every ask")),
        };
        if let Err(error) = self.check_grant(&grant) {
            return Err(self.refuse_granted(&granted, transaction, error).await);
        }
        let slot = grant.version;
        let Some(settle_at) = grant.terminal else {
            let error = Anomaly::fault("rtdb/transaction-order", "A cross-shard grant is framed");
            return Err(self.refuse_granted(&granted, transaction, error).await);
        };

        let decided = self.decide_cross(ready, grant, &mut admission, floor, &*opened, participants).await;
        // The decision staged nothing this shard keeps: its own share comes back as its `Apply`.
        self.pipeline.withdraw();
        // §6.3 step 5: a Settle waits for every Slot, so no participant's Slot lands above it.
        let durable = self.port.slot_durable(slot).await;
        let (outcome, shares, attempted) = match decided {
            Ok(Decided::Writes { shares, receipt }) if durable.is_ok() => (ShardOutcome::Committed, shares, Ok(Attempted::Committed(receipt))),
            Ok(Decided::Writes { .. }) => (ShardOutcome::Refused, Vec::new(),
                Err(durable.clone().err().unwrap_or_else(|| stale("A participant's Slot will never land")))),
            Ok(Decided::Answered(reply)) => (ShardOutcome::Refused, Vec::new(), Ok(Attempted::Answered(reply))),
            Ok(Decided::Missed(wrote)) => (ShardOutcome::Refused, Vec::new(), Ok(Attempted::Missed(wrote))),
            Err(error) => (ShardOutcome::Refused, Vec::new(), Err(error)),
        };
        let committing = outcome == ShardOutcome::Committed;
        let settle = Record::Shard(ShardRecord::Settle { slot: slot.0, transaction, outcome, shares });
        let before = self.stream_applied();
        let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
            frames: vec![ShardFrame::record(settle_at, settle)], released: Vec::new(),
        };
        match self.port.submit(batch).await {
            Ok(Some(bound)) => self.note_frame(bound.through, bound.lsn),
            Ok(None) => return Err(Anomaly::fault("rtdb/transaction-order", "Home appended no Settle")),
            Err(error) if is_definite(&error) => {
                // Refused: nothing of it landed. A committed one refused is settled refused, so the slot ends now
                // rather than at the coordinator's fence; a fenced coordinator's slot its fence voided already.
                if committing {
                    let refused = Record::Shard(ShardRecord::Settle { slot: slot.0, transaction, outcome: ShardOutcome::Refused, shares: Vec::new() });
                    let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
                        frames: vec![ShardFrame::record(settle_at, refused)], released: Vec::new(),
                    };
                    drop(self.port.submit(batch).await);
                }
                return Err(error);
            }
            Err(error) => {
                // The outcome is unknown: home fences this writer's epoch, the coordinator's installed end, and reads
                // its stream back, so the slot's end is definite (O-M2).
                if self.reopen_lost(before).await.is_err() {
                    return Err(error);
                }
                let end = self.port.slot_end(slot).await?;
                return match (end, attempted) {
                    (SlotEnd::Committed, Ok(Attempted::Committed(receipt))) => {
                        self.fold_own_ending(slot).await;
                        Ok(Attempted::Committed(receipt))
                    }
                    (SlotEnd::Committed, _) => Err(Anomaly::fault("rtdb/transaction-order", "A slot this coordinator settled refused committed")),
                    (SlotEnd::Voided, Ok(Attempted::Committed(_))) => Err(stale("The cross-shard transaction's Settle did not land before its coordinator's fence")),
                    (SlotEnd::Voided, attempted) => attempted,
                };
            }
        }
        if committing {
            self.fold_own_ending(slot).await;
        }
        attempted
    }

    /// Settles the slot of `granted` refused before an exit that decided nothing returns `cause` (SHARD-v1 §6: every exit
    /// after the grant settles its slot), so no participant stays held until a fence or a reseat. A slot is settled once:
    /// this runs only on those exits, before any decision, and the success path settles through `cross_attempt`'s own
    /// `Settle`. A `Settle` that does not land is reported and leaves the writer uncertain, so its next request catches
    /// up; home's installed end (O-M2) stays the backstop. The frame is not noted: a failed fold must not be skipped.
    async fn refuse_granted(&mut self, granted: &Granted, transaction: [u8; 32], cause: Anomaly) -> Anomaly {
        let Some(grant) = granted.grants.first().copied() else { return cause };
        let slot = grant.version;
        // A framed grant is `(v, v + 1)`: its terminal is the slot's `Settle`'s.
        let settle_at = grant.terminal.unwrap_or(Version(slot.0 + 1));
        let refused = Record::Shard(ShardRecord::Settle { slot: slot.0, transaction, outcome: ShardOutcome::Refused, shares: Vec::new() });
        let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
            frames: vec![ShardFrame::record(settle_at, refused)], released: Vec::new(),
        };
        match self.port.submit(batch).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                tracing::warn!(shard = self.shard.0, slot = slot.0, "Home appended no refused Settle of an abandoned slot");
                self.uncertain = true;
            }
            Err(error) => {
                tracing::warn!(code = %error.code, shard = self.shard.0, slot = slot.0, "A refused Settle of an abandoned slot did not land");
                self.uncertain |= !is_definite(&error);
            }
        }
        cause
    }

    /// Waits until this shard's own ending of `slot` landed (SHARD-v1 §6.3 step 6), then folds it, so its receipt row
    /// is in this writer's state when the transaction is answered. A wait past a read's patience leaves it to the next
    /// catch-up: the `Settle` committed the transaction already.
    async fn fold_own_ending(&mut self, slot: Version) {
        let port = Arc::clone(&self.port);
        let shard = self.shard;
        let ended = async {
            let mut pause = FIRST_PAUSE;
            while !port.completeness(shard, slot).await.unwrap_or(false) {
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(LONGEST_PAUSE);
            }
        };
        if tokio::time::timeout(READ_PATIENCE, ended).await.is_err() {
            tracing::warn!(shard = shard.0, slot = slot.0, "A coordinator's own ending did not land within a read's patience");
        }
        if let Err(error) = self.catch_up().await {
            tracing::warn!(code = %error.code, shard = shard.0, "A coordinator did not fold its own ending");
        }
    }

    /// Decides `ready` at `grant` (§6.3 steps 3, 4), reading every other shard at `v − 1`, and splits a decision that
    /// appends into each participant's share by the places its rows lie at, by this writer's placement map. A write on
    /// a shard outside `participants` is a miss. The transaction's receipt row is in the share of the shard owning its
    /// anchor, this one, which always has a share.
    async fn decide_cross(
        &mut self, ready: &Ready<'_>, grant: super::super::port::ShardGrant, admission: &mut Admission, floor: Timestamp,
        opened: &dyn ClaimVerifier, participants: &BTreeSet<ShardId>,
    ) -> Result<Decided> {
        let request: &GuardedWrite = &ready.transact;
        let buffers = Arc::clone(&self.buffers);
        let claims: &dyn ClaimVerifier = opened;
        let memory = Arc::clone(self.pipeline.durable().memory());
        let peers = peer_context(self.peers.as_ref(), &self.port, self.shard, grant.version, grant.time.ok(), memory);
        let frame = grant.frame();
        let floor = floor.max(grant.witnessed_lo);
        // As a single shard's decision: `not_before` is judged on the keepers' witnessed lower bound (Pass E-window).
        let floor = if request.window.not_before.is_some() { grant.witnessed_lo } else { floor };
        let kernel = rtdb_tx::request::Request::Write(Box::new(request.clone()));
        let context = rtdb_tx::decide::DecisionContext::for_write(
            frame,
            floor,
            rtdb_tx::decide::WriteContext::new(FEATURES, claims, None),
        );
        let decided = resolve_across(&mut self.pipeline, &buffers, peers, request, admission,
            |pipeline, reads: &ReadSet| super::super::super::writer::into_tx_decision(pipeline.decide_kernel(&kernel, reads, context)?)).await;
        let entry = match decided {
            Ok(Decision::Append { position, entry }) => {
                if position != grant.version.0 {
                    return Err(Anomaly::fault("rtdb/transaction-order", "A decision appends at the version it was granted"));
                }
                entry
            }
            Ok(Decision::Answer(receipt)) => return Ok(Decided::Answered(Ok(receipt))),
            Ok(Decision::NotYet { retry_after }) => {
                return Ok(Decided::Answered(Err(rtdb_tx::decide::window_pending(retry_after))));
            }
            Ok(Decision::NeedReads(_)) => {
                return Err(Anomaly::fault("rtdb/transaction-order", "A decision asked for reads after its read rounds ended"));
            }
            Err(error) => return Ok(Decided::Answered(Err(error))),
        };
        let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&entry)? else {
            return Err(Anomaly::fault("rtdb/transaction-order", "A decided append holds a transaction"));
        };
        // A refused decision aborts (§6.3 step 4): its slot settles refused and every participant voids it, so no
        // share, not even its receipt row, lands. The refusal is the answer.
        if matches!(tx.receipt().outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. }) {
            return Ok(Decided::Answered(Ok(tx.receipt().clone())));
        }
        let head = self.head().clone();
        let placement = head.meta.shard_placement().clone();
        let every: BTreeSet<ShardId> = placement.shards().chain([ShardId::HOME, self.shard]).chain(participants.iter().copied()).collect();
        let mut shares = Vec::new();
        let mut missed = BTreeSet::new();
        for shard in every {
            let share = tx.retaining_places(&head, |place| placement.owner(place).shard == shard)?;
            let writes = share.effects().iter().any(|effect| !matches!(effect, Effect::Meta(_) | Effect::Place { .. }));
            if !writes && shard != self.shard {
                continue;
            }
            if !participants.contains(&shard) {
                missed.insert(shard);
                continue;
            }
            shares.push(Share { shard, payload: TransactionRecord::Tx(share).encode()?.to_vec() });
        }
        if !missed.is_empty() {
            return Ok(Decided::Missed(missed));
        }
        Ok(Decided::Writes { shares, receipt: tx.receipt().clone() })
    }
}

/// The transaction a slot names: a digest of its request's key, which a retry under the same key names again.
fn transaction_id(request: &GuardedWrite) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb/shard/slot/v1");
    digest.update(&request.key);
    digest.finalize().into()
}
