//! An in-process [`Log`] for RTDB tests: one register per database and one record list per segment, with hooks for a
//! record accepted by one keeper only, which a fence adopts into the recovered end (SPEC r4 §2.4, §9 Q3), for a
//! writer's silence, for a lost member, and for a segment that only a minority of its members can still reach.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
};

use bytes::Bytes;

use journal_contract::next::log::{BatchSeal, chain_base, chain_step, identity::TestIdentities};
use signed_logkeeper::stream::log::{
    epoch::{EpochKeyError, EpochKeys, EpochScope},
    sign_seal,
};

use super::{
    Appended, BoxFuture, CellId, DbId, DbRef, Digest32, EMPTY_CHAIN, FenceCertificate, Fresh, Head, HeadVersion,
    IdentityVerifier, KeeperId, LOG_FORMAT, Log, LogError, LogLimits, LogResult, Lsn, Member, Next, NodeId, Page, PoolId,
    Predecessor, Query, Record, RootBasis, SegmentGenesis, SegmentId, SegmentRef, SignedFenced, Signer, TimeWitness,
    Versioned, WriterKey, logkeeper, root_digest,
};

struct Segment {
    genesis: SegmentGenesis,
    /// The writer's segment key, whose public half is `genesis.segment_key`: it signs the seal a successor names.
    signer: Signer,
    /// Committed records, from `genesis.base`.
    records: Vec<Record>,
    /// Records above `records` accepted by one keeper only: `query` counts them in `target`, a fence adopts them.
    minority: Vec<Record>,
    fenced: bool,
    /// A member was lost: the writer must self-seal.
    degraded: bool,
    /// Only a minority of the members answers: a fence refuses, and only a declared loss passes it.
    minority_only: bool,
    /// The first position a read still returns: a trim raises it.
    floor: u64,
    /// The keepers expired it with nothing appended: a tombstone, fenced, whose writer's appends are refused `Expired`.
    expired: bool,
    /// Each epoch the writer appended in and not yet trimmed, oldest first, with the last position appended in it.
    epochs: std::collections::VecDeque<(u32, u64)>,
    /// How many members sign a fence reply: all three, or fewer for a test of a certificate short of a quorum.
    fence_replies: usize,
}

impl Segment {
    /// The day the record at `position` was appended on: the first epoch through it, or `today` for one recovery
    /// adopted, which no append dated.
    fn day_of(&self, position: u64, today: u32) -> u32 {
        self.epochs.iter().find(|(_, through)| *through >= position).map_or(today, |(day, _)| *day)
    }

    fn base(&self) -> u64 { self.genesis.base.0 }

    fn end(&self) -> u64 { self.base() + self.records.len() as u64 - 1 }

    /// The chain digest at `end`, which a successor's genesis names.
    fn chain(&self) -> Digest32 {
        self.records.iter().fold(chain_base(self.genesis.id()), |chain, record| chain_step(&chain, record))
    }

    /// The writer's seal of the batch ending at `end`, which a successor's genesis names; `None` while it holds nothing.
    fn seal(&self) -> Option<BatchSeal> {
        (!self.records.is_empty()).then(|| {
            let end = Lsn(self.end());
            sign_seal(&self.signer, self.genesis.id(), end, self.chain(), end)
        })
    }

    fn last_masking(&self, records: &[Record]) -> u64 {
        records.iter().enumerate().rev().find(|(_, record)| record.masking)
            .map_or(self.genesis.masking_base.0, |(offset, _)| self.base() + offset as u64)
    }

    fn fence(&mut self, identities: &TestIdentities, at_ms: u64) -> LogResult<FenceCertificate> {
        if self.minority_only {
            return Err(LogError::Unavailable);
        }
        self.fenced = true;
        self.records.append(&mut self.minority);
        self.certificate(identities, self.fence_replies, at_ms)
    }

    /// The signed fence replies of the first `replies` members, each by the identity `identities` issued it: each holds
    /// the committed end with its chain.
    fn certificate(&self, identities: &TestIdentities, replies: usize, at_ms: u64) -> LogResult<FenceCertificate> {
        let (id, end, chain) = (self.genesis.id(), Lsn(self.end()), self.chain());
        let replies = self.genesis.members.iter().take(replies)
            .map(|member| SignedFenced::sign(&identities.issue(member.keeper), id, end, chain, at_ms))
            .collect::<std::io::Result<_>>()
            .map_err(|_| LogError::Unavailable)?;
        Ok(FenceCertificate { replies })
    }
}

#[derive(Default)]
struct State {
    heads: HashMap<DbId, Versioned>,
    segments: HashMap<SegmentId, Segment>,
    nonce: u128,
    /// Writers the keepers have not heard from for `q`: any caller may fence their segments (SPEC r4 §2.6, S1).
    silent: HashSet<WriterKey>,
    /// The keepers' wall clock in microseconds, and each skewed keeper's offset from it.
    now: i64,
    skew: HashMap<KeeperId, i64>,
    limits: Option<LogLimits>,
    /// Appends each writer may still commit before the keepers stop answering it, for a test that kills a writer
    /// between two of its appends.
    append_budget: HashMap<WriterKey, usize>,
    /// The epoch keys records are sealed under at rest, which a read asks for each day it returns a record of.
    at_rest: Option<Arc<dyn EpochKeys>>,
    /// Days whose records the keepers can no longer unseal: their epoch key is forgotten.
    forgotten: BTreeSet<u32>,
    /// Every day a read returned a record of, and every day a read was refused `Punctured` for.
    days_read: BTreeSet<u32>,
    days_punctured: BTreeSet<u32>,
}

impl State {
    fn segment(&self, segment: &SegmentRef) -> LogResult<&Segment> {
        self.segments.get(&segment.id).ok_or(LogError::NotFound)
    }

    fn segment_mut(&mut self, segment: &SegmentRef) -> LogResult<&mut Segment> {
        self.segments.get_mut(&segment.id).ok_or(LogError::NotFound)
    }

    /// S1: the writer may fence at any time, and anyone may fence a fenced segment; anyone else only after the
    /// writer's silence.
    fn may_fence(&self, segment: SegmentId, caller: WriterKey) -> LogResult<()> {
        let segment = self.segments.get(&segment).ok_or(LogError::NotFound)?;
        let writer = WriterKey(segment.genesis.writer);
        if writer == caller || segment.fenced || self.silent.contains(&writer) {
            Ok(())
        } else {
            Err(LogError::NotSilent { remaining_ms: 1 })
        }
    }

    /// A new segment whose genesis `genesis` builds from its nonce, members and segment key.
    fn prepare(&mut self, genesis: impl FnOnce(u128, Vec<Member>, [u8; 32]) -> SegmentGenesis) -> SegmentRef {
        self.nonce += 1;
        let members = (0..3).map(|member| {
            let keeper = KeeperId(self.nonce * 3 + member);
            Member { keeper, zone: format!("zone-{member}") }
        }).collect();
        let mut seed = [0; 32];
        seed[..16].copy_from_slice(&self.nonce.to_be_bytes());
        let signer = Signer::from_seed(&seed);
        let segment = SegmentRef::new(genesis(self.nonce, members, signer.public_key()));
        let base = segment.genesis.base.0;
        self.segments.insert(segment.id, Segment {
            genesis: segment.genesis.clone(), signer, records: Vec::new(), minority: Vec::new(), fenced: false,
            degraded: false, minority_only: false, floor: base, expired: false, epochs: Default::default(), fence_replies: 3,
        });
        segment
    }

    /// `drop_segment`'s guard, as Logkeeper's `drop_admitted` states it: the segment is fenced, and nothing from the
    /// database's head needs it.
    fn drop_admitted(&self, segment: &SegmentRef) -> LogResult<()> {
        let db = DbId(uuid::Uuid::from_u128(segment.genesis.db.db.0));
        let head = self.heads.get(&db).ok_or(LogError::NotFound)?;
        let through = match &head.head {
            Head::Cold { through, .. } => *through,
            Head::End { root: Some(_), end, .. } => *end,
            Head::End { root: None, .. } => return Err(LogError::Needed { through: Lsn(0) }),
            Head::Hot { genesis, .. } => {
                let mut current = genesis.clone();
                loop {
                    if current.id() == segment.id {
                        return Err(LogError::Needed { through: current.floor() });
                    }
                    match &current.predecessor {
                        Predecessor::Empty => break Lsn(0),
                        Predecessor::Root { through, .. } => break *through,
                        Predecessor::Segment { id, .. } if *id == segment.id => {
                            return Err(LogError::Needed { through: current.floor() });
                        }
                        Predecessor::Segment { id, .. } => {
                            current = self.segments.get(id).ok_or(LogError::Corrupted)?.genesis.clone();
                        }
                    }
                }
            }
        };
        let Some(held) = self.segments.get(&segment.id) else { return Ok(()) };
        if !held.fenced {
            return Err(LogError::NotFenced);
        }
        if held.end() + held.minority.len() as u64 > through.0 {
            return Err(LogError::Needed { through });
        }
        Ok(())
    }
}

/// The shared log; [`MemoryLog::as_writer`] gives the handle one writer key calls through. Its keepers sign fence
/// replies with test identities ([`MemoryLog::identities`] verifies them, as the cell CA's verifier would).
#[derive(Clone, Default)]
pub struct MemoryLog {
    state: Arc<Mutex<State>>,
    identities: Arc<TestIdentities>,
}

/// A caller of the log: appends are admitted only from the key a segment's genesis names, and a seal to `Hot` names
/// this key.
#[derive(Clone)]
pub struct MemoryLogHandle {
    log: MemoryLog,
    key: WriterKey,
}

impl MemoryLog {
    pub fn as_writer(&self, key: WriterKey) -> MemoryLogHandle {
        MemoryLogHandle { log: self.clone(), key }
    }

    /// The verifier of these keepers' identities, which every handle checks bases under; a test forges a reply with
    /// [`TestIdentities::untrusted`].
    pub fn identities(&self) -> Arc<TestIdentities> {
        Arc::clone(&self.identities)
    }

    /// A record one keeper accepted above the committed end of `segment`, as an append that timed out leaves.
    pub fn accept_on_minority(&self, segment: SegmentId, record: Record) {
        if let Some(segment) = self.state.lock().unwrap().segments.get_mut(&segment) {
            segment.minority.push(record);
        }
    }

    /// The keepers have not heard from `writer` for `q`: from now on any caller may fence its segments.
    pub fn silence(&self, writer: WriterKey) {
        self.state.lock().unwrap().silent.insert(writer);
    }

    /// Sets the cell's limits every handle reports; a new log names none.
    pub fn set_limits(&self, limits: Option<LogLimits>) {
        self.state.lock().unwrap().limits = limits;
    }

    /// Sets the wall time every keeper's clock reads, before its own skew.
    pub fn set_time(&self, micros: i64) {
        self.state.lock().unwrap().now = micros;
    }

    /// Lets `writer` commit `appends` more appends; every one after is refused `Unavailable` and commits nothing.
    pub fn limit_appends(&self, writer: WriterKey, appends: usize) {
        self.state.lock().unwrap().append_budget.insert(writer, appends);
    }

    /// Offsets `keeper`'s clock from the others' by `micros`.
    pub fn skew(&self, keeper: KeeperId, micros: i64) {
        self.state.lock().unwrap().skew.insert(keeper, micros);
    }

    /// One member of `segment` is lost: its writer must self-seal ([`Log::needs_reseal`]).
    pub fn lose_member(&self, segment: SegmentId) {
        if let Some(segment) = self.state.lock().unwrap().segments.get_mut(&segment) {
            segment.degraded = true;
        }
    }

    /// The keepers expire `segment` if nothing was ever appended to it, leaving the tombstone `{fenced, accepted:
    /// base − 1}`: its writer's first append is refused `Expired`, and the writer self-seals.
    pub fn expire(&self, segment: SegmentId) {
        if let Some(segment) = self.state.lock().unwrap().segments.get_mut(&segment)
            && segment.records.is_empty()
            && segment.minority.is_empty()
        {
            segment.fenced = true;
            segment.expired = true;
        }
    }

    /// Only `replies` of `segment`'s members sign the replies a fence collects, as a faulty keeper set would leave a
    /// certificate short of a quorum: a seal over it is refused `InvalidFence`, and so is a writer that checks it.
    pub fn short_fence(&self, segment: SegmentId, replies: usize) {
        if let Some(segment) = self.state.lock().unwrap().segments.get_mut(&segment) {
            segment.fence_replies = replies;
        }
    }

    /// Records are sealed at rest under `keys`' epoch keys: a read asks for the key of each day it returns a record of,
    /// and is refused `Punctured` where that key is forgotten.
    pub fn seal_at_rest(&self, keys: Arc<dyn EpochKeys>) {
        self.state.lock().unwrap().at_rest = Some(keys);
    }

    /// The keepers forget `day`'s epoch key: a read of a record appended that day is refused `Punctured`.
    pub fn forget_epoch(&self, day: u32) {
        self.state.lock().unwrap().forgotten.insert(day);
    }

    /// Every day a read returned a record of, and every day a read was refused `Punctured` for, since the last call.
    pub fn take_days_read(&self) -> (BTreeSet<u32>, BTreeSet<u32>) {
        let mut state = self.state.lock().unwrap();
        (std::mem::take(&mut state.days_read), std::mem::take(&mut state.days_punctured))
    }

    /// Two members of `segment` are destroyed: no quorum fence can reach it, so only a declared loss seals past it.
    pub fn lose_quorum(&self, segment: SegmentId) {
        if let Some(segment) = self.state.lock().unwrap().segments.get_mut(&segment) {
            segment.minority_only = true;
        }
    }

    fn locked<T>(&self, f: impl FnOnce(&mut State) -> LogResult<T>) -> LogResult<T> {
        f(&mut self.state.lock().unwrap())
    }
}

fn ready<'a, T: Send + 'a>(value: T) -> BoxFuture<'a, T> { Box::pin(async move { value }) }

/// The `DbRef` a memory genesis names: one fixed cell and pool, since a memory log stands for one pool's.
fn scoped(db: DbId) -> DbRef {
    DbRef {
        cell: CellId::new("memory").expect("a valid cell name"),
        pool: PoolId::new("memory").expect("a valid pool name"),
        db: journal_contract::next::log::DbId(db.0.as_u128()),
    }
}

impl MemoryLogHandle {
    fn node(&self) -> NodeId {
        NodeId(u128::from_be_bytes(self.key.0[..16].try_into().expect("a writer key is 32 bytes")))
    }

    #[allow(clippy::too_many_arguments)]
    fn adopted(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> LogResult<Versioned>
    {
        let verifier = Arc::clone(&self.log.identities);
        self.log.locked(|state| {
            if state.heads.contains_key(&db) {
                return Err(LogError::Exists);
            }
            basis.check(through, &chain, verifier.as_ref()).map_err(logkeeper::error)?;
            let head = Versioned {
                version: HeadVersion(after.0.checked_add(1).ok_or(LogError::Corrupted)?),
                head: Head::Cold { root, through, chain, basis, last_masking: Lsn(last_masking.0.min(through.0)) },
            };
            state.heads.insert(db, head.clone());
            Ok(head)
        })
    }

    fn sealed(&self, db: DbId, expected: HeadVersion, next: Next) -> LogResult<Versioned> {
        let identities = Arc::clone(&self.log.identities);
        self.log.locked(|state| {
            let current = state.heads.get(&db).cloned().ok_or(LogError::NotFound)?;
            if current.version != expected {
                return Err(LogError::Moved { current: Box::new(current) });
            }
            if let Next::Hot { writer } = &next
                && *writer != self.key
            {
                return Err(LogError::NotWriter);
            }
            let declared = match (&next, &current.head) {
                (Next::End { lost, evidence, .. }, head) => {
                    // A loss is declared of a Hot head only, with evidence covering a lost quorum of its members.
                    let covered = match (head, evidence) {
                        (Head::Hot { genesis, .. }, Some(evidence)) => evidence.covers(&genesis.members),
                        _ => false,
                    };
                    if *lost != evidence.is_some() || (*lost && !covered) {
                        return Err(LogError::UnprovenLoss);
                    }
                    evidence.clone()
                }
                _ => None,
            };
            let at_ms = u64::try_from(state.now / 1000).unwrap_or(0);
            // The end the seal records, with its chain and basis, and the predecessor a successor names.
            let (end, masking, chain, basis, predecessor, hot) = match &current.head {
                Head::End { .. } => return Err(LogError::Ended),
                Head::Cold { root, through, chain, basis, last_masking } => {
                    let predecessor = Predecessor::Root {
                        digest: root_digest(root), through: *through, chain: *chain, basis: basis.clone(),
                    };
                    (through.0, last_masking.0, *chain, basis.clone(), predecessor, false)
                }
                Head::Hot { segment, genesis, .. } => {
                    state.may_fence(*segment, self.key)?;
                    let sealed = SegmentRef::new(genesis.clone());
                    let fenced = state.segments.get_mut(segment).ok_or(LogError::NotFound)?;
                    match (fenced.fence(&identities, at_ms), declared) {
                        // A quorum answered, so nothing was lost: the segment stays fenced and nothing is written.
                        (Ok(_), Some(_)) => return Err(LogError::NotLost),
                        (Ok(certificate), None) => {
                            let (end, chain) = (Lsn(fenced.end()), fenced.chain());
                            certificate.admits(&sealed, end, &chain, false, identities.as_ref()).map_err(logkeeper::error)?;
                            let predecessor = Predecessor::Segment {
                                id: *segment, base: genesis.base, end, members: genesis.members.clone(), chain, seal: fenced.seal(),
                                fence: certificate.clone(), checkpoint: None,
                            };
                            let basis = RootBasis::sealed(&sealed, end, certificate);
                            (end.0, fenced.last_masking(&fenced.records), chain, basis, predecessor, true)
                        }
                        (Err(LogError::Unavailable), Some(evidence)) => {
                            // The one member that still answers signs its reply; nothing past `base − 1` is recorded.
                            let survivor = fenced.genesis.members.len() - 1;
                            let certificate = FenceCertificate {
                                replies: fenced.certificate(&identities, fenced.genesis.members.len(), at_ms)?.replies.split_off(survivor),
                            };
                            let basis = RootBasis::lost(&sealed, certificate, evidence, None);
                            (genesis.floor().0, genesis.masking_base.0, chain_base(genesis.id()), basis, Predecessor::Empty, true)
                        }
                        (Err(error), _) => return Err(error),
                    }
                }
            };
            let head = match next {
                Next::Hot { writer } => {
                    let node = self.node();
                    let segment = state.prepare(|nonce, members, segment_key| SegmentGenesis {
                        format: LOG_FORMAT, db: scoped(db), writer: writer.0, writer_node: node, segment_key,
                        base: Lsn(end + 1), predecessor, members, masking_base: Lsn(masking), nonce,
                    });
                    Head::hot(segment.genesis)
                }
                Next::Cold { root, through, chain: stated, leaves, last_masking } => {
                    let basis = if hot {
                        if through.0 < end {
                            return Err(LogError::TailBeyondRoot { end: Lsn(end) });
                        }
                        if through.0 > end {
                            return Err(LogError::RootBeyondTail { end: Lsn(end) });
                        }
                        if stated != chain {
                            return Err(LogError::ChainMismatch { chain });
                        }
                        if !leaves.is_empty() {
                            return Err(LogError::InvalidBasis);
                        }
                        basis
                    } else {
                        let Head::Cold { root: parked, .. } = &current.head else { return Err(LogError::Corrupted) };
                        RootBasis::fold(parked, Lsn(end), chain, basis, through, stated, leaves).map_err(logkeeper::error)?
                    };
                    Head::Cold { root, through, chain: stated, basis, last_masking: Lsn(last_masking.0.max(masking).min(through.0)) }
                }
                Next::End { root, successor, lost: _, evidence: _ } => Head::End {
                    end: Lsn(end),
                    last_masking: Lsn(masking.min(end)),
                    root: root.or_else(|| match &current.head {
                        Head::Cold { root, .. } => Some(root.clone()),
                        _ => None,
                    }),
                    chain,
                    lost: basis.is_lost(),
                    basis,
                    successor,
                },
            };
            let sealed = Versioned { version: HeadVersion(expected.0 + 1), head };
            let replaced = state.heads.insert(db, sealed.clone());
            assert!(replaced.is_some_and(|replaced| replaced.version.0 + 1 == sealed.version.0),
                "a head's version moves by exactly one per compare-and-set");
            Ok(sealed)
        })
    }

    fn queried(&self, segment: &SegmentRef) -> LogResult<Query> {
        self.log.locked(|state| {
            let segment = state.segment(segment)?;
            let accepted: Vec<Record> = segment.records.iter().chain(&segment.minority).cloned().collect();
            Ok(Query {
                fenced: segment.fenced,
                target: Lsn(segment.base() + accepted.len() as u64 - 1),
                commit: Lsn(segment.end()),
                last_masking: Lsn(segment.last_masking(&accepted)),
            })
        })
    }

    fn described(&self, segment: SegmentId, members: &[Member]) -> LogResult<SegmentRef> {
        self.log.locked(|state| {
            let held = state.segments.get(&segment).ok_or(LogError::NotFound)?;
            if held.genesis.members.iter().all(|member| !members.contains(member)) {
                return Err(LogError::NotFound);
            }
            Ok(SegmentRef::new(held.genesis.clone()))
        })
    }
}

impl Log for MemoryLogHandle {
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.log.locked(|state| state.heads.get(&db).cloned().ok_or(LogError::NotFound)))
    }

    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.adopted(db, root, Lsn(0), EMPTY_CHAIN, RootBasis::Empty, Lsn(0), HeadVersion(0)))
    }

    fn verifier(&self) -> &dyn IdentityVerifier {
        self.log.identities.as_ref()
    }

    fn seal_floor(&self, db: DbId) -> BoxFuture<'_, LogResult<()>> {
        let verifier = Arc::clone(&self.log.identities);
        ready(self.log.locked(|state| {
            let head = state.heads.get(&db).ok_or(LogError::NotFound)?;
            head.head.check_basis(verifier.as_ref())
        }))
    }

    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        ready(self.adopted(db, root, through, chain, basis, last_masking, after))
    }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.sealed(db, expected, next))
    }

    fn reseal(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        let head = self.log.locked(|state| state.heads.get(&db).cloned().ok_or(LogError::NotFound));
        ready(head.and_then(|head| match head.head {
            Head::Hot { writer, .. } if writer == self.key => self.sealed(db, head.version, Next::Hot { writer: self.key }),
            _ => Err(LogError::NotWriter),
        }))
    }

    fn limits(&self) -> Option<LogLimits> {
        self.log.state.lock().unwrap().limits
    }

    fn needs_reseal(&self, segment: SegmentId) -> bool {
        let state = self.log.state.lock().unwrap();
        state.segments.get(&segment).is_some_and(|held| held.genesis.writer == self.key.0 && (held.degraded || held.fenced))
    }

    fn oldest_epoch_held(&self, segment: SegmentId) -> Option<u32> {
        let state = self.log.state.lock().unwrap();
        let held = state.segments.get(&segment).filter(|held| held.genesis.writer == self.key.0)?;
        held.epochs.front().map(|(day, _)| *day)
    }

    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        ready(self.log.locked(|state| {
            let clock = |keeper: KeeperId| state.now.saturating_add(state.skew.get(&keeper).copied().unwrap_or(0));
            let witness: Vec<(KeeperId, i64)> = segment.members().iter().map(|member| (member.keeper, clock(member.keeper))).collect();
            match state.append_budget.get_mut(&self.key) {
                Some(0) => return Err(LogError::Unavailable),
                Some(budget) => *budget -= 1,
                None => {}
            }
            let day = super::day_of(state.now);
            let segment = state.segment_mut(segment)?;
            if segment.genesis.writer != self.key.0 {
                return Err(LogError::NotWriter);
            }
            if segment.expired {
                return Err(LogError::Expired);
            }
            if segment.fenced {
                return Err(LogError::Fenced);
            }
            if at.0 != segment.end() + 1 {
                return Err(LogError::Gap { accepted: Lsn(segment.end()) });
            }
            segment.records.extend(records);
            let end = Lsn(segment.end());
            match segment.epochs.back_mut() {
                Some((last, through)) if *last == day => *through = end.0,
                _ => segment.epochs.push_back((day, end.0)),
            }
            // Every member acknowledges, so the witnessed interval spans all three clocks.
            let lo = witness.iter().map(|(_, at)| *at).min().unwrap_or_default();
            let hi = witness.iter().map(|(_, at)| *at).max().unwrap_or_default();
            Ok(Appended { end, witnessed: TimeWitness { lo, hi, acks: witness } })
        }))
    }

    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> {
        ready(self.queried(segment))
    }

    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>> {
        // A memory segment's commit moves only on an append or a fence, so a query that is not committed now never
        // becomes so by waiting: the deadline is a few re-reads.
        let fresh = (0..3).find_map(|_| {
            let head = match self.log.locked(|state| state.heads.get(&db).cloned().ok_or(LogError::NotFound)) {
                Ok(head) => head,
                Err(error) => return Some(Err(error)),
            };
            let Some(segment) = head.head.segment() else { return Some(Ok(Fresh::Settled(head))) };
            match self.queried(&segment) {
                Ok(query) if query.committed() => Some(Ok(Fresh::Hot { head, segment, query })),
                Ok(_) | Err(LogError::NotFound) => None,
                Err(error) => Some(Err(error)),
            }
        });
        ready(fresh.unwrap_or(Err(LogError::Unavailable)))
    }

    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> {
        ready(self.described(segment, members))
    }

    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> {
        ready(match &segment.genesis.predecessor {
            Predecessor::Segment { id, members, .. } => self.described(*id, members).map(Some),
            Predecessor::Empty | Predecessor::Root { .. } => Ok(None),
        })
    }

    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>> {
        let read = self.log.locked(|state| {
            let today = super::day_of(state.now);
            let segment = state.segment(segment)?;
            if from.0 < segment.floor {
                return Err(LogError::Trimmed { floor: Lsn(segment.floor) });
            }
            let skip = usize::try_from(from.0 - segment.base()).unwrap_or(usize::MAX);
            let records: Vec<(Lsn, Record)> = segment.records.iter().enumerate().skip(skip).take(max)
                .map(|(offset, record)| (Lsn(segment.base() + offset as u64), record.clone()))
                .collect();
            let days: BTreeSet<u32> = records.iter().map(|(at, _)| segment.day_of(at.0, today)).collect();
            let page = Page { records, committed: Lsn(segment.end()), sealed: segment.fenced };
            Ok((page, days, state.at_rest.clone()))
        });
        Box::pin(async move {
            let (page, days, at_rest) = read?;
            let scope = EpochScope { cell: "memory".to_owned(), pool: "memory".to_owned() };
            for day in days {
                let forgotten = self.log.locked(|state| {
                    state.days_read.insert(day);
                    Ok(state.forgotten.contains(&day))
                })?;
                let key = match &at_rest {
                    _ if forgotten => Err(EpochKeyError::Punctured),
                    Some(keys) => keys.epoch_key(&scope, day).await.map(drop),
                    None => Ok(()),
                };
                match key {
                    Ok(()) => {}
                    Err(EpochKeyError::Punctured) => {
                        self.log.locked(|state| Ok(state.days_punctured.insert(day)))?;
                        return Err(LogError::Punctured);
                    }
                    Err(_) => return Err(LogError::Unavailable),
                }
            }
            Ok(page)
        })
    }

    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>> {
        ready(self.log.locked(|state| {
            state.may_fence(segment.id, self.key)?;
            let at_ms = u64::try_from(state.now / 1000).unwrap_or(0);
            state.segment_mut(segment)?.fence(&self.log.identities, at_ms)
        }))
    }

    fn trim<'a>(&'a self, segment: &'a SegmentRef, through: Lsn) -> BoxFuture<'a, LogResult<()>> {
        ready(self.log.locked(|state| {
            if segment.genesis.writer != self.key.0 {
                return Err(LogError::NotWriter);
            }
            let segment = state.segment_mut(segment)?;
            segment.floor = segment.floor.max(through.0.saturating_add(1)).min(segment.end() + 1);
            while segment.epochs.front().is_some_and(|(_, end)| *end <= through.0) {
                segment.epochs.pop_front();
            }
            Ok(())
        }))
    }

    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>> {
        ready(self.log.locked(|state| {
            state.drop_admitted(segment)?;
            state.segments.remove(&segment.id);
            Ok(())
        }))
    }
}

/// Which [`Log`] call a [`FaultLog`] fault answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LogCall {
    Head,
    Create,
    Adopt,
    Seal,
    Reseal,
    Append,
    Query,
    Fresh,
    Genesis,
    Predecessor,
    Read,
    Fence,
    Trim,
    DropSegment,
}

/// A caller's view of a [`Log`] whose next call of an injected kind fails with the injected error, once; every other call
/// passes through to `inner`.
pub struct FaultLog {
    inner: Arc<dyn Log>,
    faults: Mutex<Vec<(LogCall, LogError)>>,
}

impl FaultLog {
    pub fn new(inner: Arc<dyn Log>) -> Self {
        Self { inner, faults: Mutex::new(Vec::new()) }
    }

    /// Fails the next `call` with `error`. Faults of one kind answer in the order they were injected.
    pub fn inject(&self, call: LogCall, error: LogError) {
        self.faults.lock().unwrap().push((call, error));
    }

    fn fault(&self, call: LogCall) -> Option<LogError> {
        let mut faults = self.faults.lock().unwrap();
        let at = faults.iter().position(|(armed, _)| *armed == call)?;
        Some(faults.remove(at).1)
    }
}

impl Log for FaultLog {
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        match self.fault(LogCall::Head) { Some(error) => ready(Err(error)), None => self.inner.head(db) }
    }

    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        match self.fault(LogCall::Create) { Some(error) => ready(Err(error)), None => self.inner.create(db, root) }
    }

    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        match self.fault(LogCall::Adopt) {
            Some(error) => ready(Err(error)),
            None => self.inner.adopt(db, root, through, chain, basis, last_masking, after),
        }
    }

    fn verifier(&self) -> &dyn IdentityVerifier {
        self.inner.verifier()
    }

    fn seal_floor(&self, db: DbId) -> BoxFuture<'_, LogResult<()>> {
        self.inner.seal_floor(db)
    }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        match self.fault(LogCall::Seal) { Some(error) => ready(Err(error)), None => self.inner.seal(db, expected, next) }
    }

    fn reseal(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        match self.fault(LogCall::Reseal) { Some(error) => ready(Err(error)), None => self.inner.reseal(db) }
    }

    fn limits(&self) -> Option<LogLimits> {
        self.inner.limits()
    }

    fn needs_reseal(&self, segment: SegmentId) -> bool {
        self.inner.needs_reseal(segment)
    }

    fn oldest_epoch_held(&self, segment: SegmentId) -> Option<u32> {
        self.inner.oldest_epoch_held(segment)
    }

    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        match self.fault(LogCall::Append) { Some(error) => ready(Err(error)), None => self.inner.append(segment, at, records) }
    }

    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> {
        match self.fault(LogCall::Query) { Some(error) => ready(Err(error)), None => self.inner.query(segment) }
    }

    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>> {
        match self.fault(LogCall::Fresh) { Some(error) => ready(Err(error)), None => self.inner.fresh(db) }
    }

    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> {
        match self.fault(LogCall::Genesis) { Some(error) => ready(Err(error)), None => self.inner.genesis(segment, members) }
    }

    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> {
        match self.fault(LogCall::Predecessor) { Some(error) => ready(Err(error)), None => self.inner.predecessor(segment) }
    }

    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>> {
        match self.fault(LogCall::Read) { Some(error) => ready(Err(error)), None => self.inner.read(segment, from, max) }
    }

    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>> {
        match self.fault(LogCall::Fence) { Some(error) => ready(Err(error)), None => self.inner.fence(segment) }
    }

    fn trim<'a>(&'a self, segment: &'a SegmentRef, through: Lsn) -> BoxFuture<'a, LogResult<()>> {
        match self.fault(LogCall::Trim) { Some(error) => ready(Err(error)), None => self.inner.trim(segment, through) }
    }

    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>> {
        match self.fault(LogCall::DropSegment) { Some(error) => ready(Err(error)), None => self.inner.drop_segment(segment) }
    }
}

#[cfg(test)]
mod tests {
    use super::{super::{LossEvidence, leaf_digest}, *};

    fn db() -> DbId { DbId(uuid::Uuid::from_u128(7)) }

    const ONE: WriterKey = WriterKey([1; 32]);
    const TWO: WriterKey = WriterKey([2; 32]);

    fn record(bytes: &'static [u8]) -> Vec<Record> { vec![Record::plain(Bytes::from_static(bytes))] }

    async fn awake(log: &MemoryLog, key: WriterKey) -> (MemoryLogHandle, SegmentRef, HeadVersion) {
        let handle = log.as_writer(key);
        let born = handle.create(db(), Bytes::from_static(b"empty")).await.unwrap();
        let won = handle.seal(db(), born.version, Next::Hot { writer: key }).await.unwrap();
        (handle, won.head.segment().expect("a wake installs a Hot head"), won.version)
    }

    fn cold(through: u64, chain: Digest32) -> Next {
        reroot(through, chain, Vec::new())
    }

    fn reroot(through: u64, chain: Digest32, leaves: Vec<Digest32>) -> Next {
        Next::Cold { root: Bytes::from_static(b"r"), through: Lsn(through), chain, leaves, last_masking: Lsn(0) }
    }

    /// Database 99's history of five records, the third masking, parked at 5: the `chain` and `basis` another database
    /// adopts it with.
    async fn parked_history(log: &MemoryLog) -> (Digest32, RootBasis) {
        let handle = log.as_writer(TWO);
        let parked = DbId(uuid::Uuid::from_u128(99));
        let born = handle.create(parked, Bytes::from_static(b"empty")).await.unwrap();
        let won = handle.seal(parked, born.version, Next::Hot { writer: TWO }).await.unwrap();
        let segment = won.head.segment().unwrap();
        let records = [b"1", b"2", b"3", b"4", b"5"].iter().enumerate()
            .map(|(at, bytes)| if at == 2 { Record::masking(Bytes::from_static(*bytes)) } else { Record::plain(Bytes::from_static(*bytes)) })
            .collect::<Vec<_>>();
        handle.append(&segment, Lsn(1), records.clone()).await.unwrap();
        let chain = chain_of(&segment, &records);
        let Head::Cold { basis, .. } = handle.seal(parked, won.version, cold(5, chain)).await.unwrap().head else {
            panic!("parked")
        };
        (chain, basis)
    }

    /// The chain digest of `segment` after `records`, its records from its base.
    fn chain_of(segment: &SegmentRef, records: &[Record]) -> Digest32 {
        records.iter().fold(chain_base(segment.id), |chain, record| chain_step(&chain, record))
    }

    #[tokio::test]
    async fn a_known_stale_seal_keeps_the_current_segment_appendable() {
        let log = MemoryLog::default();
        let writer = log.as_writer(ONE);
        let born = writer.create(db(), Bytes::from_static(b"empty")).await.unwrap();
        let current = writer.seal(db(), born.version, Next::Hot { writer: ONE }).await.unwrap();
        let segment = current.head.segment().unwrap();

        assert_eq!(writer.seal(db(), born.version, cold(0, EMPTY_CHAIN)).await, Err(LogError::Moved { current: Box::new(current.clone()) }));
        assert_eq!(writer.append(&segment, Lsn(1), record(b"write")).await.map(|appended| appended.end), Ok(Lsn(1)));
    }

    #[tokio::test]
    async fn the_hot_head_carries_a_genesis_whose_digest_is_its_segment_and_whose_writer_is_its_writer() {
        let log = MemoryLog::default();
        let (_, segment, _) = awake(&log, ONE).await;
        let head = log.as_writer(ONE).head(db()).await.unwrap().head;
        let Head::Hot { segment: id, writer, genesis } = head else { panic!("awake") };
        assert_eq!((id, writer), (genesis.id(), WriterKey(genesis.writer)));
        assert_eq!(segment.id, id);
        assert_eq!(genesis.format, LOG_FORMAT);
        assert_eq!(genesis.members.len(), 3);
    }

    #[tokio::test]
    async fn a_park_naming_less_than_the_adopted_tail_is_refused_with_the_recovered_end() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        log.accept_on_minority(segment.id, Record::masking(Bytes::from_static(b"b")));
        let query = writer.query(&segment).await.unwrap();
        assert_eq!((query.target, query.commit, query.last_masking), (Lsn(2), Lsn(1), Lsn(2)));
        assert!(!query.answers_at(Lsn(2)), "the target is not committed");
        let chain = chain_of(&segment, &[record(b"a")[0].clone(), Record::masking(Bytes::from_static(b"b"))]);
        assert_eq!(writer.seal(db(), version, cold(1, chain)).await, Err(LogError::TailBeyondRoot { end: Lsn(2) }));
        let parked = writer.seal(db(), version, cold(2, chain)).await.unwrap();
        let Head::Cold { root, through, chain: parked_chain, basis, last_masking } = parked.head.clone() else {
            panic!("a park from Hot records the segment it sealed")
        };
        assert_eq!((root, through, parked_chain, last_masking), (Bytes::from_static(b"r"), Lsn(2), chain, Lsn(2)),
            "the register keeps the larger of the given and the recovered last masking");
        assert!(matches!(&basis, RootBasis::Segment { segment: sealed, end: Lsn(2), .. } if *sealed == segment.id));
        assert_eq!(parked.head.check_basis(writer.verifier()), Ok(()), "a quorum certificate of the recovered end");

        let other = DbId(uuid::Uuid::from_u128(8));
        assert_eq!(writer.adopt(other, Bytes::from_static(b"r"), Lsn(1), chain, basis.clone(), Lsn(0), parked.version).await,
            Err(LogError::InvalidFence), "an adopt whose end is not the certificate's is refused");
        assert_eq!(writer.adopt(other, Bytes::from_static(b"r"), Lsn(2), chain, RootBasis::Empty, Lsn(0), parked.version).await,
            Err(LogError::InvalidBasis), "an adopt stripped of its basis is refused");
        let adopted = writer.adopt(other, Bytes::from_static(b"r"), Lsn(2), chain, basis, Lsn(2), parked.version).await.unwrap();
        assert_eq!(adopted.version, HeadVersion(parked.version.0 + 1), "an adopt continues the versions it names");
    }

    #[tokio::test]
    async fn a_park_from_hot_names_exactly_the_recovered_end_and_a_cold_reroot_passes_it() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        let chain = chain_of(&segment, &record(b"a"));
        assert_eq!(writer.seal(db(), version, cold(2, chain)).await, Err(LogError::RootBeyondTail { end: Lsn(1) }));
        let parked = writer.seal(db(), version, cold(1, chain)).await.unwrap();

        assert_eq!(writer.seal(db(), parked.version, cold(0, chain)).await, Err(LogError::StaleRoot { through: Lsn(1) }));
        assert_eq!(writer.seal(db(), parked.version, cold(1, chain)).await, Err(LogError::StaleRoot { through: Lsn(1) }),
            "two roots never claim one position");
        let leaves = vec![leaf_digest(&record(b"restored")[0])];
        let extended = chain_step(&chain, &record(b"restored")[0]);
        assert_eq!(writer.seal(db(), parked.version, cold(2, extended)).await, Err(LogError::InvalidBasis),
            "a re-root names the leaves it folds");
        let restored = writer.seal(db(), parked.version, reroot(2, extended, leaves.clone())).await.unwrap();
        assert_eq!(restored.head.recorded(), Lsn(2), "a cold restore folds one record");
        let Head::Cold { basis: RootBasis::Reroot { prev }, chain: restored_chain, .. } = &restored.head else {
            panic!("a cold re-root's basis is the parked root with the leaves it folded: {:?}", restored.head)
        };
        assert_eq!((*restored_chain, prev.through, prev.chain, &prev.leaves), (extended, Lsn(1), chain, &leaves));
        assert_eq!(restored.head.check_basis(writer.verifier()), Ok(()));
    }

    #[tokio::test]
    async fn a_park_whose_chain_is_not_the_recovered_one_is_refused_with_it() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        let chain = chain_of(&segment, &record(b"a"));
        assert_eq!(writer.seal(db(), version, cold(1, chain_base(segment.id))).await, Err(LogError::ChainMismatch { chain }));
        assert!(matches!(writer.head(db()).await.unwrap().head, Head::Hot { .. }), "nothing was sealed");
    }

    #[tokio::test]
    async fn a_seal_over_a_fence_certificate_short_of_a_quorum_is_refused() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        log.short_fence(segment.id, 1);
        let certificate = writer.fence(&segment).await.unwrap();
        assert!(certificate.admits(&segment, Lsn(1), &chain_of(&segment, &record(b"a")), false, writer.verifier()).is_err());
        assert_eq!(writer.seal(db(), version, cold(1, chain_of(&segment, &record(b"a")))).await, Err(LogError::InvalidFence));
        assert!(matches!(writer.head(db()).await.unwrap().head, Head::Hot { .. }), "nothing was sealed");
    }

    #[tokio::test]
    async fn adopt_is_create_only_and_keeps_the_last_masking_within_through() {
        let log = MemoryLog::default();
        let handle = log.as_writer(ONE);
        let (chain, basis) = parked_history(&log).await;
        let adopted = handle.adopt(db(), Bytes::from_static(b"r"), Lsn(5), chain, basis.clone(), Lsn(9), HeadVersion(4)).await.unwrap();
        assert_eq!(adopted.version, HeadVersion(5));
        assert_eq!(adopted.head, Head::Cold {
            root: Bytes::from_static(b"r"), through: Lsn(5), chain, basis: basis.clone(), last_masking: Lsn(5),
        });
        assert_eq!(handle.adopt(db(), Bytes::from_static(b"r"), Lsn(5), chain, basis, Lsn(3), HeadVersion(0)).await, Err(LogError::Exists));
        assert_eq!(handle.create(db(), Bytes::from_static(b"r")).await, Err(LogError::Exists));
    }

    #[tokio::test]
    async fn a_wake_from_cold_takes_the_parked_last_masking_as_its_masking_base() {
        let log = MemoryLog::default();
        let handle = log.as_writer(ONE);
        let (chain, basis) = parked_history(&log).await;
        let adopted = handle.adopt(db(), Bytes::from_static(b"r"), Lsn(5), chain, basis.clone(), Lsn(3), HeadVersion(0)).await.unwrap();
        let woken = handle.seal(db(), adopted.version, Next::Hot { writer: ONE }).await.unwrap();
        let genesis = woken.head.segment().unwrap().genesis;
        assert_eq!((genesis.base, genesis.masking_base), (Lsn(6), Lsn(3)));
        assert_eq!(genesis.predecessor, Predecessor::Root { digest: root_digest(b"r"), through: Lsn(5), chain, basis },
            "the chain and the basis run on through the wake");
    }

    #[tokio::test]
    async fn a_successor_genesis_names_the_segment_it_continues_with_its_members() {
        let log = MemoryLog::default();
        let (writer, first, version) = awake(&log, ONE).await;
        assert_eq!(writer.predecessor(&first).await, Ok(None), "the first segment continues a root");
        writer.append(&first, Lsn(1), record(b"a")).await.unwrap();

        let resealed = writer.seal(db(), version, Next::Hot { writer: ONE }).await.unwrap();
        let second = resealed.head.segment().unwrap();
        let Predecessor::Segment { id, end, members, chain, seal: Some(seal), .. } = &second.genesis.predecessor else {
            panic!("a reseal continues the fenced segment")
        };
        assert_eq!((*id, *end, members), (first.id, Lsn(1), &first.genesis.members));
        assert_eq!(*chain, chain_step(&chain_base(first.id), &record(b"a")[0]), "the chain digest at the recovered end");
        assert_eq!(seal.last, Lsn(1));
        assert!(crate::log::continues(&first, &second.genesis.predecessor, writer.verifier()),
            "the first writer signed the recovered end");
        assert_eq!(writer.predecessor(&second).await, Ok(Some(first.clone())));
        assert_eq!(writer.genesis(first.id, first.members()).await, Ok(first));
    }

    #[tokio::test]
    async fn an_append_reports_each_acking_keepers_clock_and_their_extremes() {
        let log = MemoryLog::default();
        let (writer, segment, _) = awake(&log, ONE).await;
        log.set_time(1_000);
        log.skew(segment.members()[1].keeper, -300);
        let appended = writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        assert_eq!((appended.end, appended.witnessed.lo, appended.witnessed.hi), (Lsn(1), 700, 1_000));
        assert_eq!(appended.witnessed.acks.len(), 3);
    }

    #[tokio::test]
    async fn an_expired_segment_refuses_its_writers_first_append_and_asks_for_a_reseal() {
        let log = MemoryLog::default();
        let (writer, segment, _) = awake(&log, ONE).await;
        log.expire(segment.id);
        assert_eq!(writer.append(&segment, segment.genesis.base, record(b"a")).await.map(|appended| appended.end), Err(LogError::Expired));
        assert!(writer.needs_reseal(segment.id));
        let resealed = writer.reseal(db()).await.unwrap();
        let fresh = resealed.head.segment().unwrap();
        assert_eq!(fresh.genesis.base, segment.genesis.base, "the tombstone accepted nothing");
        assert_eq!(writer.append(&fresh, fresh.genesis.base, record(b"a")).await.map(|appended| appended.end), Ok(fresh.genesis.base));
    }

    #[tokio::test]
    async fn a_seal_to_hot_names_only_the_sealers_own_key() {
        let log = MemoryLog::default();
        let (writer, _, version) = awake(&log, ONE).await;
        assert_eq!(writer.seal(db(), version, Next::Hot { writer: TWO }).await, Err(LogError::NotWriter));
    }

    #[tokio::test]
    async fn a_planned_move_is_the_old_writer_fencing_then_the_new_writer_sealing_at_once() {
        let log = MemoryLog::default();
        let (old, segment, version) = awake(&log, ONE).await;
        old.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        let new = log.as_writer(TWO);
        assert_eq!(new.fence(&segment).await, Err(LogError::NotSilent { remaining_ms: 1 }));

        assert_eq!(old.fence(&segment).await.unwrap().end().map(|(end, _)| end), Some(Lsn(1)));
        let moved = new.seal(db(), version, Next::Hot { writer: TWO }).await.unwrap();
        let Head::Hot { writer, genesis, .. } = moved.head else { panic!("a move installs a Hot head") };
        assert_eq!((writer, genesis.base), (TWO, Lsn(2)));
    }

    #[tokio::test]
    async fn only_the_writer_appends_and_only_until_the_segment_is_fenced() {
        let log = MemoryLog::default();
        let (writer, segment, _) = awake(&log, ONE).await;
        let other = log.as_writer(TWO);
        assert_eq!(other.append(&segment, Lsn(1), record(b"a")).await, Err(LogError::NotWriter));
        assert_eq!(writer.append(&segment, Lsn(2), record(b"a")).await, Err(LogError::Gap { accepted: Lsn(0) }));
        assert_eq!(writer.fence(&segment).await.unwrap().end(), Some((Lsn(0), chain_base(segment.id))));
        assert_eq!(writer.append(&segment, Lsn(1), record(b"a")).await, Err(LogError::Fenced));
        assert!(writer.query(&segment).await.unwrap().fenced);
    }

    #[tokio::test]
    async fn another_node_fences_or_seals_a_live_writer_only_after_its_silence() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        let other = log.as_writer(TWO);
        assert_eq!(other.fence(&segment).await, Err(LogError::NotSilent { remaining_ms: 1 }));
        assert!(other.seal(db(), version, Next::Hot { writer: TWO }).await.is_err());
        assert!(!writer.query(&segment).await.unwrap().fenced);
        log.silence(ONE);
        let failed_over = other.seal(db(), version, Next::Hot { writer: TWO }).await.unwrap();
        assert!(matches!(failed_over.head, Head::Hot { writer: TWO, .. }));
        assert!(writer.query(&segment).await.unwrap().fenced);
    }

    #[tokio::test]
    async fn a_declared_loss_needs_evidence_naming_two_members_and_seals_without_a_quorum_fence() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        log.lose_quorum(segment.id);
        let end = |lost, evidence| Next::End { root: None, successor: None, lost, evidence };
        let naming = |members: &[Member]| Some(LossEvidence {
            keepers: members.iter().map(|member| member.keeper).collect(),
            statement: Bytes::from_static(b"ticket"),
        });

        assert_eq!(writer.seal(db(), version, end(true, None)).await, Err(LogError::UnprovenLoss));
        assert_eq!(writer.seal(db(), version, end(false, naming(segment.members()))).await, Err(LogError::UnprovenLoss));
        assert_eq!(writer.seal(db(), version, end(true, naming(&segment.members()[..1]))).await, Err(LogError::UnprovenLoss));
        assert_eq!(writer.seal(db(), version, end(false, None)).await, Err(LogError::Unavailable),
            "every other seal fences a quorum or refuses");

        let lost = writer.seal(db(), version, end(true, naming(&segment.members()[..2]))).await.unwrap();
        let Head::End { end, root: None, chain, basis: RootBasis::Lost { certificate, .. }, successor: None, lost: true, last_masking } =
            lost.head.clone() else { panic!("a declared loss ends the history") };
        assert_eq!((end, chain, last_masking), (Lsn(0), chain_base(segment.id), Lsn(0)),
            "a declared loss records the segment's base − 1 and its base chain");
        assert_eq!(certificate.replies.len(), 1, "the one member that still answers signed it");
        assert_eq!(lost.head.check_basis(writer.verifier()), Ok(()), "a minority certificate admits only a loss");
    }

    #[tokio::test]
    async fn a_declared_loss_whose_fence_reaches_a_quorum_is_refused_and_a_plain_end_records_the_recovered_end() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        let evidence = LossEvidence {
            keepers: segment.members()[..2].iter().map(|member| member.keeper).collect(),
            statement: Bytes::from_static(b"ticket"),
        };
        assert_eq!(writer.seal(db(), version, Next::End { root: None, successor: None, lost: true, evidence: Some(evidence) }).await,
            Err(LogError::NotLost), "a quorum answered, so nothing was lost");
        assert!(matches!(writer.head(db()).await.unwrap().head, Head::Hot { .. }), "nothing was written");
        let ended = writer.seal(db(), version, Next::End { root: None, successor: None, lost: false, evidence: None }).await.unwrap();
        assert!(matches!(&ended.head, Head::End { end: Lsn(1), lost: false, basis: RootBasis::Segment { .. }, .. }),
            "the recovered end, under a quorum certificate: {:?}", ended.head);
        assert_eq!(ended.head.check_basis(writer.verifier()), Ok(()));
    }

    #[tokio::test]
    async fn a_loss_is_declared_of_a_hot_head_only() {
        let log = MemoryLog::default();
        let handle = log.as_writer(ONE);
        let born = handle.create(db(), Bytes::from_static(b"empty")).await.unwrap();
        let evidence = LossEvidence { keepers: vec![KeeperId(1), KeeperId(2)], statement: Bytes::from_static(b"ticket") };
        assert_eq!(handle.seal(db(), born.version, Next::End { root: None, successor: None, lost: true, evidence: Some(evidence) }).await,
            Err(LogError::UnprovenLoss));
    }

    #[tokio::test]
    async fn an_end_from_cold_without_a_root_records_the_parked_root() {
        let log = MemoryLog::default();
        let handle = log.as_writer(ONE);
        let (chain, basis) = parked_history(&log).await;
        let adopted = handle.adopt(db(), Bytes::from_static(b"r"), Lsn(5), chain, basis.clone(), Lsn(0), HeadVersion(0)).await.unwrap();
        let ended = handle.seal(db(), adopted.version, Next::End { root: None, successor: None, lost: false, evidence: None }).await.unwrap();
        assert_eq!(ended.head, Head::End {
            end: Lsn(5), root: Some(Bytes::from_static(b"r")), chain, basis, successor: None, lost: false,
            last_masking: Lsn(0),
        });
        assert_eq!(handle.seal(db(), ended.version, cold(6, chain)).await, Err(LogError::Ended));
    }

    #[tokio::test]
    async fn a_writer_reseals_its_own_degraded_segment_onto_fresh_members() {
        let log = MemoryLog::default();
        let (writer, segment, _) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        assert!(!writer.needs_reseal(segment.id));
        log.lose_member(segment.id);
        assert!(writer.needs_reseal(segment.id));
        assert_eq!(log.as_writer(TWO).reseal(db()).await, Err(LogError::NotWriter));

        let resealed = writer.reseal(db()).await.unwrap().head.segment().unwrap();
        assert_eq!((resealed.genesis.base, resealed.genesis.writer), (Lsn(2), ONE.0));
        assert!(resealed.members().iter().all(|member| !segment.members().contains(member)));
    }

    #[tokio::test]
    async fn a_fresh_read_answers_on_a_committed_unfenced_query_or_settles_on_a_parked_head() {
        let log = MemoryLog::default();
        let (writer, segment, version) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        let Ok(Fresh::Hot { query, .. }) = writer.fresh(db()).await else { panic!("awake and committed") };
        assert_eq!(query.target, Lsn(1));

        log.accept_on_minority(segment.id, Record::plain(Bytes::from_static(b"b")));
        assert_eq!(writer.fresh(db()).await, Err(LogError::Unavailable), "a target that is not committed is re-queried");

        let both = [record(b"a")[0].clone(), Record::plain(Bytes::from_static(b"b"))];
        writer.seal(db(), version, cold(2, chain_of(&segment, &both))).await.unwrap();
        assert!(matches!(writer.fresh(db()).await, Ok(Fresh::Settled(Versioned { head: Head::Cold { .. }, .. }))));
    }

    #[tokio::test]
    async fn a_trim_is_the_writers_and_a_read_below_it_is_refused() {
        let log = MemoryLog::default();
        let (writer, segment, _) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"a")).await.unwrap();
        writer.append(&segment, Lsn(2), record(b"b")).await.unwrap();
        assert_eq!(log.as_writer(TWO).trim(&segment, Lsn(1)).await, Err(LogError::NotWriter));
        writer.trim(&segment, Lsn(1)).await.unwrap();
        assert_eq!(writer.read(&segment, Lsn(1), 10).await, Err(LogError::Trimmed { floor: Lsn(2) }));
        let page = writer.read(&segment, Lsn(2), 10).await.unwrap();
        assert_eq!((page.records.len(), page.committed, page.sealed), (1, Lsn(2), false));
    }

    #[tokio::test]
    async fn a_segment_is_dropped_only_once_no_chain_from_the_head_reaches_it_before_a_root() {
        let log = MemoryLog::default();
        let (writer, first, version) = awake(&log, ONE).await;
        writer.append(&first, Lsn(1), record(b"a")).await.unwrap();
        assert_eq!(writer.drop_segment(&first).await, Err(LogError::Needed { through: Lsn(0) }), "the head names it");
        let moved = writer.seal(db(), version, Next::Hot { writer: ONE }).await.unwrap();
        assert_eq!(writer.drop_segment(&first).await, Err(LogError::Needed { through: Lsn(1) }), "the new segment continues it");
        assert!(writer.query(&first).await.is_ok());
        let second = moved.head.segment().unwrap();
        writer.seal(db(), moved.version, cold(1, chain_base(second.id))).await.unwrap();
        writer.drop_segment(&first).await.unwrap();
        assert_eq!(writer.query(&first).await, Err(LogError::NotFound));
        writer.drop_segment(&first).await.unwrap();
    }

    #[tokio::test]
    async fn a_read_of_a_forgotten_days_record_is_punctured_and_the_days_it_read_are_recorded() {
        let log = MemoryLog::default();
        let (writer, segment, _) = awake(&log, ONE).await;
        writer.append(&segment, Lsn(1), record(b"day zero")).await.unwrap();
        log.set_time(super::super::DAY_MICROS + 1);
        writer.append(&segment, Lsn(2), record(b"day one")).await.unwrap();
        assert_eq!(writer.oldest_epoch_held(segment.id), Some(0));

        log.forget_epoch(0);
        assert_eq!(writer.read(&segment, Lsn(1), 10).await, Err(LogError::Punctured));
        assert_eq!(writer.read(&segment, Lsn(2), 10).await.map(|page| page.records.len()), Ok(1), "day one is still sealed under a live key");
        assert_eq!(log.take_days_read(), (BTreeSet::from([0, 1]), BTreeSet::from([0])));
    }

    #[tokio::test]
    async fn an_injected_fault_answers_the_next_call_of_its_kind_once() {
        let log = MemoryLog::default();
        let (handle, segment, _) = awake(&log, ONE).await;
        let faulted = FaultLog::new(Arc::new(handle));
        faulted.inject(LogCall::Append, LogError::Fenced);
        assert_eq!(faulted.query(&segment).await.map(|query| query.commit), Ok(Lsn(0)), "another kind of call passes through");
        assert_eq!(faulted.append(&segment, Lsn(1), record(b"a")).await, Err(LogError::Fenced));
        assert_eq!(faulted.append(&segment, Lsn(1), record(b"a")).await.map(|appended| appended.end), Ok(Lsn(1)),
            "the fault answers once");
    }
}
