//! An in-process [`Log`] for RTDB tests, with Logkeeper's §0 semantics: one register per database, one record list per
//! segment sealed under the segment's own key `K_S`, one checkpoint kind, and hooks for a record accepted by one keeper
//! only, which a fence adopts into the recovered end, for a writer's silence, for a lost member, and for a segment that
//! only a minority of its members can still reach.
//!
//! Logkeeper's own client over its in-process keepers ([`super::logkeeper`]) is what the e2e cell runs; this log is the
//! lighter double unit tests use.
//! It chains each segment over the records as RTDB hands them and keeps their ciphertext under `K_S`: the chain formula
//! is Logkeeper's, while what RTDB relies on here is that a dropped segment's key is gone and its records with it.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;

use logkeeper_contract::next::log::identity::TestIdentities;

use super::{
    Appended, BoxFuture, CellId, Checkpoint, D_SEG, DbId, DbRef, Digest32, DurablePoint, EMPTY_CHAIN, FenceCertificate,
    Fresh, Head, HeadVersion, IdentityVerifier, Key32, KeeperId, LOG_FORMAT, MAX_SEGMENT_RECORDS, Log, LogError, LogLimits, LogResult, Lsn,
    Member, Next, NoRoots, NodeId, Page, PoolId, Predecessor, Query, Record, RootBasis, RootFetch, SegmentGenesis, SegmentId,
    SegmentRef, SignedFenced, SignedWitness, Signer, TimeWitness, Versioned, Witnessed, WriterKey, chain_base, chain_step, check_drop, logkeeper,
    open_record_payload, roll_due, root_digest, seal_record_payload,
};

/// A record as the keepers hold it: its payload sealed under `K_S`, and its masking bit in the clear.
struct Sealed {
    bytes: Vec<u8>,
    masking: bool,
}

struct Segment {
    genesis: SegmentGenesis,
    /// The writer's segment key, whose public half is `genesis.segment_key`: it signs batch and checkpoint seals.
    signer: Signer,
    /// Committed records, from `genesis.base`, and the chain digest after each.
    records: Vec<Sealed>,
    chains: Vec<Digest32>,
    /// The end of every committed append: the positions a checkpoint may be taken at.
    batch_ends: BTreeSet<u64>,
    /// Records above `records` accepted by one keeper only: `query` counts them in `target`, a fence adopts them.
    minority: Vec<Record>,
    fenced: bool,
    /// A member was lost: the writer must self-seal.
    degraded: bool,
    /// Only a minority of the members answers: a fence refuses, and only a declared loss passes it.
    minority_only: bool,
    /// The keepers expired it with nothing appended: a tombstone, fenced, whose writer's appends are refused `Expired`.
    expired: bool,
    /// How many members sign a fence reply: all three, or fewer for a test of a certificate short of a quorum.
    fence_replies: usize,
    /// The keepers' wall time in microseconds when the segment was prepared, which its `D_seg` roll counts from.
    opened: i64,
}

impl Segment {
    fn base(&self) -> u64 { self.genesis.base.0 }

    fn end(&self) -> u64 { self.base() + self.records.len() as u64 - 1 }

    /// The chain digest at `position`, a committed position or the segment's floor.
    fn chain_at(&self, position: u64) -> Option<Digest32> {
        if position + 1 == self.base() {
            return Some(chain_base(self.genesis.id()));
        }
        self.chains.get(usize::try_from(position.checked_sub(self.base())?).ok()?).copied()
    }

    /// The chain digest at `end`.
    fn chain(&self) -> Digest32 {
        self.chains.last().copied().unwrap_or_else(|| chain_base(self.genesis.id()))
    }

    /// The writer's seal of the batch ending at `end`, which a successor's genesis names; `None` while it holds nothing.
    fn seal(&self) -> Option<super::BatchSeal> {
        (!self.records.is_empty()).then(|| {
            let end = Lsn(self.end());
            super::BatchSeal::sign_batch(&self.signer, self.genesis.id(), end, self.chain(), end)
        })
    }

    /// The last masking position at or below `through`, or the genesis's `masking_base`.
    fn last_masking(&self, through: u64) -> u64 {
        self.records.iter().enumerate().rev()
            .find(|(offset, record)| record.masking && self.base() + *offset as u64 <= through)
            .map_or(self.genesis.masking_base.0, |(offset, _)| self.base() + offset as u64)
    }

    /// Seals and commits `records` under `key`, as one batch.
    fn commit(&mut self, key: &Key32, records: Vec<Record>) -> LogResult<()> {
        for record in records {
            let position = Lsn(self.base() + self.records.len() as u64);
            let bytes = seal_record_payload(key, self.genesis.id(), position, record.masking, &record.bytes)
                .map_err(|_| LogError::Unavailable)?;
            let sealed = Record::sealed(bytes.clone()).ok_or(LogError::Corrupted)?;
            self.chains.push(chain_step(&self.chain(), &sealed));
            self.records.push(Sealed { bytes, masking: record.masking });
        }
        if !self.records.is_empty() {
            self.batch_ends.insert(self.end());
        }
        Ok(())
    }

    fn fence(&mut self, key: &Key32, identities: &TestIdentities, at_ms: u64) -> LogResult<FenceCertificate> {
        if self.minority_only {
            return Err(LogError::Unavailable);
        }
        self.fenced = true;
        let adopted = std::mem::take(&mut self.minority);
        if !adopted.is_empty() {
            self.commit(key, adopted)?;
        }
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

    /// Whether `certificate` is a quorum of this segment's members recovering `end` with `chain`.
    fn admits(&self, certificate: &FenceCertificate, verifier: &dyn IdentityVerifier) -> LogResult<()> {
        certificate
            .admits_for(self.genesis.id(), self.genesis.predecessor_end(), &self.genesis.members, Lsn(self.end()), &self.chain(), false, verifier)
            .map_err(logkeeper::error)
    }
}

#[derive(Default)]
struct State {
    heads: HashMap<DbId, Versioned>,
    segments: HashMap<SegmentId, Segment>,
    /// Each segment's `K_S`; `None` once its drop deleted it.
    keys: HashMap<SegmentId, Option<Key32>>,
    nonce: u128,
    /// Writers the keepers have not heard from for `q`: any caller may fence their segments.
    silent: HashSet<WriterKey>,
    /// The keepers' wall clock in microseconds, and each skewed keeper's offset from it.
    now: i64,
    skew: HashMap<KeeperId, i64>,
    limits: Option<LogLimits>,
    /// Appends each writer may still commit before the keepers stop answering it, for a test that kills a writer
    /// between two of its appends.
    append_budget: HashMap<WriterKey, usize>,
    /// What a checkpoint's root is fetched through, as Logkeeper's log client fetches it; without one, every check of a
    /// checkpoint fails closed with `RootUnavailable`, as the client's does.
    roots: Option<Arc<dyn RootFetch>>,
}

impl State {
    /// What every checkpoint this log checks has its root fetched through.
    fn roots(&self) -> Arc<dyn RootFetch> {
        self.roots.clone().unwrap_or_else(|| Arc::new(NoRoots))
    }

    fn segment(&self, segment: &SegmentRef) -> LogResult<&Segment> {
        self.segments.get(&segment.id).ok_or(LogError::NotFound)
    }

    fn key(&self, segment: SegmentId) -> LogResult<Key32> {
        match self.keys.get(&segment) {
            Some(Some(key)) => Ok(key.clone()),
            Some(None) => Err(LogError::Punctured),
            None => Err(LogError::NotFound),
        }
    }

    /// The writer may fence at any time, and anyone may fence a fenced segment; anyone else only after the writer's
    /// silence.
    fn may_fence(&self, segment: SegmentId, caller: WriterKey) -> LogResult<()> {
        let segment = self.segments.get(&segment).ok_or(LogError::NotFound)?;
        let writer = WriterKey(segment.genesis.writer);
        if writer == caller || segment.fenced || self.silent.contains(&writer) {
            Ok(())
        } else {
            Err(LogError::NotSilent { remaining_ms: 1 })
        }
    }

    fn fence(&mut self, segment: SegmentId, identities: &TestIdentities) -> LogResult<FenceCertificate> {
        let at_ms = u64::try_from(self.now / 1000).unwrap_or(0);
        let key = self.key(segment)?;
        self.segments.get_mut(&segment).ok_or(LogError::NotFound)?.fence(&key, identities, at_ms)
    }

    /// A new segment whose genesis `genesis` builds from its nonce, members and segment key, with a fresh `K_S`.
    fn prepare(&mut self, genesis: impl FnOnce(u128, Vec<Member>, [u8; 32]) -> SegmentGenesis) -> LogResult<SegmentRef> {
        self.nonce += 1;
        let members = (0..3).map(|member| {
            let keeper = KeeperId(self.nonce * 3 + member);
            Member { keeper, zone: format!("zone-{member}") }
        }).collect();
        let mut seed = [0; 32];
        seed[..16].copy_from_slice(&self.nonce.to_be_bytes());
        let signer = Signer::from_seed(&seed);
        let segment = SegmentRef::new(genesis(self.nonce, members, signer.public_key()));
        let key = Key32::random().map_err(|_| LogError::Unavailable)?;
        self.keys.insert(segment.id, Some(key));
        self.segments.insert(segment.id, Segment {
            genesis: segment.genesis.clone(), signer, records: Vec::new(), chains: Vec::new(), batch_ends: BTreeSet::new(),
            minority: Vec::new(), fenced: false, degraded: false, minority_only: false, expired: false, fence_replies: 3,
            opened: self.now,
        });
        Ok(segment)
    }

    /// The durable point of a declared loss of the `Hot` head `genesis` begins, when its declarer names no checkpoint:
    /// the newest checkpoint its chain of geneses names, or else its birth basis (Logkeeper's ruling 5).
    fn birth(&self, genesis: &SegmentGenesis) -> LogResult<DurablePoint> {
        let mut current = genesis.clone();
        loop {
            match &current.predecessor {
                Predecessor::Empty => return Ok(DurablePoint::Empty),
                Predecessor::Checkpoint(checkpoint) => return Ok(DurablePoint::Checkpoint(checkpoint.clone())),
                Predecessor::Segment { checkpoint: Some(checkpoint), .. } => return Ok(DurablePoint::Checkpoint(checkpoint.clone())),
                Predecessor::Root { basis, .. } => return Ok(match basis {
                    RootBasis::Empty => DurablePoint::Empty,
                    RootBasis::Checkpoint(checkpoint) => DurablePoint::Checkpoint(checkpoint.clone()),
                    RootBasis::Fork { parent, cap } => DurablePoint::Fork { parent: parent.clone(), cap: *cap },
                    RootBasis::Reroot { prev, .. } => DurablePoint::Checkpoint(prev.clone()),
                    RootBasis::Lost { durable, .. } => durable.clone(),
                }),
                Predecessor::Segment { id, checkpoint: None, .. } => {
                    current = self.segments.get(id).ok_or(LogError::Corrupted)?.genesis.clone();
                }
            }
        }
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

    /// A second register, empty, whose keepers share this one's identities: it admits a basis this one's keepers
    /// signed, as another register under the same cell CA would.
    pub fn sharing_identities(&self) -> Self {
        Self { state: Arc::default(), identities: Arc::clone(&self.identities) }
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
    /// certificate short of a quorum: a seal over it is refused `InvalidFence`.
    pub fn short_fence(&self, segment: SegmentId, replies: usize) {
        if let Some(segment) = self.state.lock().unwrap().segments.get_mut(&segment) {
            segment.fence_replies = replies;
        }
    }

    /// Two members of `segment` are destroyed: no quorum fence can reach it, so only a declared loss seals past it.
    pub fn lose_quorum(&self, segment: SegmentId) {
        if let Some(segment) = self.state.lock().unwrap().segments.get_mut(&segment) {
            segment.minority_only = true;
        }
    }

    /// Whether `segment`'s `K_S` is still held: its drop deletes it.
    pub fn holds_key(&self, segment: SegmentId) -> bool {
        matches!(self.state.lock().unwrap().keys.get(&segment), Some(Some(_)))
    }

    fn locked<T>(&self, f: impl FnOnce(&mut State) -> LogResult<T>) -> LogResult<T> {
        f(&mut self.state.lock().unwrap())
    }
}

fn ready<'a, T: Send + 'a>(value: T) -> BoxFuture<'a, T> { Box::pin(async move { value }) }

/// The keepers the memory cell's directory lists, each in its own zone: the ones a witness asks. No segment's members
/// are among them, since a segment's keepers are numbered from its nonce, which starts at 1.
const WITNESSES: [(KeeperId, &str); 3] = [(KeeperId(0), "zone-0"), (KeeperId(1), "zone-1"), (KeeperId(2), "zone-2")];

/// The one cell a memory log stands in.
pub fn cell() -> CellId {
    CellId::new("memory").expect("a valid cell name")
}

/// The `DbRef` a memory genesis names: one fixed cell and pool, since a memory log stands for one pool's.
pub fn scoped(db: DbId) -> DbRef {
    DbRef {
        cell: cell(),
        pool: PoolId::new("memory").expect("a valid pool name"),
        db: logkeeper_contract::next::log::DbId(db.0.as_u128()),
    }
}

/// A checkpoint a handover or a declared loss names: of `db`, at or below `end`, its evidence checks and its root is
/// fetched through `roots` ([`Checkpoint::verify`]).
fn handover(checkpoint: &Checkpoint, db: &DbRef, end: u64, verifier: &dyn IdentityVerifier, roots: &dyn RootFetch) -> LogResult<()> {
    if checkpoint.db != *db || checkpoint.through.0 > end {
        return Err(LogError::InvalidBasis);
    }
    checkpoint.verify(verifier, roots).map(|_| ()).map_err(|error| logkeeper::error(error.into()))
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
            let roots = state.roots();
            basis.check(&scoped(db), through, &chain, last_masking, Some(&root), verifier.as_ref(), Some(roots.as_ref()))
                .map_err(logkeeper::error)?;
            let head = Versioned {
                version: HeadVersion(after.0.checked_add(1).ok_or(LogError::Corrupted)?),
                head: Head::Cold { root, through, chain, basis, last_masking },
            };
            state.heads.insert(db, head.clone());
            Ok(head)
        })
    }

    fn sealed(&self, db: DbId, expected: HeadVersion, next: Next) -> LogResult<Versioned> {
        let identities = Arc::clone(&self.log.identities);
        let verifier: &dyn IdentityVerifier = identities.as_ref();
        let scope = scoped(db);
        self.log.locked(|state| {
            let roots = state.roots();
            let roots = roots.as_ref();
            let current = state.heads.get(&db).cloned().ok_or(LogError::NotFound)?;
            if current.version != expected {
                return Err(LogError::Moved { current: Box::new(current) });
            }
            if let Next::Hot { writer, .. } = &next
                && *writer != self.key
            {
                return Err(LogError::NotWriter);
            }
            if let Next::End { lost, evidence, .. } = &next
                && *lost != evidence.is_some()
            {
                return Err(LogError::UnprovenLoss);
            }
            let head = match (current.head.clone(), next) {
                (Head::End { .. }, _) => return Err(LogError::Ended),
                (cold @ Head::Cold { .. }, next) => {
                    cold.check_basis(&scope, verifier, Some(roots))?;
                    let Head::Cold { root, through, chain, basis, last_masking } = cold else { unreachable!("matched Cold") };
                    match next {
                    Next::Hot { writer, checkpoint } => {
                        if checkpoint.is_some() {
                            return Err(LogError::InvalidBasis);
                        }
                        let predecessor = match basis {
                            RootBasis::Checkpoint(checkpoint) => Predecessor::Checkpoint(checkpoint),
                            basis => Predecessor::Root { digest: root_digest(&root), through, chain, basis },
                        };
                        let node = self.node();
                        let segment = state.prepare(|nonce, members, segment_key| SegmentGenesis {
                            format: LOG_FORMAT, db: scope.clone(), writer: writer.0, writer_node: node, segment_key,
                            base: Lsn(through.0 + 1), predecessor, members, masking_base: last_masking, nonce,
                        })?;
                        Head::hot(segment.genesis)
                    }
                    Next::Cold { root: next_root, through: next_through, chain: next_chain, leaves, last_masking: next_masking } => {
                        let basis = RootBasis::fold(through, chain, &basis, next_through, next_chain, leaves).map_err(logkeeper::error)?;
                        Head::Cold { root: next_root, through: next_through, chain: next_chain, basis, last_masking: next_masking }
                    }
                    Next::End { lost: true, .. } => return Err(LogError::UnprovenLoss),
                    Next::End { root: next_root, successor, .. } => Head::End {
                        end: through, root: Some(next_root.unwrap_or(root)), chain, basis, successor, lost: false, last_masking,
                    },
                    }
                }
                (Head::Hot { segment, genesis, .. }, next) => {
                    state.may_fence(segment, self.key)?;
                    let sealed = SegmentRef::new(genesis.clone());
                    let certificate = match (state.fence(segment, &identities), &next) {
                        // A quorum answered, so nothing was lost: the segment stays fenced and nothing is written.
                        (Ok(_), Next::End { lost: true, .. }) => return Err(LogError::NotLost),
                        (Ok(certificate), _) => certificate,
                        (Err(LogError::Unavailable), Next::End { lost: true, evidence: Some(evidence), durable, root, successor }) => {
                            if !evidence.covers(&genesis.members) {
                                return Err(LogError::UnprovenLoss);
                            }
                            let durable = match durable {
                                Some(checkpoint) => {
                                    handover(checkpoint, &scope, u64::MAX, verifier, roots)?;
                                    DurablePoint::Checkpoint(Box::new(checkpoint.clone()))
                                }
                                None => state.birth(&genesis)?,
                            };
                            let (end, chain, last_masking) = match &durable {
                                DurablePoint::Empty => (Lsn(0), EMPTY_CHAIN, Lsn(0)),
                                DurablePoint::Fork { parent, cap } => super::fork_child(parent, *cap),
                                DurablePoint::Checkpoint(checkpoint) => (checkpoint.through, checkpoint.chain, checkpoint.last_masking),
                            };
                            let basis = RootBasis::Lost { durable, evidence: evidence.clone() };
                            basis.check(&scope, end, &chain, last_masking, root.as_deref(), verifier, Some(roots))
                                .map_err(logkeeper::error)?;
                            let head = Head::End {
                                end, root: root.clone(), chain, basis, successor: successor.clone(), lost: true, last_masking,
                            };
                            return Ok(self.install(state, db, expected, head));
                        }
                        (Err(error), _) => return Err(error),
                    };
                    let fenced = state.segments.get(&segment).ok_or(LogError::NotFound)?;
                    fenced.admits(&certificate, verifier)?;
                    let (end, chain) = (fenced.end(), fenced.chain());
                    let masking = fenced.last_masking(end);
                    match next {
                        Next::Hot { writer, checkpoint } => {
                            if let Some(checkpoint) = &checkpoint {
                                handover(checkpoint, &scope, end, verifier, roots)?;
                            }
                            let predecessor = Predecessor::Segment {
                                id: segment, base: genesis.base, end: Lsn(end), members: genesis.members.clone(), chain,
                                seal: fenced.seal(), fence: certificate, checkpoint: checkpoint.map(Box::new),
                            };
                            let node = self.node();
                            let next = state.prepare(|nonce, members, segment_key| SegmentGenesis {
                                format: LOG_FORMAT, db: scope.clone(), writer: writer.0, writer_node: node, segment_key,
                                base: Lsn(end + 1), predecessor, members, masking_base: Lsn(masking), nonce,
                            })?;
                            Head::hot(next.genesis)
                        }
                        Next::Cold { root, through, chain: stated, leaves, last_masking } => {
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
                            let last_masking = Lsn(last_masking.0.max(masking).min(end));
                            let checkpoint = Checkpoint::sealed(&sealed, Lsn(end), chain, root_digest(&root), last_masking, certificate);
                            Head::Cold { root, through, chain, basis: RootBasis::Checkpoint(Box::new(checkpoint)), last_masking }
                        }
                        Next::End { root: None, .. } => return Err(LogError::InvalidBasis),
                        Next::End { root: Some(root), successor, .. } => {
                            let last_masking = Lsn(masking);
                            let checkpoint = Checkpoint::sealed(&sealed, Lsn(end), chain, root_digest(&root), last_masking, certificate);
                            Head::End {
                                end: Lsn(end), root: Some(root), chain, basis: RootBasis::Checkpoint(Box::new(checkpoint)), successor,
                                lost: false, last_masking,
                            }
                        }
                    }
                }
            };
            Ok(self.install(state, db, expected, head))
        })
    }

    fn install(&self, state: &mut State, db: DbId, expected: HeadVersion, head: Head) -> Versioned {
        let sealed = Versioned { version: HeadVersion(expected.0 + 1), head };
        let replaced = state.heads.insert(db, sealed.clone());
        assert!(replaced.is_some_and(|replaced| replaced.version.0 + 1 == sealed.version.0),
            "a head's version moves by exactly one per compare-and-set");
        sealed
    }

    fn queried(&self, segment: &SegmentRef) -> LogResult<Query> {
        self.log.locked(|state| {
            let segment = state.segment(segment)?;
            let target = segment.end() + segment.minority.len() as u64;
            let pending = segment.minority.iter().enumerate().rev().find(|(_, record)| record.masking)
                .map(|(offset, _)| segment.end() + 1 + offset as u64);
            Ok(Query {
                fenced: segment.fenced,
                target: Lsn(target),
                commit: Lsn(segment.end()),
                last_masking: Lsn(pending.unwrap_or_else(|| segment.last_masking(segment.end()))),
            })
        })
    }
}

impl Log for MemoryLogHandle {
    fn limits(&self) -> Option<LogLimits> {
        self.log.state.lock().unwrap().limits
    }

    fn db_ref(&self, db: DbId) -> DbRef {
        scoped(db)
    }

    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.log.locked(|state| state.heads.get(&db).cloned().ok_or(LogError::NotFound)))
    }

    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.adopted(db, root, Lsn(0), EMPTY_CHAIN, RootBasis::Empty, Lsn(0), HeadVersion(0)))
    }

    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>
    {
        ready(self.adopted(db, root, through, chain, basis, last_masking, after))
    }

    fn verifier(&self) -> &dyn IdentityVerifier {
        self.log.identities.as_ref()
    }

    fn set_root_fetch(&self, roots: Arc<dyn RootFetch>) {
        self.log.state.lock().unwrap().roots = Some(roots);
    }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        ready(self.sealed(db, expected, next))
    }

    fn reseal(&self, db: DbId, checkpoint: Option<Checkpoint>) -> BoxFuture<'_, LogResult<Versioned>> {
        let head = self.log.locked(|state| state.heads.get(&db).cloned().ok_or(LogError::NotFound));
        ready(head.and_then(|head| match head.head {
            Head::Hot { writer, .. } if writer == self.key => {
                self.sealed(db, head.version, Next::Hot { writer: self.key, checkpoint })
            }
            _ => Err(LogError::NotWriter),
        }))
    }

    fn needs_reseal(&self, segment: SegmentId) -> bool {
        let state = self.log.state.lock().unwrap();
        state.segments.get(&segment).is_some_and(|held| {
            let age = Duration::from_micros(u64::try_from(state.now.saturating_sub(held.opened)).unwrap_or(0));
            held.genesis.writer == self.key.0 && (held.degraded || held.fenced || roll_due(age + super::roll_lead(D_SEG), held.records.len() as u64, D_SEG, MAX_SEGMENT_RECORDS))
        })
    }

    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        ready(self.log.locked(|state| {
            let clock = |keeper: KeeperId| state.now.saturating_add(state.skew.get(&keeper).copied().unwrap_or(0));
            let witness: Vec<(KeeperId, i64)> = segment.genesis.members.iter().map(|member| (member.keeper, clock(member.keeper))).collect();
            match state.append_budget.get_mut(&self.key) {
                Some(0) => return Err(LogError::Unavailable),
                Some(budget) => *budget -= 1,
                None => {}
            }
            let key = state.key(segment.id)?;
            let segment = state.segments.get_mut(&segment.id).ok_or(LogError::NotFound)?;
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
            segment.commit(&key, records)?;
            let end = Lsn(segment.end());
            // Every member acknowledges, so the witnessed interval spans all three clocks.
            let lo = witness.iter().map(|(_, at)| *at).min().unwrap_or_default();
            let hi = witness.iter().map(|(_, at)| *at).max().unwrap_or_default();
            Ok(Appended { end, chain: segment.chain(), witnessed: TimeWitness { lo, hi, acks: witness } })
        }))
    }

    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>> {
        ready(self.queried(segment))
    }

    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>> {
        // A memory segment's commit moves only on an append or a fence, so a query that is not committed now never
        // becomes so by waiting: the deadline is a few re-reads. Each query is taken after the read began.
        let fresh = (0..3).find_map(|_| {
            let head = match self.log.locked(|state| state.heads.get(&db).cloned().ok_or(LogError::NotFound)) {
                Ok(head) => head,
                Err(error) => return Some(Err(error)),
            };
            let Some(segment) = head.head.segment() else { return Some(Ok(Fresh::Settled(head))) };
            match self.queried(&segment) {
                Ok(query) if query.committed() => Some(Ok(Fresh::Hot { head: Box::new(head), segment, query })),
                Ok(_) | Err(LogError::NotFound) => None,
                Err(error) => Some(Err(error)),
            }
        });
        ready(fresh.unwrap_or(Err(LogError::Unavailable)))
    }

    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>> {
        ready(self.log.locked(|state| {
            let held = state.segments.get(&segment).ok_or(LogError::NotFound)?;
            if held.genesis.members != members {
                return Err(LogError::NotFound);
            }
            Ok(SegmentRef::new(held.genesis.clone()))
        }))
    }

    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>> {
        ready(match &segment.genesis.predecessor {
            Predecessor::Segment { id, .. } => self.log.locked(|state| {
                Ok(Some(SegmentRef::new(state.segments.get(id).ok_or(LogError::NotFound)?.genesis.clone())))
            }),
            Predecessor::Empty | Predecessor::Checkpoint(_) | Predecessor::Root { .. } => Ok(None),
        })
    }

    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>> {
        ready(self.log.locked(|state| {
            let key = state.key(segment.id)?;
            let held = state.segment(segment)?;
            let skip = usize::try_from(from.0.saturating_sub(held.base())).unwrap_or(usize::MAX);
            let records = held.records.iter().enumerate().skip(skip).take(max)
                .map(|(offset, sealed)| {
                    let at = Lsn(held.base() + offset as u64);
                    let bytes = open_record_payload(&key, segment.id, at, sealed.masking, &sealed.bytes).map_err(|_| LogError::Corrupted)?;
                    Ok((at, Record { bytes: Bytes::from(bytes), masking: sealed.masking }))
                })
                .collect::<LogResult<Vec<_>>>()?;
            let through = records.last().map_or(from.0.saturating_sub(1), |(at, _): &(Lsn, Record)| at.0);
            let chain = held.chain_at(through).ok_or(LogError::NotFound)?;
            Ok(Page { records, committed: Lsn(held.end()), sealed: held.fenced, chain })
        }))
    }

    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>> {
        ready(self.log.locked(|state| {
            state.may_fence(segment.id, self.key)?;
            state.fence(segment.id, &self.log.identities)
        }))
    }

    fn checkpoint(&self, segment: &SegmentRef, through: Lsn, root: Digest32, last_masking: Lsn) -> LogResult<Checkpoint> {
        if last_masking < segment.genesis.masking_base || last_masking > through {
            return Err(LogError::InvalidBasis);
        }
        let seal = self.committed_seal(segment, through)?;
        Ok(Checkpoint::committed(segment, through, seal.chain, root, last_masking, seal))
    }

    fn committed_seal(&self, segment: &SegmentRef, through: Lsn) -> LogResult<super::BatchSeal> {
        self.log.locked(|state| {
            let held = state.segment(segment)?;
            if held.genesis.writer != self.key.0 {
                return Err(LogError::NotWriter);
            }
            if !held.batch_ends.contains(&through.0) {
                return Err(LogError::NotFound);
            }
            let chain = held.chain_at(through.0).ok_or(LogError::NotFound)?;
            Ok(super::BatchSeal::sign_batch(&held.signer, segment.id, through, chain, Lsn(held.end())))
        })
    }

    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a Checkpoint) -> BoxFuture<'a, LogResult<()>> {
        let verifier = Arc::clone(&self.log.identities);
        ready(self.log.locked(|state| {
            let Some(held) = state.segments.get(&segment.id) else { return Ok(()) };
            if matches!(state.keys.get(&segment.id), Some(None)) {
                return Ok(());
            }
            if !held.fenced {
                return Err(LogError::NotFenced);
            }
            let end = Lsn(held.end());
            let named = state.heads.values().any(|head| matches!(&head.head, Head::Hot { segment: id, .. } if *id == segment.id));
            if named {
                return Err(LogError::Needed { through: end });
            }
            check_drop(segment, end, coverage, verifier.as_ref(), state.roots().as_ref()).map_err(logkeeper::error)?;
            state.keys.insert(segment.id, None);
            if let Some(held) = state.segments.get_mut(&segment.id) {
                held.records.clear();
                held.minority.clear();
            }
            Ok(())
        }))
    }

    fn witness(&self, nonce: [u8; 32]) -> BoxFuture<'_, LogResult<Witnessed>> {
        ready(self.log.locked(|state| {
            let cell = cell();
            let answers = WITNESSES.iter()
                .map(|(keeper, zone)| {
                    let at_us = state.now.saturating_add(state.skew.get(keeper).copied().unwrap_or(0));
                    SignedWitness::sign(&self.log.identities.issue(*keeper), &cell, zone, at_us, &nonce)
                })
                .collect::<std::io::Result<Vec<_>>>()
                .map_err(|_| LogError::Unavailable)?;
            Ok(Witnessed::of(answers))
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
    Predecessor,
    Genesis,
    Read,
    Fence,
    Checkpoint,
    CommittedSeal,
    DropSegment,
    Witness,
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
    fn limits(&self) -> Option<LogLimits> {
        self.inner.limits()
    }

    fn db_ref(&self, db: DbId) -> DbRef {
        self.inner.db_ref(db)
    }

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

    fn set_root_fetch(&self, roots: Arc<dyn RootFetch>) {
        self.inner.set_root_fetch(roots);
    }

    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>> {
        match self.fault(LogCall::Seal) { Some(error) => ready(Err(error)), None => self.inner.seal(db, expected, next) }
    }

    fn reseal(&self, db: DbId, checkpoint: Option<Checkpoint>) -> BoxFuture<'_, LogResult<Versioned>> {
        match self.fault(LogCall::Reseal) { Some(error) => ready(Err(error)), None => self.inner.reseal(db, checkpoint) }
    }

    fn needs_reseal(&self, segment: SegmentId) -> bool {
        self.inner.needs_reseal(segment)
    }

    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>> {
        match self.fault(LogCall::Append) { Some(error) => ready(Err(error)), None => self.inner.append(segment, at, records) }
    }

    fn roll_wanted(&self) -> BoxFuture<'_, ()> { self.inner.roll_wanted() }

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

    fn checkpoint(&self, segment: &SegmentRef, through: Lsn, root: Digest32, last_masking: Lsn) -> LogResult<Checkpoint> {
        match self.fault(LogCall::Checkpoint) { Some(error) => Err(error), None => self.inner.checkpoint(segment, through, root, last_masking) }
    }

    fn committed_seal(&self, segment: &SegmentRef, through: Lsn) -> LogResult<super::BatchSeal> {
        match self.fault(LogCall::CommittedSeal) { Some(error) => Err(error), None => self.inner.committed_seal(segment, through) }
    }

    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a Checkpoint) -> BoxFuture<'a, LogResult<()>> {
        match self.fault(LogCall::DropSegment) { Some(error) => ready(Err(error)), None => self.inner.drop_segment(segment, coverage) }
    }

    fn witness(&self, nonce: [u8; 32]) -> BoxFuture<'_, LogResult<Witnessed>> {
        match self.fault(LogCall::Witness) { Some(error) => ready(Err(error)), None => self.inner.witness(nonce) }
    }
}

#[cfg(test)]
mod tests;
