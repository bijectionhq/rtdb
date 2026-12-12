use std::sync::{Arc, Mutex, OnceLock, Weak};

use bytes::Bytes;
use logkeeper::{Condition, FencedPrefix, Log, RegisterError, Objects, Tag, head_key};
use logkeeper_contract::{BatchSeal, BoxFuture, CheckpointEvidence, DbRef, Digest32, EndCause, Head, HeadRecord, HeadSlot, HeadVersion, Lsn, Predecessor, ReadResult, RootBasis, Scope, Sealed, SegmentGenesis, SegmentReads, Refusal, SegmentId, SegmentRef, UnbornFenceReceipt, Versioned, WriteResult};
use logkeeper_proto::{CasOutcome, settle};
use rtdb_history::lineage::RestoreMark;
use rtdb_history::frame_header::FrameStream;
use rtdb_value::coord::Version;
use crate::{sealed_frame::{SealedBirth, SealedFrame, SealedRestore}, writer_seal::WriterSeal};
use uuid::Uuid;

use crate::deadline::{RowDeadlineRoots, decided_row_deadline_roots, terminal_end};
use crate::head_annex::HeadAnnex;
use crate::segment_log::commitment::{FrameTime, frame_evidence};

const TAG: &[u8] = b"rtdb/head-scope/v13\0";
const TAG_R79: &[u8] = b"rtdb/head-scope/v14\0";

const RESTORE_TAG: &[u8] = b"rtdb/head-restore/v8\0";

const HEADER_SIZE: usize = 16;

/// Maximum CAS attempts for a single head register update before returning `Refusal::Busy` (I04-46).
const MAX_HEAD_CAS_ATTEMPTS: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreTurn {
    pub db: DbRef,
    pub retry: [u8; 32],
    pub predecessor_epoch: u64,
    pub parking: bool,
}

#[derive(Default)]
struct ActiveScopes {
    next_id: u64,
    restoring: Vec<(u64, RestoreTurn)>,
    rolling: Vec<(u64, SegmentId, [u8; 32])>,
    park_cuts: Vec<(u64, DbRef, HeadVersion, Lsn, RecordedCut)>,
    adoptions: Vec<(u64, AdoptedHead)>,
    live_moves: Vec<(u64, DbRef, DbRef)>,
    restore_row_deadlines: Vec<(u64, DbRef, RowDeadlineRoots)>,
    fork_row_deadlines: Vec<(u64, DbRef, Digest32, RowDeadlineRoots, Bytes)>,
    seal_read_heads: Vec<(u64, ObservedRegister)>,
}

enum ScopeKind {
    Restore,
    Roll,
    ParkCut,
    Adoption,
    LiveMove,
    RestoreRowDeadlines,
    ForkRowDeadlines,
    SealReadHead,
}

/// Releases an explicit scoped-head operation binding when dropped.
pub struct ScopedHeadGuard {
    scopes: Arc<Mutex<ActiveScopes>>,
    kind: ScopeKind,
    id: u64,
}

impl Drop for ScopedHeadGuard {
    fn drop(&mut self) {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match self.kind {
            ScopeKind::Restore => scopes.restoring.retain(|(id, _)| *id != self.id),
            ScopeKind::Roll => scopes.rolling.retain(|(id, _, _)| *id != self.id),
            ScopeKind::ParkCut => scopes.park_cuts.retain(|(id, _, _, _, _)| *id != self.id),
            ScopeKind::Adoption => scopes.adoptions.retain(|(id, _)| *id != self.id),
            ScopeKind::LiveMove => scopes.live_moves.retain(|(id, _, _)| *id != self.id),
            ScopeKind::RestoreRowDeadlines => scopes.restore_row_deadlines.retain(|(id, _, _)| *id != self.id),
            ScopeKind::ForkRowDeadlines => scopes.fork_row_deadlines.retain(|(id, _, _, _, _)| *id != self.id),
            ScopeKind::SealReadHead => scopes.seal_read_heads.retain(|(id, _)| *id != self.id),
        }
    }
}

struct PendingRestore<'a> {
    retry: [u8; 32],
    predecessor_epoch: u64,
    base: &'a [u8],
    working: &'a [u8],
}

impl<'a> PendingRestore<'a> {
    fn decode(bytes: &'a [u8]) -> Option<Self> {
        let (_, bytes) = bytes.strip_prefix(RESTORE_TAG)?.split_first_chunk::<HEADER_SIZE>()?;
        let (retry, bytes) = bytes.split_first_chunk::<32>()?;
        let (epoch, bytes) = bytes.split_first_chunk::<8>()?;
        let (length, bytes) = bytes.split_first_chunk::<4>()?;
        let (base, working) = bytes.split_at_checked(u32::from_be_bytes(*length) as usize)?;
        Some(Self { retry: *retry, predecessor_epoch: u64::from_be_bytes(*epoch), base, working })
    }

    fn encode(&self) -> Result<Bytes, RegisterError> {
        let length = u32::try_from(self.base.len()).map_err(|_| malformed())?;
        let mut bytes = Vec::with_capacity(RESTORE_TAG.len() + HEADER_SIZE + 44 + self.base.len() + self.working.len());
        bytes.extend_from_slice(RESTORE_TAG);
        bytes.extend_from_slice(Uuid::new_v4().as_bytes());
        bytes.extend_from_slice(&self.retry);
        bytes.extend_from_slice(&self.predecessor_epoch.to_be_bytes());
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(self.base);
        bytes.extend_from_slice(self.working);
        Ok(bytes.into())
    }

    fn base(&self, db: &DbRef) -> Option<HeadRecord> {
        let (head, _, _, _, _) = decode(self.base)?;
        (head.db == *db && matches!(head.head, Head::Cold(..))
            && self.predecessor_epoch > 0 && self.predecessor_epoch <= head.version.0).then_some(head)
    }
}

pub(crate) fn read_error(error: RegisterError) -> Refusal {
    match error {
        RegisterError::Busy | RegisterError::Lost => Refusal::Busy,
        _ => Refusal::Unreachable,
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecordedCut {
    pub time_micros: Option<i64>,
    pub frame_digest: Option<Digest32>,
    pub(crate) pending: Option<(Lsn, i64)>,
}

impl RecordedCut {
    pub fn adopted(time_micros: Option<i64>, frame_digest: Option<Digest32>) -> Self {
        Self { time_micros, frame_digest, pending: None }
    }

    pub fn parked(time_micros: Option<i64>, frame_digest: Digest32) -> Self {
        Self { time_micros, frame_digest: Some(frame_digest), pending: None }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct HeadObservation {
    pub head: Versioned<Head>,
    pub writer_epoch: u64,
    pub last_seal: HeadVersion,
    pub cut: RecordedCut,
    register: Option<ObservedRegister>,
}

pub type LastRestoreEvidence = SealedRestore;

struct RestoreHeadEvidence {
    last: LastRestoreEvidence,
    prior: Vec<RestoreMark>,
}

impl RestoreHeadEvidence {
    fn undone(&self, position: u64) -> Option<RestoreMark> {
        std::iter::once(self.last.mark())
            .chain(self.prior.iter().rev().copied())
            .find(|mark| mark.position < position && position < mark.at)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ObservedRegister {
    key: String,
    raw: Bytes,
    birth: Bytes,
    restores: Bytes,
    placement_mark: Bytes,
    parent_certificate: Bytes,
    tag: Tag,
}

#[derive(Clone, Copy)]
pub enum BirthOrigin {
    Fork(Uuid),
    DeclaredLoss(Uuid),
}

#[derive(Clone)]
pub(crate) struct AdoptedHead {
    pub(crate) db: DbRef,
    pub(crate) through: Lsn,
    pub(crate) version: HeadVersion,
    pub(crate) cut: RecordedCut,
    pub(crate) annex: Bytes,
    pub(crate) origin: Option<BirthOrigin>,
    inherited_version: Option<Version>,
    floor_frame: Option<SealedFrame>,
    birth: Bytes,
    restores: Bytes,
    placement_mark: Bytes,
    parent_certificate: Bytes,
}

impl HeadObservation {
    pub fn placement_mark(&self, db: &DbRef) -> ReadResult<Option<rtdb_history::certificate::HomeProof>> {
        let Some(evidence) = self.register.as_ref().filter(|register| !register.placement_mark.is_empty())
            .map(|register| register.placement_mark.as_ref()) else { return Ok(None) };
        let proof: rtdb_history::certificate::HomeProof = serde_json::from_slice(evidence).map_err(|_| Refusal::Corrupted)?;
        proof.authenticates(db.db.0.to_be_bytes()).map_err(|_| Refusal::Corrupted)?;
        if proof.fold.placed_from == 0 || proof.fold.w < proof.fold.placed_from { return Err(Refusal::Corrupted); }
        Ok(Some(proof))
    }

    /// The parent's cut certificate retained beside a fork birth, carried opaque (SHARD decision 1): the extension refuses
    /// malformed content where it admits the certificate.
    pub fn parent_certificate(&self) -> ReadResult<Option<rtdb_history::evidence::PlacedEvidence>> {
        Ok(self.register.as_ref().filter(|register| !register.parent_certificate.is_empty())
            .map(|register| parent_certificate(&register.parent_certificate)))
    }

    pub fn from_parts(head: Versioned<Head>, writer_epoch: u64, last_seal: HeadVersion, cut: RecordedCut) -> Self {
        Self { head, writer_epoch, last_seal, cut, register: None }
    }

    pub(crate) fn feed_key(&self) -> ReadResult<Option<logkeeper_contract::FeedKey>> {
        self.register.as_ref().map(|register| {
            HeadRecord::decode(&register.raw).map(|record| record.feed_key).ok_or(Refusal::Corrupted)
        }).transpose()
    }

    pub fn birth(&self, db: &DbRef) -> ReadResult<Option<SealedBirth>> {
        let mut birth = decode_birth(db, self.register.as_ref().map_or(&[], |register| register.birth.as_ref()))?;
        if let Some(birth) = &mut birth {
            birth.parent_certificate = self.parent_certificate()?;
        }
        Ok(birth)
    }

    pub fn fork_birth(&self, db: &DbRef) -> ReadResult<Option<SealedBirth>> {
        Ok(self.birth(db)?.filter(SealedBirth::is_forked))
    }

    pub fn last_restore(&self, db: &DbRef) -> ReadResult<Option<LastRestoreEvidence>> {
        Ok(decode_restores(db, self.register.as_ref().map_or(&[], |register| register.restores.as_ref()))?
            .map(|evidence| evidence.last))
    }

    pub fn undone_restore(&self, db: &DbRef, version: rtdb_value::coord::Version) -> ReadResult<Option<RestoreMark>> {
        Ok(decode_restores(db, self.register.as_ref().map_or(&[], |register| register.restores.as_ref()))?
            .and_then(|evidence| evidence.undone(version.0)))
    }

    pub(crate) fn for_adoption(
        &self, db: &DbRef, through: Lsn, version: HeadVersion, inherited_version: Option<Version>,
        origin: Option<BirthOrigin>, floor_frame: Option<SealedFrame>,
    ) -> ReadResult<AdoptedHead> {
        if !matches!(&self.head.value, Head::End { end, cause: logkeeper_contract::EndCause::Moved { to, .. }, .. }
            if *end == through && to.0 == db.pool && to.1 == db.db)
        {
            return Err(Refusal::InvalidBasis);
        }
        let register = self.register.as_ref().ok_or(Refusal::InvalidBasis)?;
        let cut = RecordedCut::adopted(self.cut.time_micros, self.cut.frame_digest);
        Ok(AdoptedHead {
            db: db.clone(), through, version, cut, annex: self.head.annex.clone(), origin, inherited_version, floor_frame,
            birth: register.birth.clone(), restores: register.restores.clone(),
            placement_mark: register.placement_mark.clone(), parent_certificate: register.parent_certificate.clone(),
        })
    }

    pub(crate) async fn read_seal(
        &self, reads: &dyn SegmentReads, registers: Option<&ScopedHeadRegisters>, segment: &SegmentRef, at: Lsn,
    ) -> ReadResult<BatchSeal> {
        // Logkeeper reads the head to bound the seal lookup at a fenced segment's recorded end.
        let _head = registers.zip(self.register.as_ref())
            .map(|(registers, register)| registers.scope_seal_read_head(register.clone()));
        reads.seal_holding(segment, at).await
    }
}

impl AdoptedHead {
    fn verify(&self, next: &HeadRecord) -> ReadResult<BirthEvidence<'_>> {
        if self.db != next.db || self.through != next.head.recorded() || self.version != next.version
            || !matches!(next.head, Head::Cold(..)) || !next.annex.is_empty()
        {
            return Err(Refusal::InvalidBasis);
        }
        let annex = HeadAnnex::decode(&self.annex).ok_or(Refusal::Corrupted)?;
        match &self.floor_frame {
            None if annex.floor.position == 0 => {}
            Some(frame) if annex.floor.position > 0 => {
                let at = frame.position().map_err(|_| Refusal::InvalidBasis)?;
                let version = frame.version().map_err(|_| Refusal::InvalidBasis)?;
                let coordinates = frame.frame.opening.header.coordinates();
                if at > self.through || version.0 != annex.floor.position
                    || annex.floor_lsn.is_some_and(|bound| bound > at)
                    || !frame.witness.genesis.db.same_database(&self.db)
                    || coordinates.stream != FrameStream::Home || coordinates.ordinal != 0
                {
                    return Err(Refusal::InvalidBasis);
                }
            }
            _ => return Err(Refusal::InvalidBasis),
        }
        let birth = decode_birth(&self.db, &self.birth)?;
        let signed_version = birth.as_ref().and_then(SealedBirth::forked)
            .and_then(rtdb_history::lineage::ForkedBirth::point)
            .map(|point| point.cut.basis.version());
        if signed_version != self.inherited_version
            || birth.as_ref().is_some_and(|birth| birth.witness.genesis.base > self.through)
        {
            return Err(Refusal::InvalidBasis);
        }
        let restores = decode_restores(&self.db, &self.restores)?;
        if restores.as_ref().is_some_and(|evidence| evidence.last.marker_position() > self.through) {
            return Err(Refusal::InvalidBasis);
        }
        if annex.floor.position == 0 {
            let has_floor = match self.origin {
                Some(BirthOrigin::Fork(parent)) => birth.is_some_and(|birth| {
                    birth.branch().is_some_and(|point| point.cut.basis.database.0 == parent.into_bytes())
                }),
                Some(BirthOrigin::DeclaredLoss(parent)) => birth.is_some_and(|birth| {
                    birth.forked().is_some_and(|fork| matches!(
                        fork.origin(),
                        rtdb_history::lineage::ForkOrigin::SucceedsLoss { lost, .. } if lost.0 == parent.into_bytes()
                    ))
                }),
                None => birth.as_ref().is_none_or(SealedBirth::is_created)
                    && !matches!(next.head, Head::Cold(logkeeper_contract::ColdImage { basis: logkeeper_contract::RootBasis::Fork { .. } | logkeeper_contract::RootBasis::Lost { .. }, .. })),
            };
            if !has_floor { return Err(Refusal::InvalidBasis); }
        }
        Ok(BirthEvidence {
            birth: &self.birth, restores: &self.restores,
            placement_mark: &self.placement_mark, parent_certificate: &self.parent_certificate,
        })
    }
}

pub type RootTime = fn(&[u8]) -> rtdb_value::error::Result<Option<i64>>;

/// Looks up a database's immutable birth feed key from cell records.
pub trait FeedKeyLookup: Send + Sync {
    fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, Result<Vec<u8>, RegisterError>>;
}

pub struct ScopedHeadRegisters {
    store: Arc<dyn Objects>,
    source: OnceLock<BoundLog>,
    pub(crate) feed_keys: Option<Arc<dyn FeedKeyLookup>>,
    scopes: Arc<Mutex<ActiveScopes>>,
}

/// Passive enumeration and observation of durable home heads for fence recovery.
pub struct HeadCensus {
    bucket: Arc<dyn logkeeper_proto::Bucket>,
    heads: ScopedHeadRegisters,
}

impl HeadCensus {
    /// Physical prefix for the recovery listing and its deployment grant.
    pub const PREFIX: &'static str = "head/";

    pub fn new(bucket: Arc<dyn logkeeper_proto::Bucket>) -> Self {
        let heads = ScopedHeadRegisters::new(bucket.clone());
        Self { bucket, heads }
    }

    pub async fn keys(&self) -> Result<Vec<String>, Refusal> {
        self.bucket.list(Self::PREFIX).await.map_err(read_error)
    }

    pub async fn read(&self, db: &DbRef) -> Result<HeadObservation, Refusal> {
        self.heads.read(db, None).await
    }
}

struct BoundLog {
    client: Weak<Log>,
    scope: Scope,
    root_time: Option<RootTime>,
}

impl ScopedHeadRegisters {
    async fn publish_live_move(&self, key: &str, next: &HeadRecord, genesis: &SegmentGenesis, bytes: Bytes) -> Result<Tag, RegisterError> {
        let source = self.live_move_source(&next.db).ok_or_else(malformed)?;
        let observed = self.read(&source, None).await.map_err(unreadable)?;
        let Head::End { end, root: None, chain, cause: EndCause::Moved { to, last: Some(last) }, .. } = &observed.head.value
            else { return Err(malformed()); };
        let Predecessor::Segment { id, end: predecessor_end, chain: predecessor_chain, .. } = &genesis.predecessor
            else { return Err(malformed()); };
        if to.0 != next.db.pool || to.1 != next.db.db || last.db != source || last.domain != genesis.domain
            || *id != last.id() || predecessor_end != end || predecessor_chain != chain
            || observed.head.version.0.checked_add(1) != Some(next.version.0)
            || observed.head.annex != next.annex || observed.feed_key().map_err(unreadable)?.as_ref() != Some(&next.feed_key)
        {
            return Err(malformed());
        }
        let evidence = observed.register.as_ref().ok_or_else(malformed)?;
        let birth = BirthEvidence {
            birth: &evidence.birth, restores: &evidence.restores,
            placement_mark: &evidence.placement_mark, parent_certificate: &evidence.parent_certificate,
        };
        let bytes = encode_with_birth(next.version.0, observed.cut, &bytes, birth, next.version);
        self.write_head(key, bytes, Condition::Absent).await
    }

    pub fn new(store: Arc<dyn Objects>) -> Self {
        Self { store, source: OnceLock::new(), feed_keys: None, scopes: Arc::default() }
    }

    pub fn bind_log(&self, log: &Arc<Log>, scope: Scope, root_time: Option<RootTime>) {
        let _ = self.source.set(BoundLog { client: Arc::downgrade(log), scope, root_time });
    }

    pub(crate) async fn take_over(&self, source: &DbRef, target: &DbRef, expected: HeadVersion) -> WriteResult<Sealed> {
        let bound = self.source.get().ok_or(Refusal::InvalidBasis)?;
        if target.cell != bound.scope.cell || target.pool != bound.scope.pool {
            return Err(Refusal::NotInScope.into());
        }
        if !source.same_database(target) || source.pool == target.pool {
            return Err(Refusal::InvalidBasis.into());
        }
        let log = bound.client.upgrade().ok_or(Refusal::Unreachable)?;
        let _move = self.scope_live_move(source, target)?;
        log.take_over(source, expected).await
    }

    fn scope_live_move(&self, source: &DbRef, target: &DbRef) -> ReadResult<ScopedHeadGuard> {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if scopes.live_moves.iter().any(|(_, _, moving)| moving == target) {
            return Err(Refusal::Busy);
        }
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.live_moves.push((id, source.clone(), target.clone()));
        Ok(ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::LiveMove, id })
    }

    fn live_move_source(&self, target: &DbRef) -> Option<DbRef> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.live_moves.iter().find(|(_, _, moving)| moving == target).map(|(_, source, _)| source.clone())
    }

    fn alloc_scope_id(scopes: &mut ActiveScopes) -> u64 {
        scopes.next_id = scopes.next_id.wrapping_add(1);
        scopes.next_id
    }

    pub fn scope_restore(&self, turn: RestoreTurn) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.restoring.push((id, turn));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::Restore, id }
    }

    pub(crate) fn scope_roll(&self, from: SegmentId, writer: [u8; 32]) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.rolling.push((id, from, writer));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::Roll, id }
    }

    pub(crate) fn scope_park_cut(
        &self, db: DbRef, version: HeadVersion, position: Lsn, cut: RecordedCut,
    ) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.park_cuts.push((id, db, version, position, cut));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::ParkCut, id }
    }

    pub(crate) fn scope_adoption(&self, adoption: AdoptedHead) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.adoptions.push((id, adoption));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::Adoption, id }
    }

    pub(crate) fn scope_restore_row_deadlines(&self, db: DbRef, roots: RowDeadlineRoots) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.restore_row_deadlines.push((id, db, roots));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::RestoreRowDeadlines, id }
    }

    pub(crate) fn scope_fork_row_deadlines(
        &self, db: DbRef, birth: Digest32, roots: RowDeadlineRoots, parent_certificate: Bytes,
    ) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.fork_row_deadlines.push((id, db, birth, roots, parent_certificate));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::ForkRowDeadlines, id }
    }

    fn fork_head_evidence(&self, db: &DbRef, birth: Digest32) -> Option<(RowDeadlineRoots, Bytes)> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.fork_row_deadlines.iter().rev().find(|(_, scoped, digest, _, _)| scoped == db && *digest == birth)
            .map(|(_, _, _, roots, proof)| (*roots, proof.clone()))
    }

    fn scope_seal_read_head(&self, head: ObservedRegister) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.seal_read_heads.push((id, head));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::SealReadHead, id }
    }

    fn restore_turn(&self, db: &DbRef) -> Option<RestoreTurn> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.restoring.iter().rev().find(|(_, turn)| turn.db == *db).map(|(_, turn)| turn.clone())
    }

    fn restore_turn_for_key(&self, key: &str) -> Option<RestoreTurn> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.restoring.iter().rev().find(|(_, turn)| head_key(&turn.db) == key).map(|(_, turn)| turn.clone())
    }

    fn rolling_from_for(&self, writer: &[u8; 32]) -> Option<SegmentId> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.rolling.iter().rev().find(|(_, _, active)| active == writer).map(|(_, segment, _)| *segment)
    }

    fn park_cut(&self, db: &DbRef, versions: std::ops::RangeInclusive<HeadVersion>, position: Lsn) -> Option<RecordedCut> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.park_cuts.iter().rev().find_map(|(_, scope_db, version, scope_position, cut)| {
            (*scope_db == *db && versions.contains(version) && *scope_position == position).then_some(*cut)
        })
    }

    fn adoption_for(&self, db: &DbRef) -> Option<AdoptedHead> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.adoptions.iter().rev().find(|(_, adoption)| adoption.db == *db).map(|(_, adoption)| adoption.clone())
    }

    fn restore_row_deadlines_for(&self, db: &DbRef) -> Option<RowDeadlineRoots> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.restore_row_deadlines.iter().rev().find(|(_, scope_db, _)| scope_db == db).map(|(_, _, roots)| *roots)
    }

    fn seal_read_head(&self, key: &str) -> Option<(Bytes, Tag)> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.seal_read_heads.iter().rev().find_map(|(_, head)| {
            (head.key == key).then(|| (head.raw.clone(), head.tag.clone()))
        })
    }

    pub(crate) fn feed_keys(&self) -> Option<&Arc<dyn FeedKeyLookup>> {
        self.feed_keys.as_ref()
    }

    async fn write_head(&self, key: &str, bytes: Bytes, condition: Condition) -> Result<Tag, RegisterError> {
        let outcome = CasOutcome::of_put(self.store.put_if(key, bytes.clone(), condition).await)?;
        match outcome {
            CasOutcome::Won(tag) => Ok(tag),
            CasOutcome::Lost(()) => Err(RegisterError::Lost),
            CasOutcome::Unknown => {
                let observed = async { Ok::<_, RegisterError>(self.store.get(key).await.ok().flatten()) };
                let outcome = settle(observed, |(current, tag)| {
                    if current == bytes { CasOutcome::Won(tag) } else { CasOutcome::<_, ()>::Unknown }
                }).await?;
                match outcome {
                    CasOutcome::Won(tag) => Ok(tag),
                    CasOutcome::Lost(()) | CasOutcome::Unknown => Err(RegisterError::Ambiguous),
                }
            }
        }
    }

    pub async fn birth(&self, db: &DbRef) -> ReadResult<Option<crate::sealed_frame::SealedBirth>> {
        let Some((bytes, _)) = self.store.get(&head_key(db)).await.map_err(read_error)? else { return Ok(None); };
        let births = if let Some(pending) = PendingRestore::decode(&bytes) { pending.base } else { &bytes };
        let (birth, _) = split_birth(births).ok_or(Refusal::Corrupted)?;
        let mut sealed = decode_birth(db, birth.birth)?;
        if let Some(sealed) = &mut sealed
            && !birth.parent_certificate.is_empty()
        {
            sealed.parent_certificate = Some(parent_certificate(birth.parent_certificate));
        }
        Ok(sealed)
    }

    pub async fn fork_birth(&self, db: &DbRef) -> ReadResult<Option<crate::sealed_frame::SealedBirth>> {
        Ok(self.birth(db).await?.filter(SealedBirth::is_forked))
    }

    pub async fn publish_birth(&self, birth: &crate::sealed_frame::SealedBirth) -> ReadResult<()> {
        self.publish_birth_for(birth, None).await
    }

    pub async fn publish_private_birth(&self, birth: &SealedBirth, retry: [u8; 32]) -> ReadResult<()> {
        self.publish_birth_for(birth, Some(retry)).await
    }

    async fn publish_birth_for(&self, birth: &SealedBirth, retry: Option<[u8; 32]>) -> ReadResult<()> {
        if !birth.is_created() && !birth.is_forked() {
            return Err(Refusal::Corrupted);
        }
        let evidence = birth.encode().map_err(|_| Refusal::Corrupted)?;
        let db = &birth.witness.genesis.db;
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
            let pending = PendingRestore::decode(&bytes);
            let visible = match (pending.as_ref(), retry) {
                (Some(pending), Some(retry)) if pending.retry == retry => pending.working,
                (None, None) => bytes.as_ref(),
                _ => return Err(Refusal::Busy),
            };
            let (prior, _) = split_birth(visible).ok_or(Refusal::Corrupted)?;
            if !prior.birth.is_empty() {
                return if prior.birth == evidence.as_slice() { Ok(()) } else { Err(Refusal::Corrupted) };
            }
            let (head, epoch, cut, raw, last_seal) = decode(visible).ok_or(Refusal::Corrupted)?;
            if !matches!(&head.head, Head::Hot { .. }) || head.db != *db || head.feed_key != birth.witness.genesis.feed_key {
                return Err(Refusal::Busy);
            }
            let next = encode_with_birth(epoch, cut, raw, BirthEvidence { birth: &evidence, ..prior }, last_seal);
            let next = match pending {
                Some(pending) => PendingRestore { working: next.as_ref(), ..pending }.encode().map_err(read_error)?,
                None => next,
            };
            match self.write_head(&key, next, Condition::Matches(tag)).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(read_error(error)),
            }
        }
        Err(Refusal::Busy)
    }

    /// Retains the first placed Mark from this database's own signed prefix.
    pub async fn publish_placement_mark(
        &self, db: &DbRef, writer_epoch: u64, proof: &rtdb_history::certificate::HomeProof,
    ) -> ReadResult<()> {
        proof.authenticates(db.db.0.to_be_bytes()).map_err(|_| Refusal::Corrupted)?;
        if proof.fold.placed_from == 0 || proof.fold.w < proof.fold.placed_from { return Err(Refusal::Corrupted); }
        let evidence = serde_json::to_vec(proof).map_err(|_| Refusal::Corrupted)?;
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
            let (prior, _) = split_birth(&bytes).ok_or(Refusal::Busy)?;
            let (head, epoch, cut, raw, last_seal) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            if head.db != *db || epoch != writer_epoch || !matches!(head.head, Head::Hot { .. }) { return Err(Refusal::Busy); }
            if !prior.placement_mark.is_empty() {
                return if prior.placement_mark == evidence.as_slice() { Ok(()) } else { Err(Refusal::Corrupted) };
            }
            let next = encode_with_birth(epoch, cut, raw, BirthEvidence { placement_mark: &evidence, ..prior }, last_seal);
            match self.write_head(&key, next, Condition::Matches(tag)).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(read_error(error)),
            }
        }
        Err(Refusal::Busy)
    }

    pub async fn publish_fork_birth(&self, birth: &crate::sealed_frame::SealedBirth) -> ReadResult<()> {
        if !birth.is_forked() {
            return Err(Refusal::Corrupted);
        }
        self.publish_birth(birth).await
    }

    pub async fn read(&self, db: &DbRef, restore: Option<&RestoreTurn>) -> ReadResult<HeadObservation> {
        let key = head_key(db);
        let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        if let Some(receipt) = UnbornFenceReceipt::decode(&bytes) {
            if receipt.child != *db { return Err(Refusal::Corrupted); }
            return Err(Refusal::RetiredUnborn { receipt: Box::new(receipt) });
        }
        let (record, writer_epoch, cut, raw, last_seal) = visible(&bytes, restore).map_err(|error| match error {
            RegisterError::Busy => Refusal::Busy,
            _ => Refusal::Corrupted,
        })?;
        if record.db != *db { return Err(Refusal::Corrupted); }
        let visible = PendingRestore::decode(&bytes).map_or(bytes.as_ref(), |pending| pending.working);
        let (birth, _) = split_birth(visible).ok_or(Refusal::Corrupted)?;
        let register = Some(ObservedRegister {
            key, raw: bytes.slice_ref(raw), birth: bytes.slice_ref(birth.birth),
            restores: bytes.slice_ref(birth.restores), placement_mark: bytes.slice_ref(birth.placement_mark),
            parent_certificate: bytes.slice_ref(birth.parent_certificate), tag,
        });
        Ok(HeadObservation { head: record.into(), writer_epoch, cut, last_seal, register })
    }

    pub async fn restore_state(&self, db: &DbRef, retry: [u8; 32], predecessor_epoch: u64)
        -> ReadResult<Option<(Versioned<Head>, Versioned<Head>)>>
    {
        self.staged(db, Some((retry, predecessor_epoch))).await.map(|staged| staged.map(|(base, working, _)| (base, working)))
    }

    /// Fix the current annex and version for a private rewind. A cold
    /// collector can raise the floor before this claim wins or after exposure.
    pub async fn begin_restore(&self, db: &DbRef, expected: HeadVersion, retry: [u8; 32], predecessor_epoch: u64)
        -> ReadResult<(Versioned<Head>, Versioned<Head>)>
    {
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
            if let Some(pending) = PendingRestore::decode(&bytes) {
                if (pending.retry, pending.predecessor_epoch) != (retry, predecessor_epoch) { return Err(Refusal::Busy); }
                let base = pending.base(db).ok_or(Refusal::Corrupted)?;
                let (working, _, _, _, _) = decode(pending.working).ok_or(Refusal::Corrupted)?;
                if working.db != *db { return Err(Refusal::Corrupted); }
                return Ok((base.into(), working.into()));
            }
            let (base, epoch, _, _, last_seal) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            if base.db != *db { return Err(Refusal::Corrupted); }
            if epoch != predecessor_epoch || !(last_seal..=base.version).contains(&expected) || !matches!(base.head, Head::Cold(..)) {
                return Err(Refusal::HeadMoved { current: Box::new(base.into()) });
            }
            let staged = PendingRestore { retry, predecessor_epoch, base: &bytes, working: &bytes }.encode().map_err(read_error)?;
            match self.write_head(&key, staged, Condition::Matches(tag)).await {
                Ok(_) => return Ok((base.clone().into(), base.into())),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(read_error(error)),
            }
        }
        Err(Refusal::Busy)
    }

    /// The administrative time lookup can read the original history while the new head is private.
    pub async fn restore_time_basis(&self, db: &DbRef) -> ReadResult<Option<(Versioned<Head>, u64)>> {
        self.staged(db, None).await.map(|staged| staged.map(|(base, _, epoch)| (base, epoch)))
    }

    /// A pending private rewind as the register holds it, whoever restores: `(base, working, predecessor_epoch)`. The
    /// eraser settles the member's stream by it (§2.10-H.19 G11).
    pub async fn pending_restore(&self, db: &DbRef) -> ReadResult<Option<(Versioned<Head>, Versioned<Head>, u64)>> {
        self.staged(db, None).await
    }

    async fn staged(&self, db: &DbRef, identity: Option<([u8; 32], u64)>) -> ReadResult<Option<(Versioned<Head>, Versioned<Head>, u64)>> {
        let Some((bytes, _)) = self.store.get(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        if !bytes.starts_with(RESTORE_TAG) { return Ok(None); }
        let pending = PendingRestore::decode(&bytes).ok_or(Refusal::Corrupted)?;
        if identity.is_some_and(|identity| identity != (pending.retry, pending.predecessor_epoch)) { return Ok(None); }
        let base = pending.base(db).ok_or(Refusal::Corrupted)?;
        let (working, _, _, _, _) = decode(pending.working).filter(|(head, _, _, _, _)| head.db == *db).ok_or(Refusal::Corrupted)?;
        Ok(Some((base.into(), working.into(), pending.predecessor_epoch)))
    }

    /// Releases the parked predecessor if validation declined the rewind before installing a segment.
    pub async fn cancel_unstarted_restore(&self, db: &DbRef, retry: [u8; 32]) -> ReadResult<()> {
        let key = head_key(db);
        let Some((bytes, tag)) = self.store.get(&key).await.map_err(read_error)? else { return Ok(()) };
        if let Some(pending) = PendingRestore::decode(&bytes)
            && pending.retry == retry && pending.base == pending.working
        {
            pending.base(db).ok_or(Refusal::Corrupted)?;
            let (_base, epoch, cut, raw, last_seal) = decode(pending.base).ok_or(Refusal::Corrupted)?;
            self.write_head(&key, encode_with_birth(epoch, cut, raw, split_birth(pending.base).ok_or(Refusal::Corrupted)?.0, last_seal), Condition::Matches(tag)).await.map_err(read_error)?;
        }
        Ok(())
    }

    /// Releases the parked predecessor of a rewind whose working segment, based at `at`, is fenced empty: its fence
    /// certificate fixed `fenced_end + 1 == at`, so the rewind frame never landed and never will (§2.10-H.19 G11 step 4).
    /// A legal-hold fence refused the rewind's gate check, and the register returns to the base so the retry starts over.
    pub async fn cancel_fenced_empty_restore(&self, db: &DbRef, retry: [u8; 32], at: Lsn, fenced_end: Lsn) -> ReadResult<()> {
        if fenced_end.0.checked_add(1) != Some(at.0) { return Err(Refusal::Corrupted); }
        let key = head_key(db);
        let Some((bytes, tag)) = self.store.get(&key).await.map_err(read_error)? else { return Ok(()) };
        let Some(pending) = PendingRestore::decode(&bytes) else { return Ok(()) };
        if pending.retry != retry { return Ok(()); }
        let (working, _, _, _, _) = decode(pending.working).ok_or(Refusal::Corrupted)?;
        let Head::Hot { genesis, .. } = &working.head else { return Err(Refusal::Corrupted) };
        if genesis.base != at { return Err(Refusal::Corrupted); }
        pending.base(db).ok_or(Refusal::Corrupted)?;
        let (_base, epoch, cut, raw, last_seal) = decode(pending.base).ok_or(Refusal::Corrupted)?;
        self.write_head(&key, encode_with_birth(epoch, cut, raw, split_birth(pending.base).ok_or(Refusal::Corrupted)?.0, last_seal), Condition::Matches(tag)).await.map_err(read_error)?;
        Ok(())
    }

    /// Exposes the parked successor after the writer saved its root and retry receipt.
    pub async fn expose_restore(
        &self, db: &DbRef, retry: [u8; 32], expected: HeadVersion, evidence: RecordedCut,
        last_restore: &LastRestoreEvidence, _restored: &[u8],
    ) -> ReadResult<()> {
        let key = head_key(db);
        let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        if !bytes.starts_with(RESTORE_TAG) {
            let (head, _, _, _, _) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            return if head.version >= expected { Ok(()) } else { Err(Refusal::Busy) };
        }
        let pending = PendingRestore::decode(&bytes).ok_or(Refusal::Corrupted)?;
        let base = pending.base(db).ok_or(Refusal::Corrupted)?;
        let (working, epoch, cut, raw, last_seal) = decode(pending.working).ok_or(Refusal::Corrupted)?;
        if pending.retry != retry || working.db != *db || working.version != expected
            || working.version <= base.version || !matches!(working.head, Head::Cold(..))
        {
            return Err(Refusal::Busy);
        }
        if base.version.0.checked_add(1) != Some(epoch) || cut != evidence {
            return Err(Refusal::Corrupted);
        }
        let prior = split_birth(pending.working).ok_or(Refusal::Corrupted)?.0;
        let next_restores = encode_restores(prior.restores, db, last_restore)?;
        self.write_head(
            &key,
            encode_with_birth(epoch, cut, raw, BirthEvidence { restores: &next_restores, ..prior }, last_seal),
            Condition::Matches(tag),
        ).await.map_err(read_error)?;
        Ok(())
    }

    /// Exposes a parked checkpoint that added a dependency without rewinding the serving scope.
    pub async fn expose_stamped_head(
        &self, db: &DbRef, retry: [u8; 32], expected: HeadVersion, evidence: RecordedCut,
    ) -> ReadResult<()> {
        let key = head_key(db);
        let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        let Some(pending) = PendingRestore::decode(&bytes) else {
            let (head, _, _, _, _) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            return if head.version >= expected { Ok(()) } else { Err(Refusal::Busy) };
        };
        let base = pending.base(db).ok_or(Refusal::Corrupted)?;
        let (working, epoch, cut, raw, last_seal) = decode(pending.working).ok_or(Refusal::Corrupted)?;
        let (Head::Cold(before), Head::Cold(after)) = (&base.head, &working.head) else { return Err(Refusal::Busy) };
        if pending.retry != retry || working.db != *db || working.version != expected || working.version <= base.version {
            return Err(Refusal::Busy);
        }
        if base.version.0.checked_add(1) != Some(epoch) || cut != evidence
            || before.cut.through.0.checked_add(1) != Some(after.cut.through.0)
            || before.cut.last_masking != after.cut.last_masking
        {
            return Err(Refusal::Corrupted);
        }
        let birth = split_birth(pending.working).ok_or(Refusal::Corrupted)?.0;
        self.write_head(&key, encode_with_birth(pending.predecessor_epoch, cut, raw, birth, last_seal),
            Condition::Matches(tag)).await.map_err(read_error)?;
        Ok(())
    }

    /// Publishes an awake restore's evidence into the head register's monotone restore chain.
    pub async fn publish_last_restore(&self, db: &DbRef, last_restore: &LastRestoreEvidence) -> ReadResult<()> {
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
            if bytes.starts_with(RESTORE_TAG) {
                return Err(Refusal::Busy);
            }
            let (prior, _) = split_birth(&bytes).ok_or(Refusal::Corrupted)?;
            let (head, epoch, cut, raw, last_seal) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            if head.db != *db { return Err(Refusal::Corrupted); }
            if let Some(existing) = decode_restores(db, prior.restores)? {
                if existing.last == *last_restore { return Ok(()); }
                if existing.last.marker_position() >= last_restore.marker_position() {
                    return Ok(());
                }
            }
            let next_restores = encode_restores(prior.restores, db, last_restore)?;
            let next = encode_with_birth(epoch, cut, raw, BirthEvidence { restores: &next_restores, ..prior }, last_seal);
            match self.write_head(&key, next, Condition::Matches(tag)).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(read_error(error)),
            }
        }
        Err(Refusal::Busy)
    }
}

fn take_option<T, const N: usize>(bytes: &mut &[u8], parse: impl FnOnce([u8; N]) -> T) -> Option<Option<T>> {
    let (tag, rest) = bytes.split_first()?;
    *bytes = rest;
    match tag {
        0 => Some(None),
        1 => {
            let (field, rest) = bytes.split_first_chunk::<N>()?;
            *bytes = rest;
            Some(Some(parse(*field)))
        }
        _ => None,
    }
}

/// The Logkeeper head, writer installation epoch and cut evidence share a conditional put.
pub(crate) fn decode(bytes: &[u8]) -> Option<(HeadRecord, u64, RecordedCut, &[u8], HeadVersion)> {
    let (_, bytes) = split_birth(bytes)?;
    let (encoded_epoch, bytes) = bytes.split_first_chunk::<8>()?;
    let (last_seal, mut record) = bytes.split_first_chunk::<8>()?;
    let last_seal = HeadVersion(u64::from_be_bytes(*last_seal));
    let epoch = u64::from_be_bytes(*encoded_epoch);
    let time_micros = take_option(&mut record, i64::from_be_bytes)?;
    let frame_digest = take_option(&mut record, |field: [u8; 32]| field)?;
    let pending = take_option(&mut record, |field: [u8; 16]| {
        let (position, time) = field.split_at(8);
        (Lsn(u64::from_be_bytes(position.try_into().unwrap())), i64::from_be_bytes(time.try_into().unwrap()))
    })?;
    let head = HeadRecord::decode(record)?;
    let valid = epoch > 0 && epoch <= last_seal.0 && last_seal <= head.version
        && pending.is_none_or(|(position, _)| position <= head.head.recorded())
        && (head.head.recorded() != Lsn(0) || frame_digest.is_none() && time_micros.is_none() && pending.is_none());
    valid.then_some((head, epoch, RecordedCut { time_micros, frame_digest, pending }, record, last_seal))
}

fn visible<'a>(bytes: &'a [u8], restore: Option<&RestoreTurn>) -> Result<(HeadRecord, u64, RecordedCut, &'a [u8], HeadVersion), RegisterError> {
    if !bytes.starts_with(RESTORE_TAG) {
        return decode(bytes).ok_or_else(malformed);
    }
    let pending = PendingRestore::decode(bytes).ok_or_else(malformed)?;
    let observed = decode(pending.working).ok_or_else(malformed)?;
    if !restore.is_some_and(|turn| turn.db == observed.0.db && (turn.retry, turn.predecessor_epoch) == (pending.retry, pending.predecessor_epoch)) {
        return Err(RegisterError::Busy);
    }
    Ok(observed)
}

pub fn decode_head_record(bytes: &[u8]) -> Option<HeadRecord> {
    decode(bytes).map(|(record, _, _, _, _)| record)
}

fn put_option(out: &mut Vec<u8>, present: bool) {
    out.push(u8::from(present));
}

/// The retained parent-certificate slot as the opaque carrier: its bytes are the slot's, unread.
fn parent_certificate(slot: &[u8]) -> rtdb_history::evidence::PlacedEvidence {
    rtdb_history::evidence::PlacedEvidence::framed(rtdb_history::evidence::EvidenceTag::CUT_CERTIFICATE, slot)
}

#[derive(Clone, Copy, Default)]
struct BirthEvidence<'a> {
    birth: &'a [u8],
    restores: &'a [u8],
    placement_mark: &'a [u8],
    parent_certificate: &'a [u8],
}

fn take_evidence(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = bytes.split_first_chunk::<4>()?;
    rest.split_at_checked(u32::from_be_bytes(*length) as usize)
}

fn split_birth(bytes: &[u8]) -> Option<(BirthEvidence<'_>, &[u8])> {
    let (extended, bytes) = if let Some(bytes) = bytes.strip_prefix(TAG_R79) {
        (true, bytes)
    } else {
        (false, bytes.strip_prefix(TAG)?)
    };
    let (_, bytes) = bytes.split_first_chunk::<HEADER_SIZE>()?;
    let (birth, bytes) = take_evidence(bytes)?;
    let (restores, bytes) = take_evidence(bytes)?;
    let (placement_mark, parent_certificate, bytes) = if extended {
        let (placement_mark, bytes) = take_evidence(bytes)?;
        let (parent_certificate, bytes) = take_evidence(bytes)?;
        if placement_mark.is_empty() && parent_certificate.is_empty() { return None; }
        (placement_mark, parent_certificate, bytes)
    } else {
        (&bytes[..0], &bytes[..0], bytes)
    };
    Some((BirthEvidence { birth, restores, placement_mark, parent_certificate }, bytes))
}

fn decode_birth(db: &DbRef, bytes: &[u8]) -> ReadResult<Option<SealedBirth>> {
    if bytes.is_empty() { return Ok(None); }
    let birth = SealedBirth::decode(bytes).map_err(|_| Refusal::Corrupted)?;
    if !birth.witness.genesis.db.same_database(db) { return Err(Refusal::Corrupted); }
    Ok(Some(birth))
}

fn decode_restores(db: &DbRef, bytes: &[u8]) -> ReadResult<Option<RestoreHeadEvidence>> {
    if bytes.is_empty() { return Ok(None); }
    let (sealed_bytes, rest) = take_evidence(bytes).ok_or(Refusal::Corrupted)?;
    let (count, mut rest) = rest.split_first_chunk::<4>().ok_or(Refusal::Corrupted)?;
    let count = u32::from_be_bytes(*count) as usize;
    let last = SealedRestore::decode(sealed_bytes).map_err(|_| Refusal::Corrupted)?;
    last.verify(db).map_err(|_| Refusal::Corrupted)?;
    let marker_version = last.marker_version().0;
    let mut prior = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let (at, next) = rest.split_first_chunk::<8>().ok_or(Refusal::Corrupted)?;
        let at = u64::from_be_bytes(*at);
        let (pos, mut next) = next.split_first_chunk::<8>().ok_or(Refusal::Corrupted)?;
        let position = u64::from_be_bytes(*pos);
        let time = take_option(&mut next, i64::from_be_bytes).ok_or(Refusal::Corrupted)?;
        rest = next;
        if at <= position || at >= marker_version || (position == 0 && time.is_some()) {
            return Err(Refusal::Corrupted);
        }
        let cap = time.map_or(rtdb_value::timestamp::Timestamp::MIN, rtdb_value::timestamp::Timestamp);
        prior.push(RestoreMark { position, cap, at });
    }
    if !rest.is_empty() { return Err(Refusal::Corrupted); }
    Ok(Some(RestoreHeadEvidence { last, prior }))
}

fn encode_restores(prior_bytes: &[u8], db: &DbRef, next: &LastRestoreEvidence) -> ReadResult<Vec<u8>> {
    next.verify(db).map_err(|_| Refusal::Corrupted)?;
    let existing = decode_restores(db, prior_bytes)?;
    if let Some(existing) = &existing {
        if existing.last == *next { return Ok(prior_bytes.to_vec()); }
        if existing.last.marker_position() >= next.marker_position()
            || existing.last.marker_version() >= next.marker_version()
            || next.previous_marker() != Some(existing.last.marker_version())
        {
            return Err(Refusal::Corrupted);
        }
    }
    let sealed_bytes = next.encode().map_err(|_| Refusal::Corrupted)?;
    let mut prior = Vec::new();
    if let Some(existing) = existing {
        for mark in existing.prior.into_iter().chain(std::iter::once(existing.last.mark())) {
            // A nested restore whose cap is at or below an earlier restore's cap subsumes its interval.
            if next.cap_position().0 <= mark.position && mark.at <= next.marker_version().0 {
                continue;
            }
            prior.push(mark);
        }
    }
    let count = u32::try_from(prior.len()).map_err(|_| Refusal::Corrupted)?;
    let sealed_len = u32::try_from(sealed_bytes.len()).map_err(|_| Refusal::Corrupted)?;
    let mut out = Vec::new();
    out.extend_from_slice(&sealed_len.to_be_bytes());
    out.extend_from_slice(&sealed_bytes);
    out.extend_from_slice(&count.to_be_bytes());
    for mark in &prior {
        out.extend_from_slice(&mark.at.to_be_bytes());
        out.extend_from_slice(&mark.position.to_be_bytes());
        let time = (mark.position > 0 && mark.cap != rtdb_value::timestamp::Timestamp::MIN).then_some(mark.cap.0);
        put_option(&mut out, time.is_some());
        if let Some(time) = time { out.extend_from_slice(&time.to_be_bytes()); }
    }
    decode_restores(db, &out)?;
    Ok(out)
}

#[cfg(test)]
fn encode(epoch: u64, cut: RecordedCut, record: &[u8]) -> Bytes {
    encode_with_birth(epoch, cut, record, BirthEvidence::default(), HeadRecord::decode(record).unwrap().version)
}

fn encode_with_birth(epoch: u64, cut: RecordedCut, record: &[u8], birth: BirthEvidence<'_>, last_seal: HeadVersion) -> Bytes {
    let mut bytes = Vec::new();
    let sections = [birth.birth, birth.restores, birth.placement_mark, birth.parent_certificate];
    let extended = !birth.placement_mark.is_empty() || !birth.parent_certificate.is_empty();
    bytes.extend_from_slice(if extended { TAG_R79 } else { TAG });
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    for evidence in &sections[..if extended { 4 } else { 2 }] {
        bytes.extend_from_slice(&(evidence.len() as u32).to_be_bytes());
        bytes.extend_from_slice(evidence);
    }
    bytes.extend_from_slice(&epoch.to_be_bytes());
    bytes.extend_from_slice(&last_seal.0.to_be_bytes());
    put_option(&mut bytes, cut.time_micros.is_some());
    if let Some(time) = cut.time_micros { bytes.extend_from_slice(&time.to_be_bytes()); }
    put_option(&mut bytes, cut.frame_digest.is_some());
    if let Some(digest) = cut.frame_digest { bytes.extend_from_slice(&digest); }
    put_option(&mut bytes, cut.pending.is_some());
    if let Some((position, time)) = cut.pending {
        bytes.extend_from_slice(&position.0.to_be_bytes());
        bytes.extend_from_slice(&time.to_be_bytes());
    }
    bytes.extend_from_slice(record);
    bytes.into()
}

impl ScopedHeadRegisters {
    async fn retire_row_deadlines(&self, next: &mut HeadRecord, current: &HeadRecord, through: Lsn) -> Result<(), RegisterError> {
        let mut annex = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
        let roots = match annex.row_deadline_append {
            Some(append) if append.at() <= through => {
                let log = self.source.get().and_then(|bound| bound.client.upgrade()).ok_or_else(malformed)?;
                decided_row_deadline_roots(log.as_ref(), &current.head, Some(through), &annex).await.map_err(unreadable)?
            }
            _ => annex.row_deadlines,
        };
        annex.retained_deadline_slots = roots.slots;
        annex.row_deadlines = RowDeadlineRoots { slots: None, fired: roots.fired };
        annex.row_deadline_append = None;
        next.annex = annex.encode();
        Ok(())
    }

    async fn settle_row_deadline_reservation(
        &self, next: &mut HeadRecord, current: &HeadRecord,
    ) -> Result<bool, RegisterError> {
        let mut annex = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
        if annex.row_deadline_append.is_none() { return Ok(false); }
        let through = next.head.recorded();
        let log = self.source.get().and_then(|bound| bound.client.upgrade()).ok_or_else(malformed)?;
        annex.row_deadlines = decided_row_deadline_roots(log.as_ref(), &current.head, Some(through), &annex)
            .await.map_err(unreadable)?;
        annex.row_deadline_append = None;
        next.annex = annex.encode();
        Ok(true)
    }

    async fn cut(&self, next: &HeadRecord, before: Option<&(HeadRecord, u64, RecordedCut, HeadVersion)>) -> Result<RecordedCut, RegisterError> {
        let at = next.head.recorded();
        let keeps_cut = matches!(next.head, Head::End {
            cause: logkeeper_contract::EndCause::Split { .. } | logkeeper_contract::EndCause::Moved { .. }, ..
        });
        if at == Lsn(0) || matches!(next.head, Head::End { .. }) && !keeps_cut { return Ok(RecordedCut::default()); }
        if let Some((current, _, cut, last_seal)) = before {
            if let Some(park) = self.park_cut(&next.db, *last_seal..=current.version, at) { return Ok(park); }
            if current.head.recorded() == at { return Ok(*cut); }
        }
        let Some(BoundLog { client: log, root_time: Some(root_time), .. }) = self.source.get()
            else { return Ok(RecordedCut::default()); };
        match (&next.head, before) {
            (Head::Hot { genesis, .. }, Some((current, _, cut, _))) => {
                let log = log.upgrade().ok_or_else(malformed)?;
                let segment = current.head.segment().ok_or_else(malformed)?;
                let Predecessor::Segment { id, end, chain, fence, .. } = &genesis.predecessor
                    else { return Err(malformed()); };
                if *id != segment.id || *end != at { return Err(malformed()); }
                let prefix = log.fenced_prefix(&segment, at, *chain, fence).map_err(unreadable)?;
                recovered_cut(&prefix, &segment, at, *cut).await
            }
            (Head::End { cause: EndCause::Split { .. } | EndCause::Moved { last: Some(_), .. },
                root: None, basis: RootBasis::Checkpoint(checkpoint), chain, .. }, Some((current, _, cut, _))) => {
                let log = log.upgrade().ok_or_else(malformed)?;
                let segment = current.head.segment().ok_or_else(malformed)?;
                let CheckpointEvidence::Sealed { genesis, fence_certificate } = &checkpoint.evidence
                    else { return Err(malformed()); };
                if *genesis != segment.genesis.header() || checkpoint.through != at || checkpoint.chain != *chain {
                    return Err(malformed());
                }
                let prefix = log.fenced_prefix(&segment, at, *chain, fence_certificate).map_err(unreadable)?;
                recovered_cut(&prefix, &segment, at, *cut).await
            }
            (Head::Cold(logkeeper_contract::ColdImage { root, .. }), _) => {
                let time_micros = root_time(root).map_err(|error| RegisterError::Failed(error.to_string()))?;
                Ok(RecordedCut { time_micros, ..RecordedCut::default() })
            }
            _ => Ok(RecordedCut::default()),
        }
    }
}

fn unreadable(error: Refusal) -> RegisterError {
    RegisterError::Failed(format!("Cannot record the fenced head cut: {error:?}"))
}

/// A Busy certificate step retains its progress in the borrowed prefix.
async fn resume_certification<T, F>(mut step: impl FnMut() -> F) -> Result<T, RegisterError>
where
    F: std::future::Future<Output = Result<T, Refusal>> + Send,
{
    loop {
        match step().await {
            Err(Refusal::Busy) => tokio::task::yield_now().await,
            result => return result.map_err(unreadable),
        }
    }
}

async fn recovered_cut(prefix: &FencedPrefix<'_>, segment: &SegmentRef, at: Lsn, previous: RecordedCut) -> Result<RecordedCut, RegisterError> {
    const PAGE: u64 = 32;
    let frame = |bytes: &[u8]| frame_evidence(bytes).map_err(|error| RegisterError::Failed(error.to_string()));
    let mut cut = RecordedCut { time_micros: previous.time_micros, ..RecordedCut::default() };
    let mut through = at;
    while through >= segment.genesis.base {
        let from = segment.genesis.base.0.max(through.0.saturating_sub(PAGE - 1));
        let page = resume_certification(move || prefix.read(Lsn(from), (through.0 - from + 1) as usize)).await?;
        let mut records: Vec<_> = page.records.into_iter().take_while(|(lsn, _)| *lsn <= through).collect();
        if records.last().is_none_or(|(lsn, _)| *lsn != through) || records.len() as u64 != through.0 - from + 1 {
            // Some batches exceed a read's byte limit. Read the required suffix directly in that case.
            records = resume_certification(move || prefix.read(through, 1)).await?.records;
            if records.first().is_none_or(|(lsn, _)| *lsn != through) { return Err(malformed()); }
            records.truncate(1);
        }
        let first = records.first().ok_or_else(malformed)?.0;
        for (lsn, record) in records.into_iter().rev() {
            let batch = resume_certification(move || prefix.plain_batch(lsn)).await?;
            crate::segment_log::commitment::verify_opening(segment, lsn, &record, &batch)
                .map_err(|error| RegisterError::Failed(error.to_string()))?;
            let (digest, time) = frame(&record.bytes)?;
            if lsn == at { cut.frame_digest = Some(digest); }
            match time {
                FrameTime::Control => {}
                FrameTime::Batch(time) => {
                    cut.time_micros = Some(time);
                    return Ok(cut);
                }
                FrameTime::Pending(time) => {
                    cut.pending = Some((lsn, time));
                }
                FrameTime::Terminal(original) => {
                    let time = if original >= segment.genesis.base {
                        let page = resume_certification(move || prefix.read(original, 1)).await?;
                        let (_, record) = page.records.first().filter(|(lsn, _)| *lsn == original).ok_or_else(malformed)?;
                        let batch = resume_certification(move || prefix.plain_batch(original)).await?;
                        crate::segment_log::commitment::verify_opening(segment, original, record, &batch)
                            .map_err(|error| RegisterError::Failed(error.to_string()))?;
                        let (_, FrameTime::Pending(time)) = frame(&record.bytes)? else { return Err(malformed()); };
                        time
                    } else {
                        previous.pending.filter(|(lsn, _)| *lsn == original).ok_or_else(malformed)?.1
                    };
                    cut.time_micros = Some(time);
                    return Ok(cut);
                }
            }
        }
        through = Lsn(first.0 - 1);
    }
    cut.pending = cut.pending.or(previous.pending);
    Ok(cut)
}

fn malformed() -> RegisterError { RegisterError::Failed("Invalid RTDB head register".into()) }

impl Objects for ScopedHeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            if let Some(head) = self.seal_read_head(key) {
                return Ok(Some(head));
            }
            let Some((bytes, tag)) = self.store.get(key).await? else { return Ok(None) };
            if let Some(receipt) = UnbornFenceReceipt::decode(&bytes) {
                if key != head_key(&receipt.child) { return Err(malformed()); }
                return Ok(Some((bytes, tag)));
            }
            let turn = self.restore_turn_for_key(key);
            let (_, _, _, raw, _) = visible(&bytes, turn.as_ref())?;
            Ok(Some((Bytes::copy_from_slice(raw), tag)))
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let mut next = match HeadSlot::decode(&bytes).ok_or_else(malformed)? {
                HeadSlot::Head(record) => record,
                HeadSlot::RetiredUnborn(receipt) => {
                    if key != head_key(&receipt.child) || condition != Condition::Absent { return Err(malformed()); }
                    return self.store.put_if(key, bytes, condition).await;
                }
            };
            if key != head_key(&next.db) { return Err(malformed()); }
            if condition == Condition::Absent && next.version > HeadVersion(1) {
                if let Head::Hot { genesis, .. } = &next.head {
                    return self.publish_live_move(key, &next, genesis, bytes).await;
                }
                let adoption = self.adoption_for(&next.db).ok_or_else(malformed)?;
                let birth = adoption.verify(&next).map_err(unreadable)?;
                let next = HeadRecord { annex: adoption.annex.clone(), ..next };
                let birth = encode_with_birth(next.version.0, adoption.cut, &next.bytes(), birth, next.version);
                let cut = adoption.cut;
                if cut.pending.is_some() || next.head.recorded() == Lsn(0) && cut != RecordedCut::default() {
                    return Err(malformed());
                }
                return self.write_head(key, birth, condition).await;
            }
            let turn = self.restore_turn(&next.db);
            let roll = match &next.head {
                Head::Hot { writer, .. } => self.rolling_from_for(writer),
                _ => None,
            };
            let prior = match &condition {
                Condition::Matches(expected) => {
                    let Some((before, tag)) = self.store.get(key).await? else { return Err(RegisterError::Lost); };
                    if &tag != expected { return Err(RegisterError::Lost); }
                    Some(before)
                }
                _ => None,
            };
            let before = prior.as_deref().map(|bytes| {
                let (head, epoch, cut, _, last_seal) = visible(bytes, turn.as_ref())?;
                if head.db != next.db { return Err(malformed()); }
                Ok((head, epoch, cut, last_seal))
            }).transpose()?;
            let mut birth = if let Some(prior) = prior.as_deref() {
                let working = PendingRestore::decode(prior).map_or(prior, |pending| pending.working);
                split_birth(working).ok_or_else(malformed)?.0
            } else { BirthEvidence::default() };
            if let Some((current, epoch, cut, last_seal)) = &before
                && current.nonce == next.nonce
                && Versioned::from(current.clone()).differs_only_by_annex(&Versioned::from(next.clone()))
            {
                if prior.as_deref().is_some_and(|prior| prior.starts_with(RESTORE_TAG)) {
                    return Err(RegisterError::Busy);
                }
                let annex = encode_with_birth(*epoch, *cut, &bytes, birth, *last_seal);
                return self.write_head(key, annex, condition).await;
            }
            let fork_evidence = match &next.head {
                Head::Cold(image) if condition == Condition::Absent
                    && matches!(image.basis, logkeeper_contract::RootBasis::Fork { .. }) =>
                    self.fork_head_evidence(&next.db, logkeeper_contract::root_digest(&image.root)),
                _ => None,
            };
            if let Some((_, certificate)) = &fork_evidence {
                birth.parent_certificate = certificate;
            }
            let bytes = if let Some(through) = terminal_end(&next.head) {
                let (current, ..) = before.as_ref().ok_or_else(malformed)?;
                self.retire_row_deadlines(&mut next, current, through).await?;
                Bytes::from(next.bytes())
            } else if let Some((current, ..)) = &before
                && matches!(current.head, Head::Hot { .. })
                && matches!(next.head, Head::Cold(_) | Head::Hot { .. } | Head::End { cause: logkeeper_contract::EndCause::Moved { .. }, .. })
                && self.settle_row_deadline_reservation(&mut next, current).await?
            {
                Bytes::from(next.bytes())
            } else if let Some((roots, _)) = fork_evidence.as_ref() {
                let mut annex = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
                annex.row_deadlines = *roots;
                next.annex = annex.encode();
                Bytes::from(next.bytes())
            } else {
                bytes
            };
            let cut = self.cut(&next, before.as_ref()).await?;
            if let Some((turn, prior)) = turn.zip(prior.as_deref()) {
                if let Some(pending) = PendingRestore::decode(prior) {
                    let base = pending.base(&next.db).ok_or_else(malformed)?;
                    let epoch = base.version.0.checked_add(1).ok_or_else(malformed)?;
                    let bytes = if matches!(next.head, Head::Cold(..))
                        && let Some(roots) = self.restore_row_deadlines_for(&next.db)
                    {
                        let mut annex = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
                        annex.row_deadlines = roots;
                        annex.row_deadline_append = None;
                        next.annex = annex.encode();
                        Bytes::from(next.bytes())
                    } else {
                        bytes
                    };
                    let working = encode_with_birth(epoch, cut, &bytes, birth, next.version);
                    let staged = PendingRestore { working: &working, ..pending }.encode()?;
                    return self.write_head(key, staged, condition).await;
                }
                let current = &before.as_ref().ok_or_else(malformed)?.0;
                let working = encode_with_birth(next.version.0, cut, &bytes, birth, next.version);
                let base = match (&current.head, &next.head) {
                    (Head::Hot { .. }, Head::Cold(..)) if turn.parking => Some(working.as_ref()),
                    (Head::Cold(..), Head::Hot { .. }) if !turn.parking => Some(prior),
                    _ => None,
                };
                if let Some(base) = base {
                    let staged = PendingRestore { retry: turn.retry, predecessor_epoch: turn.predecessor_epoch, base, working: &working }.encode()?;
                    return self.write_head(key, staged, condition).await;
                }
            }
            let epoch = match (roll, before.as_ref(), &next.head) {
                (Some(segment), Some((before, epoch, _, _)), Head::Hot { writer, .. })
                    if matches!(before.head, Head::Hot { segment: from, writer: previous, .. } if from == segment && previous == *writer) => *epoch,
                (Some(_), _, _) => return Err(RegisterError::Lost),
                (None, _, _) => next.version.0,
            };
            self.write_head(key, encode_with_birth(epoch, cut, &bytes, birth, next.version), condition).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::MemoryRegisters;
    use logkeeper_contract::{CellId, DbId, EMPTY_CHAIN, PoolId, RootBasis};

    struct UnacknowledgedHead {
        observed: Result<Option<(Bytes, Tag)>, RegisterError>,
    }

    impl Objects for UnacknowledgedHead {
        fn get<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
            Box::pin(std::future::ready(self.observed.clone()))
        }

        fn put_if<'a>(&'a self, _: &'a str, _: Bytes, _: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
            Box::pin(std::future::ready(Err(RegisterError::Ambiguous)))
        }
    }

    #[tokio::test]
    async fn an_unacknowledged_head_write_wins_only_on_exact_readback() {
        let next = Bytes::from_static(b"written head and annex");
        let tag = Tag("observed".into());
        for (observed, expected) in [
            (Ok(Some((next.clone(), tag.clone()))), Ok(tag.clone())),
            (Ok(Some((Bytes::from_static(b"different head"), tag))), Err(RegisterError::Ambiguous)),
            (Ok(None), Err(RegisterError::Ambiguous)),
            (Err(RegisterError::Busy), Err(RegisterError::Ambiguous)),
        ] {
            let registers = ScopedHeadRegisters::new(Arc::new(UnacknowledgedHead { observed }));
            assert_eq!(registers.write_head("head", next.clone(), Condition::Absent).await, expected);
        }
    }

    #[tokio::test]
    async fn busy_certification_resumes_the_same_operation() {
        let mut steps = [Err(Refusal::Busy), Err(Refusal::Busy), Ok(Lsn(17))].into_iter();
        let recovered = resume_certification(|| std::future::ready(steps.next().unwrap())).await;
        assert!(matches!(recovered, Ok(Lsn(17))));
        assert!(steps.next().is_none());
    }

    #[test]
    fn a_head_without_the_unique_write_tag_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut before_feed = b"rtdb/head-scope/v3\0".to_vec();
        before_feed.extend_from_slice(&current[TAG.len() + 16..]);
        assert_eq!(decode_head_record(&before_feed), None);
        assert_eq!(decode_head_record(&current), Some(record));
    }

    #[test]
    fn a_head_with_a_scope_but_without_the_recorded_cut_format_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let mut legacy = b"rtdb/head-scope/v1\0".to_vec();
        legacy.extend_from_slice(&1u64.to_be_bytes());
        legacy.extend_from_slice(&record.bytes());
        assert_eq!(decode_head_record(&legacy), None);
        assert_eq!(decode_head_record(&encode(1, RecordedCut::default(), &record.bytes())), Some(record));
    }

    #[test]
    fn a_head_without_the_private_restore_format_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let mut bytes = encode(1, RecordedCut::default(), &record.bytes()).to_vec();
        bytes[b"rtdb/head-scope/v".len()] = b'2';
        assert_eq!(decode_head_record(&bytes), None);
    }

    #[test]
    fn a_scoped_head_before_the_annex_cutover_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let mut bytes = encode(1, RecordedCut::default(), &record.bytes()).to_vec();
        bytes[b"rtdb/head-scope/v".len()] = b'5';
        assert_eq!(decode_head_record(&bytes), None);
    }

    #[test]
    fn a_scoped_head_without_the_loss_evidence_slot_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v6\0".to_vec();
        legacy.extend_from_slice(&current[TAG.len()..TAG.len() + 20]);
        legacy.extend_from_slice(&current[TAG.len() + 24..]);
        assert_eq!(decode_head_record(&current), Some(record));
        assert_eq!(decode_head_record(&legacy), None);
    }

    #[test]
    fn scoped_heads_and_private_restores_refuse_legacy_publication_pointers() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v12\0".to_vec();
        legacy.extend_from_slice(&current[TAG.len()..TAG.len() + HEADER_SIZE]);
        legacy.extend_from_slice(&[0u8; 24]);
        legacy.extend_from_slice(&current[TAG.len() + HEADER_SIZE..]);
        assert!(decode_head_record(&legacy).is_none());

        let pending = PendingRestore { retry: [4; 32], predecessor_epoch: 1, base: &current, working: &current }.encode().unwrap();
        let mut legacy = b"rtdb/head-restore/v7\0".to_vec();
        legacy.extend_from_slice(&pending[RESTORE_TAG.len()..RESTORE_TAG.len() + HEADER_SIZE]);
        legacy.extend_from_slice(&[0u8; 24]);
        legacy.extend_from_slice(&pending[RESTORE_TAG.len() + HEADER_SIZE..]);
        assert!(PendingRestore::decode(&legacy).is_none());
    }

    #[test]
    fn scoped_heads_and_private_restores_refuse_the_format_before_pending_publication() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v7\0".to_vec();
        legacy.extend_from_slice(&current[TAG.len()..TAG.len() + 16]);
        legacy.extend_from_slice(&current[TAG.len() + HEADER_SIZE..]);
        assert_eq!(decode_head_record(&legacy), None);

        let pending = PendingRestore { retry: [4; 32], predecessor_epoch: 1, base: &current, working: &current }.encode().unwrap();
        let mut legacy = b"rtdb/head-restore/v4\0".to_vec();
        legacy.extend_from_slice(&pending[RESTORE_TAG.len()..RESTORE_TAG.len() + 16]);
        legacy.extend_from_slice(&pending[RESTORE_TAG.len() + HEADER_SIZE..]);
        assert!(PendingRestore::decode(&legacy).is_none());
    }

    #[test]
    fn a_scoped_head_without_the_restore_evidence_slot_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v9\0".to_vec();
        legacy.extend_from_slice(&current[TAG.len()..TAG.len() + HEADER_SIZE + 8]);
        legacy.extend_from_slice(&current[TAG.len() + HEADER_SIZE + 12..]);
        assert_eq!(decode_head_record(&current), Some(record));
        assert_eq!(decode_head_record(&legacy), None);
    }

    #[test]
    fn a_scoped_head_without_authenticated_restore_openings_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v11\0".to_vec();
        legacy.extend_from_slice(&current[TAG.len()..]);
        assert_eq!(decode_head_record(&current), Some(record));
        assert_eq!(decode_head_record(&legacy), None);

        let pending = PendingRestore { retry: [4; 32], predecessor_epoch: 1, base: &current, working: &current }.encode().unwrap();
        let mut legacy_restore = b"rtdb/head-restore/v6\0".to_vec();
        legacy_restore.extend_from_slice(&pending[RESTORE_TAG.len()..]);
        assert!(PendingRestore::decode(&legacy_restore).is_none());
    }

    #[tokio::test]
    async fn an_adopted_head_keeps_the_source_cut_time_and_digest() {
        let store = MemoryRegisters::new();
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("destination").unwrap(), db: DbId(2) };
        let key = head_key(&db);
        let tag = store.put_if(&key, Bytes::new(), Condition::Absent).await.unwrap();
        let through = Lsn(7);
        let cut = RecordedCut::parked(Some(113), [5; 32]);
        let source = HeadObservation {
            head: Versioned { version: HeadVersion(3), annex: Bytes::new(), value: Head::End {
                end: through, root: Some(Bytes::new()), chain: EMPTY_CHAIN, basis: RootBasis::Empty,
                last_masking: Lsn(0), cause: EndCause::Moved { to: (db.pool.clone(), db.db), last: None },
            } },
            writer_epoch: 2, last_seal: HeadVersion(3), cut,
            register: Some(ObservedRegister {
                key, raw: Bytes::new(), tag, birth: Bytes::new(), restores: Bytes::new(),
                placement_mark: Bytes::new(), parent_certificate: Bytes::new(),
            }),
        };

        let adoption = source.for_adoption(&db, through, HeadVersion(4), None, None, None).unwrap();
        assert_eq!(adoption.through, Lsn(7));
        assert_eq!(adoption.cut, cut);
    }

    #[test]
    fn adoption_authenticates_an_inherited_version_above_the_predecessor_lsn() {
        use crate::sealed_frame::{SealedFrames, tests::test_genesis};
        use logkeeper_contract::{Checkpoint, Signer, chain_base, fork_chain, plain_root};
        use rtdb_history::{
            frame_header::{FrameCoordinates, FrameHeader, FrameOpening, hiding_digest, record_leaf},
            lineage::{Birth, ForkOrigin, ForkPoint, ForkedBirth},
        };
        use rtdb_value::{coord::{Cut, DatabaseId, TimedCut}, timestamp::Timestamp};

        let signer = Signer::generate().unwrap();
        let mut genesis = test_genesis(&signer, Lsn(8));
        let mut parent = test_genesis(&signer, Lsn(1));
        parent.db.db = DbId(1);
        let cap = Lsn(7);
        let parent_seal = BatchSeal::sign_batch(&signer, parent.id(), cap, Lsn(0), chain_base(parent.id()), [4; 32], [5; 32], cap);
        let checkpoint = Checkpoint {
            db: parent.db.clone(), through: cap, chain: parent_seal.chain, root: [6; 32], last_masking: Lsn(0),
            evidence: CheckpointEvidence::Committed { genesis: parent.header(), batch_seal: parent_seal },
        };
        let chain = fork_chain(&checkpoint, cap);
        genesis.predecessor = Predecessor::Root {
            digest: [7; 32], through: cap, chain, basis: RootBasis::Fork { parent: Box::new(checkpoint), cap },
        };
        let birth = Birth::Forked(ForkedBirth::new(
            DatabaseId(genesis.db.db.0.to_be_bytes()),
            ForkOrigin::Branch { from: ForkPoint {
                cut: TimedCut { basis: Cut::new(parent.db.db.0.to_be_bytes(), 47), system_time: Timestamp(113) },
                filter: None,
            } },
        ).unwrap());
        let opening = FrameOpening {
            header: FrameHeader::Genesis { segment: genesis.id(), tenancy: None, birth, coordinates: FrameCoordinates::aligned(40), digest: hiding_digest(&[8; 32], b"birth") },
            record_leaf: record_leaf(&[8; 32], b"birth"),
        };
        let root = plain_root(genesis.base, [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), genesis.base, cap, chain, [9; 32], root, genesis.base);
        let db = DbRef { pool: PoolId::new("destination").unwrap(), ..genesis.db.clone() };
        let batch = SealedFrames::open(WriterSeal { genesis, seal: Some(seal) }, vec![opening]).unwrap();
        let birth = SealedBirth::from_batch(batch).unwrap().encode().unwrap();
        let database = db.db.0.to_be_bytes();
        assert!(SealedBirth::authenticates_fork_birth(&birth, database, Version(47), Some(113)));
        assert!(!SealedBirth::authenticates_fork_birth(&birth, database, Version(7), Some(113)));
        let through = Lsn(8);
        let next = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db: db.clone(),
            version: HeadVersion(4), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage {
                cut: logkeeper_contract::Cut { through, chain: seal.chain, last_masking: Lsn(0) },
                root: Bytes::new(), basis: RootBasis::Empty,
            }),
        };
        let mut adoption = AdoptedHead {
            db, through, version: next.version, cut: RecordedCut::default(), annex: Bytes::new(),
            origin: Some(BirthOrigin::Fork(Uuid::from_u128(1))), inherited_version: Some(Version(47)),
            floor_frame: None, birth: birth.into(), restores: Bytes::new(),
            placement_mark: Bytes::new(), parent_certificate: Bytes::new(),
        };
        assert!(adoption.verify(&next).is_ok());
        adoption.inherited_version = Some(Version(7));
        assert!(matches!(adoption.verify(&next), Err(Refusal::InvalidBasis)));
    }

    #[tokio::test]
    async fn a_move_cannot_create_an_inherited_head_with_empty_birth_bytes() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("destination").unwrap(), db: DbId(2) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db: db.clone(),
            version: HeadVersion(4), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(3), chain: EMPTY_CHAIN, last_masking: Lsn(0) }, root: Bytes::new(), basis: RootBasis::Empty }),
        };
        let adoption = AdoptedHead {
            db: db.clone(), through: Lsn(3), version: record.version, cut: RecordedCut::default(),
            annex: Bytes::new(), origin: Some(BirthOrigin::Fork(Uuid::from_u128(1))), inherited_version: None,
            floor_frame: None, birth: Bytes::new(), restores: Bytes::new(), placement_mark: Bytes::new(), parent_certificate: Bytes::new(),
        };
        let key = head_key(&db);
        let _adoption = registers.scope_adoption(adoption);
        assert!(registers.put_if(&key, record.bytes().into(), Condition::Absent).await.is_err());
        assert!(store.get(&key).await.unwrap().is_none());
    }

    #[test]
    fn placement_marks_and_parent_certificates_use_a_sparse_scoped_head_envelope() {
        let sections = BirthEvidence {
            placement_mark: &[1, 2, 3], parent_certificate: &[4, 5, 6], ..Default::default()
        };
        let wire = encode_with_birth(5, RecordedCut::default(), b"head", sections, HeadVersion(7));
        assert!(wire.starts_with(TAG_R79));
        let (opened, _) = split_birth(&wire).unwrap();
        assert_eq!(opened.placement_mark, sections.placement_mark);
        assert_eq!(opened.parent_certificate, sections.parent_certificate);
        let empty = encode_with_birth(5, RecordedCut::default(), b"head", BirthEvidence::default(), HeadVersion(7));
        assert!(empty.starts_with(TAG));
    }

    #[tokio::test]
    async fn an_old_head_without_a_writer_installation_epoch_is_refused() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            db: db.clone(), feed_key: logkeeper_contract::FeedKey::for_database(db.db), version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let bytes = Bytes::from(record.bytes());
        store.put_if(&head_key(&db), bytes, Condition::Absent).await.unwrap();
        assert_eq!(registers.read(&db, None).await, Err(Refusal::Corrupted));
    }

    #[tokio::test]
    async fn explicit_restore_turn_isolates_pending_restore_from_ordinary_reads() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            db: db.clone(), feed_key: logkeeper_contract::FeedKey::for_database(db.db), version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let pending = PendingRestore { retry: [9; 32], predecessor_epoch: 1, base: &current, working: &current }.encode().unwrap();
        store.put_if(&head_key(&db), pending, Condition::Absent).await.unwrap();

        let turn = RestoreTurn { db: db.clone(), retry: [9; 32], predecessor_epoch: 1, parking: false };
        let wrong = RestoreTurn { retry: [8; 32], ..turn.clone() };
        assert_eq!(registers.read(&db, None).await, Err(Refusal::Busy));
        assert_eq!(registers.read(&db, Some(&wrong)).await, Err(Refusal::Busy));
        assert_eq!(registers.read(&db, Some(&turn)).await.unwrap().head.version, HeadVersion(1));
    }

    /// §2.10-H.19 G11 (unrun): the eraser reads a pending rewind whoever restores, and only a working segment fenced
    /// empty at the rewind's position returns the register to its base.
    #[tokio::test]
    async fn a_pending_rewind_is_read_by_the_eraser_and_cancelled_only_when_fenced_empty() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            db: db.clone(), feed_key: logkeeper_contract::FeedKey::for_database(db.db), version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let pending = PendingRestore { retry: [9; 32], predecessor_epoch: 1, base: &current, working: &current }.encode().unwrap();
        store.put_if(&head_key(&db), pending, Condition::Absent).await.unwrap();

        let (base, working, epoch) = registers.pending_restore(&db).await.unwrap().unwrap();
        assert_eq!((base.version, working.version, epoch), (HeadVersion(1), HeadVersion(1), 1));
        assert_eq!(registers.cancel_fenced_empty_restore(&db, [9; 32], Lsn(5), Lsn(5)).await, Err(Refusal::Corrupted),
            "a fence that holds the frame is exposed, never cancelled");
        assert_eq!(registers.cancel_fenced_empty_restore(&db, [9; 32], Lsn(5), Lsn(4)).await, Err(Refusal::Corrupted),
            "a Cold working head has no segment to have fenced");
        registers.cancel_fenced_empty_restore(&db, [8; 32], Lsn(5), Lsn(4)).await.unwrap();
        assert!(registers.pending_restore(&db).await.unwrap().is_some(), "another retry's rewind is left alone");
    }

    #[tokio::test]
    async fn explicit_scoped_guards_share_with_the_client_and_release_on_drop() {
        let store = Arc::new(MemoryRegisters::new());
        let parent = Arc::new(ScopedHeadRegisters::new(store));
        let child = Arc::clone(&parent);
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(2) };
        let cut = RecordedCut::parked(Some(42), [7; 32]);
        let guard = parent.scope_park_cut(db.clone(), HeadVersion(3), Lsn(5), cut);
        assert_eq!(child.park_cut(&db, HeadVersion(1)..=HeadVersion(3), Lsn(5)), Some(cut));
        assert_eq!(child.park_cut(&db, HeadVersion(1)..=HeadVersion(2), Lsn(5)), None);
        drop(guard);
        assert_eq!(child.park_cut(&db, HeadVersion(1)..=HeadVersion(3), Lsn(5)), None);

        let writer = [3u8; 32];
        let other = [4u8; 32];
        let seg = SegmentId(u128::from_be_bytes([5u8; 16]));
        let roll_guard = parent.scope_roll(seg, writer);
        assert_eq!(child.rolling_from_for(&writer), Some(seg));
        assert_eq!(child.rolling_from_for(&other), None);
        drop(roll_guard);
        assert_eq!(child.rolling_from_for(&writer), None);
    }
}
