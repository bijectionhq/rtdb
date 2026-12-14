mod annex_records;
pub use annex_records::{checked_control_body, control_record_key};

use std::sync::{Arc, Mutex, OnceLock, Weak};

use bytes::Bytes;
use logkeeper::{Condition, FencedPrefix, Log, RegisterError, Objects, Tag, head_key};
use logkeeper::seal_plan::{Planned, Recovered, check_planned, check_seal_inputs, successor};
use logkeeper_contract::{BatchSeal, BoxFuture, CheckpointEvidence, DbRef, Digest32, EndCause, Head, HeadRecord, HeadSlot, HeadVersion, Lsn, Predecessor, ReadResult, RootBasis, Scope, SegmentReads, Refusal, SegmentId, SegmentRef, UnbornFenceReceipt, Versioned};
use logkeeper_contract::{Ending, IdentityVerifier, Next, RootFetch, Sealed, UnknownCause, WriteError, WriteResult};
use logkeeper_proto::{CasOutcome, settle};
use rtdb_history::frame_facts::{AlignedFacts, FenceTime, FrameFacts};
use rtdb_history::lineage::RestoreMark;
use rtdb_value::coord::{Cut, Version};
use rtdb_value::error::Anomaly;
use crate::{sealed_frame::{SealedBirth, SealedRestore, SignedHomeBoundary}, writer_seal::WriterSeal};
use uuid::Uuid;

use crate::deadline::{RowDeadlineRoots, decided_row_deadline_roots, terminal_end};
use crate::head_annex::{ControlDigest, HeadAnnex};
use crate::segment_log::commitment::verify_opening;

const TAG: &[u8] = b"rtdb/head-scope/v13\0";
#[cfg(test)]
const TAG_R79: &[u8] = b"rtdb/head-scope/v14\0";
const TAG_EPOCH_PREDECESSOR: &[u8] = b"rtdb/head-scope/v15\0";

const RESTORE_TAG: &[u8] = b"rtdb/head-restore/v8\0";

const HEADER_SIZE: usize = 16;

/// Maximum CAS attempts for a single head register update before returning `Refusal::Busy` (I04-46).
const MAX_HEAD_CAS_ATTEMPTS: usize = 16;

pub(crate) fn requires_terminal_predecessor(next: &Next) -> bool {
    matches!(next, Next::End(_))
}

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
    parks: Vec<(u64, ParkBinding)>,
    terminal: Vec<(u64, DbRef, Ending, PreparedTerminal)>,
    resumes: Vec<(u64, DbRef, HeadVersion)>,
    restore_row_deadlines: Vec<(u64, DbRef, RowDeadlineRoots)>,
    fork_row_deadlines: Vec<(u64, DbRef, Digest32, RowDeadlineRoots)>,
    seal_read_heads: Vec<(u64, ObservedRegister)>,
}

#[derive(Clone)]
struct ParkBinding {
    db: DbRef,
    version: HeadVersion,
    position: Lsn,
    cut: RecordedCut,
    control: Option<ControlDigest>,
}

#[derive(Clone, Copy)]
struct PreparedTerminal {
    predecessor: HeadVersion,
    control: ControlDigest,
}

#[derive(Clone, Copy)]
enum PreparedSeal {
    Terminal(PreparedTerminal),
    Move { predecessor: HeadVersion, control: ControlDigest },
}

enum ScopeKind {
    Restore,
    Roll,
    ParkCut,
    Terminal,
    Resume,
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
            ScopeKind::ParkCut => scopes.parks.retain(|(id, _)| *id != self.id),
            ScopeKind::Terminal => scopes.terminal.retain(|(id, ..)| *id != self.id),
            ScopeKind::Resume => scopes.resumes.retain(|(id, _, _)| *id != self.id),
            ScopeKind::RestoreRowDeadlines => scopes.restore_row_deadlines.retain(|(id, _, _)| *id != self.id),
            ScopeKind::ForkRowDeadlines => scopes.fork_row_deadlines.retain(|(id, _, _, _)| *id != self.id),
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

pub(crate) fn move_refusal(id: Uuid) -> Refusal {
    Refusal::JudgeRefused { code: crate::errors::MOVING.name.to_owned(), detail: id.to_string() }
}

pub(crate) fn read_error(error: RegisterError) -> Refusal {
    match error {
        RegisterError::Busy | RegisterError::Lost => Refusal::Busy,
        RegisterError::Refused { code, detail } => Refusal::JudgeRefused { code, detail },
        RegisterError::Ambiguous | RegisterError::Failed(_) => Refusal::Unreachable,
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecordedCut {
    pub time_micros: Option<i64>,
    pub frame_digest: Option<Digest32>,
    pub(crate) pending: Option<(Lsn, i64)>,
}

impl RecordedCut {
    pub fn parked(time_micros: Option<i64>, frame_digest: Digest32) -> Self {
        Self { time_micros, frame_digest: Some(frame_digest), pending: None }
    }
}

pub struct HeadObservation {
    pub head: Versioned<Head>,
    pub writer_epoch: u64,
    pub last_seal: HeadVersion,
    pub cut: RecordedCut,
    register: Option<ObservedRegister>,
    facts: &'static dyn FrameFacts,
}

impl std::fmt::Debug for HeadObservation {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("HeadObservation")
            .field("head", &self.head)
            .field("writer_epoch", &self.writer_epoch)
            .field("last_seal", &self.last_seal)
            .field("cut", &self.cut)
            .field("register", &self.register)
            .finish()
    }
}

impl PartialEq for HeadObservation {
    fn eq(&self, other: &Self) -> bool {
        self.head == other.head && self.writer_epoch == other.writer_epoch && self.last_seal == other.last_seal
            && self.cut == other.cut && self.register == other.register
    }
}

impl Eq for HeadObservation {}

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
    epoch_predecessor: Option<(u64, Digest32)>,
    tag: Tag,
}

#[derive(Clone, Copy)]
pub enum BirthOrigin {
    Fork(Uuid),
    DeclaredLoss(Uuid),
}

impl HeadObservation {
    pub fn facts(&self) -> &'static dyn FrameFacts { self.facts }

    /// The authenticated predecessor of the logical Hot seal. An in-place segment roll keeps it.
    pub fn epoch_predecessor(&self) -> Option<Digest32> {
        let (epoch, digest) = self.register.as_ref()?.epoch_predecessor?;
        (epoch == self.writer_epoch && matches!(&self.head.value, Head::Hot { .. })).then_some(digest)
    }



    pub fn from_parts(head: Versioned<Head>, writer_epoch: u64, last_seal: HeadVersion, cut: RecordedCut) -> Self {
        Self { head, writer_epoch, last_seal, cut, register: None, facts: &AlignedFacts }
    }

    pub(crate) fn feed_key(&self) -> ReadResult<Option<logkeeper_contract::FeedKey>> {
        self.register.as_ref().map(|register| {
            HeadRecord::decode(&register.raw).map(|record| record.feed_key).ok_or(Refusal::Corrupted)
        }).transpose()
    }

    pub fn birth(&self, db: &DbRef) -> ReadResult<Option<SealedBirth>> {
        decode_birth(db, self.register.as_ref().map_or(&[], |register| register.birth.as_ref()))
    }

    pub fn fork_birth(&self, db: &DbRef) -> ReadResult<Option<SealedBirth>> {
        Ok(self.birth(db)?.filter(SealedBirth::is_forked))
    }

    pub fn last_restore(&self, db: &DbRef) -> rtdb_value::error::Result<Option<LastRestoreEvidence>> {
        Ok(decode_restores(db, self.register.as_ref().map_or(&[], |register| register.restores.as_ref()), self.facts())?
            .map(|evidence| evidence.last))
    }

    pub fn undone_restore(&self, db: &DbRef, version: rtdb_value::coord::Version) -> rtdb_value::error::Result<Option<RestoreMark>> {
        Ok(decode_restores(db, self.register.as_ref().map_or(&[], |register| register.restores.as_ref()), self.facts())?
            .and_then(|evidence| evidence.undone(version.0)))
    }

    /// Revalidates the parked head whose complete envelope the move CAS will preserve.
    pub fn verify_move_evidence(
        &self, source: &DbRef, inherited_version: Option<Version>, origin: Option<BirthOrigin>,
        floor_frame: Option<&SignedHomeBoundary>,
    ) -> rtdb_value::error::Result<()> {
        let invalid = || crate::log_error(Refusal::InvalidBasis);
        let corrupted = || crate::log_error(Refusal::Corrupted);
        if self.head.pool != source.pool || !matches!(self.head.value, Head::Cold(_)) {
            return Err(invalid());
        }
        let register = self.register.as_ref().ok_or_else(invalid)?;
        let record = HeadRecord::decode(&register.raw).ok_or_else(corrupted)?;
        if record.db != *source || Versioned::from(record) != self.head {
            return Err(invalid());
        }
        let through = self.head.value.recorded();
        let annex = HeadAnnex::decode(&self.head.annex).ok_or_else(corrupted)?;
        match floor_frame {
            None if annex.floor.position == 0 => {}
            Some(boundary) if annex.floor.position > 0 => {
                let at = boundary.position();
                let cut = Cut::new(source.db.0.to_be_bytes(), annex.floor.position);
                if cut != boundary.cut() {
                    return Err(invalid());
                }
                let frame = boundary.frame();
                frame.require_home_cut(cut, at, self.facts()).map_err(|error| {
                    if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED { error } else { invalid() }
                })?;
                if at > through || annex.floor_lsn.is_some_and(|bound| bound > at)
                    || !frame.witness.genesis.db.same_database(source)
                {
                    return Err(invalid());
                }
            }
            _ => return Err(invalid()),
        }
        let birth = decode_birth(source, &register.birth).map_err(crate::log_error)?;
        let forked = birth.as_ref().map(|birth| birth.forked(self.facts())).transpose()?.flatten();
        let signed_version = forked.and_then(rtdb_history::lineage::ForkedBirth::point)
            .map(|point| point.cut.basis.version());
        if signed_version != inherited_version
            || birth.as_ref().is_some_and(|birth| birth.witness.genesis.base > through)
        {
            return Err(invalid());
        }
        let restores = decode_restores(source, &register.restores, self.facts())?;
        if restores.as_ref().is_some_and(|evidence| evidence.last.marker_position() > through) {
            return Err(invalid());
        }
        if annex.floor.position == 0 {
            let has_floor = match origin {
                Some(BirthOrigin::Fork(parent)) => forked.is_some_and(|fork| {
                    fork.branch().is_some_and(|point| point.cut.basis.database.0 == parent.into_bytes())
                }),
                Some(BirthOrigin::DeclaredLoss(parent)) => forked.is_some_and(|fork| matches!(
                    fork.origin(),
                    rtdb_history::lineage::ForkOrigin::SucceedsLoss { lost, .. } if lost.0 == parent.into_bytes()
                )),
                None => birth.as_ref().is_none_or(SealedBirth::is_created)
                    && !matches!(self.head.value, Head::Cold(logkeeper_contract::ColdImage {
                        basis: RootBasis::Fork { .. } | RootBasis::Lost { .. }, ..
                    })),
            };
            if !has_floor { return Err(invalid()); }
        }
        Ok(())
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
    pub(crate) facts: &'static dyn FrameFacts,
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
        let mut keys = self.bucket.list(Self::PREFIX).await.map_err(read_error)?;
        keys.retain(|key| !key.rsplit_once("/annex/").is_some_and(|(head, digest)| {
            head.split('/').count() == 4 && digest.len() == 64
        }));
        Ok(keys)
    }

    pub async fn read_key(&self, cell: &logkeeper_contract::CellId, key: &str) -> ReadResult<(logkeeper_contract::DbId, HeadObservation)> {
        let (bytes, tag) = self.bucket.get(key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        let db = match UnbornFenceReceipt::decode(&bytes) {
            Some(receipt) => receipt.child,
            None => visible(&bytes, None).map_err(|error| match error {
                RegisterError::Busy => Refusal::Busy,
                _ => Refusal::Corrupted,
            })?.0.db,
        };
        if db.cell != *cell || head_key(&db) != key { return Err(Refusal::Corrupted); }
        self.heads.observe_bytes(&db, key.to_owned(), bytes, tag, None).map(|observed| (db.db, observed))
    }

    pub async fn read(&self, db: &DbRef) -> Result<HeadObservation, Refusal> {
        self.heads.read(db, None).await
    }

    pub async fn read_annex(&self, db: &DbRef, bytes: &[u8]) -> ReadResult<HeadAnnex> {
        self.heads.open_annex(db, bytes).await.map_err(read_error)
    }
}

struct BoundLog {
    client: Weak<Log>,
    scope: Scope,
    roots: Arc<dyn RootFetch>,
    root_time: Option<RootTime>,
}

impl ScopedHeadRegisters {
    pub fn new(store: Arc<dyn Objects>) -> Self {
        Self { store, source: OnceLock::new(), feed_keys: None, scopes: Arc::default(), facts: &AlignedFacts }
    }

    pub fn with_frame_facts(mut self, facts: &'static dyn FrameFacts) -> Self {
        self.facts = facts;
        self
    }

    pub fn bind_log(&self, log: &Arc<Log>, scope: Scope, roots: Arc<dyn RootFetch>, root_time: Option<RootTime>) {
        let _ = self.source.set(BoundLog { client: Arc::downgrade(log), scope, roots, root_time });
    }

    /// The sole terminal-End writer selects the evidence at the exact keeper predecessor.
    /// The native Hot transition retains Logkeeper's quorum recovery and loss judgment.
    pub(crate) async fn seal_terminal_at(
        &self, db: &DbRef, predecessor: HeadVersion, next: Next, envelope: Bytes, verifier: &dyn IdentityVerifier,
    ) -> WriteResult<Sealed> {
        let unknown = || WriteError::unknown(UnknownCause::Register);
        let bound = self.source.get().ok_or_else(unknown)?;
        if bound.scope.cell != db.cell || bound.scope.pool != db.pool {
            return Err(Refusal::NotInScope.into());
        }
        let observed = self.read(db, None).await?;
        if observed.head.version != predecessor || observed.head.pool != db.pool {
            return Err(Refusal::HeadMoved { current: Box::new(observed.head) }.into());
        }
        if let Some((id, _)) = self.move_control(db, &observed.head).await? {
            return Err(move_refusal(id).into());
        }
        let Next::End(ending) = &next else { return Err(Refusal::InvalidBasis.into()); };
        match &observed.head.value {
            Head::Hot { .. } => {
                let control = self.prepare_control(db, crate::head_annex::ControlKind::Terminal, envelope)
                    .await.map_err(read_error)?;
                let prepared = PreparedTerminal { predecessor, control };
                let _terminal = self.scope_terminal(db, ending, prepared)?;
                let log = bound.client.upgrade().ok_or_else(unknown)?;
                return log.seal(db, predecessor, next).await;
            }
            Head::Cold(_) if !matches!(ending, Ending::Lost { .. }) => {}
            _ => return Err(Refusal::InvalidBasis.into()),
        }
        let register = observed.register.as_ref().ok_or_else(unknown)?;
        let mut record = HeadRecord::decode(&register.raw).ok_or(Refusal::Corrupted)?;
        let root = check_seal_inputs(db, &observed.head, &next, verifier, bound.roots.as_ref())?;
        let Planned::Commit(ended) = successor(&observed.head, next, Recovered::NotRun, root)? else {
            return Err(Refusal::Corrupted.into());
        };
        check_planned(db, &ended, verifier)?;
        record.version = HeadVersion(predecessor.0.checked_add(1).ok_or(Refusal::Exhausted)?);
        record.nonce = Uuid::new_v4().as_u128();
        record.head = ended;
        let control = self.prepare_control(db, crate::head_annex::ControlKind::Terminal, envelope).await.map_err(read_error)?;
        let prepared = PreparedTerminal { predecessor, control };
        match self.put_head(
            &register.key, record.bytes().into(), Condition::Matches(register.tag.clone()), Some(PreparedSeal::Terminal(prepared)),
        ).await {
            Ok(_) => Ok(Sealed::Settled(record.into())),
            Err(RegisterError::Lost) => {
                let current = self.read(db, None).await.map_err(|_| unknown())?.head;
                Err(Refusal::HeadMoved { current: Box::new(current) }.into())
            }
            Err(RegisterError::Ambiguous) => Err(unknown()),
            Err(error) => Err(read_error(error).into()),
        }
    }

    fn scope_terminal(&self, db: &DbRef, ending: &Ending, prepared: PreparedTerminal) -> ReadResult<ScopedHeadGuard> {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if scopes.terminal.iter().any(|(_, target, ..)| target.same_database(db)) {
            return Err(Refusal::Busy);
        }
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.terminal.push((id, db.clone(), ending.clone(), prepared));
        Ok(ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::Terminal, id })
    }

    fn terminal_binding(&self, db: &DbRef, head: &Head) -> Option<PreparedTerminal> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.terminal.iter().find_map(|(_, target, ending, prepared)| {
            (target == db && ending.settled_by(head)).then_some(*prepared)
        })
    }

    pub(crate) async fn adopt_move_at(
        &self, db: &DbRef, observed: &HeadObservation, id: Uuid, verifier: &dyn IdentityVerifier,
    ) -> WriteResult<Sealed> {
        let unknown = || WriteError::unknown(UnknownCause::Register);
        let bound = self.source.get().ok_or_else(unknown)?;
        if bound.scope.cell != db.cell || bound.scope.pool != db.pool {
            return Err(Refusal::NotInScope.into());
        }
        let register = observed.register.as_ref().ok_or(Refusal::InvalidBasis)?;
        let mut record = HeadRecord::decode(&register.raw).ok_or(Refusal::Corrupted)?;
        if !record.db.same_database(db) || record.db.pool == db.pool || record.version != observed.head.version
            || !matches!(&record.head, Head::Cold(_))
            || self.move_control(db, &observed.head).await?.map(|(selected, _)| selected) != Some(id)
        {
            return Err(Refusal::InvalidBasis.into());
        }
        let control = HeadAnnex::decode(&record.annex)
            .and_then(|annex| annex.selected_control(crate::head_annex::ControlKind::Move))
            .ok_or(Refusal::Corrupted)?;
        let predecessor = record.version;
        let next = Next::Move { to: db.pool.clone() };
        let root = check_seal_inputs(&record.db, &observed.head, &next, verifier, bound.roots.as_ref())?;
        let Planned::Commit(adopted) = successor(&observed.head, next, Recovered::NotRun, root)? else {
            return Err(Refusal::Corrupted.into());
        };
        check_planned(db, &adopted, verifier)?;
        record.db = db.clone();
        record.version = HeadVersion(predecessor.0.checked_add(1).ok_or(Refusal::Exhausted)?);
        record.nonce = Uuid::new_v4().as_u128();
        record.head = adopted;
        match self.put_head(
            &register.key, record.bytes().into(), Condition::Matches(register.tag.clone()),
            Some(PreparedSeal::Move { predecessor, control }),
        ).await {
            Ok(_) => Ok(Sealed::Settled(record.into())),
            Err(RegisterError::Lost) => {
                let current = self.read(db, None).await.map_err(|_| unknown())?.head;
                Err(Refusal::HeadMoved { current: Box::new(current) }.into())
            }
            Err(RegisterError::Ambiguous) => Err(unknown()),
            Err(error) => Err(read_error(error).into()),
        }
    }

    pub(crate) fn scope_resume(&self, db: DbRef, version: HeadVersion) -> ReadResult<ScopedHeadGuard> {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if scopes.resumes.iter().any(|(_, target, _)| target.same_database(&db)) {
            return Err(Refusal::Busy);
        }
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.resumes.push((id, db, version));
        Ok(ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::Resume, id })
    }

    fn resume_admitted(&self, db: &DbRef, version: HeadVersion) -> bool {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.resumes.iter().any(|(_, target, expected)| target == db && *expected == version)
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
        &self, db: DbRef, version: HeadVersion, position: Lsn, cut: RecordedCut, control: Option<ControlDigest>,
    ) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.parks.push((id, ParkBinding { db, version, position, cut, control }));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::ParkCut, id }
    }

    pub(crate) fn scope_restore_row_deadlines(&self, db: DbRef, roots: RowDeadlineRoots) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.restore_row_deadlines.push((id, db, roots));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::RestoreRowDeadlines, id }
    }

    pub(crate) fn scope_fork_row_deadlines(
        &self, db: DbRef, birth: Digest32, roots: RowDeadlineRoots,
    ) -> ScopedHeadGuard {
        let mut scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let id = Self::alloc_scope_id(&mut scopes);
        scopes.fork_row_deadlines.push((id, db, birth, roots));
        ScopedHeadGuard { scopes: Arc::clone(&self.scopes), kind: ScopeKind::ForkRowDeadlines, id }
    }

    fn fork_head_evidence(&self, db: &DbRef, birth: Digest32) -> Option<RowDeadlineRoots> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.fork_row_deadlines.iter().rev().find(|(_, scoped, digest, _)| scoped == db && *digest == birth)
            .map(|(_, _, _, roots)| *roots)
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
        scopes.parks.iter().rev().find_map(|(_, park)| {
            (park.db == *db && versions.contains(&park.version) && park.position == position).then_some(park.cut)
        })
    }

    fn controlled_park(&self, db: &DbRef) -> Option<ParkBinding> {
        let scopes = self.scopes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        scopes.parks.iter().rev().find_map(|(_, park)| (park.db == *db && park.control.is_some()).then(|| park.clone()))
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

    pub async fn move_control(&self, db: &DbRef, head: &Versioned<Head>) -> ReadResult<Option<(Uuid, Bytes)>> {
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        let Some(control) = annex.control_digest.filter(|control| control.kind == crate::head_annex::ControlKind::Move)
            else { return Ok(None); };
        self.open_move_control(db, control).await.map(Some).map_err(read_error)
    }

    pub async fn move_control_by_digest(&self, db: &DbRef, digest: Digest32) -> ReadResult<(Uuid, Bytes)> {
        self.open_move_control(db, ControlDigest { kind: crate::head_annex::ControlKind::Move, digest })
            .await.map_err(read_error)
    }

    async fn open_move_control(&self, db: &DbRef, control: ControlDigest) -> Result<(Uuid, Bytes), RegisterError> {
        let bytes = self.open_control(db, control).await?;
        let (id, _) = bytes.as_ref().split_first_chunk::<16>().ok_or_else(malformed)?;
        Ok((Uuid::from_bytes(*id), bytes.slice(16..)))
    }

    pub(crate) async fn prepare_move_control(&self, db: &DbRef, id: Uuid, body: Bytes) -> ReadResult<ControlDigest> {
        let mut bytes = Vec::with_capacity(16 + body.len());
        bytes.extend_from_slice(id.as_bytes());
        bytes.extend_from_slice(&body);
        self.prepare_control(db, crate::head_annex::ControlKind::Move, bytes.into()).await.map_err(read_error)
    }

    pub(crate) async fn compare_move_control(
        &self, db: &DbRef, observed: &HeadObservation, expected_move: Option<Uuid>, next: ControlDigest,
    ) -> WriteResult<Versioned<Head>> {
        let register = observed.register.as_ref().ok_or(Refusal::InvalidBasis)?;
        let record = HeadRecord::decode(&register.raw).ok_or(Refusal::Corrupted)?;
        if record.db != *db || !matches!(&record.head, Head::Cold(_)) || record.version != observed.head.version {
            return Err(Refusal::InvalidBasis.into());
        }
        let prior = self.move_control(db, &observed.head).await?;
        if prior.as_ref().map(|(id, _)| *id) != expected_move {
            return Err(match prior {
                Some((id, _)) => move_refusal(id),
                None => Refusal::HeadMoved { current: Box::new(observed.head.clone()) },
            }.into());
        }
        self.commit_exact_control(db, observed, next).await
    }

    pub(crate) async fn compare_resume_control(
        &self, db: &DbRef, observed: &HeadObservation, expected_pending: bool, next: ControlDigest,
    ) -> WriteResult<Versioned<Head>> {
        use crate::head_annex::ControlKind;
        let annex = HeadAnnex::decode(&observed.head.annex).ok_or(Refusal::Corrupted)?;
        if let Some((id, _)) = self.move_control(db, &observed.head).await? { return Err(move_refusal(id).into()); }
        let pending = annex.control_digest.is_some_and(|control| control.kind == ControlKind::Resume);
        if pending != expected_pending || matches!(&observed.head.value, Head::End { .. })
            || !expected_pending && !matches!(&observed.head.value, Head::Cold(_))
        {
            return Err(Refusal::InvalidBasis.into());
        }
        self.commit_exact_control(db, observed, next).await
    }

    async fn commit_exact_control(
        &self, db: &DbRef, observed: &HeadObservation, next: ControlDigest,
    ) -> WriteResult<Versioned<Head>> {
        let register = observed.register.as_ref().ok_or(Refusal::InvalidBasis)?;
        let mut record = HeadRecord::decode(&register.raw).ok_or(Refusal::Corrupted)?;
        if record.db != *db || record.version != observed.head.version { return Err(Refusal::InvalidBasis.into()); }
        let mut annex = self.open_annex(db, &record.annex).await.map_err(read_error)?;
        if annex.row_deadline_append.is_some() {
            return Err(Refusal::Busy.into());
        }
        annex.control = Bytes::new();
        annex.control_digest = Some(next);
        record.version = HeadVersion(record.version.0.checked_add(1).ok_or(Refusal::Exhausted)?);
        record.annex = self.encode_annex(db, &mut annex).await.map_err(read_error)?;
        let birth = BirthEvidence {
            birth: &register.birth,
            restores: &register.restores,
            epoch_predecessor: register.epoch_predecessor,
        };
        let bytes = encode_with_birth(observed.writer_epoch, observed.cut, &record.bytes(), birth, observed.last_seal);
        match self.commit_head(&register.key, bytes, Condition::Matches(register.tag.clone())).await {
            Ok(_) => Ok(record.into()),
            Err(RegisterError::Lost) => {
                let current = self.read(db, None).await?.head;
                Err(Refusal::HeadMoved { current: Box::new(current) }.into())
            }
            Err(RegisterError::Ambiguous) => Err(WriteError::unknown(UnknownCause::Register)),
            Err(error) => Err(read_error(error).into()),
        }
    }

    /// The common register gate also covers direct annex writers and restore staging.
    async fn require_unfenced_write(&self, key: &str, condition: &Condition) -> Result<(), RegisterError> {
        let Condition::Matches(expected) = condition else { return Ok(()); };
        let Some((bytes, tag)) = self.store.get(key).await? else { return Err(RegisterError::Lost); };
        if &tag != expected { return Err(RegisterError::Lost); }
        let base = PendingRestore::decode(&bytes).map_or(bytes.as_ref(), |pending| pending.base);
        let (head, ..) = decode(base).ok_or_else(malformed)?;
        let annex = HeadAnnex::decode(&head.annex).ok_or_else(malformed)?;
        if annex.control_digest.is_some_and(|control| control.kind == crate::head_annex::ControlKind::Resume) {
            return Err(RegisterError::Refused { code: crate::errors::RESUMING.name.to_owned(), detail: "The keeper has selected a Resume".into() });
        }
        let db = head.db.clone();
        if let Some((id, _)) = self.move_control(&db, &head.into()).await.map_err(|error| {
            match error {
                Refusal::Unreachable | Refusal::Busy => RegisterError::Busy,
                _ => malformed(),
            }
        })? {
            return Err(RegisterError::Refused { code: crate::errors::MOVING.name.to_owned(), detail: id.to_string() });
        }
        Ok(())
    }

    async fn write_head(&self, key: &str, bytes: Bytes, condition: Condition) -> Result<Tag, RegisterError> {
        self.require_unfenced_write(key, &condition).await?;
        self.commit_head(key, bytes, condition).await
    }

    async fn commit_head(&self, key: &str, bytes: Bytes, condition: Condition) -> Result<Tag, RegisterError> {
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
        decode_birth(db, birth.birth)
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


    pub async fn publish_fork_birth(&self, birth: &crate::sealed_frame::SealedBirth) -> ReadResult<()> {
        if !birth.is_forked() {
            return Err(Refusal::Corrupted);
        }
        self.publish_birth(birth).await
    }

    pub async fn read(&self, db: &DbRef, restore: Option<&RestoreTurn>) -> ReadResult<HeadObservation> {
        if let Some(bound) = self.source.get()
            && (bound.scope.cell != db.cell || bound.scope.pool.domain != db.pool.domain)
        {
            return Err(Refusal::NotInScope);
        }
        let key = head_key(db);
        let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        self.observe_bytes(db, key, bytes, tag, restore)
    }

    fn observe_bytes(&self, db: &DbRef, key: String, bytes: Bytes, tag: Tag, restore: Option<&RestoreTurn>) -> ReadResult<HeadObservation> {
        if let Some(receipt) = UnbornFenceReceipt::decode(&bytes) {
            if !receipt.child.same_database(db) { return Err(Refusal::Corrupted); }
            return Err(Refusal::RetiredUnborn { receipt: Box::new(receipt) });
        }
        let (record, writer_epoch, cut, raw, last_seal) = visible(&bytes, restore).map_err(|error| match error {
            RegisterError::Busy => Refusal::Busy,
            _ => Refusal::Corrupted,
        })?;
        if !record.db.same_database(db) { return Err(Refusal::Corrupted); }
        let visible = PendingRestore::decode(&bytes).map_or(bytes.as_ref(), |pending| pending.working);
        let (birth, _) = split_birth(visible).ok_or(Refusal::Corrupted)?;
        let register = Some(ObservedRegister {
            key, raw: bytes.slice_ref(raw), birth: bytes.slice_ref(birth.birth),
            restores: bytes.slice_ref(birth.restores), epoch_predecessor: birth.epoch_predecessor, tag,
        });
        Ok(HeadObservation { head: record.into(), writer_epoch, cut, last_seal, register, facts: self.facts })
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
                HeadAnnex::decode(&base.annex).ok_or(Refusal::Corrupted)?;
                return Ok((base.into(), working.into()));
            }
            let (base, epoch, _, _, last_seal) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            if base.db != *db { return Err(Refusal::Corrupted); }
            if epoch != predecessor_epoch || !(last_seal..=base.version).contains(&expected) || !matches!(base.head, Head::Cold(..)) {
                return Err(Refusal::HeadMoved { current: Box::new(base.into()) });
            }
            HeadAnnex::decode(&base.annex).ok_or(Refusal::Corrupted)?;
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
    pub async fn observe_restore_basis(&self, db: &DbRef) -> ReadResult<HeadObservation> {
        if let Some(bound) = self.source.get()
            && (bound.scope.cell != db.cell || bound.scope.pool.domain != db.pool.domain)
        {
            return Err(Refusal::NotInScope);
        }
        let key = head_key(db);
        let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        let bytes = match PendingRestore::decode(&bytes) {
            Some(pending) => {
                pending.base(db).ok_or(Refusal::Corrupted)?;
                bytes.slice_ref(pending.base)
            }
            None => bytes,
        };
        self.observe_bytes(db, key, bytes, tag, None)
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
    ) -> rtdb_value::error::Result<()> {
        let key = head_key(db);
        let (bytes, tag) = self.store.get(&key).await.map_err(read_error).map_err(crate::log_error)?.ok_or_else(|| crate::log_error(Refusal::NotFound))?;
        if !bytes.starts_with(RESTORE_TAG) {
            let (head, _, _, _, _) = decode(&bytes).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
            return if head.version >= expected { Ok(()) } else { Err(crate::log_error(Refusal::Busy)) };
        }
        let pending = PendingRestore::decode(&bytes).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
        let base = pending.base(db).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
        let (working, epoch, cut, raw, last_seal) = decode(pending.working).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
        if pending.retry != retry || working.db != *db || working.version != expected
            || working.version <= base.version || !matches!(working.head, Head::Cold(..))
        {
            return Err(crate::log_error(Refusal::Busy));
        }
        if base.version.0.checked_add(1) != Some(epoch) || cut != evidence {
            return Err(crate::log_error(Refusal::Corrupted));
        }
        let prior = split_birth(pending.working).ok_or_else(|| crate::log_error(Refusal::Corrupted))?.0;
        let next_restores = encode_restores(prior.restores, db, last_restore, self.facts)?;
        self.write_head(
            &key,
            encode_with_birth(epoch, cut, raw, BirthEvidence { restores: &next_restores, ..prior }, last_seal),
            Condition::Matches(tag),
        ).await.map_err(read_error).map_err(crate::log_error)?;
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
    pub async fn publish_last_restore(&self, db: &DbRef, last_restore: &LastRestoreEvidence) -> rtdb_value::error::Result<()> {
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (bytes, tag) = self.store.get(&key).await.map_err(read_error).map_err(crate::log_error)?.ok_or_else(|| crate::log_error(Refusal::NotFound))?;
            if bytes.starts_with(RESTORE_TAG) {
                return Err(crate::log_error(Refusal::Busy));
            }
            let (prior, _) = split_birth(&bytes).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
            let (head, epoch, cut, raw, last_seal) = decode(&bytes).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
            if head.db != *db { return Err(crate::log_error(Refusal::Corrupted)); }
            if let Some(existing) = decode_restores(db, prior.restores, self.facts)? {
                if existing.last == *last_restore { return Ok(()); }
                if existing.last.marker_position() >= last_restore.marker_position() {
                    return Ok(());
                }
            }
            let next_restores = encode_restores(prior.restores, db, last_restore, self.facts)?;
            let next = encode_with_birth(epoch, cut, raw, BirthEvidence { restores: &next_restores, ..prior }, last_seal);
            match self.write_head(&key, next, Condition::Matches(tag)).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(crate::log_error(read_error(error))),
            }
        }
        Err(crate::log_error(Refusal::Busy))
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

#[cfg(feature = "test-fixtures")]
pub fn decode_private_restore_head(bytes: &[u8]) -> Option<HeadRecord> {
    let pending = PendingRestore::decode(bytes)?;
    decode_head_record(pending.working)
}

fn put_option(out: &mut Vec<u8>, present: bool) {
    out.push(u8::from(present));
}



#[derive(Clone, Copy, Default)]
struct BirthEvidence<'a> {
    birth: &'a [u8],
    restores: &'a [u8],
    epoch_predecessor: Option<(u64, Digest32)>,
}

impl BirthEvidence<'_> {
    fn after_seal(self, head: &Head, epoch: u64) -> Self {
        let epoch_predecessor = match head {
            Head::Hot { genesis, .. } => Some((epoch, genesis.predecessor.digest())),
            Head::Cold(_) | Head::End { .. } => None,
        };
        Self { epoch_predecessor, ..self }
    }
}

fn take_evidence(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = bytes.split_first_chunk::<4>()?;
    rest.split_at_checked(u32::from_be_bytes(*length) as usize)
}

fn split_birth(bytes: &[u8]) -> Option<(BirthEvidence<'_>, &[u8])> {
    let (has_epoch_predecessor, bytes) = if let Some(bytes) = bytes.strip_prefix(TAG_EPOCH_PREDECESSOR) {
        (true, bytes)
        } else {
        (false, bytes.strip_prefix(TAG)?)
    };
    let (_, bytes) = bytes.split_first_chunk::<HEADER_SIZE>()?;
    let (birth, bytes) = take_evidence(bytes)?;
    let (restores, bytes) = take_evidence(bytes)?;
    let bytes = if has_epoch_predecessor {
        // The retired slots in v15 are present as two empty big-endian u32 lengths.
        bytes.strip_prefix(&[0; 8])?
    } else {
        bytes
    };
    let (epoch_predecessor, bytes) = if has_epoch_predecessor {
        let (epoch, bytes) = bytes.split_first_chunk::<8>()?;
        let (digest, bytes) = bytes.split_first_chunk::<32>()?;
        let epoch = u64::from_be_bytes(*epoch);
        if epoch == 0 { return None; }
        (Some((epoch, *digest)), bytes)
    } else {
        (None, bytes)
    };
    Some((BirthEvidence { birth, restores, epoch_predecessor }, bytes))
}

fn decode_birth(db: &DbRef, bytes: &[u8]) -> ReadResult<Option<SealedBirth>> {
    if bytes.is_empty() { return Ok(None); }
    let birth = SealedBirth::decode(bytes).map_err(|_| Refusal::Corrupted)?;
    if !birth.witness.genesis.db.same_database(db) { return Err(Refusal::Corrupted); }
    Ok(Some(birth))
}

fn decode_restores(db: &DbRef, bytes: &[u8], facts: &dyn FrameFacts) -> rtdb_value::error::Result<Option<RestoreHeadEvidence>> {
    let corrupted = || crate::log_error(Refusal::Corrupted);
    if bytes.is_empty() { return Ok(None); }
    let (sealed_bytes, rest) = take_evidence(bytes).ok_or_else(corrupted)?;
    let (count, mut rest) = rest.split_first_chunk::<4>().ok_or_else(corrupted)?;
    let count = u32::from_be_bytes(*count) as usize;
    let last = SealedRestore::decode(sealed_bytes, facts).map_err(restore_read_error)?;
    if !last.sealed.genesis.db.same_database(db) { return Err(corrupted()); };
    let marker_version = last.marker_version().0;
    let mut prior = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let (at, next) = rest.split_first_chunk::<8>().ok_or_else(corrupted)?;
        let at = u64::from_be_bytes(*at);
        let (pos, mut next) = next.split_first_chunk::<8>().ok_or_else(corrupted)?;
        let position = u64::from_be_bytes(*pos);
        let time = take_option(&mut next, i64::from_be_bytes).ok_or_else(corrupted)?;
        rest = next;
        if at <= position || at >= marker_version || (position == 0 && time.is_some()) {
            return Err(corrupted());
        }
        let cap = time.map_or(rtdb_value::timestamp::Timestamp::MIN, rtdb_value::timestamp::Timestamp);
        prior.push(RestoreMark { position, cap, at });
    }
    if !rest.is_empty() { return Err(corrupted()); }
    Ok(Some(RestoreHeadEvidence { last, prior }))
}

fn restore_read_error(error: rtdb_value::error::Anomaly) -> rtdb_value::error::Anomaly {
    if error.code == rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED { error } else { crate::log_error(Refusal::Corrupted) }
}

fn encode_restores(prior_bytes: &[u8], db: &DbRef, next: &LastRestoreEvidence, facts: &dyn FrameFacts) -> rtdb_value::error::Result<Vec<u8>> {
    next.verify(db, facts).map_err(restore_read_error)?;
    let existing = decode_restores(db, prior_bytes, facts)?;
    if let Some(existing) = &existing {
        if existing.last == *next { return Ok(prior_bytes.to_vec()); }
        if existing.last.marker_position() >= next.marker_position()
            || existing.last.marker_version() >= next.marker_version()
            || next.previous_marker() != Some(existing.last.marker_version())
        {
            return Err(crate::log_error(Refusal::Corrupted));
        }
    }
    let sealed_bytes = next.encode(facts).map_err(restore_read_error)?;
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
    let count = u32::try_from(prior.len()).map_err(|_| crate::log_error(Refusal::Corrupted))?;
    let sealed_len = u32::try_from(sealed_bytes.len()).map_err(|_| crate::log_error(Refusal::Corrupted))?;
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
    decode_restores(db, &out, facts)?;
    Ok(out)
}

#[cfg(test)]
fn encode(epoch: u64, cut: RecordedCut, record: &[u8]) -> Bytes {
    encode_with_birth(epoch, cut, record, BirthEvidence::default(), HeadRecord::decode(record).unwrap().version)
}

fn encode_with_birth(epoch: u64, cut: RecordedCut, record: &[u8], birth: BirthEvidence<'_>, last_seal: HeadVersion) -> Bytes {
    let mut bytes = Vec::new();
    let predecessor = birth.epoch_predecessor.filter(|(bound, _)| *bound == epoch);
    bytes.extend_from_slice(if predecessor.is_some() { TAG_EPOCH_PREDECESSOR } else { TAG });
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    for evidence in [birth.birth, birth.restores] {
        bytes.extend_from_slice(&(evidence.len() as u32).to_be_bytes());
        bytes.extend_from_slice(evidence);
    }
    if let Some((epoch, digest)) = predecessor {
        bytes.extend_from_slice(&[0; 8]);
        bytes.extend_from_slice(&epoch.to_be_bytes());
        bytes.extend_from_slice(&digest);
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
        let mut annex = self.open_annex(&next.db, &next.annex).await?;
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
        next.annex = self.encode_annex(&next.db, &mut annex).await?;
        Ok(())
    }

    async fn settle_row_deadline_reservation(
        &self, next: &mut HeadRecord, current: &HeadRecord,
    ) -> Result<bool, RegisterError> {
        let mut annex = self.open_annex(&next.db, &next.annex).await?;
        if annex.row_deadline_append.is_none() { return Ok(false); }
        let through = next.head.recorded();
        let log = self.source.get().and_then(|bound| bound.client.upgrade()).ok_or_else(malformed)?;
        annex.row_deadlines = decided_row_deadline_roots(log.as_ref(), &current.head, Some(through), &annex)
            .await.map_err(unreadable)?;
        annex.row_deadline_append = None;
        next.annex = self.encode_annex(&next.db, &mut annex).await?;
        Ok(true)
    }

    async fn cut(&self, next: &HeadRecord, before: Option<&(HeadRecord, u64, RecordedCut, HeadVersion)>) -> rtdb_value::error::Result<RecordedCut> {
        let malformed = || crate::log_error(Refusal::Corrupted);
        let at = next.head.recorded();
        let keeps_cut = matches!(next.head, Head::End {
            cause: logkeeper_contract::EndCause::Split { .. }, ..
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
                let prefix = log.fenced_prefix(&segment, at, *chain, fence).map_err(crate::log_error)?;
                recovered_cut(&prefix, &segment, at, *cut, self.facts).await
            }
            (Head::End { cause: EndCause::Split { .. },
                root: None, basis: RootBasis::Checkpoint(checkpoint), chain, .. }, Some((current, _, cut, _))) => {
                let log = log.upgrade().ok_or_else(malformed)?;
                let segment = current.head.segment().ok_or_else(malformed)?;
                let CheckpointEvidence::Sealed { genesis, fence_certificate } = &checkpoint.evidence
                    else { return Err(malformed()); };
                if *genesis != segment.genesis.header() || checkpoint.through != at || checkpoint.chain != *chain {
                    return Err(malformed());
                }
                let prefix = log.fenced_prefix(&segment, at, *chain, fence_certificate).map_err(crate::log_error)?;
                recovered_cut(&prefix, &segment, at, *cut, self.facts).await
            }
            (Head::Cold(logkeeper_contract::ColdImage { root, .. }), _) => {
                let time_micros = root_time(root)?;
                Ok(RecordedCut { time_micros, ..RecordedCut::default() })
            }
            _ => Ok(RecordedCut::default()),
        }
    }
}

fn unreadable(error: Refusal) -> RegisterError {
    RegisterError::Failed(format!("Cannot record the fenced head cut: {error:?}"))
}

fn cut_refusal(error: Anomaly) -> RegisterError {
    let detail = error.message.unwrap_or_default();
    if crate::refusal::CUT_JUDGE_CODES.contains(&error.code) {
        RegisterError::Refused { code: crate::refusal::judge_code(&error.code).to_owned(), detail }
    } else if error.code == crate::errors::REFUSED_BUSY {
        RegisterError::Busy
    } else {
        RegisterError::Failed(detail)
    }
}

/// A Busy certificate step retains its progress in the borrowed prefix.
async fn resume_certification<T, F>(mut step: impl FnMut() -> F) -> Result<T, Refusal>
where
    F: std::future::Future<Output = Result<T, Refusal>> + Send,
{
    loop {
        match step().await {
            Err(Refusal::Busy) => tokio::task::yield_now().await,
            result => return result,
        }
    }
}

async fn recovered_cut(
    prefix: &FencedPrefix<'_>, segment: &SegmentRef, at: Lsn, previous: RecordedCut, facts: &dyn FrameFacts,
) -> rtdb_value::error::Result<RecordedCut> {
    const PAGE: u64 = 32;
    let malformed = || rtdb_value::error::Anomaly::from_code(
        crate::errors::RECORD_OPENING, "Invalid record in the fenced head cut",
    );
    let mut cut = RecordedCut { time_micros: previous.time_micros, ..RecordedCut::default() };
    let mut through = at;
    while through >= segment.genesis.base {
        let from = segment.genesis.base.0.max(through.0.saturating_sub(PAGE - 1));
        let page = resume_certification(move || prefix.read(Lsn(from), (through.0 - from + 1) as usize)).await.map_err(crate::log_error)?;
        let mut records: Vec<_> = page.records.into_iter().take_while(|(lsn, _)| *lsn <= through).collect();
        if records.last().is_none_or(|(lsn, _)| *lsn != through) || records.len() as u64 != through.0 - from + 1 {
            // Some batches exceed a read's byte limit. Read the required suffix directly in that case.
            records = resume_certification(move || prefix.read(through, 1)).await.map_err(crate::log_error)?.records;
            if records.first().is_none_or(|(lsn, _)| *lsn != through) { return Err(malformed()); }
            records.truncate(1);
        }
        let first = records.first().ok_or_else(malformed)?.0;
        for (lsn, record) in records.into_iter().rev() {
            let batch = resume_certification(move || prefix.plain_batch(lsn)).await.map_err(crate::log_error)?;
            let verified = verify_opening(segment, lsn, &record, &batch)?;
            if lsn == at { cut.frame_digest = Some(verified.opening().header.digest()); }
            match facts.fence_time(&verified)? {
                FenceTime::Skip => {}
                FenceTime::Batch(time) => {
                    cut.time_micros = Some(time);
                    return Ok(cut);
                }
                FenceTime::Pending(time) => {
                    cut.pending = Some((lsn, time));
                }
                FenceTime::Terminal { original } => {
                    let time = if original >= segment.genesis.base {
                        let page = resume_certification(move || prefix.read(original, 1)).await.map_err(crate::log_error)?;
                        let (_, record) = page.records.first().filter(|(lsn, _)| *lsn == original).ok_or_else(malformed)?;
                        let batch = resume_certification(move || prefix.plain_batch(original)).await.map_err(crate::log_error)?;
                        let verified = verify_opening(segment, original, record, &batch)?;
                        let FenceTime::Pending(time) = facts.fence_time(&verified)? else { return Err(malformed()); };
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
        self.put_head(key, bytes, condition, None)
    }
}

impl ScopedHeadRegisters {
    fn put_head<'a>(
        &'a self, key: &'a str, bytes: Bytes, condition: Condition, prepared: Option<PreparedSeal>,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let mut next = match HeadSlot::decode(&bytes).ok_or_else(malformed)? {
                HeadSlot::Head(record) => record,
                HeadSlot::RetiredUnborn(receipt) => {
                    if key != head_key(&receipt.child) || condition != Condition::Absent { return Err(malformed()); }
                    return self.store.put_if(key, bytes, condition).await;
                }
            };
            if key != head_key(&next.db) { return Err(malformed()); }
            let terminal = match prepared {
                Some(PreparedSeal::Terminal(terminal)) => Some(terminal),
                _ => self.terminal_binding(&next.db, &next.head),
            };
            let prepared_end = matches!(&next.head, Head::End { .. });
            if prepared_end {
                let PreparedTerminal { predecessor, .. } = terminal.ok_or(RegisterError::Ambiguous)?;
                if predecessor.0.checked_add(1) != Some(next.version.0) {
                    return Err(RegisterError::Lost);
                }
            }
            if condition == Condition::Absent && next.version != HeadVersion(1) { return Err(malformed()); }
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
                if !head.db.same_database(&next.db) { return Err(malformed()); }
                if head.db.pool != next.db.pool {
                    let annex = HeadAnnex::decode(&head.annex).ok_or_else(malformed)?;
                    let Some(PreparedSeal::Move { predecessor, control }) = prepared else { return Err(RegisterError::Lost); };
                    if head.version != predecessor || predecessor.0.checked_add(1) != Some(next.version.0)
                        || annex.selected_control(crate::head_annex::ControlKind::Move) != Some(control)
                    {
                        return Err(RegisterError::Lost);
                    }
                    let destination = self.source.get().ok_or_else(malformed)?;
                    if destination.scope.pool != next.db.pool || destination.scope.cell != next.db.cell
                        || head.feed_key != next.feed_key || head.annex != next.annex
                        || !matches!((&head.head, &next.head),
                            (Head::Cold(before), Head::Cold(after)) if before == after)
                    {
                        return Err(malformed());
                    }
                }
                Ok((head, epoch, cut, last_seal))
            }).transpose()?;
            if let Some(PreparedTerminal { predecessor, .. }) = terminal {
                if !prepared_end { return Err(malformed()); }
                if prior.as_deref().is_some_and(|bytes| bytes.starts_with(RESTORE_TAG))
                    || !before.as_ref().is_some_and(|(current, ..)| {
                        current.db == next.db && current.version == predecessor
                            && match &next.head {
                                Head::End { cause: EndCause::Lost { .. }, .. } => matches!(&current.head, Head::Hot { .. }),
                                Head::End { .. } => !matches!(&current.head, Head::End { .. }),
                                _ => false,
                            }
                    })
                {
                    return Err(RegisterError::Lost);
                }
            }
            if matches!(&next.head, Head::End { cause: EndCause::Lost { .. }, .. }) {
                let (current, ..) = before.as_ref().ok_or_else(malformed)?;
                // Logkeeper may retry an End over a newer annex after losing its first CAS.
                HeadAnnex::decode(&current.annex).ok_or_else(malformed)?;
            }
            let birth = if let Some(prior) = prior.as_deref() {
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
            let mut controlled_park = false;
            if let Some((current, ..)) = before.as_ref()
                && matches!((&current.head, &next.head), (Head::Hot { .. }, Head::Cold(_)))
                && let Some(park) = self.controlled_park(&next.db)
            {
                // Logkeeper's retry after a competing annex CAS must not rebase the prepared park.
                if current.version != park.version || next.head.recorded() != park.position || turn.is_some() {
                    return Err(RegisterError::Ambiguous);
                }
                let mut annex = self.open_annex(&next.db, &next.annex).await?;
                annex.control_digest = park.control;
                annex.control = Bytes::new();
                next.annex = self.encode_annex(&next.db, &mut annex).await?;
                controlled_park = true;
            }
            if let Some(prepared) = terminal {
                let mut annex = self.open_annex(&next.db, &next.annex).await?;
                annex.control_digest = Some(prepared.control);
                annex.control = Bytes::new();
                next.annex = self.encode_annex(&next.db, &mut annex).await?;
            }
            let fork_evidence = match &next.head {
                Head::Cold(image) if condition == Condition::Absent
                    && matches!(image.basis, logkeeper_contract::RootBasis::Fork { .. }) =>
                    self.fork_head_evidence(&next.db, logkeeper_contract::root_digest(&image.root)),
                _ => None,
            };
            let bytes = if let Some(through) = terminal_end(&next.head) {
                let (current, ..) = before.as_ref().ok_or_else(malformed)?;
                self.retire_row_deadlines(&mut next, current, through).await?;
                Bytes::from(next.bytes())
            } else if let Some((current, ..)) = &before
                && matches!(current.head, Head::Hot { .. })
                && matches!(next.head, Head::Cold(_) | Head::Hot { .. })
                && self.settle_row_deadline_reservation(&mut next, current).await?
            {
                Bytes::from(next.bytes())
            } else if let Some(roots) = fork_evidence.as_ref() {
                let mut annex = self.open_annex(&next.db, &next.annex).await?;
                annex.row_deadlines = *roots;
                next.annex = self.encode_annex(&next.db, &mut annex).await?;
                Bytes::from(next.bytes())
            } else if controlled_park {
                Bytes::from(next.bytes())
            } else {
                bytes
            };
            let cut = self.cut(&next, before.as_ref()).await.map_err(cut_refusal)?;
            if let Some((turn, prior)) = turn.zip(prior.as_deref()) {
                if let Some(pending) = PendingRestore::decode(prior) {
                    let base = pending.base(&next.db).ok_or_else(malformed)?;
                    let epoch = base.version.0.checked_add(1).ok_or_else(malformed)?;
                    let bytes = if matches!(next.head, Head::Cold(..))
                        && let Some(roots) = self.restore_row_deadlines_for(&next.db)
                    {
                        let mut annex = self.open_annex(&next.db, &next.annex).await?;
                        annex.row_deadlines = roots;
                        annex.row_deadline_append = None;
                        next.annex = self.encode_annex(&next.db, &mut annex).await?;
                        Bytes::from(next.bytes())
                    } else {
                        bytes
                    };
                    let working = encode_with_birth(epoch, cut, &bytes, birth.after_seal(&next.head, epoch), next.version);
                    let staged = PendingRestore { working: &working, ..pending }.encode()?;
                    return self.write_head(key, staged, condition).await;
                }
                let current = &before.as_ref().ok_or_else(malformed)?.0;
                let epoch = next.version.0;
                let working = encode_with_birth(epoch, cut, &bytes, birth.after_seal(&next.head, epoch), next.version);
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
            let birth = if roll.is_none() { birth.after_seal(&next.head, epoch) } else { birth };
            let resumed = if let Some((current, ..)) = before.as_ref() {
                let prior = HeadAnnex::decode(&current.annex).ok_or_else(malformed)?;
                prior.control_digest.is_some_and(|control| control.kind == crate::head_annex::ControlKind::Resume)
                    && self.resume_admitted(&next.db, current.version)
                    && current.db == next.db && current.annex == next.annex
                    && current.version.0.checked_add(1) == Some(next.version.0)
                    && matches!((&current.head, &next.head), (Head::Cold(_), Head::Hot { .. }))
            } else {
                false
            };
            let encoded = encode_with_birth(epoch, cut, &bytes, birth, next.version);
            if resumed || matches!(prepared, Some(PreparedSeal::Move { .. }))
                && before.as_ref().is_some_and(|(current, ..)| current.db.pool != next.db.pool)
            {
                return self.commit_head(key, encoded, condition).await;
            }
            self.write_head(key, encoded, condition).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::MemoryRegisters;
    use logkeeper_contract::{CellId, DbId, EMPTY_CHAIN, RootBasis};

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
    async fn a_terminal_end_rejects_a_keeper_retry_over_a_newer_annex() {
        let registers = ScopedHeadRegisters::new(Arc::new(MemoryRegisters::new()));
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
        let key = head_key(&db);
        let mut current = HeadRecord {
            db: db.clone(),
            feed_key: logkeeper_contract::FeedKey::for_database(db.db),
            version: HeadVersion(1),
            nonce: 1,
            annex: HeadAnnex::default().encode(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let tag = registers.put_if(&key, current.bytes().into(), Condition::Absent).await.unwrap();
        let predecessor = current.version;
        current.version = HeadVersion(2);
        current.annex = HeadAnnex { control: Bytes::from_static(b"control"), ..HeadAnnex::default() }.encode();
        let tag = registers.put_if(&key, current.bytes().into(), Condition::Matches(tag)).await.unwrap();

        let end = HeadRecord {
            version: HeadVersion(3),
            nonce: 2,
            head: Head::End {
                end: Lsn(0), root: None, chain: EMPTY_CHAIN, basis: RootBasis::Empty,
                cause: EndCause::Terminal { last: None, memo: Bytes::from_static(b"memo") },
                last_masking: Lsn(0),
            },
            ..current
        };
        let envelope = Bytes::from_static(b"the selected ending");
        let control = registers.prepare_control(&db, crate::head_annex::ControlKind::Terminal, envelope.clone()).await.unwrap();
        let refused = registers.put_head(
            &key, end.bytes().into(), Condition::Matches(tag.clone()), Some(PreparedSeal::Terminal(PreparedTerminal { predecessor, control })),
        ).await;
        assert_eq!(refused, Err(RegisterError::Lost));
        registers.put_head(
            &key, end.bytes().into(), Condition::Matches(tag),
            Some(PreparedSeal::Terminal(PreparedTerminal { predecessor: HeadVersion(2), control })),
        ).await.unwrap();
        let ended = registers.read(&db, None).await.unwrap();
        let selected = registers.read_control_record(&db, &ended.head.annex, crate::head_annex::ControlKind::Terminal).await.unwrap();
        assert_eq!(selected, envelope);

    }

    #[tokio::test]
    async fn a_terminal_end_without_a_predecessor_is_indeterminate() {
        let registers = ScopedHeadRegisters::new(Arc::new(MemoryRegisters::new()));
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
        let key = head_key(&db);
        let cold = HeadRecord {
            db: db.clone(),
            feed_key: logkeeper_contract::FeedKey::for_database(db.db),
            version: HeadVersion(1),
            nonce: 1,
            annex: HeadAnnex::default().encode(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let tag = registers.put_if(&key, cold.bytes().into(), Condition::Absent).await.unwrap();
        for cause in [
            EndCause::Terminal { last: None, memo: Bytes::from_static(b"memo") },
            EndCause::Split { successors: vec![(DbRef { db: DbId(2), ..db.clone() }, [1; 32])] },
        ] {
            let end = HeadRecord {
                version: HeadVersion(2),
                nonce: 2,
                head: Head::End {
                    end: Lsn(0), root: None, chain: EMPTY_CHAIN, basis: RootBasis::Empty, cause, last_masking: Lsn(0),
                },
                ..cold.clone()
            };
            assert_eq!(registers.put_if(&key, end.bytes().into(), Condition::Matches(tag.clone())).await,
                Err(RegisterError::Ambiguous));
            assert_eq!(registers.read(&db, None).await.unwrap().head, cold.clone().into());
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
    fn cut_judgment_preserves_definite_validation_and_transient_reads() {
        let invalid = Anomaly::from_code(crate::errors::RECORD_OPENING, "Invalid fenced opening");
        let refused = cut_refusal(invalid.clone());
        assert_eq!(refused, RegisterError::Refused {
            code: crate::errors::RECORD_OPENING.name.to_owned(),
            detail: "Invalid fenced opening".to_owned(),
        });
        let refusal = read_error(refused);
        assert_eq!(crate::log_anomaly(refusal.clone()), invalid);
        assert_eq!(crate::segment_log::segment_log_error(crate::segment_log::log_error(refusal)), invalid);
        assert_eq!(cut_refusal(crate::log_error(Refusal::Busy)), RegisterError::Busy);

        let conflict = crate::log_error(Refusal::NotFenced);
        assert_eq!(conflict.code, crate::errors::REFUSED_CONFLICT);
        assert_eq!(cut_refusal(conflict), RegisterError::Failed("NotFenced".to_owned()));
        for transient in [Refusal::NotFenced, Refusal::Punctured, Refusal::Fenced, Refusal::InvalidSegmentKey, Refusal::Unreachable] {
            assert_eq!(read_error(cut_refusal(crate::log_error(transient))), Refusal::Unreachable);
        }
    }

    #[test]
    fn a_head_without_the_unique_write_tag_is_refused() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
    async fn retired_placement_evidence_is_refused_in_both_head_scope_envelopes() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
        let record = HeadRecord {
            db: db.clone(), feed_key: logkeeper_contract::FeedKey::for_database(db.db),
            version: HeadVersion(7), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let raw = record.bytes();
        let v13 = encode_with_birth(5, RecordedCut::default(), &raw, BirthEvidence::default(), HeadVersion(7));
        let v15 = encode_with_birth(5, RecordedCut::default(), &raw, BirthEvidence {
            epoch_predecessor: Some((5, [3; 32])), ..Default::default()
        }, HeadVersion(7));
        assert!(v13.starts_with(TAG));
        let start = TAG_EPOCH_PREDECESSOR.len() + HEADER_SIZE + 8;
        assert_eq!(&v15[start..start + 8], &[0; 8]);

        for bytes in [&v13, &v15] {
            let store = Arc::new(MemoryRegisters::new());
            store.put_if(&head_key(&db), bytes.clone(), Condition::Absent).await.unwrap();
            assert!(ScopedHeadRegisters::new(store).birth(&db).await.unwrap().is_none());
        }

        let mut v14 = TAG_R79.to_vec();
        v14.extend_from_slice(&v13[TAG.len()..]);
        let placed_slots = [start, start + 4].map(|slot| {
            let mut placed = v15.to_vec();
            placed[slot + 3] = 1;
            placed.insert(slot + 4, 0x80);
            placed
        });
        for bytes in std::iter::once(v14).chain(placed_slots) {
            let store = Arc::new(MemoryRegisters::new());
            store.put_if(&head_key(&db), Bytes::from(bytes), Condition::Absent).await.unwrap();
            assert_eq!(ScopedHeadRegisters::new(store).birth(&db).await.err(), Some(Refusal::Corrupted));
        }
    }

    #[test]
    fn issuer_handoff_opening_is_bound_to_the_logical_epoch() {
        let birth = BirthEvidence { birth: b"birth", restores: b"restore", epoch_predecessor: Some((5, [3; 32])), ..Default::default() };
        let rolled = encode_with_birth(5, RecordedCut::default(), b"head", birth, HeadVersion(7));
        assert!(rolled.starts_with(TAG_EPOCH_PREDECESSOR));
        let (rolled, _) = split_birth(&rolled).unwrap();
        assert_eq!(rolled.epoch_predecessor, Some((5, [3; 32])));
        assert_eq!((rolled.birth, rolled.restores), (birth.birth, birth.restores));
        let wrong_epoch = encode_with_birth(8, RecordedCut::default(), b"head", birth, HeadVersion(8));
        assert_eq!(split_birth(&wrong_epoch).unwrap().0.epoch_predecessor, None);
    }

    #[tokio::test]
    async fn an_old_head_without_a_writer_installation_epoch_is_refused() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
        let record = HeadRecord {
            db: db.clone(), feed_key: logkeeper_contract::FeedKey::for_database(db.db), version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let bytes = Bytes::from(record.bytes());
        store.put_if(&head_key(&db), bytes, Condition::Absent).await.unwrap();
        assert_eq!(registers.read(&db, None).await, Err(Refusal::Corrupted));
    }

    #[tokio::test]
    async fn a_cold_head_with_a_retired_annex_refuses_the_private_restore_claim() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
        let base = HeadAnnex { control: Bytes::from_static(b"control"), ..HeadAnnex::default() }.encode();
        let retired = b"rtdb/head-annex/v8\0\0\x01\0\0\0\0\0\0\0\x01\0\x0cinstallation";
        let annex = Bytes::from([retired.as_slice(), base.as_ref()].concat());
        let record = HeadRecord {
            db: db.clone(), feed_key: logkeeper_contract::FeedKey::for_database(db.db), version: HeadVersion(1), nonce: 0, annex,
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        store.put_if(&head_key(&db), encode(1, RecordedCut::default(), &record.bytes()), Condition::Absent).await.unwrap();

        let error = registers.begin_restore(&db, record.version, [9; 32], 1).await.unwrap_err();
        assert_eq!(error, Refusal::Corrupted);
        assert_eq!(registers.read(&db, None).await.unwrap().head, record.into());
        assert!(registers.pending_restore(&db).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn explicit_restore_turn_isolates_pending_restore_from_ordinary_reads() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(1) };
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
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db: DbId(2) };
        let cut = RecordedCut::parked(Some(42), [7; 32]);
        let guard = parent.scope_park_cut(db.clone(), HeadVersion(3), Lsn(5), cut, None);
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
