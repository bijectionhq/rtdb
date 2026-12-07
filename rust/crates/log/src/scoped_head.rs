use std::future::Future;
use std::sync::{Arc, OnceLock, Weak};

use bytes::Bytes;
use logkeeper::{Condition, Log, RegisterError, RegisterStore, Tag, head_key};
use logkeeper_contract::{BatchSeal, BoxFuture, DbRef, Digest32, DurablePoint, Head, HeadRecord, HeadSlot, HeadVersion, Lsn, ReadResult, SegmentReads, Refusal, SegmentId, SegmentRef, RootBasis, UnbornFenceReceipt, Versioned};
use rtdb_history::lineage::RestoreMark;
use serde::{Deserialize, Serialize};
use crate::{sealed_frame::{SealedBirth, SealedRestore}, writer_seal::WriterSeal};
use uuid::Uuid;

use crate::deadline::{RowDeadlineRoots, decided_row_deadline_roots, terminal_end};
use crate::head_annex::HeadAnnex;
use crate::head_feed::{ChangeKind, HeadFeed, PublicationId, RowDueNotice};
use crate::restorable_floor::RestorableFloor;
use crate::segment_log::commitment::{FrameTime, frame_evidence};

const TAG: &[u8] = b"rtdb/head-scope/v11\0";

const RESTORE_TAG: &[u8] = b"rtdb/head-restore/v7\0";

const HEADER_SIZE: usize = 16 + PublicationId::SIZE;

/// Maximum CAS attempts for a single head register update before returning `Refusal::Busy` (I04-46).
const MAX_HEAD_CAS_ATTEMPTS: usize = 16;

#[derive(Clone)]
struct RestoreTurn {
    db: DbRef,
    retry: [u8; 32],
    predecessor_epoch: u64,
    parking: bool,
}

tokio::task_local! {
    static RESTORING: RestoreTurn;
}

pub async fn restoring<T>(
    db: &DbRef, retry: [u8; 32], predecessor_epoch: u64, parking: bool, action: impl Future<Output = T>,
) -> T {
    RESTORING.scope(RestoreTurn { db: db.clone(), retry, predecessor_epoch, parking }, action).await
}

fn restore_turn(db: &DbRef) -> Option<RestoreTurn> {
    RESTORING.try_with(|turn| (turn.db == *db).then(|| turn.clone())).ok().flatten()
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
        bytes.extend_from_slice(&PublicationId::ABSENT);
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

tokio::task_local! {
    pub(crate) static ROLLING_FROM: SegmentId;
    pub(crate) static PARK_CUT: (DbRef, HeadVersion, Lsn, RecordedCut);
    pub(crate) static ADOPT: AdoptedHead;
    pub(crate) static ROW_DUE: (DbRef, HeadVersion, RowDueNotice);
    pub(crate) static RESTORE_ROW_DEADLINES: (DbRef, RowDeadlineRoots);
    static SEAL_READ_HEAD: ObservedRegister;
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclaredLossBasis {
    pub predecessor: [u8; 16],
    pub basis: Vec<u8>,
}

impl DeclaredLossBasis {
    pub fn covers(&self, position: u64) -> bool {
        Self::covers_bytes(self.predecessor, &self.basis, position)
    }

    pub fn covers_bytes(predecessor: [u8; 16], basis: &[u8], position: u64) -> bool {
        let Some(RootBasis::Lost { durable, .. }) = RootBasis::decode(basis) else { return false };
        match durable {
            DurablePoint::Empty => position == 0,
            DurablePoint::Fork { cap, .. } => position == cap.0,
            DurablePoint::Checkpoint(checkpoint) =>
                crate::log_address::database(&checkpoint.db).into_bytes() == predecessor && position == checkpoint.through.0,
        }
    }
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
    loss: Bytes,
    restores: Bytes,
    tag: Tag,
}

#[derive(Clone, Copy)]
pub enum BirthOrigin {
    Fork(Uuid),
    DeclaredLoss(Uuid),
}

pub(crate) struct AdoptedHead {
    pub(crate) db: DbRef,
    pub(crate) through: Lsn,
    pub(crate) version: HeadVersion,
    pub(crate) cut: RecordedCut,
    pub(crate) annex: Bytes,
    pub(crate) origin: Option<BirthOrigin>,
    birth: Bytes,
    loss: Bytes,
    restores: Bytes,
}

impl HeadObservation {
    pub fn from_parts(head: Versioned<Head>, writer_epoch: u64, last_seal: HeadVersion, cut: RecordedCut) -> Self {
        Self { head, writer_epoch, last_seal, cut, register: None }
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

    pub fn checked_loss_basis(&self, db: &DbRef) -> ReadResult<Option<(RestorableFloor, DeclaredLossBasis)>> {
        decode_loss(db, self.register.as_ref().map_or(&[], |register| register.loss.as_ref()))
    }

    pub fn last_restore(&self, db: &DbRef) -> ReadResult<Option<LastRestoreEvidence>> {
        Ok(decode_restores(db, self.register.as_ref().map_or(&[], |register| register.restores.as_ref()))?
            .map(|evidence| evidence.last))
    }

    pub fn undone_restore(&self, db: &DbRef, position: u64) -> ReadResult<Option<RestoreMark>> {
        Ok(decode_restores(db, self.register.as_ref().map_or(&[], |register| register.restores.as_ref()))?
            .and_then(|evidence| evidence.undone(position)))
    }

    pub(crate) fn for_adoption(
        &self, db: &DbRef, through: Lsn, version: HeadVersion, cut: RecordedCut, origin: Option<BirthOrigin>,
    ) -> ReadResult<AdoptedHead> {
        if !matches!(&self.head.value, Head::End { end, cause: logkeeper_contract::EndCause::Moved { to }, .. }
            if *end == through && to.0 == db.pool && to.1 == db.db)
        {
            return Err(Refusal::InvalidBasis);
        }
        let (birth, loss, restores) = self.register.as_ref()
            .map(|register| (register.birth.clone(), register.loss.clone(), register.restores.clone()))
            .ok_or(Refusal::InvalidBasis)?;
        Ok(AdoptedHead { db: db.clone(), through, version, cut, annex: self.head.annex.clone(), origin, birth, loss, restores })
    }

    pub(crate) async fn read_seal(&self, reads: &dyn SegmentReads, segment: &SegmentRef, at: Lsn) -> ReadResult<BatchSeal> {
        let seal = reads.seal_holding(segment, at);
        match &self.register {
            // Logkeeper reads the head to bound the seal lookup at a fenced segment's recorded end.
            Some(register) => SEAL_READ_HEAD.scope(register.clone(), seal).await,
            None => seal.await,
        }
    }
}

impl AdoptedHead {
    fn verify(&self, next: &HeadRecord) -> ReadResult<BirthEvidence<'_>> {
        if self.db != next.db || self.through != next.head.recorded() || self.version != next.version
            || !matches!(next.head, Head::Cold(..)) || !next.annex.is_empty()
        {
            return Err(Refusal::InvalidBasis);
        }
        let annex = RestorableFloor::decode(&self.annex).ok_or(Refusal::Corrupted)?;
        if annex.position > self.through.0 { return Err(Refusal::InvalidBasis); }
        let birth = decode_birth(&self.db, &self.birth)?;
        let loss = decode_loss(&self.db, &self.loss)?;
        if let Some(birth) = &birth
            && (birth.witness.genesis.base > self.through
                || birth.forked().and_then(rtdb_history::lineage::ForkedBirth::point)
                    .is_some_and(|point| point.cut.basis.version.0 > birth.witness.genesis.predecessor_end().0))
        {
            return Err(Refusal::InvalidBasis);
        }
        if loss.as_ref().is_some_and(|(floor, _)| floor.position > self.through.0) {
            return Err(Refusal::InvalidBasis);
        }
        let restores = decode_restores(&self.db, &self.restores)?;
        if restores.as_ref().is_some_and(|evidence| evidence.last.marker_position() > self.through.0) {
            return Err(Refusal::InvalidBasis);
        }
        if annex.position == 0 {
            let has_floor = match self.origin {
                Some(BirthOrigin::Fork(parent)) => loss.is_none() && birth.is_some_and(|birth| {
                    birth.branch().is_some_and(|point| point.cut.basis.database.0 == parent.into_bytes())
                }),
                Some(BirthOrigin::DeclaredLoss(parent)) => loss.is_some_and(|(_, proof)| proof.predecessor == parent.into_bytes()),
                None => birth.as_ref().is_none_or(SealedBirth::is_created) && loss.is_none()
                    && !matches!(next.head, Head::Cold(logkeeper_contract::ColdImage { basis: logkeeper_contract::RootBasis::Fork { .. } | logkeeper_contract::RootBasis::Lost { .. }, .. })),
            };
            if !has_floor { return Err(Refusal::InvalidBasis); }
        }
        Ok(BirthEvidence { fork: &self.birth, loss: &self.loss, restores: &self.restores })
    }
}

pub type RootTime = fn(&[u8]) -> rtdb_value::error::Result<Option<i64>>;

pub(crate) type PublicationClock = Arc<dyn Fn() -> u64 + Send + Sync>;

pub struct ScopedHeadRegisters {
    store: Arc<dyn RegisterStore>,
    source: OnceLock<(Weak<Log>, Option<RootTime>)>,
    pub(crate) feed: Option<(Arc<HeadFeed>, PublicationClock)>,
}

impl ScopedHeadRegisters {
    pub fn new(store: Arc<dyn RegisterStore>) -> Self { Self { store, source: OnceLock::new(), feed: None } }

    pub fn bind_log(&self, log: &Arc<Log>, root_time: Option<RootTime>) {
        let _ = self.source.set((Arc::downgrade(log), root_time));
    }

    pub(crate) fn for_pool(&self) -> Self {
        Self { feed: self.feed.clone(), ..Self::new(Arc::clone(&self.store)) }
    }

    pub(crate) fn head_feed(&self) -> Option<&Arc<HeadFeed>> {
        self.feed.as_ref().map(|(feed, _)| feed)
    }

    async fn write_head(
        &self, record: &HeadRecord, key: &str, bytes: Bytes, condition: Condition,
        prior: Option<&[u8]>, event: Option<(ChangeKind, &[u8])>,
    ) -> Result<Tag, RegisterError> {
        let pending = prior.map(publication_id).transpose()?.flatten();
        match (&self.feed, event) {
            (Some((feed, second)), Some((kind, detail))) => {
                let previous_epoch = if kind == ChangeKind::Forked {
                    None
                } else {
                    prior.map(|prior| {
                        if let Some(restore) = PendingRestore::decode(prior) { return Ok(restore.predecessor_epoch); }
                        visible(prior).map(|(_, epoch, _, _, _)| epoch)
                    }).transpose()?
                };
                feed.put_head(&record.db, record.feed_key.as_bytes(), bytes, condition, pending,
                    (kind, previous_epoch, detail), second()).await
            }

            _ => self.store.put(key, with_publication(bytes, pending)?, condition).await,
        }
    }

    pub async fn birth(&self, db: &DbRef) -> ReadResult<Option<crate::sealed_frame::SealedBirth>> {
        let Some((bytes, _)) = self.store.get(&head_key(db)).await.map_err(read_error)? else { return Ok(None); };
        let births = if let Some(pending) = PendingRestore::decode(&bytes) { pending.base } else { &bytes };
        let (birth, _) = split_birth(births).ok_or(Refusal::Corrupted)?;
        decode_birth(db, birth.fork)
    }

    pub async fn fork_birth(&self, db: &DbRef) -> ReadResult<Option<crate::sealed_frame::SealedBirth>> {
        Ok(self.birth(db).await?.filter(SealedBirth::is_forked))
    }

    pub async fn publish_birth(&self, birth: &crate::sealed_frame::SealedBirth) -> ReadResult<()> {
        if !birth.is_created() && !birth.is_forked() {
            return Err(Refusal::Corrupted);
        }
        let evidence = birth.encode().map_err(|_| Refusal::Corrupted)?;
        let event = birth.is_forked().then_some((ChangeKind::Forked, evidence.as_slice()));
        let db = &birth.witness.genesis.db;
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
            let (prior, _) = split_birth(&bytes).ok_or(Refusal::Corrupted)?;
            if !prior.fork.is_empty() {
                return if prior.fork == evidence.as_slice() { Ok(()) } else { Err(Refusal::Corrupted) };
            }
            let (head, epoch, cut, raw, last_seal) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            if !matches!(&head.head, Head::Hot { .. }) || head.db != *db || head.feed_key != birth.witness.genesis.feed_key {
                return Err(Refusal::Busy);
            }
            let next = encode_with_birth(epoch, cut, raw, BirthEvidence { fork: &evidence, ..prior }, last_seal);
            match self.write_head(&head, &key, next, Condition::Matches(tag), Some(&bytes), event).await {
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

    pub(crate) async fn publish_loss_basis(&self, db: &DbRef, floor: RestorableFloor, proof: &DeclaredLossBasis) -> ReadResult<()> {
        let mut evidence = floor.position.to_be_bytes().to_vec();
        put_option(&mut evidence, floor.time_micros.is_some());
        if let Some(time) = floor.time_micros { evidence.extend_from_slice(&time.to_be_bytes()); }
        evidence.extend_from_slice(&proof.predecessor);
        evidence.extend_from_slice(&proof.basis);
        decode_loss(db, &evidence)?;
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
            let (prior, _) = split_birth(&bytes).ok_or(Refusal::Corrupted)?;
            let (head, epoch, cut, raw, last_seal) = decode(&bytes).ok_or(Refusal::Corrupted)?;
            if head.db != *db { return Err(Refusal::Corrupted); }
            if !prior.loss.is_empty() {
                return if prior.loss == evidence.as_slice() { Ok(()) } else { Err(Refusal::Corrupted) };
            }
            if !matches!(head.head, Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) if through.0 == floor.position) {
                return Err(Refusal::InvalidBasis);
            }
            let next = encode_with_birth(epoch, cut, raw, BirthEvidence { loss: &evidence, ..prior }, last_seal);
            match self.write_head(&head, &key, next, Condition::Matches(tag), Some(&bytes), None).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(read_error(error)),
            }
        }
        Err(Refusal::Busy)
    }

    pub async fn read(&self, db: &DbRef) -> ReadResult<HeadObservation> {
        let key = head_key(db);
        let (bytes, tag) = self.store.get(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        if let Some(receipt) = UnbornFenceReceipt::decode(&bytes) {
            if receipt.child != *db { return Err(Refusal::Corrupted); }
            return Err(Refusal::RetiredUnborn { receipt: Box::new(receipt) });
        }
        let (record, writer_epoch, cut, raw, last_seal) = visible(&bytes).map_err(|error| match error {
            RegisterError::Busy => Refusal::Busy,
            _ => Refusal::Corrupted,
        })?;
        if record.db != *db { return Err(Refusal::Corrupted); }
        let visible = PendingRestore::decode(&bytes).map_or(bytes.as_ref(), |pending| pending.working);
        let (birth, _) = split_birth(visible).ok_or(Refusal::Corrupted)?;
        let register = Some(ObservedRegister {
            key, raw: bytes.slice_ref(raw), birth: bytes.slice_ref(birth.fork), loss: bytes.slice_ref(birth.loss),
            restores: bytes.slice_ref(birth.restores), tag,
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
            match self.write_head(&base, &key, staged, Condition::Matches(tag), Some(&bytes), None).await {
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
            let (base, epoch, cut, raw, last_seal) = decode(pending.base).ok_or(Refusal::Corrupted)?;
            self.write_head(&base, &key, encode_with_birth(epoch, cut, raw, split_birth(pending.base).ok_or(Refusal::Corrupted)?.0, last_seal), Condition::Matches(tag), Some(&bytes), None).await.map_err(read_error)?;
        }
        Ok(())
    }

    /// Exposes the parked successor after the writer saved its root and retry receipt.
    pub async fn expose_restore(
        &self, db: &DbRef, retry: [u8; 32], expected: HeadVersion, evidence: RecordedCut,
        last_restore: &LastRestoreEvidence, restored: &[u8],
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
            &working, &key,
            encode_with_birth(epoch, cut, raw, BirthEvidence { restores: &next_restores, ..prior }, last_seal),
            Condition::Matches(tag), Some(&bytes), Some((ChangeKind::Restored, restored)),
        ).await.map_err(read_error)?;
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
            match self.write_head(&head, &key, next, Condition::Matches(tag), Some(&bytes), None).await {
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

fn visible(bytes: &[u8]) -> Result<(HeadRecord, u64, RecordedCut, &[u8], HeadVersion), RegisterError> {
    if !bytes.starts_with(RESTORE_TAG) {
        return decode(bytes).ok_or_else(malformed);
    }
    let pending = PendingRestore::decode(bytes).ok_or_else(malformed)?;
    let observed = decode(pending.working).ok_or_else(malformed)?;
    if !restore_turn(&observed.0.db).is_some_and(|turn| (turn.retry, turn.predecessor_epoch) == (pending.retry, pending.predecessor_epoch)) {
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

#[derive(Clone, Copy, Default)]
struct BirthEvidence<'a> {
    fork: &'a [u8],
    loss: &'a [u8],
    restores: &'a [u8],
}

fn take_evidence(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, rest) = bytes.split_first_chunk::<4>()?;
    rest.split_at_checked(u32::from_be_bytes(*length) as usize)
}

fn publication_offset(bytes: &[u8]) -> Result<usize, RegisterError> {
    [TAG, RESTORE_TAG].into_iter().find(|tag| bytes.starts_with(tag))
        .map(|tag| tag.len() + 16)
        .filter(|offset| bytes.len() >= offset + PublicationId::SIZE)
        .ok_or_else(malformed)
}

pub(crate) fn publication_id(bytes: &[u8]) -> Result<Option<PublicationId>, RegisterError> {
    if UnbornFenceReceipt::decode(bytes).is_some() { return Ok(None); }
    let offset = publication_offset(bytes)?;
    PublicationId::decode_optional(bytes[offset..offset + PublicationId::SIZE].try_into().unwrap()).ok_or_else(malformed)
}

pub(crate) fn with_publication(bytes: Bytes, id: Option<PublicationId>) -> Result<Bytes, RegisterError> {
    let Some(id) = id else { return Ok(bytes); };
    let offset = publication_offset(&bytes)?;
    let mut bytes = bytes::BytesMut::from(bytes);
    bytes[offset..offset + PublicationId::SIZE].copy_from_slice(&id.bytes());
    Ok(bytes.freeze())
}

fn split_birth(bytes: &[u8]) -> Option<(BirthEvidence<'_>, &[u8])> {
    let (_, bytes) = bytes.strip_prefix(TAG)?.split_first_chunk::<HEADER_SIZE>()?;
    let (fork, bytes) = take_evidence(bytes)?;
    let (loss, bytes) = take_evidence(bytes)?;
    let (restores, bytes) = take_evidence(bytes)?;
    Some((BirthEvidence { fork, loss, restores }, bytes))
}

fn decode_birth(db: &DbRef, bytes: &[u8]) -> ReadResult<Option<SealedBirth>> {
    if bytes.is_empty() { return Ok(None); }
    let birth = SealedBirth::decode(bytes).map_err(|_| Refusal::Corrupted)?;
    if !birth.witness.genesis.db.same_database(db) { return Err(Refusal::Corrupted); }
    Ok(Some(birth))
}

fn decode_loss(db: &DbRef, bytes: &[u8]) -> ReadResult<Option<(RestorableFloor, DeclaredLossBasis)>> {
    if bytes.is_empty() { return Ok(None); }
    let (position, mut bytes) = bytes.split_first_chunk::<8>().ok_or(Refusal::Corrupted)?;
    let position = u64::from_be_bytes(*position);
    let time_micros = take_option(&mut bytes, i64::from_be_bytes).ok_or(Refusal::Corrupted)?;
    let (predecessor, basis) = bytes.split_first_chunk::<16>().ok_or(Refusal::Corrupted)?;
    let proof = DeclaredLossBasis { predecessor: *predecessor, basis: basis.to_vec() };
    if *predecessor == crate::log_address::database(db).into_bytes()
        || position == 0 && time_micros.is_some() || !proof.covers(position)
    {
        return Err(Refusal::Corrupted);
    }
    Ok(Some((RestorableFloor { position, time_micros }, proof)))
}

fn decode_restores(db: &DbRef, bytes: &[u8]) -> ReadResult<Option<RestoreHeadEvidence>> {
    if bytes.is_empty() { return Ok(None); }
    let (sealed_bytes, rest) = take_evidence(bytes).ok_or(Refusal::Corrupted)?;
    let (count, mut rest) = rest.split_first_chunk::<4>().ok_or(Refusal::Corrupted)?;
    let count = u32::from_be_bytes(*count) as usize;
    let last = SealedRestore::decode(sealed_bytes).map_err(|_| Refusal::Corrupted)?;
    last.verify(db).map_err(|_| Refusal::Corrupted)?;
    let marker_position = last.marker_position();
    let mut prior = Vec::with_capacity(count.min(64));
    for _ in 0..count {
        let (at, next) = rest.split_first_chunk::<8>().ok_or(Refusal::Corrupted)?;
        let at = u64::from_be_bytes(*at);
        let (pos, mut next) = next.split_first_chunk::<8>().ok_or(Refusal::Corrupted)?;
        let position = u64::from_be_bytes(*pos);
        let time = take_option(&mut next, i64::from_be_bytes).ok_or(Refusal::Corrupted)?;
        rest = next;
        if at <= position || at >= marker_position || (position == 0 && time.is_some()) {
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
        if existing.last.marker_position() >= next.marker_position() {
            return Err(Refusal::Corrupted);
        }
    }
    let sealed_bytes = next.encode().map_err(|_| Refusal::Corrupted)?;
    let mut prior = Vec::new();
    if let Some(existing) = existing {
        for mark in existing.prior.into_iter().chain(std::iter::once(existing.last.mark())) {
            // A nested restore whose cap is at or below an earlier restore's cap subsumes its interval.
            if next.cap_position() <= mark.position && mark.at <= next.marker_position() {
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
    bytes.extend_from_slice(TAG);
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    bytes.extend_from_slice(&PublicationId::ABSENT);
    for evidence in [birth.fork, birth.loss, birth.restores] {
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
                let log = self.source.get().and_then(|(log, _)| log.upgrade()).ok_or_else(malformed)?;
                decided_row_deadline_roots(log.as_ref(), &current.head, Some(through), &annex).await.map_err(unreadable)?
            }
            _ => annex.row_deadlines,
        };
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
        let log = self.source.get().and_then(|(log, _)| log.upgrade()).ok_or_else(malformed)?;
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
            if let Ok(park) = PARK_CUT.try_with(|(db, version, position, cut)| {
                (*db == next.db && (*last_seal..=current.version).contains(version) && *position == at).then_some(*cut)
            }) && let Some(park) = park { return Ok(park); }
            if current.head.recorded() == at { return Ok(*cut); }
        }
        let Some((log, Some(root_time))) = self.source.get() else { return Ok(RecordedCut::default()); };
        match (&next.head, before) {
            (Head::Hot { genesis, .. }, Some((current, _, cut, _))) => {
                let log = log.upgrade().ok_or_else(malformed)?;
                // The successor genesis certifies the predecessor's fenced end before the CAS publishes it.
                let segment = log.predecessor(&SegmentRef::new(genesis.clone())).await.map_err(unreadable)?;
                let segment = segment.ok_or_else(malformed)?;
                if current.head.segment().is_none_or(|old| old.id != segment.id) { return Err(malformed()); }
                recovered_cut(&log, &segment, at, *cut).await
            }
            (Head::End { cause: logkeeper_contract::EndCause::Split { .. }, root: None, .. }, Some((current, _, cut, _))) => {
                let log = log.upgrade().ok_or_else(malformed)?;
                let segment = current.head.segment().ok_or_else(malformed)?;
                recovered_cut(&log, &segment, at, *cut).await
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

async fn recovered_cut(log: &Log, segment: &SegmentRef, at: Lsn, previous: RecordedCut) -> Result<RecordedCut, RegisterError> {
    const PAGE: u64 = 32;
    let frame = |bytes: &[u8]| frame_evidence(bytes).map_err(|error| RegisterError::Failed(error.to_string()));
    let mut cut = RecordedCut { time_micros: previous.time_micros, ..RecordedCut::default() };
    let mut through = at;
    while through >= segment.genesis.base {
        let from = segment.genesis.base.0.max(through.0.saturating_sub(PAGE - 1));
        let page = log.read(segment, Lsn(from), (through.0 - from + 1) as usize).await.map_err(unreadable)?;
        let mut records: Vec<_> = page.records.into_iter().take_while(|(lsn, _)| *lsn <= through).collect();
        if records.last().is_none_or(|(lsn, _)| *lsn != through) || records.len() as u64 != through.0 - from + 1 {
            // Some batches exceed a read's byte limit. Read the required suffix directly in that case.
            records = log.read(segment, through, 1).await.map_err(unreadable)?.records;
            if records.first().is_none_or(|(lsn, _)| *lsn != through) { return Err(malformed()); }
            records.truncate(1);
        }
        let first = records.first().ok_or_else(malformed)?.0;
        for (lsn, record) in records.into_iter().rev() {
            let batch = log.plain_batch(segment, lsn).await.map_err(unreadable)?;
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
                        let page = log.read(segment, original, 1).await.map_err(unreadable)?;
                        let (_, record) = page.records.first().filter(|(lsn, _)| *lsn == original).ok_or_else(malformed)?;
                        let batch = log.plain_batch(segment, original).await.map_err(unreadable)?;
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

impl RegisterStore for ScopedHeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            if let Ok(Some(head)) = SEAL_READ_HEAD.try_with(|head| {
                (head.key == key).then(|| (head.raw.clone(), head.tag.clone()))
            }) {
                return Ok(Some(head));
            }
            let Some((bytes, tag)) = self.store.get(key).await? else { return Ok(None) };
            if let Some(receipt) = UnbornFenceReceipt::decode(&bytes) {
                if key != head_key(&receipt.child) { return Err(malformed()); }
                return Ok(Some((bytes, tag)));
            }
            let (_, _, _, raw, _) = visible(&bytes)?;
            Ok(Some((Bytes::copy_from_slice(raw), tag)))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let mut next = match HeadSlot::decode(&bytes).ok_or_else(malformed)? {
                HeadSlot::Head(record) => record,
                HeadSlot::RetiredUnborn(receipt) => {
                    if key != head_key(&receipt.child) || condition != Condition::Absent { return Err(malformed()); }
                    return self.store.put(key, bytes, condition).await;
                }
            };
            if key != head_key(&next.db) { return Err(malformed()); }
            if condition == Condition::Absent && next.version > HeadVersion(1) {
                let (next, birth, cut) = ADOPT.try_with(|adoption| {
                    let birth = adoption.verify(&next).map_err(unreadable)?;
                    let next = HeadRecord { annex: adoption.annex.clone(), ..next };
                    let birth = encode_with_birth(next.version.0, adoption.cut, &next.bytes(), birth, next.version);
                    Ok::<_, RegisterError>((next, birth, adoption.cut))
                }).map_err(|_| malformed())??;
                if cut.pending.is_some() || next.head.recorded() == Lsn(0) && cut != RecordedCut::default() {
                    return Err(malformed());
                }
                let kind = ChangeKind::for_head(&next.head, &condition);
                let event = (kind != ChangeKind::Forked).then_some((kind, [].as_slice()));
                return self.write_head(&next, key, birth, condition, None, event).await;
            }
            let turn = restore_turn(&next.db);
            let roll = ROLLING_FROM.try_with(|segment| *segment).ok();
            let prior = match &condition {
                Condition::Matches(expected) => {
                    let Some((before, tag)) = self.store.get(key).await? else { return Err(RegisterError::Lost); };
                    if &tag != expected { return Err(RegisterError::Lost); }
                    Some(before)
                }
                _ => None,
            };
            let before = prior.as_deref().map(|bytes| {
                let (head, epoch, cut, _, last_seal) = visible(bytes)?;
                if head.db != next.db { return Err(malformed()); }
                Ok((head, epoch, cut, last_seal))
            }).transpose()?;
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
                let fire = ROW_DUE.try_with(|(db, expected, notice)| {
                    (*db == next.db && *expected == current.version).then(|| notice.bytes())
                }).ok().flatten();
                let event = fire.as_ref().map(|detail| (ChangeKind::RowDue, detail.as_slice()));
                return self.write_head(&next, key, annex, condition, prior.as_deref(), event).await;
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
            } else {
                bytes
            };
            let cut = self.cut(&next, before.as_ref()).await?;
            if let Some((turn, prior)) = turn.zip(prior.as_deref()) {
                if let Some(pending) = PendingRestore::decode(prior) {
                    let base = pending.base(&next.db).ok_or_else(malformed)?;
                    let epoch = base.version.0.checked_add(1).ok_or_else(malformed)?;
                    let bytes = if let Some(roots) = RESTORE_ROW_DEADLINES.try_with(|(db, roots)| {
                        (*db == next.db && matches!(next.head, Head::Cold(..))).then_some(*roots)
                    }).ok().flatten() {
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
                    return self.write_head(&next, key, staged, condition, Some(prior), None).await;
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
                    return self.write_head(&next, key, staged, condition, Some(prior), None).await;
                }
            }
            let epoch = match (roll, before.as_ref(), &next.head) {
                (Some(segment), Some((before, epoch, _, _)), Head::Hot { writer, .. })
                    if matches!(before.head, Head::Hot { segment: from, writer: previous, .. } if from == segment && previous == *writer) => *epoch,
                (Some(_), _, _) => return Err(RegisterError::Lost),
                (None, _, _) => next.version.0,
            };
            let kind = match (before.as_ref(), &next.head) {
                (Some((previous, _, _, _)), Head::Hot { .. }) if matches!(previous.head, Head::Hot { .. }) => ChangeKind::Continued,
                _ => ChangeKind::for_head(&next.head, &condition),
            };
            let event = (kind != ChangeKind::Forked).then_some((kind, [].as_slice()));
            self.write_head(&next, key, encode_with_birth(epoch, cut, &bytes, birth, next.version), condition, prior.as_deref(), event).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::MemoryRegisters;
    use logkeeper_contract::{CellId, DbId, EMPTY_CHAIN, PoolId, RootBasis};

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
    fn scoped_heads_and_private_restores_refuse_uuid_only_publication_pointers() {
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            feed_key: logkeeper_contract::FeedKey::for_database(db.db), db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v8\0".to_vec();
        legacy.extend_from_slice(&current[TAG.len()..TAG.len() + 16]);
        legacy.extend_from_slice(Uuid::new_v4().as_bytes());
        legacy.extend_from_slice(&current[TAG.len() + HEADER_SIZE..]);
        assert!(decode_head_record(&legacy).is_none());
        assert!(publication_id(&legacy).is_err());

        let pending = PendingRestore { retry: [4; 32], predecessor_epoch: 1, base: &current, working: &current }.encode().unwrap();
        let mut legacy = b"rtdb/head-restore/v5\0".to_vec();
        legacy.extend_from_slice(&pending[RESTORE_TAG.len()..RESTORE_TAG.len() + 16]);
        legacy.extend_from_slice(Uuid::new_v4().as_bytes());
        legacy.extend_from_slice(&pending[RESTORE_TAG.len() + HEADER_SIZE..]);
        assert!(PendingRestore::decode(&legacy).is_none());
        assert!(publication_id(&legacy).is_err());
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
        let mut legacy = b"rtdb/head-scope/v10\0".to_vec();
        legacy.extend_from_slice(&current[TAG.len()..]);
        assert_eq!(decode_head_record(&current), Some(record));
        assert_eq!(decode_head_record(&legacy), None);

        let pending = PendingRestore { retry: [4; 32], predecessor_epoch: 1, base: &current, working: &current }.encode().unwrap();
        let mut legacy_restore = b"rtdb/head-restore/v6\0".to_vec();
        legacy_restore.extend_from_slice(&pending[RESTORE_TAG.len()..]);
        assert!(PendingRestore::decode(&legacy_restore).is_none());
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
            annex: Bytes::new(), origin: Some(BirthOrigin::Fork(Uuid::from_u128(1))), birth: Bytes::new(), loss: Bytes::new(), restores: Bytes::new(),
        };
        let key = head_key(&db);
        assert!(ADOPT.scope(adoption, registers.put(&key, record.bytes().into(), Condition::Absent)).await.is_err());
        assert!(store.get(&key).await.unwrap().is_none());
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
        store.put(&head_key(&db), bytes, Condition::Absent).await.unwrap();
        assert_eq!(registers.read(&db).await, Err(Refusal::Corrupted));
    }
}
