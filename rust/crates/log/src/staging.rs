//! The hidden work of a restore, in RTDB's own staging manifest.
//!
//! A restore writes one record into a segment of its own and parks the database over it. Nobody may see the segment or the
//! parked head before the restore is decided. So Logkeeper's head never names them. Two objects hold the restore, and each is
//! changed by compare-and-set alone:
//!
//! * **The mark** is on the live head. It holds the retry of the restore and the bytes of the parked base, and nothing of the
//!   work. Every other reader sees that base, or is told that the head is busy.
//! * **The manifest** ([`MANIFEST`]) is a sidecar object of the database. It holds the retry, the same base, and the working
//!   head, which names the staged segment and later the parked image over its record.
//!
//! The ticket of a restore is its retry with the epoch and the revision of its base. No later object at the head key has that
//! revision again. So a manifest belongs to the mark with the same ticket, and one over an older base is left from a restore
//! that is over. It is no part of the live one, which writes over it.
//!
//! One compare-and-set of the live head publishes the restore: it replaces the mark by the working head. Giving the restore up
//! takes two writes. The first closes the manifest, and after it no staged step of this restore can land. The second puts the
//! base back.
//!
//! # Where a restore can stop
//!
//! * **Before the mark.** Nothing happened. The due that the restore armed withdraws a mark that is still on its way
//!   ([`ScopedHeadRegisters::withdraw_unmarked_restores`]).
//! * **After the mark, before the manifest.** The working head is the base. The same retry goes on, and anybody else can put the
//!   base back without asking a keeper ([`RestoreClaim::cancel_unstarted`]). A staged step that comes later writes a manifest
//!   for a base that is gone, and nothing reads it.
//! * **After the manifest names a segment.** The segment may be empty or hold the record, and the manifest is the same for both.
//!   A quorum fence of the segment decides. If it is empty, the restore is given up. If not, it is finished.
//! * **After the append.** As above. The fence finds the record.
//! * **After the manifest is parked.** Everything is decided and nothing is public. Anybody can publish it.
//! * **Around the publishing write.** It landed or it did not. If it landed, the mark is gone, and the manifest is left over an
//!   older base. If not, the mark stands and the write is tried again.
//! * **After the manifest is closed, before the base is back.** The restore is over. Whoever reads the mark next puts the base
//!   back before anything else ([`ScopedHeadRegisters::live_head`]).
//! * **When the database ends under the mark.** The End replaces the mark on the live head, so it and the publishing write have
//!   one winner. It does not wait for a staged step. The segment of such a step belongs to the log, and the disposal of the
//!   log deletes it.

use bijection_object_store::Objects;
use {logkeeper_proto::{
    Disposed, Feed, Fresh, HeadReads, HeldVotes, Maintenance, NamedCheckpoint, Query, QuorumFenceOutcome, ShredAttestation,
    Stamps, StoreDestroyed, Trimmed, UnreadableProof,
}, logkeeper_contract::{FenceCertificate, Member, PlainBatch}};

use super::register::Transition;
use super::*;
use crate::refusal::HeadRefusal;
use staging_w49_step::MarkAction;
use staging_w50_step::{Resume, Write};

#[path = "staging_w49_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staging_w49_step;

#[path = "staging_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staging_w50_step;

/// The name of the manifest beside the head of a database.
pub const MANIFEST: &str = "restore-staging";

/// The turn of one restore: which marked head it works under. Every read and every seal of its handle carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreTurn {
    pub(crate) db: LogRef,
    input: Bytes,
}

impl RestoreTurn {
    /// Whether this turn ends the database at the parked base of a marked head, and so sees that base.
    pub(crate) fn ends(&self) -> bool { self.input.len() == restore::ENDING }

    /// What the turn was issued from: the ticket of a restore, or the revision of the marked object that it ends.
    pub(super) fn mark(&self) -> &Bytes { &self.input }

    #[cfg(test)]
    pub(super) fn of(db: LogRef, input: Bytes) -> Self { Self { db, input } }
}

/// How far the restore behind a mark got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    /// No manifest is of this restore. Its working head is the base.
    Unstaged,
    Staged,
    /// It was given up, and the base is not back yet.
    Closed,
}

/// A mark and the manifest beside it, each with the tag that a write over it names.
struct Stage {
    live: HeadObject,
    /// The manifest that stands there, of this restore or of an older one.
    manifest: Option<(Bytes, Tag)>,
    standing: Standing,
}

impl Stage {
    /// The restore that the mark holds. Its working head is the base.
    fn marked(&self) -> Option<PendingRestore<'_>> { restore::decode(self.live.bytes()) }

    /// The restore with its working head.
    fn pending(&self) -> Option<PendingRestore<'_>> {
        match (&self.standing, &self.manifest) {
            (Standing::Staged, Some((bytes, _))) => restore::decode(bytes),
            _ => self.marked(),
        }
    }

    /// What Logkeeper compares a staged write with. It names the object that the working head was read from.
    fn tag(&self) -> Tag {
        match (&self.standing, &self.manifest) {
            (Standing::Staged, Some((_, tag))) => Tag(format!("staged/{}", tag.0)),
            _ => Tag(format!("mark/{}", self.live.tag().0)),
        }
    }

    fn condition(&self) -> Condition {
        self.manifest.as_ref().map_or(Condition::Absent, |(_, tag)| Condition::Matches(tag.clone()))
    }
}

/// The head that stands at a key, once a restore that was given up has left it.
enum Live {
    Settled(HeadObject),
    Marked(Box<Stage>),
}

/// The revision in the bytes of a stored object.
fn revision_of(bytes: &[u8]) -> Option<u128> {
    let revision = bytes.get(revision::PREFIX..revision::PREFIX + HEADER_SIZE)?;
    Some(u128::from_be_bytes(revision.try_into().ok()?))
}

/// Which restore `manifest` is of, against the one that `mark` holds.
fn standing(mark: &PendingRestore<'_>, manifest: Option<&[u8]>) -> Result<Standing, RegisterError> {
    let Some(bytes) = manifest else { return Ok(Standing::Unstaged) };
    let held = restore::decode(bytes).ok_or_else(malformed)?;
    if restore::issue(&held).ok_or_else(malformed)? == restore::issue(mark).ok_or_else(malformed)? {
        if held.base != mark.base { return Err(malformed()); }
        return Ok(if restore::untouched(&held) { Standing::Closed } else { Standing::Staged });
    }
    match revision_of(held.base).ok_or_else(malformed)?.cmp(&revision_of(mark.base).ok_or_else(malformed)?) {
        std::cmp::Ordering::Less => Ok(Standing::Unstaged),
        // The head moved on after the mark was read.
        std::cmp::Ordering::Greater => Err(RegisterError::Lost),
        std::cmp::Ordering::Equal => Err(malformed()),
    }
}

/// The pending restore of any caller, both of its heads and its claim.
pub(crate) struct StandingRestore<'a> {
    pub(crate) retry: [u8; 32],
    /// The epoch of the parked base.
    pub(crate) predecessor_epoch: u64,
    pub(crate) base: Versioned<Head>,
    pub(crate) working: Versioned<Head>,
    /// The restore reserved no segment: its working head is still the parked base.
    pub(crate) unstarted: bool,
    pub(crate) claim: RestoreClaim<'a>,
}

/// A claim is tied to the exact mark and manifest that this caller read or wrote. Using the same retry after a cancellation
/// makes a new mark. Releasing this claim never reads a newer one into its place.
pub struct RestoreClaim<'a> {
    registers: &'a ScopedHeadRegisters,
    stage: Box<Stage>,
}

/// The parked base that a restore marks, the working head that it stages, and the claim on both.
pub type BegunRestore<'a> = (Versioned<Head>, Versioned<Head>, RestoreClaim<'a>);

/// What a restore finds at the head that it is to hide.
pub enum RestoreStart<'a> {
    /// Its own mark stands.
    Pending(BegunRestore<'a>),
    Unmarked(UnmarkedBase<'a>),
}

/// A parked head that a restore may hide, bound to the exact register bytes it was read from. The restore arms its due after
/// this read and marks the head afterwards. A due that then finds no mark writes the head again
/// ([`ScopedHeadRegisters::withdraw_unmarked_restores`]), so the mark cannot land any more. Thus no mark lands whose due is
/// already spent.
pub struct UnmarkedBase<'a> {
    registers: &'a ScopedHeadRegisters,
    object: HeadObject,
    base: HeadRecord,
    retry: [u8; 32],
}

impl<'a> UnmarkedBase<'a> {
    /// Hides the head. `None` when another write came first, and then the caller reads and arms again.
    pub async fn mark(self) -> ReadResult<Option<BegunRestore<'a>>> {
        let Self { registers, object, base, retry } = self;
        let bytes = object.bytes();
        let mark = PendingRestore { retry, base: bytes, working: bytes }.encode().map_err(read_error)?;
        let live = match registers.write_head(&object, mark).await {
            Ok(live) => live,
            Err(error) if error.lost() => return Ok(None),
            Err(error) => return Err(read_error(error)),
        };
        let stage = match registers.stage_of(live).await {
            Ok(stage) => Box::new(stage),
            // Somebody released the mark already.
            Err(RegisterError::Lost) => return Ok(None),
            Err(error) => return Err(read_error(error)),
        };
        Ok(Some((base.clone().into(), base.into(), RestoreClaim { registers, stage })))
    }
}

impl RestoreClaim<'_> {
    #[cfg(test)]
    pub(super) fn marked_object(&self) -> &Bytes { self.stage.live.bytes() }

    /// The turn of this restore. It stays the same through every staged step.
    pub(crate) fn turn(&self, registers: &ScopedHeadRegisters, db: &DbRef) -> ReadResult<RestoreTurn> {
        let db = &log_ref(db);
        if !std::ptr::eq(self.registers, registers) || self.stage.live.key() != head_key(db) {
            return Err(Cause::InvalidBasis);
        }
        let pending = self.stage.marked().ok_or(Cause::Corrupted)?;
        pending.base(db).ok_or(Cause::InvalidBasis)?;
        let input = restore::issue(&pending).ok_or(Cause::Corrupted)?;
        Ok(RestoreTurn { db: db.clone(), input: Bytes::copy_from_slice(&input) })
    }

    /// Returns the head to its parked base, if the restore named no segment.
    pub async fn cancel_unstarted(&self) -> ReadResult<()> {
        if self.stage.standing != Standing::Unstaged { return Err(Cause::Busy); }
        self.registers.close(&self.stage).await.map_err(read_error)
    }

    /// Returns the head to its parked base although the restore reserved a segment that no fence settled. `given_up`
    /// is the evidence that nothing of the restore is awaited any more. A mark that changed since this claim was read stays,
    /// and so does a restore that took a step since then.
    pub(crate) async fn give_up(&self, _given_up: GivenUp) -> ReadResult<()> {
        self.registers.close(&self.stage).await.map_err(read_error)
    }
}

impl PendingRestore<'_> {
    pub(super) fn encode(&self) -> Result<Bytes, RegisterError> {
        restore::encode([0; HEADER_SIZE], self).map(Bytes::from).ok_or_else(malformed)
    }

    /// Both heads, each judged as a read of the one that is public.
    fn heads(&self, db: &LogRef, here: Replication) -> ReadResult<(Versioned<Head>, Versioned<Head>)> {
        let (base, _) = self.base(db).ok_or(Cause::Corrupted)?;
        let (working, ..) = decode(self.working).filter(|(head, ..)| head.log_ref == *db).ok_or(Cause::Corrupted)?;
        for head in [&base, &working] { written_under(head, Some(here))?; }
        Ok((base.into(), working.into()))
    }

    pub(super) fn base(&self, db: &LogRef) -> Option<(HeadRecord, u64)> {
        let (head, epoch, ..) = decode(self.base)?;
        restore::basis(head.log_ref == *db, matches!(head.head, Head::Sealed { .. }), epoch, head.version.0)
            .then_some((head, epoch))
    }
}

/// Refuses a mark that another pool put on its own parked head. That pool alone ends its restores.
fn require_parked_here(pending: &PendingRestore<'_>, db: &LogRef) -> ReadResult<()> {
    let (parked, ..) = decode(pending.base).ok_or(Cause::Corrupted)?;
    if head_step::parked_elsewhere(parked.log_ref == *db, parked.log_ref.same_log(db)) { return Err(Cause::Busy); }
    Ok(())
}

/// `masking` is the mark of the annex that this cut stands under.
fn parked(version: HeadVersion, cut: &SealedCut, masking: Lsn) -> restore::Parked {
    restore::Parked { version: version.0, through: cut.through.0, masking: masking.0, chain: cut.chain }
}

/// One staged step: over which parked base, by which writer, and what it parks.
struct Step {
    original: restore::Parked,
    park: Option<(u64, u64)>,
    /// The epoch of the writer. It is the same for every step of one restore.
    writer: u64,
}

/// Whether the working head `current` can take a step. `park` is the cut that it parks and the mark of the annex with it. The
/// same rule runs before Logkeeper fences the segment and again at the write.
fn step(stage: &Stage, current: &HeadRecord, epoch: u64, park: Option<(u64, u64)>) -> Result<Step, Unwritten> {
    let pending = stage.pending().ok_or_else(malformed)?;
    let (base, _) = pending.base(&current.log_ref).ok_or_else(malformed)?;
    let Head::Sealed { cut, .. } = &base.head else { return Err(malformed().into()); };
    let original = parked(base.version, cut, masked_through(&base.annex)?);
    let hot = match &current.head {
        Head::Sealed { .. } => None,
        Head::Open { genesis, .. } => Some((genesis.base.0, masked_through(&current.annex)?.0)),
        Head::Ended { .. } => return Err(RegisterError::Busy.into()),
    };
    let writer = restore::staging_epoch(&pending, original, current.version.0, epoch, hot, park).ok_or(RegisterError::Busy)?;
    // The publishing write takes its revision from the live head.
    if !restore::seal_room(stage.live.bytes(), park) { return Err(Cause::Exhausted.into()); }
    Ok(Step { original, park, writer })
}

impl Step {
    /// Whether `next` holds just what this step puts over the parked base.
    fn installs(&self, next: &HeadRecord) -> Result<bool, Unwritten> {
        let masking = masked_through(&next.annex)?.0;
        Ok(match &next.head {
            Head::Open { genesis, .. } => genesis.log_ref == next.log_ref
                && restore::installed(self.original, self.park, true, genesis.base.0, masking),
            Head::Sealed { cut, .. } => restore::installed(self.original, self.park, false, cut.through.0, masking),
            Head::Ended { .. } => false,
        })
    }
}

/// The cut that `next` parks, with the mark of its annex.
fn parks(next: &HeadRecord) -> Result<Option<(u64, u64)>, Unwritten> {
    Ok(match &next.head {
        Head::Open { .. } => None,
        Head::Sealed { cut, .. } => Some((cut.through.0, masked_through(&next.annex)?.0)),
        Head::Ended { .. } => return Err(RegisterError::Busy.into()),
    })
}

impl ScopedHeadRegisters {
    /// The manifest beside a mark that was just read. `Lost` when the mark is not the last one any more.
    async fn stage_of(&self, live: HeadObject) -> Result<Stage, RegisterError> {
        let (standing, manifest) = {
            let mark = restore::decode(live.bytes()).ok_or_else(malformed)?;
            let (base, ..) = decode(mark.base).ok_or_else(malformed)?;
            // The working head is in the manifest alone.
            if !restore::untouched(&mark) || head_key(&base.log_ref) != live.key() { return Err(malformed()); }
            let manifest = match self.store.get(&log_sidecar_key(&base.log_ref, MANIFEST)).await {
                Ok(read) => read,
                // A principal that cannot list the bucket reads a missing object as denied. The first write only creates.
                Err(RegisterError::Denied { .. }) => None,
                Err(error) => return Err(error),
            };
            (standing(&mark, manifest.as_ref().map(|(bytes, _)| bytes.as_ref()))?, manifest)
        };
        Ok(Stage { live, manifest, standing })
    }

    /// The head at `key`. It first puts the base back under a mark whose restore was given up.
    async fn live_head(&self, key: &str) -> Result<Option<Live>, Unwritten> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let Some(object) = self.head_object(key).await? else { return Ok(None) };
            if !restore::marked(object.bytes()) { return Ok(Some(Live::Settled(object))); }
            if let Some(stage) = self.live_mark(object).await? { return Ok(Some(Live::Marked(stage))); }
        }
        Err(RegisterError::Busy.into())
    }

    /// A lost manifest read or a released mark requires a fresh read of the live head.
    async fn live_mark(&self, object: HeadObject) -> Result<Option<Box<Stage>>, Unwritten> {
        let reply = self.stage_of(object).await.map_err(|error| (error == RegisterError::Lost, error));
        let read = staging_w49_step::mark_reply_step(reply)?.map(|stage| (stage.standing == Standing::Closed, stage));
        match staging_w49_step::on_mark(read) {
            MarkAction::Retry => Ok(None),
            MarkAction::Show(stage) => Ok(Some(Box::new(stage))),
            MarkAction::Release(stage) => {
                let reply = self.release_mark(&stage.live).await.map_err(|error| (error.lost(), error));
                staging_w49_step::mark_reply_step(reply).map(|_| None)
            }
        }
    }

    /// The stage of the restore that holds `turn`. Busy for every other one, and for one that is over.
    async fn stage_for(&self, turn: &RestoreTurn) -> Result<Stage, Unwritten> {
        let object = self.head_object(&head_key(&turn.db)).await?.ok_or(Cause::NotFound)?;
        if turn.ends() || !restore::marked(object.bytes()) { return Err(RegisterError::Busy.into()); }
        let stage = self.stage_of(object).await.map_err(|error| match error {
            RegisterError::Lost => RegisterError::Busy,
            error => error,
        })?;
        let owned = stage.marked().map(|mark| {
            restore::owns(Some(&mark), Some(&turn.input), mark.base(&turn.db).is_some())
        });
        if !staging_w50_step::stage_edit_step(owned, stage.standing == Standing::Closed) { return Err(RegisterError::Busy.into()); }
        Ok(stage)
    }

    /// Writes the manifest over the one that `stage` read. Its revision goes on from that one, so no two manifests are equal.
    async fn write_manifest(&self, stage: &Stage, restore: &PendingRestore<'_>) -> Result<Tag, Unwritten> {
        let (base, ..) = decode(restore.base).ok_or_else(malformed)?;
        let bytes = replaced::stamped(stage.manifest.as_ref().map(|(bytes, _)| bytes), restore.encode()?)?;
        let key = log_sidecar_key(&base.log_ref, MANIFEST);
        Ok(put_if_exact(self.store.as_ref(), &key, bytes, stage.condition()).await?)
    }

    /// Gives the restore of `stage` up. No staged step of it lands after the first write, so what the caller judged of its
    /// segment still holds at the second.
    async fn close(&self, stage: &Stage) -> Result<(), Unwritten> {
        let mark = stage.marked().ok_or_else(malformed)?;
        self.write_manifest(stage, &mark).await?;
        self.release_mark(&stage.live).await
    }

    async fn release_mark(&self, live: &HeadObject) -> Result<(), Unwritten> {
        let mark = restore::decode(live.bytes()).ok_or_else(malformed)?;
        self.write_head(live, live.bytes().slice_ref(mark.base)).await?;
        Ok(())
    }

    pub async fn restore_state(&self, db: &DbRef, retry: [u8; 32], predecessor_epoch: u64)
        -> ReadResult<Option<BegunRestore<'_>>>
    {
        let db = &log_ref(db);
        let Some(Live::Marked(stage)) = self.live_head(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        if !restore::resumes(&stage.marked().ok_or(Cause::Corrupted)?, &retry, predecessor_epoch) { return Ok(None); }
        let (base, working) = stage.pending().ok_or(Cause::Corrupted)?.heads(db, self.replication)?;
        Ok(Some((base, working, RestoreClaim { registers: self, stage })))
    }

    /// The pending restore on `db`'s head, whoever began it. The caller needs neither the retry nor the epoch: it only ends
    /// this restore, and the claim names the exact mark and manifest read here, so it never ends a later one.
    pub(crate) async fn standing_restore(&self, db: &DbRef) -> ReadResult<Option<StandingRestore<'_>>> {
        let db = &log_ref(db);
        let Some(Live::Marked(stage)) = self.live_head(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        let (retry, predecessor_epoch, base, working) = {
            let pending = stage.pending().ok_or(Cause::Corrupted)?;
            require_parked_here(&pending, db)?;
            let (base, working) = pending.heads(db, self.replication)?;
            let (_, predecessor_epoch) = pending.base(db).ok_or(Cause::Corrupted)?;
            (pending.retry, predecessor_epoch, base, working)
        };
        let unstarted = stage.standing == Standing::Unstaged;
        let claim = RestoreClaim { registers: self, stage };
        Ok(Some(StandingRestore { retry, predecessor_epoch, base, working, unstarted, claim }))
    }

    /// The parked base under the mark on `db`'s head, and the turn that can end the database there. The turn names the marked
    /// object, so a mark that moved or went gives the turn nothing. The working head is the one that stood at this read: a
    /// staged step can still land before the End, and it stays as hidden as the ones before.
    pub(crate) async fn ending(&self, db: &DbRef) -> ReadResult<Option<([u8; 32], HeadObservation, Versioned<Head>, RestoreTurn)>> {
        let db = &log_ref(db);
        let Some(Live::Marked(stage)) = self.live_head(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        let (retry, working) = {
            let pending = stage.pending().ok_or(Cause::Corrupted)?;
            require_parked_here(&pending, db)?;
            (pending.retry, pending.heads(db, self.replication)?.1)
        };
        let input = Bytes::copy_from_slice(restore::issue_end(stage.live.bytes()).ok_or(Cause::Corrupted)?);
        let base = self.observe_under(db, stage.live, Shown::Base, Some(self.replication))?;
        Ok(Some((retry, base, working, RestoreTurn { db: db.clone(), input })))
    }

    /// Fix the current annex and version for a private rewind. A cold
    /// collector can raise the floor before this claim wins or after exposure.
    pub async fn start_restore(&self, db: &DbRef, expected: HeadVersion, retry: [u8; 32], predecessor_epoch: u64)
        -> ReadResult<RestoreStart<'_>>
    {
        let db = &log_ref(db);
        let object = match self.live_head(&head_key(db)).await.map_err(read_error)?.ok_or(Cause::NotFound)? {
            Live::Settled(object) => object,
            Live::Marked(stage) => return self.resume_start(stage, db, retry, predecessor_epoch),
        };
        let bytes = object.bytes();
        let (base, epoch, _, _, last_seal) = decode(bytes).ok_or(Cause::Corrupted)?;
        written_under(&base, Some(self.replication))?;
        let basis = head_step::Basis {
            same_database: base.log_ref == *db, cold: matches!(base.head, Head::Sealed { .. }), epoch,
            last_seal: last_seal.0, version: base.version.0,
        };
        match head_step::claims(basis, predecessor_epoch, expected.0) {
            head_step::Claim::Ours => {}
            head_step::Claim::Foreign => return Err(Cause::Corrupted),
            head_step::Claim::Moved => return Err(Cause::HeadMoved { current: Box::new(base.into()) }),
        }
        HeadAnnex::decode(&base.annex).ok_or(Cause::Corrupted)?;
        // No mark or resolution passes a pending restore, so a claim over a mark would keep the head from its resolution.
        let annex = Self::require_unfenced_annex(&base.annex).map_err(read_error)?;
        if Self::marked(&annex).map_err(read_error)? { return Err(Ruling::Quarantined.into()); }
        if !restore::claim_room(bytes, base.version.0, base.head.recorded().0) { return Err(Cause::Exhausted); }
        Ok(RestoreStart::Unmarked(UnmarkedBase { registers: self, object, base, retry }))
    }

    fn resume_start(
        &self, stage: Box<Stage>, db: &LogRef, retry: [u8; 32], predecessor_epoch: u64,
    ) -> ReadResult<RestoreStart<'_>> {
        let matches_retry = stage.marked().map(|mark| restore::resumes(&mark, &retry, predecessor_epoch));
        match staging_w50_step::resume(matches_retry) {
            Resume::Corrupt => return Err(Cause::Corrupted),
            Resume::Busy => return Err(Cause::Busy),
            Resume::Pending => {}
        }
        let (base, working) = stage.pending().ok_or(Cause::Corrupted)?.heads(db, self.replication)?;
        HeadAnnex::decode(&base.annex).ok_or(Cause::Corrupted)?;
        Ok(RestoreStart::Pending((base, working, RestoreClaim { registers: self, stage })))
    }

    /// [`Self::start_restore`] and its mark, for a test without dues.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn begin_restore(&self, db: &DbRef, expected: HeadVersion, retry: [u8; 32], predecessor_epoch: u64)
        -> ReadResult<BegunRestore<'_>>
    {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            match self.start_restore(db, expected, retry, predecessor_epoch).await? {
                RestoreStart::Pending(begun) => return Ok(begun),
                RestoreStart::Unmarked(base) => if let Some(begun) = base.mark().await? { return Ok(begun); },
            }
        }
        Err(Cause::Busy)
    }

    /// Writes the parked head of `db` again, unchanged but for its revision. A mark that a restore sent over an earlier read
    /// is lost then, also one still on its way from a process that is gone. A mark that landed first answers Busy.
    pub(crate) async fn withdraw_unmarked_restores(&self, db: &DbRef) -> ReadResult<()> {
        let db = &log_ref(db);
        let object = match self.live_head(&head_key(db)).await.map_err(read_error)?.ok_or(Cause::NotFound)? {
            Live::Settled(object) => object,
            Live::Marked(_) => return Err(Cause::Busy),
        };
        let (head, ..) = decode(object.bytes()).ok_or(Cause::Corrupted)?;
        if !scoped_head_w32_step::may_be_marked(head.log_ref == *db, matches!(head.head, Head::Sealed { .. })) { return Ok(()); }
        self.write_head(&object, object.bytes().clone()).await.map_err(read_error)?;
        Ok(())
    }

    /// Both heads of the pending restore, and whether it named no segment yet. The log's erasure fence keeps the working head
    /// until it has settled that segment.
    pub(crate) async fn pending_restore(&self, db: &DbRef) -> ReadResult<Option<(Head, Head, bool)>> {
        let db = &log_ref(db);
        let Some(Live::Marked(stage)) = self.live_head(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        let (base, working) = stage.pending().ok_or(Cause::Corrupted)?.heads(db, self.replication)?;
        Ok(Some((base.value, working.value, stage.standing == Standing::Unstaged)))
    }

    /// The caller can be delayed before this read, even across cancellation,
    /// restart and a fresh reservation at the same base. Check the segment
    /// under the exact tag used for the conditional write.
    pub(crate) async fn cancel_fenced_empty_restore(&self, turn: &RestoreTurn, fence: &crate::RestoreFence<'_>) -> ReadResult<()> {
        let db = &turn.db;
        let stage = self.stage_for(turn).await.map_err(read_error)?;
        {
            let pending = stage.pending().ok_or(Cause::Corrupted)?;
            let (working, ..) = decode(pending.working).ok_or(Cause::Corrupted)?;
            let Head::Open { segment, writer, genesis } = &working.head else { return Err(Cause::Busy) };
            let named = fence.segment();
            let (end, _) = fence.recovered();
            if working.log_ref != *db || named.log_ref() != db || !restore::cancels(
                (segment.0, genesis.base.0), (named.id.0, named.genesis.base.0), end.0,
                genesis == &named.genesis, *writer == genesis.writer,
            ) {
                return Err(Cause::Busy);
            }
        }
        self.close(&stage).await.map_err(read_error)
    }

    /// Publish exactly the parked image selected by the writer. Recovery
    /// after an already exposed result uses the durable receipt. A public
    /// version alone cannot show that this private claim was installed.
    pub(crate) async fn expose_restore(
        &self, turn: &RestoreTurn, retry: [u8; 32], expected: &Versioned<Head>, evidence: RecordedCut,
        rewind: Option<&LastRestoreEvidence>,
    ) -> rtdb_value::error::Result<()> {
        let corrupt = || crate::log_error(Cause::Corrupted);
        let busy = || crate::log_error(Cause::Busy);
        let refused = |error: Unwritten| crate::log_error(error.refusal());
        let db = &turn.db;
        let stage = self.stage_for(turn).await.map_err(refused)?;
        if stage.standing != Standing::Staged { return Err(busy()); }
        let pending = stage.pending().ok_or_else(corrupt)?;
        let (base, predecessor_epoch) = pending.base(db).ok_or_else(corrupt)?;
        let (working, writer, cut, raw, last_seal) = decode(pending.working).ok_or_else(corrupt)?;
        let (before, after) = self.publication_cuts(db, pending.retry, retry, &base, &working, expected)?;
        let masks = (masked_through(&base.annex).map_err(crate::log_error)?, masked_through(&working.annex).map_err(crate::log_error)?);
        if cut != evidence { return Err(corrupt()); }
        let batch = Self::rewind_batch(db, cut, rewind)?;
        let epoch = restore::serving_epoch(
            parked(base.version, before, masks.0), parked(working.version, after, masks.1), predecessor_epoch, writer,
            last_seal.0, batch,
        ).ok_or_else(corrupt)?;
        let prior = split_birth(pending.working).ok_or_else(corrupt)?.0;
        let chain = self.restore_chain(db, prior.restores, rewind)?;
        let birth = BirthEvidence { restores: chain.as_deref().unwrap_or(prior.restores), ..prior };
        let published = encode_with_birth(epoch, cut, raw, birth, last_seal).map_err(refused)?;
        self.write_head(&stage.live, published).await.map_err(refused)?;
        // The next public seal may already have prepared over this version, so keep it.
        self.retire_seal_preparations(db, last_seal).await;
        Ok(())
    }

    fn rewind_batch<'a>(
        db: &LogRef, cut: RecordedCut, rewind: Option<&'a LastRestoreEvidence>,
    ) -> rtdb_value::error::Result<Option<(u64, u64, &'a BatchSeal)>> {
        let corrupt = || crate::log_error(Cause::Corrupted);
        let Some(marker) = rewind else { return Ok(None) };
        if !scoped_head_w32_step::rewind_cut(
            marker.sealed.genesis.log_ref == *db,
            cut == RecordedCut::parked(marker.cap_time_micros(), marker.frame.opening.header.digest()),
        ) {
            return Err(corrupt());
        }
        let seal = marker.sealed.seal.as_ref().ok_or_else(corrupt)?;
        Ok(Some((marker.marker_position().0, marker.sealed.genesis.base.0, seal)))
    }

    fn publication_cuts<'a>(
        &self, db: &LogRef, held: [u8; 32], retry: [u8; 32], base: &'a HeadRecord, working: &'a HeadRecord,
        expected: &Versioned<Head>,
    ) -> rtdb_value::error::Result<(&'a SealedCut, &'a SealedCut)> {
        written_under(base, Some(self.replication)).map_err(crate::log_error)?;
        written_under(working, Some(self.replication)).map_err(crate::log_error)?;
        let selected = restore::selected_image(
            held, retry, working.version.0, expected.version.0,
            working.log_ref.owner == expected.owner, working.head == expected.value, working.annex == expected.annex,
        );
        let cuts = match (&base.head, &working.head) {
            (Head::Sealed { cut: before, .. }, Head::Sealed { cut: after, .. }) => Some((before, after)),
            _ => None,
        };
        staging_w50_step::publication(working.log_ref == *db, selected, cuts).ok_or_else(|| crate::log_error(Cause::Busy))
    }

    fn restore_chain(
        &self, db: &LogRef, prior: &[u8], rewind: Option<&LastRestoreEvidence>,
    ) -> rtdb_value::error::Result<Option<Vec<u8>>> {
        let Some(marker) = rewind else { return Ok(None) };
        let existing = decode_restores(db, prior, self.facts, self.replication)?;
        encode_restores(existing, db, marker, self.facts, self.replication)
    }

    /// Judges the step that `envelope` takes under `turn`, before Logkeeper fences the segment that it leaves.
    async fn judge_step(&self, turn: &RestoreTurn, envelope: &SealEnvelope) -> Result<(), HeadRefusal> {
        if *envelope.log_ref() != turn.db { return Err(Cause::InvalidBasis.into()); }
        if envelope.recovery().is_some() || envelope.roll().is_some()
            || !matches!(envelope.next(), Next::Open { checkpoint: None, last_allowed: None } | Next::Park { .. })
        {
            return Err(Cause::Busy.into());
        }
        let stage = self.stage_for(turn).await.map_err(Unwritten::refusal)?;
        let pending = stage.pending().ok_or(Cause::Corrupted)?;
        let (working, epoch, ..) = decode(pending.working).ok_or(Cause::Corrupted)?;
        // Over another version Logkeeper has to tell whether this seal landed already.
        if working.version != envelope.expected() { return Ok(()); }
        self.judge_step_over(turn, &stage, &working, epoch, envelope).await.map_err(Unwritten::refusal)
    }

    async fn judge_step_over(
        &self, turn: &RestoreTurn, stage: &Stage, working: &HeadRecord, epoch: u64, envelope: &SealEnvelope,
    ) -> Result<(), Unwritten> {
        let (base, _) = stage.marked().and_then(|mark| mark.base(&turn.db)).ok_or_else(malformed)?;
        let annex = envelope.annex_over(&working.annex);
        let park = match envelope.next() {
            Next::Park { cut } => Some((cut.through.0, masked_through(&annex)?.0)),
            _ => None,
        };
        step(stage, working, epoch, park)?;
        if let Next::Park { cut } = envelope.next() {
            self.open_park_cut(&turn.db, working.version, cut, &annex, Some(&turn.input)).await?;
        }
        Self::passes(&base.annex, false, false, false)
    }

    /// Puts the working head `next` into the manifest, over the one that `expected` names.
    async fn put_step(&self, turn: &RestoreTurn, next: &HeadRecord, record: &[u8], expected: &Tag) -> Result<Tag, Unwritten> {
        let stage = self.stage_for(turn).await?;
        if stage.tag() != *expected { return Err(RegisterError::Lost.into()); }
        let pending = stage.pending().ok_or_else(malformed)?;
        let (working, epoch, cut, _, last_seal) = decode(pending.working).ok_or_else(malformed)?;
        Self::admit_staged_write(&working, next)?;
        let source = self.cut_source(&next.log_ref);
        if matches!(source, CutSource::Own { .. }) { return Err(malformed().into()); }
        let taken = step(&stage, &working, epoch, parks(next)?)?;
        if !taken.installs(next)? { return Err(RegisterError::Busy.into()); }
        let (base, _) = pending.base(&turn.db).ok_or_else(malformed)?;
        Self::passes(&base.annex, false, false, false)?;
        let (evidence, ..) = split_birth(pending.working).ok_or_else(malformed)?;
        let before = (working, epoch, cut, last_seal);
        let transition = Transition {
            current: &before, evidence, next, record, epoch: taken.writer, rolls: false, moves: false,
            ticket: Some(&turn.input),
        };
        let (staged, _) = self.sealed(source, transition).await?;
        self.write_manifest(&stage, &PendingRestore { working: &staged, ..pending }).await
    }

    /// The annex of a working head changes only with a seal.
    fn admit_staged_write(working: &HeadRecord, next: &HeadRecord) -> Result<(), Unwritten> {
        match staging_w50_step::staged_write(
            working.log_ref == next.log_ref, working.prepare_nonce(next.nonce).is_some(),
            annex_step::successor(working.version.0, next.version.0, matches!(&working.head, Head::Ended { .. })),
        ) {
            Write::Malformed => Err(malformed().into()),
            Write::Busy => Err(RegisterError::Busy.into()),
            Write::Lost => Err(RegisterError::Lost.into()),
            Write::Install => Ok(()),
        }
    }

    /// What a read under `turn` sees of the marked head `object`.
    pub(super) async fn shown_under(&self, turn: &RestoreTurn, object: &HeadObject) -> ReadResult<Shown> {
        if turn.ends() {
            if !restore::marked(object.bytes()) { return Ok(Shown::Public); }
            return if restore::ends(object.bytes(), &turn.input) { Ok(Shown::Base) } else { Err(Cause::Busy) };
        }
        let stage = self.stage_for(turn).await.map_err(read_error)?;
        if stage.live != *object { return Err(Cause::Busy); }
        Ok(match (stage.standing, stage.manifest) {
            (Standing::Staged, Some((manifest, _))) => {
                let pending = restore::decode(&manifest).ok_or(Cause::Corrupted)?;
                Shown::Staged(manifest.slice_ref(pending.working))
            }
            _ => Shown::Base,
        })
    }
}

/// The head register of one restore: Logkeeper seals the staged log through it as it seals any other. It holds the working head
/// of [`ScopedHeadRegisters`]' manifest and reaches no live head.
struct StagedHeadRegister {
    registers: Arc<ScopedHeadRegisters>,
    turn: RestoreTurn,
}

impl Objects for StagedHeadRegister {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            // The inventory of segments and the words about stores are those of the whole log.
            if !key.starts_with(HEAD_ROOT) { return Objects::get(self.registers.as_ref(), key).await; }
            if key != head_key(&self.turn.db) { return Err(malformed()); }
            let stage = self.registers.stage_for(&self.turn).await.map_err(Unwritten::register)?;
            let pending = stage.pending().ok_or_else(malformed)?;
            let (_, _, _, record, _) = decode(pending.working).ok_or_else(malformed)?;
            Ok(Some((Bytes::copy_from_slice(record), stage.tag())))
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            if !key.starts_with(HEAD_ROOT) { return Objects::put_if(self.registers.as_ref(), key, bytes, condition).await; }
            let next = HeadRecord::decode(&bytes).filter(|next| key == head_key(&next.log_ref) && next.log_ref == self.turn.db)
                .ok_or_else(malformed)?;
            let Condition::Matches(expected) = condition else { return Err(RegisterError::Lost) };
            let tag = self.registers.put_step(&self.turn, &next, &bytes, &expected).await.map_err(Unwritten::register)?;
            Ok(Tag(format!("staged/{}", tag.0)))
        })
    }
}

/// Makes a Logkeeper client over the given head register, with the keepers, keys and settings of the node's own.
///
/// It waits until the client knows its keepers. One without them can place no segment and witness no time.
pub type StagedClient = Box<dyn Fn(Arc<dyn Objects>) -> BoxFuture<'static, ReadResult<Arc<Log>>> + Send + Sync>;

impl ScopedHeadRegisters {
    /// Binds what opens the log of a restore. The node binds it once, beside [`Self::bind_log`].
    pub fn bind_staging(&self, client: StagedClient) -> ReadResult<()> {
        self.staging.set(client).map_err(|_| Cause::InvalidBasis)
    }
}

/// Decorator: the log of a database under the turn of a restore.
///
/// Under the turn that serves the restore, a Logkeeper client of its own works over the staged head. Under the turn that ends
/// the database, the node's own client works over the live one, and only the End passes.
pub(crate) struct StagedLog {
    registers: Arc<ScopedHeadRegisters>,
    turn: RestoreTurn,
    log: Arc<Log>,
}

impl StagedLog {
    pub(crate) async fn open(
        registers: &Arc<ScopedHeadRegisters>, turn: &RestoreTurn, native: Option<Arc<Log>>,
    ) -> ReadResult<Self> {
        let log = if turn.ends() {
            native.ok_or(Cause::Unreachable)?
        } else {
            let client = registers.staging.get().ok_or(Cause::Unreachable)?;
            client(Arc::new(StagedHeadRegister { registers: Arc::clone(registers), turn: turn.clone() })).await?
        };
        Ok(Self { registers: Arc::clone(registers), turn: turn.clone(), log })
    }

    fn log(&self) -> &Log { &self.log }
}

/// What the log of a restore never does.
fn not_staged<T: Send + 'static>() -> BoxFuture<'static, WriteResult<T>> {
    Box::pin(std::future::ready(Err(Cause::InvalidBasis.into())))
}

impl Heads for StagedLog {
    fn birth<'a>(&'a self, _: &'a LogRef, _: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> { not_staged() }

    fn seal(&self, envelope: SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> {
        Box::pin(async move {
            envelope.check()?;
            if self.turn.ends() {
                let _judged = self.registers.judge_seal(Some(&self.turn), &envelope).await?;
                return Heads::seal(self.log(), envelope).await;
            }
            self.registers.judge_step(&self.turn, &envelope).await?;
            Heads::seal(self.log(), envelope).await
        })
    }

    /// The annex of the hidden head changes only with a seal, and the one of the live head waits for the restore.
    fn set_annex<'a>(&'a self, _: &'a LogRef, _: HeadVersion, _: Bytes) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(std::future::ready(Err(Cause::Busy.into())))
    }
}

impl HeadReads for StagedLog {
    fn head<'a>(&'a self, log: &'a LogRef) -> BoxFuture<'a, ReadResult<Option<Versioned<Head>>>> {
        HeadReads::head(self.log(), log)
    }

    fn fresh<'a>(&'a self, log: &'a LogRef) -> BoxFuture<'a, ReadResult<Fresh>> { HeadReads::fresh(self.log(), log) }

    fn feed<'a>(&'a self, log: &'a LogRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<Feed>> {
        HeadReads::feed(self.log(), log, from, max)
    }
}

impl SegmentReads for StagedLog {
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Query>> {
        SegmentReads::query(self.log(), segment)
    }

    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
        SegmentReads::read(self.log(), segment, from, max)
    }

    fn read_sealed<'a>(
        &'a self, segment: &'a SegmentRef, sealed: &'a NamedCheckpoint, from: Lsn, max: usize,
    ) -> BoxFuture<'a, ReadResult<AcceptedPage>> {
        SegmentReads::read_sealed(self.log(), segment, sealed, from, max)
    }

    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<SegmentRef>>> {
        SegmentReads::predecessor(self.log(), segment)
    }

    fn genesis<'a>(
        &'a self, log: &'a LogRef, segment: SegmentId, members: &'a [Member],
    ) -> BoxFuture<'a, ReadResult<SegmentRef>> {
        SegmentReads::genesis(self.log(), log, segment, members)
    }

    fn recorded_genesis<'a>(&'a self, log: &'a LogRef, segment: SegmentId) -> BoxFuture<'a, ReadResult<Option<SegmentRef>>> {
        SegmentReads::recorded_genesis(self.log(), log, segment)
    }

    fn latest_seal<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Option<BatchSeal>>> {
        SegmentReads::latest_seal(self.log(), segment)
    }

    fn seals_after<'a>(
        &'a self, segment: &'a SegmentRef, after: Lsn, through: Lsn, max: usize,
    ) -> BoxFuture<'a, ReadResult<Vec<BatchSeal>>> {
        SegmentReads::seals_after(self.log(), segment, after, through, max)
    }

    fn seal_holding<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<BatchSeal>> {
        SegmentReads::seal_holding(self.log(), segment, at)
    }

    fn plain_batch<'a>(&'a self, segment: &'a SegmentRef, at: Lsn) -> BoxFuture<'a, ReadResult<PlainBatch>> {
        SegmentReads::plain_batch(self.log(), segment, at)
    }

    fn plain_batch_sealed<'a>(
        &'a self, segment: &'a SegmentRef, sealed: &'a NamedCheckpoint, at: Lsn,
    ) -> BoxFuture<'a, ReadResult<PlainBatch>> {
        SegmentReads::plain_batch_sealed(self.log(), segment, sealed, at)
    }

    fn recovery_bound<'a>(&'a self, segment: &'a SegmentRef, held: &'a BatchSeal) -> BoxFuture<'a, ReadResult<BatchSeal>> {
        SegmentReads::recovery_bound(self.log(), segment, held)
    }

    fn stamp<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<Stamps>> {
        SegmentReads::stamp(self.log(), segment)
    }

    fn open_votes<'a>(
        &'a self, segment: &'a SegmentRef, max_links: usize,
    ) -> BoxFuture<'a, ReadResult<Option<(Lsn, HeldVotes)>>> {
        SegmentReads::open_votes(self.log(), segment, max_links)
    }

    fn quorum_fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, ReadResult<QuorumFenceOutcome>> {
        SegmentReads::quorum_fence(self.log(), segment)
    }
}

/// A restore fences its own segment. The trim, the disposal and the shredding are of the live log.
impl Maintenance for StagedLog {
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, WriteResult<FenceCertificate>> {
        Maintenance::fence(self.log(), segment)
    }

    fn trim_through<'a>(&'a self, _: &'a LogRef, _: Lsn, _: &'a NamedCheckpoint) -> BoxFuture<'a, WriteResult<Trimmed>> {
        not_staged()
    }

    fn dispose_log<'a>(&'a self, _: &'a LogRef) -> BoxFuture<'a, WriteResult<Disposed>> { not_staged() }

    fn attest_store_destroyed<'a>(&'a self, _: &'a StoreDestroyed) -> BoxFuture<'a, WriteResult<()>> { not_staged() }

    fn shred_through<'a>(&'a self, _: &'a LogRef, _: Lsn) -> BoxFuture<'a, WriteResult<ShredAttestation>> { not_staged() }

    fn shred_ended<'a>(&'a self, _: &'a LogRef) -> BoxFuture<'a, WriteResult<ShredAttestation>> { not_staged() }

    fn certify_unreadable<'a>(
        &'a self, _: &'a LogRef, _: std::ops::RangeInclusive<Lsn>, _: &'a [StoreDestroyed],
    ) -> BoxFuture<'a, ReadResult<UnreadableProof>> {
        Box::pin(std::future::ready(Err(Cause::InvalidBasis)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_testkit::MemoryRegisters;

    const RETRY: [u8; 32] = [9; 32];

    /// A parked database, and the head that the first segment of its restore opens.
    struct Parked {
        store: Arc<MemoryRegisters>,
        registers: Arc<ScopedHeadRegisters>,
        db: DbRef,
        base: HeadRecord,
        open: HeadRecord,
    }

    impl Parked {
        async fn new() -> Self {
            let genesis = crate::seal_pack::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[7; 32]), Lsn(1));
            let log = genesis.log_ref.clone();
            let base = HeadRecord {
                log_ref: log.clone(), version: HeadVersion(1), nonce: 1, annex: HeadAnnex::default().encode().unwrap(),
                head: Head::Sealed { cut: SealedCut::empty([9; 32]), proof: DurablePoint::Empty },
            };
            let open = HeadRecord {
                version: HeadVersion(2), nonce: 2,
                head: Head::Open { segment: genesis.id(), writer: genesis.writer, genesis }, ..base.clone()
            };
            let store = Arc::new(MemoryRegisters::new());
            let registers = Arc::new(ScopedHeadRegisters::new(store.clone()));
            Objects::put_if(registers.as_ref(), &head_key(&log), base.bytes().into(), Condition::Absent).await.unwrap();
            Self { store, registers, db: log_address::database(&log).unwrap(), base, open }
        }

        fn key(&self) -> String { head_key(&self.base.log_ref) }

        async fn begin(&self) -> (RestoreClaim<'_>, StagedHeadRegister) {
            let (_, _, claim) = self.registers.begin_restore(&self.db, self.base.version, RETRY, 1).await.unwrap();
            let turn = claim.turn(&self.registers, &self.db).unwrap();
            (claim, StagedHeadRegister { registers: self.registers.clone(), turn })
        }

        /// Opens the segment of the restore over the working head that stands.
        async fn stage(&self, staged: &StagedHeadRegister) -> Tag {
            let (_, tag) = staged.get(&self.key()).await.unwrap().unwrap();
            staged.put_if(&self.key(), self.open.bytes().into(), Condition::Matches(tag)).await.unwrap()
        }

        async fn stored(&self) -> Bytes { Objects::get(self.store.as_ref(), &self.key()).await.unwrap().unwrap().0 }

        async fn public(&self) -> HeadRecord {
            HeadRecord::decode(&Objects::get(self.registers.as_ref(), &self.key()).await.unwrap().unwrap().0).unwrap()
        }
    }

    #[tokio::test]
    async fn a_staged_segment_shows_only_under_its_turn_and_changes_no_live_byte() {
        let parked = Parked::new().await;
        let (_, staged) = parked.begin().await;
        let marked = parked.stored().await;
        let tag = parked.stage(&staged).await;

        assert_eq!(staged.get(&parked.key()).await.unwrap(), Some((parked.open.bytes().into(), tag)));
        assert_eq!(parked.stored().await, marked);
        assert_eq!(parked.public().await, parked.base);
        assert_eq!(parked.registers.read(&parked.db, None).await, Err(Cause::Busy));
        let private = parked.registers.read(&parked.db, Some(&staged.turn)).await.unwrap();
        assert_eq!((private.head.version, private.writer_epoch), (parked.open.version, WriterEpoch(2)));
    }

    #[tokio::test]
    async fn a_crash_after_the_mark_leaves_an_unstarted_restore_that_anybody_cancels() {
        let parked = Parked::new().await;
        let (_, late) = parked.begin().await;
        let (_, tag) = late.get(&parked.key()).await.unwrap().unwrap();

        let standing = parked.registers.standing_restore(&parked.db).await.unwrap().unwrap();
        assert!(standing.unstarted);
        standing.claim.cancel_unstarted().await.unwrap();
        assert_eq!(parked.registers.read(&parked.db, None).await.unwrap().head, parked.base.clone().into());
        let step = late.put_if(&parked.key(), parked.open.bytes().into(), Condition::Matches(tag)).await;
        assert_eq!(step, Err(RegisterError::Busy), "a step of the cancelled restore lands nowhere");
    }

    #[tokio::test]
    async fn a_crash_after_the_manifest_leaves_the_segment_to_the_next_finisher() {
        let parked = Parked::new().await;
        let (before, staged) = parked.begin().await;
        parked.stage(&staged).await;

        let standing = parked.registers.standing_restore(&parked.db).await.unwrap().unwrap();
        assert!(!standing.unstarted);
        assert_eq!((standing.retry, standing.working.version), (RETRY, parked.open.version));
        for claim in [&before, &standing.claim] { assert_eq!(claim.cancel_unstarted().await, Err(Cause::Busy)); }
        assert_eq!(standing.claim.turn(&parked.registers, &parked.db), Ok(staged.turn.clone()), "a finisher has the same turn");
        let (_, working, _) = parked.registers.restore_state(&parked.db, RETRY, 1).await.unwrap().unwrap();
        assert_eq!(working.version, parked.open.version);
    }

    #[tokio::test]
    async fn a_crash_between_the_closed_manifest_and_the_base_is_finished_by_the_next_reader() {
        let parked = Parked::new().await;
        let (_, staged) = parked.begin().await;
        let tag = parked.stage(&staged).await;
        let stage = parked.registers.stage_for(&staged.turn).await.unwrap();
        parked.registers.write_manifest(&stage, &stage.marked().unwrap()).await.unwrap();

        let again = HeadRecord { version: HeadVersion(3), nonce: 3, ..parked.open.clone() };
        let step = staged.put_if(&parked.key(), again.bytes().into(), Condition::Matches(tag)).await;
        assert_eq!(step, Err(RegisterError::Busy), "nothing is staged once the manifest is closed");
        assert!(parked.registers.pending_restore(&parked.db).await.unwrap().is_none());
        assert_eq!(parked.registers.read(&parked.db, None).await.unwrap().head, parked.base.clone().into());

        let (_, next) = parked.begin().await;
        assert_ne!(next.turn, staged.turn, "the same retry has a ticket of its own");
        let (working, _) = next.get(&parked.key()).await.unwrap().unwrap();
        assert_eq!(working, Bytes::from(parked.base.bytes()), "the old manifest is no part of it");
        assert_eq!(staged.get(&parked.key()).await, Err(RegisterError::Busy));
        parked.stage(&next).await;
    }

    #[tokio::test]
    async fn a_restore_that_moved_since_it_was_judged_is_not_given_up() {
        let parked = Parked::new().await;
        let (_, staged) = parked.begin().await;
        let judged = parked.registers.stage_for(&staged.turn).await.unwrap();
        parked.stage(&staged).await;
        assert_eq!(parked.registers.close(&judged).await, Err(RegisterError::Lost.into()));
        assert!(!parked.registers.standing_restore(&parked.db).await.unwrap().unwrap().unstarted);
    }

    #[tokio::test]
    async fn an_end_keeps_its_turn_over_a_staged_step_and_loses_it_with_the_mark() {
        let parked = Parked::new().await;
        let (_, staged) = parked.begin().await;
        let (_, base, _, turn) = parked.registers.ending(&parked.db).await.unwrap().unwrap();
        parked.stage(&staged).await;
        assert_eq!(parked.registers.read(&parked.db, Some(&turn)).await.unwrap().head, base.head);

        let stage = parked.registers.stage_for(&staged.turn).await.unwrap();
        parked.registers.close(&stage).await.unwrap();
        parked.begin().await;
        assert_eq!(parked.registers.read(&parked.db, Some(&turn)).await, Err(Cause::Busy), "another mark stands");
    }

    #[tokio::test]
    async fn a_staged_head_is_never_created_and_keeps_its_annex() {
        let parked = Parked::new().await;
        let (_, staged) = parked.begin().await;
        let (_, tag) = staged.get(&parked.key()).await.unwrap().unwrap();
        let open = Bytes::from(parked.open.bytes());
        assert_eq!(staged.put_if(&parked.key(), open, Condition::Absent).await, Err(RegisterError::Lost));
        let edit = HeadRecord { version: HeadVersion(2), ..parked.base.clone() };
        assert_eq!(staged.put_if(&parked.key(), edit.bytes().into(), Condition::Matches(tag)).await, Err(RegisterError::Busy));
    }
}
