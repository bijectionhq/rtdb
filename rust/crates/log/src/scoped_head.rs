#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod annex_step;
mod birth_gate;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_walk;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod draft_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_step;
mod installed_keepers;
mod kept_evidence;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod marks;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod own_log;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ownership;
mod replaced;
mod replaced_members;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_debt;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod revision;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scoped_head_w30_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scoped_head_w32_step;
mod seal_preparations;
pub use installed_keepers::{DepartingKeeper, DepartureCursor};
use installed_keepers::KeepersOnRecord;
use replaced::{HeadObject, Replaced};
use restore::PendingRestore;
use cut_walk::FencedPage;
use evidence::{BirthEvidence, split_birth};
use scoped_head_w32_step::ControlRefusal;
use revision::WIDTH as HEADER_SIZE;
#[cfg(test)]
use revision::PREFIX;
pub use restore::RestoreEnd;
pub(crate) use restore::{RestoreObservation, capture as capture_restore, empty as empty_restore, next_writer, settled as settled_restore};
use own_log::{Opens, OwnLog};
pub(crate) use annex_step::ControlBasis;
pub use kept_evidence::{EvidenceDigest, EvidenceKind, LastHead, delete_evidence};
pub use seal_preparations::sidecar_key;
pub(crate) use seal_preparations::log_sidecar_key;
pub use cut::RecordedCut;
pub use marks::RestoreShown;
pub(crate) use ownership::{order_matches, resume_basis};
pub use ownership::{HeldTenure, Named};
pub use restore_debt::{RestoreDebt, restore_debt};

use std::{collections::BTreeMap, future::Future, sync::{Arc, Mutex, OnceLock, Weak}};

use bytes::Bytes;
use logkeeper::{Condition, FencedPrefix, Log, RegisterError, Objects, Tag};
use logkeeper::locator::{HEAD_ROOT, head_key};
use logkeeper::seal_plan::{Planned, Recovered, successor};
use logkeeper_contract::{
    AcceptedPage, BatchSeal, Birth, BoxFuture, CheckpointEvidence, Digest32, DurablePoint, EndCause, Ending, Head, HeadRecord,
    Heads, HeadVersion, LogRef, Lsn, MembersFit, Next, NodeId, Predecessor, ReadResult, Refusal,
    Replication, SealAnnex, SealedCut, Sealed, SealEnvelope, SegmentId, SegmentReads, SegmentRef, UnknownCause,
    Versioned, WriteError, WriteResult, annex_conflict, settle_annex_outcome,
};
use logkeeper_proto::{MaintenanceCursor, create_idempotent, put_if_exact};
use rtdb_domain::placement::{DbRef, Scope};
use rtdb_frame_evidence::frame_facts::{AlignedFacts, FenceTime, FrameFacts};
use rtdb_history::lineage::RestoreMark;
use rtdb_frame_evidence::unborn::UnbornFenceReceipt;
use rtdb_value::coord::{Cut, Version, WriterEpoch};
use rtdb_value::error::Anomaly;
use rtdb_value::order_time::OrderTime;
use rtdb_value::timestamp::Timestamp;
use crate::given_up::GivenUp;
use crate::sealed_frame::{SealedBirth, SealedRestore, SignedHomeBoundary};
use uuid::Uuid;

use rtdb_history::row_deadline::RowDeadlineRoots;
use crate::head_annex::{Control, ControlKind, HeadAnnex, control};
use crate::log_address::{self, log_ref};
use crate::segment_log::commitment::verify_opening;
use crate::unborn::{RetireUnborn, RetireUnbornOutcome};
use seal_preparations::masked_through;

#[cfg(test)]
const TAG_R79: &[u8] = b"rtdb/head-scope/v14\0";

/// Maximum CAS attempts for a single head register update before returning `Refusal::Busy` (I04-46).
const MAX_HEAD_CAS_ATTEMPTS: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreTurn {
    pub(crate) db: LogRef,
    input: Bytes,
}

/// What the one register input of a seal says. Logkeeper binds the bytes into the envelope and never reads them: the first
/// byte names the kind, and only [`Self::encode`] and [`Self::decode`] know the layout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum RegisterInput {
    /// The turn of a private restore, under which every read and seal of its handle runs.
    Restore(RestoreTurn),
    /// The digest of the Move control that a parked head selects and that this seal consumes.
    Move(Digest32),
}

impl RegisterInput {
    const RESTORE: u8 = 1;
    const MOVE: u8 = 2;

    pub(crate) fn encode(&self) -> Bytes {
        let (kind, body) = match self {
            Self::Restore(turn) => (Self::RESTORE, turn.input.as_ref()),
            Self::Move(control) => (Self::MOVE, control.as_slice()),
        };
        let mut bytes = Vec::with_capacity(1 + body.len());
        bytes.push(kind);
        bytes.extend_from_slice(body);
        bytes.into()
    }

    fn decode(db: &LogRef, input: &Bytes) -> Result<Self, RegisterError> {
        let (kind, body) = input.split_first().ok_or_else(malformed)?;
        match *kind {
            Self::RESTORE if scoped_head_w32_step::turn_length(body.len(), restore::TURN, restore::ENDING) =>
                Ok(Self::Restore(RestoreTurn { db: db.clone(), input: input.slice_ref(body) })),
            Self::MOVE => Ok(Self::Move(body.try_into().map_err(|_| malformed())?)),
            _ => Err(malformed()),
        }
    }

    /// The input of `envelope`, which must fit the transition that it asks for.
    fn from_seal(envelope: &SealEnvelope) -> Result<Option<Self>, RegisterError> {
        let input = envelope.register_input().map(|input| Self::decode(envelope.log_ref(), input)).transpose()?;
        match &input {
            // A turn that ends the database does nothing else, and its base is parked, so no keeper held a batch of it.
            Some(Self::Restore(turn)) if turn.ends()
                && (envelope.recovery().is_some() || !matches!(envelope.next(), Next::End(Ending::Closed { .. }))) =>
                Err(RegisterError::Busy),
            Some(Self::Move(_)) if !matches!(envelope.next(), Next::Move { .. }) => Err(malformed()),
            _ => Ok(input),
        }
    }

    fn turn(&self) -> Option<&RestoreTurn> {
        match self {
            Self::Restore(turn) => Some(turn),
            Self::Move(_) => None,
        }
    }

    fn consumes(&self, control: &Control) -> bool {
        matches!(self, Self::Move(digest) if seal_preparations::same_bytes(digest, &control.digest()))
    }
}

impl RestoreTurn {
    pub(crate) fn register_input(&self) -> Bytes { RegisterInput::Restore(self.clone()).encode() }

    /// The restore turn of a seal. A seal that consumes a Move runs over the public head, so it has none.
    fn from_seal(envelope: &SealEnvelope) -> Result<Option<Self>, RegisterError> {
        Ok(match RegisterInput::from_seal(envelope)? {
            Some(RegisterInput::Restore(turn)) => Some(turn),
            Some(RegisterInput::Move(_)) | None => None,
        })
    }

    /// Whether this turn ends the database at the parked base of a marked head, and so sees that base.
    pub(crate) fn ends(&self) -> bool { self.input.len() == restore::ENDING }
}

/// What the annex of a head carries from its birth on.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BirthAnnex {
    pub row_deadlines: RowDeadlineRoots,
    /// The standing of a database that is born, in the bytes of the control section. Empty for the default one.
    pub standing: Bytes,
}

impl From<RowDeadlineRoots> for BirthAnnex {
    fn from(row_deadlines: RowDeadlineRoots) -> Self { Self { row_deadlines, standing: Bytes::new() } }
}

enum HeadWrite<'a> {
    Direct,
    Seal(&'a SealEnvelope),
}

/// The pending restore of any caller, both of its heads and its claim from one register read.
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

/// A private claim is tied to the exact wrapper read or installed by
/// this caller. Reusing the same retry after cancellation creates a new
/// tag. Releasing this claim never reads a newer one into its place.
pub struct RestoreClaim<'a> {
    registers: &'a ScopedHeadRegisters,
    object: HeadObject,
}

/// The parked base a restore marks, the working head it writes privately, and the claim on both.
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
        let staged = PendingRestore { retry, base: bytes, working: bytes }.encode().map_err(read_error)?;
        match registers.write_head(&object, staged).await {
            Ok(object) => Ok(Some((base.clone().into(), base.into(), RestoreClaim { registers, object }))),
            Err(RegisterError::Lost) => Ok(None),
            Err(error) => Err(read_error(error)),
        }
    }
}

impl RestoreClaim<'_> {
    /// Bind the native seal input to the parked head captured by this
    /// claim. A recovered working edit still contains the original base.
    pub(crate) fn turn(&self, registers: &ScopedHeadRegisters, db: &DbRef) -> ReadResult<RestoreTurn> {
        let db = &log_ref(db);
        if !std::ptr::eq(self.registers, registers) || self.object.key() != head_key(db) {
            return Err(Refusal::InvalidBasis);
        }
        let pending = restore::decode(self.object.bytes()).ok_or(Refusal::Corrupted)?;
        pending.base(db).ok_or(Refusal::InvalidBasis)?;
        let input = restore::issue(&pending).ok_or(Refusal::Corrupted)?;
        Ok(RestoreTurn { db: db.clone(), input: Bytes::copy_from_slice(&input) })
    }

    pub async fn cancel_unstarted(&self) -> ReadResult<()> {
        let base = restore::unstarted(self.object.bytes()).ok_or(Refusal::Busy)?;
        self.registers.write_head(&self.object, self.object.bytes().slice_ref(base))
            .await.map_err(read_error)?;
        Ok(())
    }

    /// Returns the head to its parked base although the restore reserved a segment that no fence settled. `given_up`
    /// is the evidence that nothing of the restore is awaited any more. A mark that changed since this claim was read stays.
    pub(crate) async fn give_up(&self, _given_up: GivenUp) -> ReadResult<()> {
        let pending = restore::decode(self.object.bytes()).ok_or(Refusal::Corrupted)?;
        self.registers.write_head(&self.object, self.object.bytes().slice_ref(pending.base))
            .await.map_err(read_error)?;
        Ok(())
    }
}

impl PendingRestore<'_> {
    fn encode(&self) -> Result<Bytes, RegisterError> {
        restore::encode([0; HEADER_SIZE], self).map(Bytes::from).ok_or_else(malformed)
    }

    /// Both heads, each judged as a read of the one that is public.
    fn heads(&self, db: &LogRef, here: Replication) -> ReadResult<(Versioned<Head>, Versioned<Head>)> {
        let (base, _) = self.base(db).ok_or(Refusal::Corrupted)?;
        let (working, ..) = decode(self.working).filter(|(head, ..)| head.log_ref == *db).ok_or(Refusal::Corrupted)?;
        for head in [&base, &working] { written_under(head, Some(here))?; }
        Ok((base.into(), working.into()))
    }

    fn base(&self, db: &LogRef) -> Option<(HeadRecord, u64)> {
        let (head, epoch, ..) = decode(self.base)?;
        restore::basis(head.log_ref == *db, matches!(head.head, Head::Sealed { .. }), epoch, head.version.0)
            .then_some((head, epoch))
    }
}

pub(crate) fn move_refusal(id: Uuid) -> Refusal {
    Refusal::JudgeRefused { code: crate::errors::MOVING.name.to_owned(), detail: id.to_string() }
}

/// Whether `head` is the end of a database that was split.
fn splits(head: &Versioned<Head>) -> ReadResult<bool> {
    Ok(matches!(crate::ended::head_end(head)?, Some(crate::ended::HeadEnd::Split { .. })))
}

/// `current` is the head a seal over `expected` was prepared from. Whether that head has the versions the seal needs is
/// Logkeeper's decision when it takes the seal (`law::seal_over`).
pub(crate) fn check_seal_predecessor(current: &Versioned<Head>, expected: HeadVersion) -> ReadResult<()> {
    let split = splits(current)?;
    match head_step::seal_over(split, current.version.0, expected.0) {
        head_step::Over::Stands => Ok(()),
        head_step::Over::Ended => Err(Refusal::Ended { current: Box::new(current.clone()) }),
        head_step::Over::Moved => Err(Refusal::HeadMoved { current: Box::new(current.clone()) }),
    }
}

fn quarantine_register_refusal() -> RegisterError {
    RegisterError::Refused {
        code: crate::errors::WRITER_QUARANTINED.name.to_owned(),
        detail: "The head is quarantined after a writer equivocation".into(),
    }
}

fn resume_register_refusal() -> RegisterError {
    RegisterError::Refused {
        code: crate::errors::RESUMING.name.to_owned(), detail: "The keeper has selected a Resume".into(),
    }
}

pub(crate) fn resume_refusal() -> Refusal {
    read_error(resume_register_refusal())
}

pub(crate) fn read_error(error: RegisterError) -> Refusal {
    match error {
        RegisterError::Busy | RegisterError::Lost => Refusal::Busy,
        RegisterError::Denied { operation, object } => Refusal::StorageDenied { operation, object },
        RegisterError::Unprovisioned { .. } => Refusal::Corrupted,
        RegisterError::Refused { code, detail } => Refusal::JudgeRefused { code, detail },
        RegisterError::Ambiguous | RegisterError::Failed(_) => Refusal::Unreachable,
    }
}

/// Public feed data, with no register authority.
pub struct HeadProjection {
    pub head: Versioned<Head>,
    pub writer_epoch: WriterEpoch,
    pub last_seal: HeadVersion,
    pub cut: RecordedCut,
}

impl HeadProjection {
    pub fn from_parts(head: Versioned<Head>, writer_epoch: WriterEpoch, last_seal: HeadVersion, cut: RecordedCut) -> Self {
        Self { head, writer_epoch, last_seal, cut }
    }
}

/// A read-only view of one register version. Taking the head consumes the observation.
///
/// ```compile_fail
/// fn edit(mut read: rtdb_log::scoped_head::HeadObservation) {
///     read.writer_epoch.0 += 1;
/// }
/// ```
pub struct HeadObservation {
    projection: HeadProjection,
    register: Option<ObservedRegister>,
    facts: &'static dyn FrameFacts,
    replication: Replication,
}

impl std::ops::Deref for HeadObservation {
    type Target = HeadProjection;
    fn deref(&self) -> &HeadProjection { &self.projection }
}

impl std::fmt::Debug for HeadObservation {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("HeadObservation")
            .field("head", &self.head)
            .field("writer_epoch", &self.writer_epoch)
            .field("last_seal", &self.last_seal)
            .field("cut", &self.cut)
            .field("register", &self.register.as_ref().map(|register| register.object.key()))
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

/// The tenure one head object records. Only `HeadObservation::recorded_tenure` forms it, so its owner group, epoch, segment and
/// writer were in the register at one instant.
struct RecordedTenure {
    owner: logkeeper_contract::GroupId,
    writer_epoch: WriterEpoch,
    hot: Option<(ownership::HotHead, logkeeper_contract::SegmentGenesis)>,
}

impl RecordedTenure {
    fn head(&self) -> Option<ownership::HotHead> { self.hot.as_ref().map(|(hot, _)| *hot) }

    fn genesis(&self) -> Option<&logkeeper_contract::SegmentGenesis> { self.hot.as_ref().map(|(_, genesis)| genesis) }
}

pub type LastRestoreEvidence = SealedRestore;

/// Why one conditional write of restore evidence did not land.
enum RestoreWrite {
    /// Another writer changed the head first.
    Lost,
    Failed(rtdb_value::error::Anomaly),
}

impl From<rtdb_value::error::Anomaly> for RestoreWrite {
    fn from(error: rtdb_value::error::Anomaly) -> Self { Self::Failed(error) }
}

struct RestoreHeadEvidence {
    last: LastRestoreEvidence,
    prior: Vec<RestoreMark>,
}

#[derive(Clone, Copy)]
enum HeadView<'a> {
    Current(Option<&'a RestoreTurn>),
    RestoreBasis(&'a LogRef),
}

impl<'a> HeadView<'a> {
    /// The database whose parked base this view shows while a restore hides the head.
    fn base_of(self) -> Option<&'a LogRef> {
        match self {
            Self::RestoreBasis(db) => Some(db),
            Self::Current(turn) => turn.filter(|turn| turn.ends()).map(|turn| &turn.db),
        }
    }
}

/// Retaining the allocation prevents identity reuse after registers are dropped.
#[derive(Clone, Default)]
struct RegisterIdentity(Arc<()>);

impl PartialEq for RegisterIdentity {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

impl Eq for RegisterIdentity {}

#[derive(Clone, PartialEq, Eq)]
struct ObservedRegister {
    owner: RegisterIdentity,
    db: LogRef,
    /// The whole object, including any private wrapper.
    object: HeadObject,
    /// The two views of a private register can have distinct evidence.
    reads_base: bool,
    /// Zero-copy slice of the selected Logkeeper record for evidence reads.
    raw: Bytes,
}

impl ObservedRegister {
    fn evidence(&self) -> ReadResult<BirthEvidence<'_>> {
        let (visible, _) = restore::select(self.object.bytes(), self.reads_base).ok_or(Refusal::Corrupted)?;
        split_birth(visible).map(|(birth, ..)| birth).ok_or(Refusal::Corrupted)
    }
}

tokio::task_local! {
    /// The head one keeper evidence read selected, with the identity of the registers it was selected through.
    static OBSERVED_SEAL_HEAD: ObservedRegister;
}

#[derive(Clone, Copy)]
pub enum BirthOrigin {
    Fork(Uuid),
    DeclaredLoss(Uuid),
}

impl HeadObservation {
    pub fn facts(&self) -> &'static dyn FrameFacts { self.facts }

    fn evidence(&self) -> ReadResult<BirthEvidence<'_>> {
        self.register.as_ref().map(ObservedRegister::evidence).transpose().map(Option::unwrap_or_default)
    }

    /// A tag selects the entire stored value. A private working head
    /// and a caller-edited projection cannot authorize a public write.
    fn public_record(&self) -> ReadResult<(&ObservedRegister, HeadRecord)> {
        let register = self.register.as_ref().ok_or(Refusal::InvalidBasis)?;
        if restore::marked(register.object.bytes()) {
            return Err(Refusal::Busy);
        }
        let (record, epoch, cut, _, last_seal) = decode(register.object.bytes()).ok_or(Refusal::Corrupted)?;
        if !annex_step::observes(
            (record.version.0, epoch, last_seal.0), (self.head.version.0, self.writer_epoch.0, self.last_seal.0),
            record.log_ref.owner == self.head.owner, record.head == self.head.value, record.annex == self.head.annex, cut == self.cut,
        ) {
            return Err(Refusal::InvalidBasis);
        }
        Ok((register, record))
    }

    /// The authenticated predecessor of the logical Open seal. An in-place segment roll keeps it.
    pub fn epoch_predecessor(&self) -> Option<Digest32> {
        let held = self.evidence().ok()?.epoch_predecessor;
        head_step::told_predecessor(matches!(&self.head.value, Head::Open { .. }), self.writer_epoch.0, held)
    }



    pub fn into_head(self) -> Versioned<Head> { self.projection.head }

    #[cfg(test)]
    pub(crate) fn edit_projection(&mut self) -> &mut HeadProjection { &mut self.projection }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn from_parts(head: Versioned<Head>, writer_epoch: WriterEpoch, last_seal: HeadVersion, cut: RecordedCut) -> Self {
        Self::unregistered(HeadProjection::from_parts(head, writer_epoch, last_seal, cut))
    }

    pub(crate) fn unregistered(projection: HeadProjection) -> Self {
        Self { projection, register: None, facts: &AlignedFacts, replication: Replication::Standard }
    }

    fn require_database(&self, db: &LogRef) -> ReadResult<()> {
        if !scoped_head_w32_step::same_database(self.register.as_ref().map(|r| r.db.same_log(db))) {
            return Err(Refusal::InvalidBasis);
        }
        Ok(())
    }

    pub(crate) fn require_source(&self, db: &DbRef, registers: Option<&ScopedHeadRegisters>) -> ReadResult<()> {
        let db = &log_ref(db);
        self.require_database(db)?;
        let held = self.register.as_ref();
        if scoped_head_w32_step::source_matches(
            held.is_some(), registers.is_some(),
            held.zip(registers).is_some_and(|(read, source)| read.owner == source.identity),
            held.is_some_and(|read| read.object.key() == head_key(db)),
        ) { Ok(()) } else { Err(Refusal::InvalidBasis) }
    }

    /// The tenure selected from the complete stored object, including a private restore view.
    fn recorded_tenure(&self) -> Option<RecordedTenure> {
        let (owner, writer_epoch, head) = match &self.register {
            Some(register) => {
                let (selected, _) = restore::select(register.object.bytes(), register.reads_base)?;
                let (record, epoch, ..) = decode(selected)?;
                (record.log_ref.owner, WriterEpoch(epoch), record.head)
            }
            None => (self.head.owner.clone(), self.writer_epoch, self.head.value.clone()),
        };
        let hot = match head {
            Head::Open { segment, writer, genesis } => {
                let hot = ownership::HotHead {
                    segment: segment.0, writer, opened_segment: genesis.id().0, opened_writer: genesis.writer,
                    opened_node: genesis.writer_node.0,
                };
                Some((hot, genesis))
            }
            Head::Sealed { .. } | Head::Ended { .. } => None,
        };
        Some(RecordedTenure { owner, writer_epoch, hot })
    }

    /// The tenure this head records for the segment `writer` alone appends to: where an opening seat learns its epoch.
    pub fn opened_by(&self, writer: &dyn logkeeper_contract::Writer) -> Option<Named> {
        let (segment, recorded) = (writer.segment(), self.recorded_tenure()?);
        Named::learn(
            recorded.owner == segment.log_ref().owner, recorded.writer_epoch.0, recorded.head(), segment.id.0,
            recorded.genesis() == Some(&segment.genesis),
        )
    }

    /// Evidence that this head names `segment` as the exact active `Open` segment of the seat that holds `held`, in the same
    /// pool. The whole genesis is compared, which binds the cell, the logical database, the writer's CA identity, the
    /// authenticated node and the ephemeral `segment_key`.
    pub(crate) fn names_segment(&self, segment: &SegmentRef, held: HeldTenure) -> Option<Named> {
        let recorded = self.recorded_tenure()?;
        let genesis = recorded.genesis() == Some(&segment.genesis);
        Named::read(
            recorded.owner == segment.log_ref().owner, recorded.writer_epoch.0, held, recorded.head(),
            ownership::SeatName::Segment { segment: segment.id.0, genesis },
        )
    }

    /// Whether this head names `segment` as its exact active `Open` segment, at the writer epoch that a durable record or
    /// an earlier observation `recorded` for it. A seat compares the epoch it holds with [`Self::names_segment`].
    pub fn matches_recorded_tenure(&self, segment: &SegmentRef, recorded: WriterEpoch, scoped: bool) -> bool {
        self.names_segment(segment, HeldTenure { epoch: recorded.0, scoped }).is_some()
    }

    /// Evidence that this head names a `Open` segment of the tenure `held` by the seat of `active`: the same pool,
    /// database, writer key and node, and a segment this seat `opened`. That holds across the seat's in-place rolls, and
    /// never for a predecessor writer's tail or a new tenure's segment on the same node.
    pub(crate) fn names_tenure(
        &self, active: &SegmentRef, held: HeldTenure, opened: impl FnOnce(&logkeeper_contract::SegmentGenesis, SegmentId) -> bool,
    ) -> Option<Named> {
        let (seat, recorded) = (&active.genesis, self.recorded_tenure()?);
        let database = recorded.genesis().is_some_and(|genesis| genesis.log_ref == seat.log_ref);
        let opened = recorded.hot.as_ref().is_some_and(|(hot, genesis)| opened(genesis, SegmentId(hot.segment)));
        Named::read(
            recorded.owner == seat.log_ref.owner, recorded.writer_epoch.0, held, recorded.head(),
            ownership::SeatName::Tenure { writer: seat.writer, node: seat.writer_node.0, database, opened },
        )
    }

    pub(crate) fn feed_key(&self) -> ReadResult<Option<logkeeper_contract::FeedKey>> {
        self.register.as_ref().map(|register| {
            HeadRecord::decode(&register.raw).map(|record| record.feed_key).ok_or(Refusal::Corrupted)
        }).transpose()
    }

    pub fn birth(&self, db: &DbRef) -> ReadResult<Option<SealedBirth>> {
        let db = &log_ref(db);
        self.require_database(db)?;
        decode_birth(db, self.evidence()?.birth, self.replication)
    }

    pub fn fork_birth(&self, db: &DbRef) -> ReadResult<Option<SealedBirth>> {
        Ok(self.birth(db)?.filter(SealedBirth::is_forked))
    }

    pub fn last_restore(&self, db: &DbRef) -> rtdb_value::error::Result<Option<LastRestoreEvidence>> {
        let db = &log_ref(db);
        self.require_database(db).map_err(crate::log_error)?;
        Ok(decode_restores(db, self.evidence().map_err(crate::log_error)?.restores, self.facts(), self.replication)?
            .map(|evidence| evidence.last))
    }

    /// The order time of the recorded cut. An in-place restore records the time of the cut that it restored, and its own commit
    /// is timed after every batch that it took back.
    pub fn order_time(&self, db: &DbRef) -> rtdb_value::error::Result<Option<OrderTime>> {
        let restored = self.last_restore(db)?.and_then(|restore| restore.restore_time_micros());
        Ok(self.cut.time_micros.max(restored).map(|time| OrderTime::of_head(Timestamp(time))))
    }

    pub fn undone_restore(&self, db: &DbRef, version: rtdb_value::coord::Version) -> rtdb_value::error::Result<Option<RestoreMark>> {
        let db = &log_ref(db);
        self.require_database(db).map_err(crate::log_error)?;
        Ok(decode_restores(db, self.evidence().map_err(crate::log_error)?.restores, self.facts(), self.replication)?
            .and_then(|head| marks::undone(&head.prior, head.last.mark(), version.0)))
    }

    /// Whether this head shows `restore`, a restore of `db` whose record is committed. A stored receipt cannot say it: it is
    /// written before the head, and the head's list of restores is written with it.
    pub fn shows_restore(&self, db: &DbRef, restore: &SealedRestore) -> rtdb_value::error::Result<RestoreShown> {
        let db = &log_ref(db);
        self.require_database(db).map_err(crate::log_error)?;
        let Some(head) = decode_restores(db, self.evidence().map_err(crate::log_error)?.restores, self.facts(), self.replication)? else {
            return Ok(RestoreShown::Absent);
        };
        let (last, mark) = (head.last.mark(), restore.mark());
        if last == mark && head.last.frame.opening.header.digest() != restore.frame.opening.header.digest() {
            return Ok(RestoreShown::Absent);
        }
        Ok(marks::shown(&head.prior, last, mark))
    }

    /// Revalidates the parked head whose complete envelope the move CAS will preserve.
    pub fn verify_move_evidence(
        &self, source: &DbRef, inherited_version: Option<Version>, origin: Option<BirthOrigin>,
        floor_frame: Option<&SignedHomeBoundary>,
    ) -> rtdb_value::error::Result<()> {
        let source = &log_ref(source);
        let invalid = || crate::log_error(Refusal::InvalidBasis);
        let corrupted = || crate::log_error(Refusal::Corrupted);
        if !crate::head_step::move_head_precheck(self.head.owner == source.owner, matches!(self.head.value, Head::Sealed { .. })) {
            return Err(invalid());
        }
        let (register, record) = self.public_record().map_err(crate::log_error)?;
        if record.log_ref != *source {
            return Err(invalid());
        }
        let through = self.head.value.recorded();
        let annex = HeadAnnex::decode(&self.head.annex).ok_or_else(corrupted)?;
        self.verify_move_floor(source, &annex, through, floor_frame)?;
        self.verify_move_lineage(source, register, &annex, through, inherited_version, origin)
    }

    fn verify_move_floor(
        &self, source: &LogRef, annex: &HeadAnnex, through: Lsn, floor_frame: Option<&SignedHomeBoundary>,
    ) -> rtdb_value::error::Result<()> {
        let invalid = || crate::log_error(Refusal::InvalidBasis);
        match (crate::head_step::check_floor_presence(annex.floor.position, floor_frame.is_some()), floor_frame) {
            (crate::head_step::FloorPresence::NoFloor, None) => Ok(()),
            (crate::head_step::FloorPresence::HasFloor, Some(boundary)) => {
                self.verify_move_boundary(source, annex, through, boundary)
            }
            _ => Err(invalid()),
        }
    }

    fn verify_move_boundary(
        &self, source: &LogRef, annex: &HeadAnnex, through: Lsn, boundary: &SignedHomeBoundary,
    ) -> rtdb_value::error::Result<()> {
        let invalid = || crate::log_error(Refusal::InvalidBasis);
        let at = boundary.position();
        let cut = Cut::new(log_address::database_id(source.log).into_bytes(), annex.floor.position);
        if cut != boundary.cut() {
            return Err(invalid());
        }
        let frame = boundary.frame();
        frame.require_home_cut(cut, at, self.facts()).map_err(|error| {
            if crate::refusal::read_elsewhere(&error) { error } else { invalid() }
        })?;
        if !crate::head_step::floor_boundary_bounds(
            at.0, through.0, annex.floor_lsn.map(|bound| bound.0), frame.witness.genesis.log_ref.same_log(source),
        ) {
            return Err(invalid());
        }
        Ok(())
    }

    fn verify_move_lineage(
        &self, source: &LogRef, register: &ObservedRegister, annex: &HeadAnnex, through: Lsn,
        inherited_version: Option<Version>, origin: Option<BirthOrigin>,
    ) -> rtdb_value::error::Result<()> {
        let invalid = || crate::log_error(Refusal::InvalidBasis);
        let evidence = register.evidence().map_err(crate::log_error)?;
        let birth = decode_birth(source, evidence.birth, self.replication).map_err(crate::log_error)?;
        let forked = birth.as_ref().map(|birth| birth.forked(self.facts())).transpose()?.flatten();
        let signed_version = forked.and_then(rtdb_history::lineage::ForkedBirth::point)
            .map(|point| point.cut.basis.version());
        if signed_version != inherited_version
            || birth.as_ref().is_some_and(|birth| birth.witness.genesis.base > through)
        {
            return Err(invalid());
        }
        let restores = decode_restores(source, evidence.restores, self.facts(), self.replication)?;
        if restores.as_ref().is_some_and(|evidence| evidence.last.marker_position() > through) {
            return Err(invalid());
        }
        if annex.floor.position == 0 {
            Self::verify_move_origin(origin, forked, birth.as_ref())?;
        }
        Ok(())
    }

    fn verify_move_origin(
        origin: Option<BirthOrigin>, forked: Option<rtdb_history::lineage::ForkedBirth>, birth: Option<&SealedBirth>,
    ) -> rtdb_value::error::Result<()> {
        let invalid = || crate::log_error(Refusal::InvalidBasis);
        use rtdb_history::lineage::ForkOrigin;
        use scoped_head_w32_step::Parent;
        let expected = origin.map(|origin| match origin {
            BirthOrigin::Fork(parent) => Parent::Branch(parent.as_u128()),
            BirthOrigin::DeclaredLoss(parent) => Parent::Loss(parent.as_u128()),
        });
        let proven = forked.map(|fork| match fork.origin() {
            ForkOrigin::Branch { from } => Parent::Branch(u128::from_be_bytes(from.cut.basis.database.0)),
            ForkOrigin::SucceedsLoss { lost, .. } => Parent::Loss(u128::from_be_bytes(lost.0)),
        });
        let has_floor = scoped_head_w32_step::origin_matches(expected, proven, birth.is_none_or(SealedBirth::is_created));
        if !has_floor { return Err(invalid()); }
        Ok(())
    }

    pub(crate) async fn read_seal(
        &self, reads: &dyn SegmentReads, segment: &SegmentRef, at: Lsn,
    ) -> ReadResult<BatchSeal> {
        self.with_seal_read(reads.seal_holding(segment, at)).await
    }

    /// Only the registers that produced the observation can see its selected record.
    pub(crate) async fn with_seal_read<T>(&self, read: impl Future<Output = T>) -> T {
        match &self.register {
            Some(head) => OBSERVED_SEAL_HEAD.scope(head.clone(), read).await,
            None => read.await,
        }
    }
}

/// What the records of the database logs behind a head register are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogRecords {
    /// RTDB's record frames, so a head records the cut that they give.
    Frames,
    /// Bytes that say nothing of a cut.
    Untracked,
}

/// Looks up a database's immutable birth feed key from cell records.
pub trait FeedKeyLookup: Send + Sync {
    fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, Result<Vec<u8>, RegisterError>>;
}

pub struct ScopedHeadRegisters {
    identity: RegisterIdentity,
    #[cfg(feature = "sim")]
    lost_cursor: Mutex<Option<(logkeeper_contract::LogId, Vec<SegmentId>, tokio::sync::oneshot::Sender<SegmentId>)>>,
    store: Arc<dyn Objects>,
    source: OnceLock<BoundLog>,
    /// The own logs of ended nodes that this node settles, by log ID. A process sees few of them.
    ended_nodes: Mutex<BTreeMap<u128, (LogRef, OwnLog)>>,
    pub(crate) feed_keys: Option<Arc<dyn FeedKeyLookup>>,
    loss_askers: Arc<Mutex<replaced_members::LossAskers>>,
    pub(crate) facts: &'static dyn FrameFacts,
    pub(crate) replication: Replication,
}

/// The scoped Heads boundary retains the envelope's explicit annex choice.
pub(crate) struct ScopedHeads {
    pub(crate) inner: Arc<dyn Heads>,
    pub(crate) registers: Arc<ScopedHeadRegisters>,
    pub(crate) register_input: Option<(LogRef, Bytes)>,
}

impl Heads for ScopedHeads {
    fn birth<'a>(&'a self, db: &'a LogRef, birth: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.inner.birth(db, birth)
    }

    fn seal(&self, envelope: SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> {
        Box::pin(async move {
            envelope.check()?;
            if let Some((db, input)) = &self.register_input
                && envelope.log_ref() == db && envelope.register_input() != Some(input)
            {
                return Err(Refusal::InvalidBasis.into());
            }
            if matches!(envelope.next(), Next::Open { .. }) {
                self.registers.admit_resume_seal(&envelope).await?;
            }
            self.inner.seal(envelope).await
        })
    }

    fn park_from_fence(
        &self, envelope: SealEnvelope, fence: Box<logkeeper_contract::ParkCheckpoint>,
    ) -> BoxFuture<'_, WriteResult<Versioned<Head>>> {
        match &self.register_input {
            Some((db, input)) if restore::park_input(
                db == envelope.log_ref(), input, envelope.register_input().map(|bytes| bytes.as_ref()),
            ) =>
                self.inner.park_from_fence(envelope, fence),
            _ => Box::pin(std::future::ready(Err(Refusal::InvalidBasis.into()))),
        }
    }

    fn set_annex<'a>(
        &'a self, db: &'a LogRef, expected: HeadVersion, annex: Bytes,
    ) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.inner.set_annex(db, expected, annex)
    }
}

/// Passive enumeration and observation of durable home heads for fence recovery.
pub struct HeadCensus {
    bucket: Arc<dyn logkeeper_proto::Bucket>,
    heads: ScopedHeadRegisters,
}

/// What a census finds at the key of a head.
pub enum CensusHead {
    Read(Uuid, HeadObservation),
    Damaged(DamagedHead),
}

/// A head that was read and whose parts contradict each other. It says where it is and what it carries, and it serves nothing.
pub struct DamagedHead {
    pub db: DbRef,
    annex: Bytes,
}

impl DamagedHead {
    /// Its annex, or `None` where that is damaged too.
    pub fn annex(&self) -> Option<HeadAnnex> { HeadAnnex::decode(&self.annex) }
}

impl HeadCensus {
    /// Physical prefix for the recovery listing and its deployment grant.
    pub const PREFIX: &'static str = HEAD_ROOT;

    pub fn new(bucket: Arc<dyn logkeeper_proto::Bucket>) -> Self {
        let heads = ScopedHeadRegisters::new(bucket.clone());
        Self { bucket, heads }
    }

    pub async fn keys(&self) -> Result<Vec<String>, Refusal> {
        self.bucket.list(Self::PREFIX).await.map_err(read_error)
    }

    /// The head at `key`. One that contradicts itself is an answer here, so that a census can go on without it.
    pub async fn read_key(&self, cell: &rtdb_domain::names::CellName, key: &str) -> ReadResult<CensusHead> {
        let object = self.heads.head_object(key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        let (db, annex) = match UnbornFenceReceipt::decode(object.bytes()) {
            Some(receipt) => (receipt.child, Bytes::new()),
            None => {
                let record = visible(object.bytes(), HeadView::Current(None)).map_err(|error| match error {
                    RegisterError::Busy => Refusal::Busy,
                    _ => Refusal::Corrupted,
                })?.0;
                (log_address::database(&record.log_ref).map_err(|_| Refusal::Corrupted)?, record.annex)
            }
        };
        if db.cell != *cell || head_key(&log_ref(&db)) != key { return Err(Refusal::Corrupted); }
        match self.observe(&log_ref(&db), object) {
            Ok(observed) => Ok(CensusHead::Read(db.db, observed)),
            Err(Refusal::DamagedHead { .. }) => Ok(CensusHead::Damaged(DamagedHead { db, annex })),
            Err(error) => Err(error),
        }
    }

    pub async fn read(&self, db: &DbRef) -> Result<HeadObservation, Refusal> {
        let db = &log_ref(db);
        let object = self.heads.head_object(&head_key(db)).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        self.observe(db, object)
    }

    /// The census recovers fences for a whole cell and runs no log, so it has no replication policy of its own.
    fn observe(&self, db: &LogRef, object: HeadObject) -> ReadResult<HeadObservation> {
        self.heads.observe_under(db, object, HeadView::Current(None), None)
    }
}

struct BoundLog {
    client: Weak<Log>,
    served: LogRef,
    probe: LogRef,
    /// The records of every other log.
    records: LogRecords,
}

enum CutSource<'a> {
    /// A log that a node keeps for itself. Its records are no frames. `gone`: the node has ended, and this one settles it.
    Own { log: OwnLog, gone: bool },
    Untracked,
    Frames { log: &'a Weak<Log> },
}

impl BoundLog {
    fn cut_source(&self, db: &LogRef) -> CutSource<'_> {
        match (own_log::whose(own_log::here(db == &self.served, db == &self.probe), None), self.records) {
            (Some((log, gone)), _) => CutSource::Own { log, gone },
            (None, LogRecords::Frames) => CutSource::Frames { log: &self.client },
            (None, LogRecords::Untracked) => CutSource::Untracked,
        }
    }
}

/// What lies beside the heads in the cell's registers, read alone. A key names its place from the root of the bucket.
pub struct BesideHeads(pub rtdb_blob::RegisterSpace);

impl logkeeper::Objects for BesideHeads {
    fn get<'a>(
        &'a self, key: &'a str,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, logkeeper::Tag)>, logkeeper::RegisterError>> {
        Box::pin(async move {
            let outside = || logkeeper::RegisterError::Failed(format!("{key} is outside the cell's registers"));
            let key = rtdb_blob::ObjectKey::new(key).ok().and_then(|key| key.strip_prefix(self.0.prefix())).ok_or_else(outside)?;
            self.0.get_tagged(&key, &rtdb_blob::ReadContext::foreground()).await.map_err(|_| logkeeper::RegisterError::Busy)
        })
    }

    fn put_if<'a>(
        &'a self, key: &'a str, _: bytes::Bytes, _: logkeeper::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper::Tag, logkeeper::RegisterError>> {
        Box::pin(async move { Err(logkeeper::RegisterError::denied(logkeeper_contract::ObjectOperation::Put, key)) })
    }
}

impl ScopedHeadRegisters {
    pub fn new(store: Arc<dyn Objects>) -> Self {
        Self { identity: RegisterIdentity::default(), store, source: OnceLock::new(), ended_nodes: Mutex::default(), feed_keys: None, loss_askers: Arc::default(), facts: &AlignedFacts,
            #[cfg(feature = "sim")]
            lost_cursor: Mutex::default(),
            replication: Replication::Standard }
    }

    pub fn with_frame_facts(mut self, facts: &'static dyn FrameFacts) -> Self {
        self.facts = facts;
        self
    }

    pub fn bind_log(&self, log: &Arc<Log>, scope: Scope, records: LogRecords) -> ReadResult<()> {
        let probe = crate::probe::node_probe_log(scope.cell.clone(), scope.pool.clone(), log.node());
        let served = crate::served::node_served_log(scope.cell, scope.pool, log.node());
        self.source.set(BoundLog {
            client: Arc::downgrade(log), served: log_ref(&served), probe: log_ref(&probe), records,
        })
            .map_err(|_| Refusal::InvalidBasis)
    }

    /// Takes heads of these two logs of an ended node from here on. The logs of this node never count as such.
    pub(crate) fn settle_ended_node(&self, served: &DbRef, probe: &DbRef) {
        let (served, probe) = (log_ref(served), log_ref(probe));
        let mut ended = self.ended_nodes.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        ended.insert(served.log.0, (served, OwnLog::Served));
        ended.insert(probe.log.0, (probe, OwnLog::Probe));
    }

    fn cut_source(&self, db: &LogRef) -> CutSource<'_> {
        let own = self.source.get().map_or(CutSource::Untracked, |bound| bound.cut_source(db));
        let here = match &own {
            CutSource::Own { log, .. } => Some(*log),
            CutSource::Untracked | CutSource::Frames { .. } => None,
        };
        let ended = self.ended_nodes.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&db.log.0).filter(|(named, _)| named == db).map(|(_, log)| *log);
        match own_log::whose(here, ended) {
            Some((log, gone)) => CutSource::Own { log, gone },
            None => own,
        }
    }

    /// The host must replay through the client whose register grants the served exception.
    pub fn served_database(&self, client: &Arc<Log>, node: NodeId) -> ReadResult<DbRef> {
        let [served, _] = self.bound_node_logs(client, node)?;
        log_address::database(served).map_err(|_| Refusal::Corrupted)
    }

    pub(crate) fn bound_node_logs(&self, client: &Arc<Log>, node: NodeId) -> ReadResult<[&LogRef; 2]> {
        let bound = self.source.get().ok_or(Refusal::Unreachable)?;
        if !bound.client.ptr_eq(&Arc::downgrade(client)) || client.node() != node {
            return Err(Refusal::NotInScope);
        }
        Ok([&bound.served, &bound.probe])
    }

    pub(crate) fn restore_log(&self, db: &LogRef, input: Bytes) -> ReadResult<Log> {
        self.bound_log()?.with_register_input(db.clone(), input)
    }

    /// Match a page ending in a known primary tombstone. An empty
    /// filtered page or a wrap alone is insufficient evidence of polling.
    #[cfg(feature = "sim")]
    pub fn simulate_lost_cursor(
        &self, db: Uuid, targets: &[SegmentId],
    ) -> ReadResult<tokio::sync::oneshot::Receiver<SegmentId>> {
        let mut cut = self.lost_cursor.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if cut.is_some() {
            return Err(Refusal::Busy);
        }
        let (hit, observe) = tokio::sync::oneshot::channel();
        *cut = Some((log_address::log_id(db), targets.to_vec(), hit));
        Ok(observe)
    }

    #[cfg(feature = "sim")]
    pub fn simulate_retirement_cut(
        &self, db: Uuid, target: logkeeper_contract::SegmentId,
    ) -> ReadResult<tokio::sync::oneshot::Receiver<(Vec<logkeeper_contract::SegmentId>, tokio::sync::oneshot::Receiver<()>)>> {
        self.bound_log()?.simulate_retirement_cut(log_address::log_id(db), target)
    }

    pub(crate) fn bound_log(&self) -> ReadResult<Arc<Log>> {
        self.source.get().and_then(|bound| bound.client.upgrade()).ok_or(Refusal::Unreachable)
    }

    pub(crate) async fn move_seal_control(
        &self, db: &DbRef, observed: &HeadObservation, id: Uuid,
    ) -> ReadResult<Digest32> {
        let db = &log_ref(db);
        let bound = self.source.get().ok_or(Refusal::Unreachable)?;
        if bound.served.cluster != db.cluster || bound.served.owner != db.owner {
            return Err(Refusal::NotInScope);
        }
        let (_, record) = observed.public_record()?;
        // A Move may cross register handles. Authenticate the source fence
        // against the destination's own public record before using its control.
        let current = self.read_log(db, None).await?;
        check_seal_predecessor(&current.head, record.version)?;
        let (_, local) = current.public_record()?;
        if local != record { return Err(Refusal::InvalidBasis); }
        if !scoped_head_w32_step::moves_from(
            record.log_ref.same_log(db), record.log_ref.owner == db.owner, matches!(&record.head, Head::Sealed { .. }),
        ) {
            return Err(Refusal::InvalidBasis);
        }
        let annex = HeadAnnex::decode(&observed.head.annex).ok_or(Refusal::Corrupted)?;
        let control = annex.selected_control(ControlKind::Move).ok_or(Refusal::InvalidBasis)?;
        if control.as_move().is_none_or(|(selected, _)| selected != id) { return Err(Refusal::InvalidBasis); }
        Ok(control.digest())
    }

    /// The head that a seal goes over, as its own turn sees it, if these registers serve its pool.
    async fn read_for_seal(&self, envelope: &SealEnvelope) -> ReadResult<HeadObservation> {
        let turn = RestoreTurn::from_seal(envelope).map_err(read_error)?;
        let observed = self.read_log(envelope.log_ref(), turn.as_ref()).await?;
        if !scoped_head_w30_step::serves_pool(self.source.get().map(|bound| observed.head.owner == bound.served.owner)) {
            return Err(Refusal::NotInScope);
        }
        Ok(observed)
    }

    async fn admit_resume_seal(&self, envelope: &SealEnvelope) -> ReadResult<()> {
        let db = envelope.log_ref();
        let observed = self.read_for_seal(envelope).await?;
        let current = &observed.head;
        check_seal_predecessor(current, envelope.expected())?;
        let annex = HeadAnnex::decode(&current.annex).ok_or(Refusal::Corrupted)?;
        if let Some(control) = annex.selected_control(ControlKind::Resume) {
            if !ownership::prepares_resume(
                matches!(&current.value, Head::Sealed { .. }), current.owner == db.owner,
                matches!(envelope.next(), Next::Open { checkpoint: None, last_allowed: None }),
                matches!(envelope.annex(), SealAnnex::Set(prepared) if *prepared == current.annex),
            ) {
                return Err(resume_refusal());
            }
            self.prepare_resume_seal(envelope, control).await.map_err(read_error)?;
        }
        Ok(())
    }

    /// The head this task's current keeper evidence read selected, if it selected one through these registers.
    fn seal_read_head(&self, key: &str) -> Option<(Bytes, Tag)> {
        OBSERVED_SEAL_HEAD.try_with(|head| {
            (head.owner == self.identity && head.object.key() == key).then(|| (head.raw.clone(), head.object.tag().clone()))
        }).ok().flatten()
    }

    pub(crate) fn feed_keys(&self) -> Option<&Arc<dyn FeedKeyLookup>> {
        self.feed_keys.as_ref()
    }

    /// The selected control and carried evidence come from the same
    /// public object. A move cannot replace a pending resume, even
    /// when both were prepared over a parked head.
    pub(crate) async fn commit_exact_control(
        &self, db: &DbRef, observed: &HeadObservation, expected: ControlBasis, next: Option<Control>,
    ) -> WriteResult<Versioned<Head>> {
        observed.require_source(db, Some(self))?;
        let db = &log_ref(db);
        let (register, mut record) = observed.public_record()?;
        if record.log_ref != *db { return Err(Refusal::InvalidBasis.into()); }
        let mut annex = HeadAnnex::decode(&record.annex).ok_or(Refusal::Corrupted)?;
        let actual = Self::control_basis(&annex)?;
        let kind = next.as_ref().map_or(ControlKind::Standing, Control::kind);
        Self::check_control_edit(&record, observed, actual, expected, kind)?;
        if annex.row_deadline_append.is_some() {
            return Err(Refusal::Busy.into());
        }
        annex.control = next;
        if !control::has_room(
            record.version.0, kind, matches!(actual, ControlBasis::Moving(_)), matches!(&record.head, Head::Sealed { .. }),
        ) {
            return Err(Refusal::Exhausted.into());
        }
        let encoded = annex.encode()?;
        Self::carried_annex(Some(&record.annex), &encoded).map_err(read_error)?;
        record.prepare_annex(observed.head.version, encoded)
            .map_err(|reason| Refusal::from_law(reason, &observed.head, logkeeper_contract::EMPTY_CHAIN))?;
        let birth = register.evidence()?;
        let bytes = encode_with_birth(observed.writer_epoch.0, observed.cut, &record.bytes(), birth, observed.last_seal)
            .map_err(read_error)?;
        self.write_control(db, register, record, bytes).await
    }

    fn control_basis(annex: &HeadAnnex) -> WriteResult<ControlBasis> {
        let actual = match &annex.control {
            None | Some(Control::Standing(_)) => ControlBasis::Unfenced,
            Some(control @ Control::Move(_)) => {
                let (id, _) = control.as_move().ok_or(Refusal::Corrupted)?;
                ControlBasis::Moving(id.as_u128())
            }
            Some(Control::Resume(_)) => ControlBasis::Resuming,
            Some(Control::Terminal { .. }) => return Err(Refusal::InvalidBasis.into()),
        };
        Ok(actual)
    }

    fn check_control_edit(
        record: &HeadRecord, observed: &HeadObservation, actual: ControlBasis, expected: ControlBasis, kind: ControlKind,
    ) -> WriteResult<()> {
        if !annex_step::selects(
            actual, expected, matches!(&record.head, Head::Sealed { .. }), matches!(&record.head, Head::Ended { .. }),
        ) {
            return Err(Self::control_conflict(observed, actual, expected, kind).into());
        }
        Ok(())
    }

    fn control_conflict(
        observed: &HeadObservation, actual: ControlBasis, expected: ControlBasis, kind: ControlKind,
    ) -> Refusal {
        match scoped_head_w32_step::control_refusal(
            move_of(actual), matches!(actual, ControlBasis::Resuming), move_of(expected).is_some(),
            matches!(kind, ControlKind::Move),
        ) {
            ControlRefusal::Moving(id) => move_refusal(Uuid::from_u128(id)),
            ControlRefusal::HeadMoved => Refusal::HeadMoved { current: Box::new(observed.head.clone()) },
            ControlRefusal::Resuming => resume_refusal(),
            ControlRefusal::Basis => Refusal::InvalidBasis,
        }
    }

    async fn write_control(
        &self, db: &LogRef, register: &ObservedRegister, record: HeadRecord, bytes: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        match self.commit_head(Replaced::unsealed(&register.object), bytes, &KeepersOnRecord::nothing()).await {
            Ok(_) => Ok(record.into()),
            Err(RegisterError::Lost) => {
                let current = self.read_log(db, None).await?.into_head();
                Err(annex_conflict(current).into())
            }
            Err(RegisterError::Ambiguous) => {
                let unknown = || WriteError::unknown(UnknownCause::Register);
                let current = self.read_log(db, None).await.map_err(|_| unknown())?;
                let (_, readback) = current.public_record().map_err(|_| unknown())?;
                settle_annex_outcome(&record, readback)
            }
            Err(error) => Err(read_error(error).into()),
        }
    }

    fn history(annex: &HeadAnnex) -> annex_step::History {
        annex_step::History {
            floor: annex.floor.position,
            collected: annex.collected_before,
            held: annex.collection_candidate,
        }
    }

    /// Check the final bytes after any row deadline or control edit.
    /// No preexisting head means a create-only birth.
    fn carried_annex(prior: Option<&Bytes>, bytes: &Bytes) -> Result<HeadAnnex, RegisterError> {
        let next = HeadAnnex::decode(bytes).ok_or_else(malformed)?;
        let old = match prior {
            None => None,
            Some(previous) if previous == bytes => Some(Self::history(&next)),
            Some(previous) => {
                let current = HeadAnnex::decode(previous).ok_or_else(malformed)?;
                if !scoped_head_w32_step::keeps_floor(current.floor == next.floor, current.floor_lsn == next.floor_lsn) {
                    return Err(malformed());
                }
                Some(Self::history(&current))
            }
        };
        if !annex_step::sealed(old, Self::history(&next)) {
            return Err(malformed());
        }
        Ok(next)
    }

    /// The common register gate also covers direct annex writers and restore staging.
    fn require_unfenced_write(head: &HeadRecord) -> Result<HeadAnnex, RegisterError> {
        let annex = HeadAnnex::decode(&head.annex).ok_or_else(malformed)?;
        match control::write_fence(annex.control.as_ref().map(|control| (control.kind(), control))) {
            control::WriteFence::Resume => Err(resume_register_refusal()),
            control::WriteFence::Move(selected) => {
                let (id, _) = selected.as_move().ok_or_else(malformed)?;
                Err(RegisterError::Refused { code: crate::errors::MOVING.name.to_owned(), detail: id.to_string() })
            }
            control::WriteFence::Open => Ok(annex),
        }
    }

    /// Whether the Standing that `annex` carries marks its database quarantined.
    fn marked(annex: &HeadAnnex) -> Result<bool, RegisterError> {
        let standing = annex.control_body(ControlKind::Standing).map_err(|_| malformed())?;
        crate::head_annex::quarantined(&standing).ok_or_else(malformed)
    }

    async fn write_head(&self, before: &HeadObject, bytes: Bytes) -> Result<HeadObject, RegisterError> {
        let (base, _) = restore::select(before.bytes(), true).ok_or_else(malformed)?;
        let (head, _, _, raw, _) = decode(base).ok_or_else(malformed)?;
        Self::require_unfenced_write(&head)?;
        // A private working head is invisible until exposure. Evidence
        // changes and cancellation keep the public head byte-for-byte.
        let (visible, _) = restore::select(&bytes, true).ok_or_else(malformed)?;
        let (next, _, _, published, _) = decode(visible).ok_or_else(malformed)?;
        if raw != published {
            if !annex_step::exposes(
                head.version.0, next.version.0, matches!(&head.head, Head::Ended { .. }), next.log_ref == head.log_ref,
            ) {
                return Err(malformed());
            }
            Self::carried_annex(Some(&head.annex), &next.annex)?;
        }
        self.commit_head(Replaced::unsealed(before), bytes, &KeepersOnRecord::nothing()).await
    }

    pub async fn birth(&self, db: &DbRef) -> ReadResult<Option<crate::sealed_frame::SealedBirth>> {
        let Some(read) = self.load_head(&head_key(&log_ref(db))).await.map_err(read_error)? else { return Ok(None); };
        decode_head_birth(db, &read.head, self.replication)
    }

    pub async fn fork_birth(&self, db: &DbRef) -> ReadResult<Option<crate::sealed_frame::SealedBirth>> {
        Ok(self.birth(db).await?.filter(SealedBirth::is_forked))
    }

    pub async fn publish_birth(&self, birth: &crate::sealed_frame::SealedBirth) -> ReadResult<()> {
        let evidence = Self::publishable_birth(birth)?;
        let db = &birth.witness.genesis.log_ref;
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let object = self.head_object(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
            let Some(next) = Self::birth_write(object.bytes(), birth, &evidence)? else { return Ok(()) };
            match self.write_head(&object, next).await {
                Ok(_) => return Ok(()),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(read_error(error)),
            }
        }
        Err(Refusal::Busy)
    }

    fn publishable_birth(birth: &SealedBirth) -> ReadResult<Vec<u8>> {
        if !scoped_head_w32_step::is_publishable(birth.is_created(), birth.is_forked()) {
            return Err(Refusal::Corrupted);
        }
        birth.encode().map_err(|_| Refusal::Corrupted)
    }

    fn birth_write(bytes: &[u8], birth: &SealedBirth, evidence: &[u8]) -> ReadResult<Option<Bytes>> {
        let db = &birth.witness.genesis.log_ref;
        if restore::marked(bytes) { return Err(Refusal::Busy); }
        let (prior, ..) = split_birth(bytes).ok_or(Refusal::Corrupted)?;
        let stored = decode(bytes);
        let opening = stored.as_ref().map(|(head, ..)| (
            matches!(&head.head, Head::Open { .. }), head.log_ref == *db, head.feed_key == birth.witness.genesis.feed_key,
        ));
        match head_step::publication(prior.birth, evidence, opening) {
            head_step::Birth::Stands => return Ok(None),
            head_step::Birth::Refused => return Err(Refusal::Corrupted),
            head_step::Birth::Busy => return Err(Refusal::Busy),
            head_step::Birth::Write => {}
        }
        let (_, epoch, cut, raw, last_seal) = stored.ok_or(Refusal::Corrupted)?;
        let next = encode_with_birth(epoch, cut, raw, BirthEvidence { birth: evidence, ..prior }, last_seal).map_err(read_error)?;
        Ok(Some(next))
    }

    pub async fn read(&self, db: &DbRef, restore: Option<&RestoreTurn>) -> ReadResult<HeadObservation> {
        self.read_log(&log_ref(db), restore).await
    }

    async fn read_log(&self, db: &LogRef, restore: Option<&RestoreTurn>) -> ReadResult<HeadObservation> {
        self.read_view(db, HeadView::Current(restore)).await
    }

    /// The administrative time lookup can read the original history
    /// while the new head is private. Both views keep the wrapper tag.
    pub async fn observe_restore_basis(&self, db: &DbRef) -> ReadResult<HeadObservation> {
        let db = &log_ref(db);
        self.read_view(db, HeadView::RestoreBasis(db)).await
    }

    async fn read_view(&self, db: &LogRef, view: HeadView<'_>) -> ReadResult<HeadObservation> {
        if let Some(bound) = self.source.get()
            && !scoped_head_w32_step::serves_scope(bound.served.cluster == db.cluster, bound.served.owner.scope == db.owner.scope)
        {
            return Err(Refusal::NotInScope);
        }
        let key = head_key(db);
        let object = self.head_object(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        self.observe_object(db, object, view)
    }

    fn observe_object(&self, db: &LogRef, object: HeadObject, view: HeadView<'_>) -> ReadResult<HeadObservation> {
        self.observe_under(db, object, view, Some(self.replication))
    }

    /// `here` is the replication policy of the reader, if it has one.
    fn observe_under(
        &self, db: &LogRef, object: HeadObject, view: HeadView<'_>, here: Option<Replication>,
    ) -> ReadResult<HeadObservation> {
        let bytes = object.bytes();
        if let Some(receipt) = UnbornFenceReceipt::decode(bytes) {
            return Err(read_error(retired_unborn(object.key(), &receipt)));
        }
        let reads_base = view.base_of().is_some() && restore::marked(bytes);
        let (record, writer_epoch, cut, raw, last_seal) = visible(bytes, view).map_err(|error| match error {
            RegisterError::Busy => Refusal::Busy,
            _ => Refusal::Corrupted,
        })?;
        if !record.log_ref.same_log(db) { return Err(Refusal::Corrupted); }
        let replication = written_under(&record, here)?;
        if object.key() != head_key(db) { return Err(Refusal::InvalidBasis); }
        let register = Some(ObservedRegister { owner: self.identity.clone(), db: record.log_ref.clone(), raw: bytes.slice_ref(raw), reads_base, object });
        let projection = HeadProjection::from_parts(record.into(), WriterEpoch(writer_epoch), last_seal, cut);
        Ok(HeadObservation { projection, register, facts: self.facts, replication })
    }

    pub async fn restore_state(&self, db: &DbRef, retry: [u8; 32], predecessor_epoch: u64)
        -> ReadResult<Option<(Versioned<Head>, Versioned<Head>, RestoreClaim<'_>)>>
    {
        let db = &log_ref(db);
        let key = head_key(db);
        let Some(object) = self.head_object(&key).await.map_err(read_error)? else { return Ok(None) };
        if !restore::marked(object.bytes()) { return Ok(None); }
        let pending = restore::decode(object.bytes()).ok_or(Refusal::Corrupted)?;
        if !restore::resumes(&pending, &retry, predecessor_epoch) { return Ok(None); }
        let (base, working) = pending.heads(db, self.replication)?;
        Ok(Some((base, working, RestoreClaim { registers: self, object })))
    }

    /// The pending restore on `db`'s head, whoever began it. The caller needs neither the retry nor the epoch: it only ends
    /// this restore, and the claim names the exact wrapper read here, so it never ends a later one.
    pub(crate) async fn standing_restore(&self, db: &DbRef) -> ReadResult<Option<StandingRestore<'_>>> {
        let db = &log_ref(db);
        let Some(object) = self.head_object(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        if !restore::marked(object.bytes()) { return Ok(None); }
        let pending = restore::decode(object.bytes()).ok_or(Refusal::Corrupted)?;
        let (parked, ..) = decode(pending.base).ok_or(Refusal::Corrupted)?;
        // The pool that parked the database ends its restores.
        if head_step::parked_elsewhere(parked.log_ref == *db, parked.log_ref.same_log(db)) { return Err(Refusal::Busy); }
        let (base, working) = pending.heads(db, self.replication)?;
        let (_, predecessor_epoch) = pending.base(db).ok_or(Refusal::Corrupted)?;
        let (retry, unstarted) = (pending.retry, restore::untouched(&pending));
        let claim = RestoreClaim { registers: self, object };
        Ok(Some(StandingRestore { retry, predecessor_epoch, base, working, unstarted, claim }))
    }

    /// The parked base under the mark on `db`'s head, and the turn that can end the database there. All of it comes from one
    /// object, and the turn names that object, so a mark that moved or went gives the turn nothing.
    pub(crate) async fn ending(&self, db: &DbRef) -> ReadResult<Option<([u8; 32], HeadObservation, Versioned<Head>, RestoreTurn)>> {
        let db = &log_ref(db);
        let Some(object) = self.head_object(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        if !restore::marked(object.bytes()) { return Ok(None); }
        let pending = restore::decode(object.bytes()).ok_or(Refusal::Corrupted)?;
        let (retry, input) = (pending.retry, restore::issue_end(object.bytes()).ok_or(Refusal::Corrupted)?);
        let (parked, ..) = decode(pending.base).ok_or(Refusal::Corrupted)?;
        // The pool that parked the database ends it.
        if head_step::parked_elsewhere(parked.log_ref == *db, parked.log_ref.same_log(db)) { return Err(Refusal::Busy); }
        let (_, working) = pending.heads(db, self.replication)?;
        let turn = RestoreTurn { db: db.clone(), input: Bytes::copy_from_slice(input) };
        let base = self.observe_object(db, object, HeadView::Current(Some(&turn)))?;
        Ok(Some((retry, base, working, turn)))
    }

    fn resume_pending_restore(
        &self, db: &LogRef, object: HeadObject, retry: [u8; 32], predecessor_epoch: u64,
    ) -> ReadResult<RestoreStart<'_>> {
        let pending = restore::decode(object.bytes()).ok_or(Refusal::Corrupted)?;
        if !restore::resumes(&pending, &retry, predecessor_epoch) { return Err(Refusal::Busy); }
        let (base, working) = pending.heads(db, self.replication)?;
        HeadAnnex::decode(&base.annex).ok_or(Refusal::Corrupted)?;
        Ok(RestoreStart::Pending((base, working, RestoreClaim { registers: self, object })))
    }

    /// Fix the current annex and version for a private rewind. A cold
    /// collector can raise the floor before this claim wins or after exposure.
    pub async fn start_restore(&self, db: &DbRef, expected: HeadVersion, retry: [u8; 32], predecessor_epoch: u64)
        -> ReadResult<RestoreStart<'_>>
    {
        let db = &log_ref(db);
        let object = self.head_object(&head_key(db)).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        let bytes = object.bytes();
        if restore::marked(bytes) {
            return self.resume_pending_restore(db, object, retry, predecessor_epoch);
        }
        let (base, epoch, _, _, last_seal) = decode(bytes).ok_or(Refusal::Corrupted)?;
        written_under(&base, Some(self.replication))?;
        let basis = head_step::Basis {
            same_database: base.log_ref == *db, cold: matches!(base.head, Head::Sealed { .. }), epoch,
            last_seal: last_seal.0, version: base.version.0,
        };
        match head_step::claims(basis, predecessor_epoch, expected.0) {
            head_step::Claim::Ours => {}
            head_step::Claim::Foreign => return Err(Refusal::Corrupted),
            head_step::Claim::Moved => return Err(Refusal::HeadMoved { current: Box::new(base.into()) }),
        }
        HeadAnnex::decode(&base.annex).ok_or(Refusal::Corrupted)?;
        // No mark or resolution passes a pending restore, so a claim over a mark would keep the head from its resolution.
        let annex = Self::require_unfenced_write(&base).map_err(read_error)?;
        if Self::marked(&annex).map_err(read_error)? {
            return Err(read_error(quarantine_register_refusal()));
        }
        if !restore::claim_room(bytes, base.version.0, base.head.recorded().0) { return Err(Refusal::Exhausted); }
        Ok(RestoreStart::Unmarked(UnmarkedBase { registers: self, object, base, retry }))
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
        Err(Refusal::Busy)
    }

    /// Writes the parked head of `db` again, unchanged but for its revision. A mark that a restore sent over an earlier read
    /// is lost then, also one still on its way from a process that is gone. A mark that landed first answers Busy.
    pub(crate) async fn withdraw_unmarked_restores(&self, db: &DbRef) -> ReadResult<()> {
        let db = &log_ref(db);
        let object = self.head_object(&head_key(db)).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        if restore::marked(object.bytes()) { return Err(Refusal::Busy); }
        let (head, ..) = decode(object.bytes()).ok_or(Refusal::Corrupted)?;
        if !scoped_head_w32_step::may_be_marked(head.log_ref == *db, matches!(head.head, Head::Sealed { .. })) { return Ok(()); }
        self.fence_head(&object).await
    }

    /// Invalidate outstanding comparisons without changing the logical head.
    async fn fence_head(&self, object: &HeadObject) -> ReadResult<()> {
        self.write_head(object, object.bytes().clone()).await.map_err(read_error)?;
        Ok(())
    }

    /// Excluding an admitted wake must close its physical comparison even
    /// while Resume blocks every ordinary edit. Reopen that exact preparation
    /// and compare the identical bytes. Only the register revision advances.
    async fn fence_attempt(&self, object: &HeadObject) -> ReadResult<()> {
        if restore::marked(object.bytes()) { return Err(Refusal::Busy); }
        let (head, ..) = decode(object.bytes()).ok_or(Refusal::Corrupted)?;
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        let Some(control) = annex.selected_control(ControlKind::Resume) else {
            return self.fence_head(object).await;
        };
        if !matches!(&head.head, Head::Sealed { .. }) { return Err(resume_refusal()); }
        let wake = Next::Open { checkpoint: None, last_allowed: None };
        let envelope = SealEnvelope::new(&head.log_ref, head.version, wake).with_annex(head.annex);
        self.require_prepared_resume(&envelope, control).await.map_err(read_error)?;
        self.commit_head(Replaced::unsealed(object), object.bytes().clone(), &KeepersOnRecord::nothing())
            .await.map_err(read_error)?;
        Ok(())
    }

    /// The log's erasure fence needs both heads from one read. Keep
    /// the working head here until the log has settled its segment.
    pub(crate) async fn pending_restore(&self, db: &DbRef) -> ReadResult<Option<(Head, Head, bool)>> {
        let db = &log_ref(db);
        let Some(read) = self.load_head(&head_key(db)).await.map_err(read_error)? else { return Ok(None) };
        if !restore::marked(&read.head) { return Ok(None); }
        let pending = restore::decode(&read.head).ok_or(Refusal::Corrupted)?;
        let (base, working) = pending.heads(db, self.replication)?;
        Ok(Some((base.value, working.value, restore::untouched(&pending))))
    }

    /// The caller can be delayed before this read, even across cancellation,
    /// restart and a fresh reservation at the same base. Check the segment
    /// under the exact tag used for the conditional write.
    pub(crate) async fn cancel_fenced_empty_restore(&self, turn: &RestoreTurn, fence: &crate::RestoreFence<'_>) -> ReadResult<()> {
        let db = &turn.db;
        let key = head_key(db);
        let object = self.head_object(&key).await.map_err(read_error)?.ok_or(Refusal::NotFound)?;
        let bytes = object.bytes();
        if !restore::marked(bytes) { return Err(Refusal::Busy); }
        let pending = restore::decode(bytes).ok_or(Refusal::Corrupted)?;
        let (working, _, _, _, _) = decode(pending.working).ok_or(Refusal::Corrupted)?;
        let Head::Open { segment, writer, genesis } = &working.head else { return Err(Refusal::Busy) };
        let named = fence.segment();
        let (end, _) = fence.recovered();
        if !restore::owns(Some(&pending), Some(&turn.input), working.log_ref == *db && named.log_ref() == db)
            || !restore::cancels(
                (segment.0, genesis.base.0), (named.id.0, named.genesis.base.0), end.0,
                genesis == &named.genesis, *writer == genesis.writer,
            )
        {
            return Err(Refusal::Busy);
        }
        pending.base(db).ok_or(Refusal::Corrupted)?;
        self.write_head(&object, bytes.slice_ref(pending.base)).await.map_err(read_error)?;
        Ok(())
    }

    /// Publish exactly the parked image selected by the writer. Recovery
    /// after an already exposed result uses the durable receipt. A public
    /// version alone cannot show that this private claim was installed.
    pub(crate) async fn expose_restore(
        &self, turn: &RestoreTurn, retry: [u8; 32], expected: &Versioned<Head>, evidence: RecordedCut,
        rewind: Option<&LastRestoreEvidence>,
    ) -> rtdb_value::error::Result<()> {
        let corrupt = || crate::log_error(Refusal::Corrupted);
        let db = &turn.db;
        let key = head_key(db);
        let object = self.head_object(&key).await.map_err(read_error).map_err(crate::log_error)?
            .ok_or_else(crate::no_head)?;
        let bytes = object.bytes();
        let (pending, base, predecessor_epoch) = Self::exposure_base(bytes, db)?;
        let (working, writer, cut, raw, last_seal) = decode(pending.working).ok_or_else(corrupt)?;
        self.require_exposure(&pending, &base, &working, turn, retry, expected)?;
        let epoch = Self::exposure_epoch(&base, &working, predecessor_epoch, writer, last_seal, cut, evidence, rewind, db)?;
        let published = self.exposure_bytes(&pending, db, epoch, cut, raw, last_seal, rewind)?;
        self.protect_restore(db, &pending, base.version, &working).await.map_err(read_error).map_err(crate::log_error)?;
        self.write_head(&object, published).await.map_err(read_error).map_err(crate::log_error)?;
        // Exposure closes private readback. The next public seal
        // may already have prepared over this version, so keep it.
        self.retire_seal_preparations(db, last_seal).await;
        Ok(())
    }

    fn exposure_base<'a>(bytes: &'a [u8], db: &LogRef) -> rtdb_value::error::Result<(PendingRestore<'a>, HeadRecord, u64)> {
        let corrupt = || crate::log_error(Refusal::Corrupted);
        if !restore::marked(bytes) { return Err(crate::log_error(Refusal::Busy)); }
        let pending = restore::decode(bytes).ok_or_else(corrupt)?;
        let (base, predecessor_epoch) = pending.base(db).ok_or_else(corrupt)?;
        Ok((pending, base, predecessor_epoch))
    }

    fn require_exposure(
        &self, pending: &PendingRestore<'_>, base: &HeadRecord, working: &HeadRecord,
        turn: &RestoreTurn, retry: [u8; 32], expected: &Versioned<Head>,
    ) -> rtdb_value::error::Result<()> {
        let busy = || crate::log_error(Refusal::Busy);
        let db = &turn.db;
        for head in [base, working] { written_under(head, Some(self.replication)).map_err(crate::log_error)?; }
        if !restore::owns(Some(pending), Some(&turn.input), working.log_ref == *db)
            || !restore::selected_image(
                pending.retry, retry, working.version.0, expected.version.0,
                working.log_ref.owner == expected.owner, working.head == expected.value, working.annex == expected.annex,
            )
        {
            return Err(busy());
        }
        Ok(())
    }

    fn exposure_epoch(
        base: &HeadRecord, working: &HeadRecord, predecessor_epoch: u64, writer: u64, last_seal: HeadVersion,
        cut: RecordedCut, evidence: RecordedCut, rewind: Option<&LastRestoreEvidence>, db: &LogRef,
    ) -> rtdb_value::error::Result<u64> {
        let busy = || crate::log_error(Refusal::Busy);
        let corrupt = || crate::log_error(Refusal::Corrupted);
        let (Head::Sealed { cut: before, .. }, Head::Sealed { cut: after, .. }) = (&base.head, &working.head) else { return Err(busy()); };
        let masks = (masked_through(&base.annex).map_err(crate::log_error)?, masked_through(&working.annex).map_err(crate::log_error)?);
        if cut != evidence { return Err(corrupt()); }
        let batch = if let Some(marker) = rewind {
            if !scoped_head_w32_step::rewind_cut(
                marker.sealed.genesis.log_ref == *db,
                cut == RecordedCut::parked(marker.cap_time_micros(), marker.frame.opening.header.digest()),
            ) {
                return Err(corrupt());
            }
            let seal = marker.sealed.seal.as_ref().ok_or_else(corrupt)?;
            Some((marker.marker_position().0, marker.sealed.genesis.base.0, seal))
        } else {
            None
        };
        let epoch = restore::serving_epoch(
            parked(base.version, before, masks.0), parked(working.version, after, masks.1), predecessor_epoch, writer,
            last_seal.0, batch,
        ).ok_or_else(corrupt)?;
        Ok(epoch)
    }

    fn exposure_bytes(
        &self, pending: &PendingRestore<'_>, db: &LogRef, epoch: u64, cut: RecordedCut, raw: &[u8], last_seal: HeadVersion,
        rewind: Option<&LastRestoreEvidence>,
    ) -> rtdb_value::error::Result<Bytes> {
        let corrupt = || crate::log_error(Refusal::Corrupted);
        let prior = split_birth(pending.working).ok_or_else(corrupt)?.0;
        let chain;
        let birth = if let Some(marker) = rewind {
            let existing = decode_restores(db, prior.restores, self.facts, self.replication)?;
            chain = encode_restores(existing, db, marker, self.facts, self.replication)?;
            BirthEvidence { restores: chain.as_deref().unwrap_or(prior.restores), ..prior }
        } else {
            prior
        };
        let published = encode_with_birth(epoch, cut, raw, birth, last_seal)
            .map_err(read_error).map_err(crate::log_error)?;
        Ok(published)
    }

    /// Publishes an awake restore's evidence into the head register's monotone restore chain.
    pub async fn publish_last_restore(&self, db: &DbRef, last_restore: &LastRestoreEvidence) -> rtdb_value::error::Result<()> {
        let db = &log_ref(db);
        let key = head_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let object = self.head_object(&key).await.map_err(read_error).map_err(crate::log_error)?.ok_or_else(crate::no_head)?;
            let bytes = object.bytes();
            if restore::marked(bytes) {
                return Err(crate::log_error(Refusal::Busy));
            }
            match self.write_last_restore(db, &object, last_restore).await {
                Ok(()) => return Ok(()),
                Err(RestoreWrite::Lost) => continue,
                Err(RestoreWrite::Failed(error)) => return Err(error),
            }
        }
        Err(crate::log_error(Refusal::Busy))
    }

    /// Writes `last_restore` over the head `object`, unless that head already shows it or a later one.
    async fn write_last_restore(
        &self, db: &LogRef, object: &HeadObject, last_restore: &LastRestoreEvidence,
    ) -> Result<(), RestoreWrite> {
        let bytes = object.bytes();
        let (prior, ..) = split_birth(bytes).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
        let (head, epoch, cut, raw, last_seal) = decode(bytes).ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
        if head.log_ref != *db { return Err(crate::log_error(Refusal::Corrupted).into()); }
        let existing = decode_restores(db, prior.restores, self.facts, self.replication)?;
        let shown = existing.as_ref().map(|head| head.last.marker_position().0);
        if head_step::restored_past(shown, last_restore.marker_position().0) {
            return Ok(());
        }
        let Some(next_restores) = encode_restores(existing, db, last_restore, self.facts, self.replication)? else {
            return Ok(());
        };
        let next = encode_with_birth(epoch, cut, raw, BirthEvidence { restores: &next_restores, ..prior }, last_seal)
            .map_err(read_error).map_err(crate::log_error)?;
        match self.write_head(object, next).await {
            Ok(_) => Ok(()),
            Err(RegisterError::Lost) => Err(RestoreWrite::Lost),
            Err(error) => Err(RestoreWrite::Failed(crate::log_error(read_error(error)))),
        }
    }
}

/// The Logkeeper head, writer installation epoch and cut evidence share a conditional put.
pub(crate) fn decode(bytes: &[u8]) -> Option<(HeadRecord, u64, RecordedCut, &[u8], HeadVersion)> {
    let (_, epoch, bytes) = split_birth(bytes)?;
    let (last_seal, record) = bytes.split_first_chunk::<8>()?;
    let last_seal = HeadVersion(u64::from_be_bytes(*last_seal));
    let (cut, record) = cut::split(record)?;
    let head = HeadRecord::decode(record)?;
    let valid = head_step::coherent(head_step::Stored {
        epoch, last_seal: last_seal.0, version: head.version.0, recorded: head.head.recorded().0,
        pending: cut.pending.map(|(position, _)| position.0), bare: cut == RecordedCut::default(),
    });
    valid.then_some((head, epoch, cut, record, last_seal))
}

/// The segments that a stored register object has open: of its public head, and of its private working head.
fn open_segments(bytes: &[u8]) -> Result<(Option<u128>, Option<u128>), RegisterError> {
    let open = |base| -> Result<Option<u128>, RegisterError> {
        let (selected, _) = restore::select(bytes, base).ok_or_else(malformed)?;
        let (head, ..) = decode(selected).ok_or_else(malformed)?;
        Ok(match &head.head {
            Head::Open { genesis, .. } => Some(genesis.id().0),
            _ => None,
        })
    };
    let public = open(true)?;
    Ok((public, if restore::marked(bytes) { open(false)? } else { public }))
}

fn visible<'a>(bytes: &'a [u8], view: HeadView<'_>) -> Result<(HeadRecord, u64, RecordedCut, &'a [u8], HeadVersion), RegisterError> {
    if let HeadView::Current(Some(turn)) = view
        && turn.ends() && restore::marked(bytes) && !restore::ends(bytes, &turn.input)
    {
        return Err(RegisterError::Busy);
    }
    let (selected, private) = restore::select(bytes, view.base_of().is_some()).ok_or_else(malformed)?;
    let observed = decode(selected).ok_or_else(malformed)?;
    let head = &observed.0;
    if let Some(db) = view.base_of() {
        if private.is_some()
            && !restore::basis(head.log_ref == *db, matches!(head.head, Head::Sealed { .. }), observed.1, head.version.0)
        {
            return Err(malformed());
        }
    } else if let HeadView::Current(turn) = view
        && !restore::owns(private.as_ref(), turn.map(|t| t.input.as_ref()), turn.is_none_or(|t| t.db == head.log_ref))
    {
        return Err(RegisterError::Busy);
    }
    Ok(observed)
}

fn members_policy_fit(members: Option<&[logkeeper_contract::Member]>, runs: Replication) -> (crate::head_step::PolicyFit, Option<Replication>) {
    match members.map(|members| runs.fit(members)) {
        None => (crate::head_step::PolicyFit::None, None),
        Some(MembersFit::Here) => (crate::head_step::PolicyFit::Here, None),
        Some(MembersFit::Under(other)) => (crate::head_step::PolicyFit::Other, Some(other)),
        Some(MembersFit::Nowhere) => (crate::head_step::PolicyFit::Nowhere, None),
    }
}

fn written_policy(record: &HeadRecord, runs: Replication) -> Option<Replication> {
    let last = match &record.head {
        Head::Open { genesis, .. } => Some(genesis.members.as_slice()),
        Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. } => Some(last.members.as_slice()),
        _ => None,
    };
    let parked = record.head.checkpoint().map(|checkpoint| checkpoint.genesis().members.as_slice());
    let (last_fit, last_other) = members_policy_fit(last, runs);
    let (parked_fit, parked_other) = members_policy_fit(parked, runs);
    match crate::head_step::combine_policy_fits(last_fit, parked_fit) {
        crate::head_step::CombinedFit::Conflict => None,
        crate::head_step::CombinedFit::Other => last_other.or(parked_other),
        crate::head_step::CombinedFit::Here => Some(runs),
    }
}

/// The move that `control` names.
fn move_of(control: ControlBasis) -> Option<u128> {
    match control {
        ControlBasis::Moving(id) => Some(id),
        ControlBasis::Unfenced | ControlBasis::Resuming => None,
    }
}

/// The replication policy that wrote `record`, which is `here` for a reader that runs one.
fn written_under(record: &HeadRecord, here: Option<Replication>) -> ReadResult<Replication> {
    let runs = match here {
        Some(runs) => runs,
        None => Replication::Standard,
    };
    let written = written_policy(record, runs);
    let other = scoped_head_w32_step::written_elsewhere(here.is_some(), written.map(|written| written == runs));
    match (head_step::readable(written.is_some(), record.head.stands(&record.log_ref), other), written) {
        (head_step::Readable::Yes, Some(written)) => Ok(written),
        (head_step::Readable::Contradicts, _) => Err(Refusal::DamagedHead { log: record.log_ref.log }),
        (head_step::Readable::Elsewhere, Some(written)) => Err(Refusal::OtherReplication { written, here: runs }),
        (head_step::Readable::Unwritten, _) | (_, None) => Err(Refusal::Corrupted),
    }
}

/// `masking` is the mark of the annex that this cut stands under.
fn parked(version: HeadVersion, cut: &SealedCut, masking: Lsn) -> restore::Parked {
    restore::Parked { version: version.0, through: cut.through.0, masking: masking.0, chain: cut.chain }
}

/// The refusal of every read at a head key that a retirement holds. The receipt has to be of the log that the key names.
fn retired_unborn(key: &str, receipt: &UnbornFenceReceipt) -> RegisterError {
    if key != head_key(&log_ref(&receipt.child)) { return malformed(); }
    RegisterError::Refused { code: crate::errors::RETIRED_UNBORN.name.to_owned(), detail: receipt.child.db.to_string() }
}

/// Both the read before fencing and the conditional write enforce the
/// same private transition. The latter also sees the resulting segment
/// or parked image after Logkeeper has determined the actual end.
fn private_seal<'a>(
    prior: &'a [u8], current: &HeadRecord, epoch: u64, envelope: &SealEnvelope, proposed: Option<&HeadRecord>,
) -> Result<(PendingRestore<'a>, HeadRecord, u64), RegisterError> {
    let pending = restore::decode(prior).ok_or(RegisterError::Busy)?;
    let (base, _) = pending.base(&current.log_ref).ok_or_else(malformed)?;
    let Head::Sealed { cut, .. } = &base.head else { return Err(malformed()); };
    let mask = |annex: &Bytes| masked_through(annex).map_err(|_| malformed());
    let original = parked(base.version, cut, mask(&base.annex)?);
    let hot = match &current.head {
        Head::Sealed { .. } => None,
        Head::Open { genesis, .. } => Some((genesis.base.0, mask(&current.annex)?.0)),
        Head::Ended { .. } => return Err(RegisterError::Busy),
    };
    let park = match envelope.next() {
        Next::Open { checkpoint: None, last_allowed: None } => None,
        Next::Park { cut } => {
            let installed = match envelope.annex() {
                SealAnnex::Set(annex) => annex,
                SealAnnex::Keep => &current.annex,
            };
            Some((cut.through.0, mask(installed)?.0))
        }
        _ => return Err(RegisterError::Busy),
    };
    let writer = restore::staging_epoch(&pending, original, current.version.0, epoch, hot, park)
        .ok_or(RegisterError::Busy)?;
    if !restore::seal_room(prior, park) { return Err(revision_exhausted()); }
    if let Some(next) = proposed { check_installed(next, current, envelope, original, park)?; }
    Ok((pending, base, writer))
}

fn keeps_owner(next: &HeadRecord, current: &HeadRecord) -> Result<(), RegisterError> {
    if next.log_ref != current.log_ref || next.feed_key != current.feed_key { return Err(malformed()); }
    Ok(())
}

/// Whether `next` holds just what the seal of a private restore puts over the parked base. `masking` is the mark of its annex.
fn is_installed(
    next: &HeadRecord, current: &HeadRecord, envelope: &SealEnvelope, original: restore::Parked, park: Option<(u64, u64)>,
    masking: Lsn,
) -> bool {
    match (&next.head, envelope.next()) {
        (Head::Open { genesis, .. }, Next::Open { .. }) => {
            genesis.log_ref == current.log_ref && genesis.feed_key == current.feed_key
                && restore::installed(original, park, true, genesis.base.0, masking.0)
        }
        (Head::Sealed { cut, .. }, Next::Park { cut: asked }) =>
            cut == asked && restore::installed(original, park, false, cut.through.0, masking.0),
        _ => false,
    }
}

fn check_installed(
    next: &HeadRecord, current: &HeadRecord, envelope: &SealEnvelope, original: restore::Parked, park: Option<(u64, u64)>,
) -> Result<(), RegisterError> {
    keeps_owner(next, current)?;
    let masking = masked_through(&next.annex).map_err(|_| malformed())?;
    let installed = is_installed(next, current, envelope, original, park, masking);
    if !installed { return Err(RegisterError::Busy); }
    Ok(())
}

/// The settled head in the stored register `bytes`, and nothing for an unfinished birth or a pending restore.
pub fn decode_head_record(bytes: &[u8]) -> Option<HeadRecord> {
    decode(bytes).map(|(record, _, _, _, _)| record)
}

/// The public head in the stored register `bytes`, as [`ScopedHeadRegisters`] reads them. An unfinished birth shows its initial
/// head, and a pending restore the parked head it hides.
pub fn decode_public_head(bytes: &[u8]) -> Option<HeadRecord> {
    let (public, _) = restore::select(birth_gate::logical(bytes)?, true)?;
    decode(public).map(|(record, ..)| record)
}

/// The birth in the stored head `bytes` of `db`, as its first writer signed it. `None` before that writer did. Under a restore it
/// is the birth of the parked head.
pub fn decode_head_birth(db: &DbRef, bytes: &[u8], replication: Replication) -> ReadResult<Option<SealedBirth>> {
    let stored = birth_gate::logical(bytes).ok_or(Refusal::Corrupted)?;
    let (births, _) = restore::select(stored, true).ok_or(Refusal::Corrupted)?;
    let (birth, ..) = split_birth(births).ok_or(Refusal::Corrupted)?;
    decode_birth(&log_ref(db), birth.birth, replication)
}

/// As [`decode_head_birth`], for a reader that runs no replication policy: under the one that wrote the birth.
pub fn decode_written_birth(db: &DbRef, bytes: &[u8]) -> ReadResult<Option<SealedBirth>> {
    match decode_head_birth(db, bytes, Replication::Standard) {
        Err(Refusal::JudgeRefused { code, .. }) if code == rtdb_frame_evidence::errors::REPLICATION_DIFFERS.name =>
            decode_head_birth(db, bytes, Replication::Standard.other()),
        read => read,
    }
}

impl BirthEvidence<'_> {
    fn after_seal(self, head: &Head, epoch: u64) -> Self {
        let opened = match head {
            Head::Open { genesis, .. } => Some(genesis.predecessor.digest()),
            Head::Sealed { .. } | Head::Ended { .. } => None,
        };
        Self { epoch_predecessor: head_step::held_predecessor(opened, epoch), ..self }
    }
}

fn decode_birth(db: &LogRef, bytes: &[u8], replication: Replication) -> ReadResult<Option<SealedBirth>> {
    if bytes.is_empty() { return Ok(None); }
    let birth = SealedBirth::decode_with_replication(bytes, replication).map_err(crate::refusal::unread_evidence)?;
    if !birth.witness.genesis.log_ref.same_log(db) { return Err(Refusal::Corrupted); }
    Ok(Some(birth))
}

fn decode_restores(db: &LogRef, bytes: &[u8], facts: &dyn FrameFacts, replication: Replication) -> rtdb_value::error::Result<Option<RestoreHeadEvidence>> {
    let corrupted = || crate::log_error(Refusal::Corrupted);
    if bytes.is_empty() { return Ok(None); }
    let (sealed_bytes, count, rest) = marks::unpack(bytes).ok_or_else(corrupted)?;
    let last = SealedRestore::decode_with_replication(sealed_bytes, facts, replication).map_err(restore_read_error)?;
    if !last.sealed.genesis.log_ref.same_log(db) { return Err(corrupted()); };
    let previous = last.previous_marker().map_or(0, |marker| marker.0);
    let prior = marks::read(rest, count, previous, last.cap_position().0).ok_or_else(corrupted)?;
    Ok(Some(RestoreHeadEvidence { last, prior }))
}

fn restore_read_error(error: rtdb_value::error::Anomaly) -> rtdb_value::error::Anomaly {
    if crate::refusal::read_elsewhere(&error) { error } else { crate::log_error(Refusal::Corrupted) }
}

/// The caller has already reopened the held chain in this database.
/// An exact retry keeps its bytes. A new marker must also survive the
/// configured replication check before it can enter the scoped object.
fn encode_restores(
    existing: Option<RestoreHeadEvidence>, db: &LogRef, next: &LastRestoreEvidence, facts: &dyn FrameFacts, replication: Replication,
) -> rtdb_value::error::Result<Option<Vec<u8>>> {
    if existing.as_ref().is_some_and(|head| head.last == *next) { return Ok(None); }
    let sealed_bytes = next.encode_for(db, facts).map_err(restore_read_error)?;
    let named = next.previous_marker().map(|marker| marker.0);
    let link = next.opening.fields.link();
    let held = existing.map(|head| (head.prior, head.last.opening.fields.link(), head.last.marker_position().0));
    let prior = marks::advance(held, named, link, next.marker_position().0)
        .ok_or_else(|| crate::log_error(Refusal::Corrupted))?;
    let reopened = SealedRestore::decode_with_replication(&sealed_bytes, facts, replication).map_err(restore_read_error)?;
    if &reopened != next { return Err(crate::log_error(Refusal::Corrupted)); }
    marks::pack(&sealed_bytes, &prior, named.unwrap_or(0), link.cap.0)
        .map(Some).ok_or_else(|| crate::log_error(Refusal::Corrupted))
}

#[cfg(test)]
fn encode(epoch: u64, cut: RecordedCut, record: &[u8]) -> Bytes {
    encode_with_birth(epoch, cut, record, BirthEvidence::default(), HeadRecord::decode(record).unwrap().version).unwrap()
}

/// The scoped register bytes of `record` with its evidence. Evidence longer than its `u32` length field admits is
/// refused rather than truncated into bytes that would not decode back to it.
fn encode_with_birth(
    epoch: u64, cut: RecordedCut, record: &[u8], birth: BirthEvidence<'_>, last_seal: HeadVersion,
) -> Result<Bytes, RegisterError> {
    let mut bytes = evidence::header([0; HEADER_SIZE], epoch, birth)
        .ok_or_else(|| if epoch == 0 { malformed() } else { evidence_too_large() })?;
    bytes.extend_from_slice(&last_seal.0.to_be_bytes());
    cut::append(&mut bytes, cut);
    bytes.extend_from_slice(record);
    Ok(bytes.into())
}

fn evidence_too_large() -> RegisterError {
    RegisterError::Refused {
        code: crate::errors::REFUSED_INCORRECT.name.to_owned(),
        detail: "Head evidence exceeds the u32 length it is written with".into(),
    }
}

impl ScopedHeadRegisters {
    /// A birth may carry inherited deadline roots and an immutable Standing.
    /// No later lifecycle action or collection claim can enter at version one.
    fn check_birth_annex(next: &HeadRecord) -> Result<(), RegisterError> {
        let annex = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
        let control = annex.selected_control(ControlKind::Standing).cloned();
        let allowed = HeadAnnex { row_deadlines: annex.row_deadlines, control, ..HeadAnnex::default() };
        if allowed == annex { Ok(()) } else { Err(malformed()) }
    }

    fn cut_next_kind(next: &HeadRecord) -> ReadResult<cut_walk::Next> {
        Ok(match &next.head {
            Head::Open { .. } => cut_walk::Next::Hot,
            Head::Sealed { .. } => cut_walk::Next::Cold,
            Head::Ended { .. } if splits(&Versioned::from(next.clone()))? => cut_walk::Next::Split,
            Head::Ended { .. } => cut_walk::Next::Ended,
        })
    }

    fn cut_prior_info(current: &HeadRecord, cut: RecordedCut) -> cut_walk::Prior {
        let opaque = cut.frame_digest.is_none() && matches!(&current.head, Head::Open { genesis, .. }
            if matches!(&genesis.predecessor, Predecessor::Segment { base, end, .. } if base <= end)
                || log_address::database(&current.log_ref).is_ok_and(|db| {
                    db == crate::served::node_served_log(db.cell.clone(), db.pool.clone(), genesis.writer_node)
                }));
        cut_walk::Prior { at: current.head.recorded().0, opaque }
    }

    async fn cut_from_hot(
        &self, log: &Weak<Log>, genesis: &logkeeper_contract::SegmentGenesis, current: &HeadRecord, at: Lsn, cut: RecordedCut,
    ) -> rtdb_value::error::Result<RecordedCut> {
        let malformed = || crate::log_error(Refusal::Corrupted);
        let log = log.upgrade().ok_or_else(malformed)?;
        let segment = current.head.segment().ok_or_else(malformed)?;
        let Predecessor::Segment { id, end, chain, fence, .. } = &genesis.predecessor else { return Err(malformed()); };
        if !scoped_head_w32_step::closes_segment(*id == segment.id, end.0, at.0) { return Err(malformed()); }
        let prefix = log.fenced_prefix(&segment, at, *chain, fence).map_err(crate::log_error)?;
        recovered_cut(&prefix, &segment, at, cut, self.facts, self.replication).await
    }

    async fn cut_from_split(
        &self, log: &Weak<Log>, checkpoint: &logkeeper_contract::Checkpoint, chain: Digest32,
        current: &HeadRecord, at: Lsn, cut: RecordedCut,
    ) -> rtdb_value::error::Result<RecordedCut> {
        let malformed = || crate::log_error(Refusal::Corrupted);
        let log = log.upgrade().ok_or_else(malformed)?;
        let segment = current.head.segment().ok_or_else(malformed)?;
        let CheckpointEvidence::Sealed { genesis, fence_certificate, .. } = &checkpoint.evidence else { return Err(malformed()); };
        if !scoped_head_w32_step::certifies_cut(
            *genesis == segment.genesis.header(), checkpoint.through.0, at.0, checkpoint.chain == chain,
        ) {
            return Err(malformed());
        }
        let prefix = log.fenced_prefix(&segment, at, chain, fence_certificate).map_err(crate::log_error)?;
        recovered_cut(&prefix, &segment, at, cut, self.facts, self.replication).await
    }

    async fn cut_from_frames(
        &self, log: &Weak<Log>, next: &HeadRecord, at: Lsn,
        before: Option<&(HeadRecord, u64, RecordedCut, HeadVersion)>,
    ) -> rtdb_value::error::Result<RecordedCut> {
        let malformed = || crate::log_error(Refusal::Corrupted);
        match (&next.head, before) {
            (Head::Open { genesis, .. }, Some((current, _, cut, _))) => self.cut_from_hot(log, genesis, current, at, *cut).await,
            (Head::Ended { cause: EndCause::Closed { proof: DurablePoint::Checkpoint(checkpoint), .. }, cut: ended }, Some((current, _, cut, _)))
                if ended.opaque_root_digest == logkeeper_contract::NO_ROOT =>
                self.cut_from_split(log, checkpoint, ended.chain, current, at, *cut).await,
            _ => Err(malformed()),
        }
    }

    async fn cut(
        &self, source: CutSource<'_>, next: &HeadRecord, before: Option<&(HeadRecord, u64, RecordedCut, HeadVersion)>,
    ) -> rtdb_value::error::Result<RecordedCut> {
        let malformed = || crate::log_error(Refusal::Corrupted);
        let at = next.head.recorded();
        let kind = Self::cut_next_kind(next).map_err(crate::log_error)?;
        let prior = before.map(|(current, _, cut, _)| Self::cut_prior_info(current, *cut));
        let (own, framed) = (matches!(source, CutSource::Own { .. }), matches!(source, CutSource::Frames { .. }));
        match (cut_walk::cut_from(own, framed, kind, at.0, prior), before) {
            (cut_walk::From::Nothing, _) => return Ok(RecordedCut::default()),
            (cut_walk::From::Held, Some((_, _, cut, _))) => return Ok(*cut),
            (cut_walk::From::Opaque, _) =>
                return Err(Anomaly::from_code(crate::errors::RECORD_OPENING, "Missing fenced predecessor opening")),
            // A birth stands at position zero, and a park brings its own cut, so no image is ever read for one.
            (cut_walk::From::Held | cut_walk::From::Image | cut_walk::From::Unfounded, _) => return Err(malformed()),
            (cut_walk::From::Segment, _) => {}
        }
        let CutSource::Frames { log } = source else { return Err(malformed()); };
        self.cut_from_frames(log, next, at, before).await
    }
}

fn unreadable(error: Refusal) -> RegisterError {
    match error {
        Refusal::Busy => RegisterError::Busy,
        Refusal::StorageDenied { operation, object } => RegisterError::Denied { operation, object },
        Refusal::JudgeRefused { code, detail } => RegisterError::Refused { code, detail },
        other => RegisterError::Failed(format!("Cannot record the fenced head cut: {other:?}")),
    }
}

fn cut_refusal(error: Anomaly) -> RegisterError {
    if let Some(denied) = crate::register_denial(&error, logkeeper_contract::ObjectOperation::Get) {
        return denied;
    }
    let detail = error.message.unwrap_or_default();
    if crate::refusal::CUT_JUDGE_CODES.contains(&error.code) {
        RegisterError::Refused { code: crate::refusal::judge_code(&error.code).to_owned(), detail }
    } else if error.code == crate::errors::REFUSED_BUSY {
        RegisterError::Busy
    } else {
        RegisterError::Failed(detail)
    }
}

/// Logkeeper's certified walk advances each keeper's suffix walk by at most this many seal pages per attempt.
const CERTIFICATION_PAGES_PER_ATTEMPT: u64 = 4;

/// The most attempts one certified opening needs: every Busy attempt advances a suffix walk by its pages, and no
/// segment holds more than `MAX_SEGMENT_RECORDS` records.
const MAX_CERTIFICATION_ATTEMPTS: u64 = logkeeper_contract::MAX_SEGMENT_RECORDS
    .div_ceil(CERTIFICATION_PAGES_PER_ATTEMPT * logkeeper_contract::MAX_APPEND_RECORDS as u64) + 1;

/// A Busy certificate step retains its progress in the borrowed prefix, so it is retried at once, never paused: a walk
/// that stops advancing answers another refusal. The retry is bounded by the longest walk any segment admits, and
/// dropping the future cancels it between attempts.
pub(crate) async fn resume_certification<T, F>(mut step: impl FnMut() -> F) -> Result<T, Refusal>
where
    F: std::future::Future<Output = Result<T, Refusal>> + Send,
{
    for _ in 1..MAX_CERTIFICATION_ATTEMPTS {
        match step().await {
            Err(Refusal::Busy) => tokio::task::yield_now().await,
            result => return result,
        }
    }
    step().await
}

fn fenced_page(opened: Lsn, rows: usize, from: u64, through: Lsn) -> Option<FencedPage> {
    cut_walk::fenced_page(opened.0, u64::try_from(rows).ok()?, from, through.0)
}

fn record_of(time: FenceTime) -> cut_walk::Record {
    match time {
        FenceTime::Skip => cut_walk::Record::Skip,
        FenceTime::Batch(time) => cut_walk::Record::Batch(time),
        FenceTime::Pending(time) => cut_walk::Record::Pending(time),
        FenceTime::Terminal { original } => cut_walk::Record::Terminal(original.0),
    }
}

fn bad_opening() -> Anomaly {
    Anomaly::from_code(crate::errors::RECORD_OPENING, "Invalid record in the fenced head cut")
}

/// The records of the fenced segment from `from` through `through`, or the last of them alone where the keepers gave fewer.
async fn certified_page(prefix: &FencedPrefix<'_>, from: u64, through: Lsn) -> rtdb_value::error::Result<AcceptedPage> {
    let rows = scoped_head_w30_step::page_rows(from, through.0) as usize;
    let page = resume_certification(move || prefix.read(Lsn(from), rows)).await.map_err(crate::log_error)?;
    match fenced_page(page.from, page.records.len(), from, through).ok_or_else(bad_opening)? {
        FencedPage::Complete => Ok(page),
        FencedPage::Short => {
            let tail = resume_certification(move || prefix.read(through, 1)).await.map_err(crate::log_error)?;
            if fenced_page(tail.from, tail.records.len(), through.0, through) != Some(FencedPage::Complete) { return Err(bad_opening()); }
            Ok(tail)
        }
    }
}

/// Goes down one page of the fenced segment into `cut`, and tells whether the walk ends there.
#[allow(clippy::too_many_arguments, reason = "The walk owns the cut and lends each page the evidence it is judged by.")]
async fn cut_in_page(
    prefix: &FencedPrefix<'_>, segment: &SegmentRef, page: AcceptedPage, at: Lsn, carried: Option<(u64, i64)>,
    facts: &dyn FrameFacts, replication: Replication, cut: &mut RecordedCut,
) -> rtdb_value::error::Result<bool> {
    for &(lsn, _) in page.records.iter().rev() {
        let verified = verify_opening(segment, &page, lsn, replication)?;
        if lsn == at { cut.frame_digest = Some(verified.opening().header.digest()); }
        let time = match cut_walk::read(record_of(facts.fence_time(&verified)?), segment.genesis.base.0, carried) {
            cut_walk::Reads::On => continue,
            cut_walk::Reads::Waits(time) => {
                cut.pending = Some((lsn, time));
                continue;
            }
            cut_walk::Reads::Timed(time) => time,
            cut_walk::Reads::Original(original) => original_time(prefix, segment, Lsn(original), facts, replication).await?,
            cut_walk::Reads::Unproven => return Err(bad_opening()),
        };
        cut.time_micros = Some(time);
        return Ok(true);
    }
    Ok(false)
}

/// The time of the record that a terminal one names as its original.
async fn original_time(
    prefix: &FencedPrefix<'_>, segment: &SegmentRef, original: Lsn, facts: &dyn FrameFacts, replication: Replication,
) -> rtdb_value::error::Result<i64> {
    let malformed = bad_opening;
    let page = resume_certification(move || prefix.read(original, 1)).await.map_err(crate::log_error)?;
    let verified = verify_opening(segment, &page, original, replication)?;
    let FenceTime::Pending(time) = facts.fence_time(&verified)? else { return Err(malformed()); };
    Ok(time)
}

async fn recovered_cut(
    prefix: &FencedPrefix<'_>, segment: &SegmentRef, at: Lsn, previous: RecordedCut, facts: &dyn FrameFacts,
    replication: Replication,
) -> rtdb_value::error::Result<RecordedCut> {
    const PAGE: u64 = 32;
    if !scoped_head_w30_step::lies_in_segment(segment.genesis.base.0, at.0) { return Err(bad_opening()); }
    let carried = previous.pending.map(|(position, time)| (position.0, time));
    let mut cut = RecordedCut { time_micros: previous.time_micros, ..RecordedCut::default() };
    let mut down = cut_walk::Down::begin(segment.genesis.base.0, at.0);
    while let Some((from, through)) = down.asks(PAGE) {
        let page = certified_page(prefix, from, Lsn(through)).await?;
        let first = page.from.0;
        if cut_in_page(prefix, segment, page, at, carried, facts, replication, &mut cut).await? { return Ok(cut); }
        down.went(first);
    }
    cut.pending = scoped_head_w30_step::standing_pending(cut.pending, previous.pending);
    Ok(cut)
}

fn revision_exhausted() -> RegisterError {
    RegisterError::Refused {
        code: crate::errors::LOG_EXHAUSTED.name.to_owned(),
        detail: "The scoped head has too few revisions left to complete this operation".into(),
    }
}

fn malformed() -> RegisterError { RegisterError::Failed("Invalid RTDB head register".into()) }

/// A definite refusal of the judge, made before any write. Logkeeper does not read the head back for it.
fn judge_refusal(detail: &str) -> RegisterError {
    RegisterError::Refused { code: crate::errors::REFUSED_CONFLICT.name.to_owned(), detail: detail.to_owned() }
}

fn selected_move(head: &HeadRecord) -> Result<Control, RegisterError> {
    HeadAnnex::decode(&head.annex).ok_or_else(malformed)?.selected_control(ControlKind::Move).cloned()
        .ok_or_else(|| judge_refusal("The head selects no Move"))
}

/// A Move adopts a parked head under the control that this head selects. Logkeeper closes a Open head before its write, which
/// fences the live writer for good, so the seal is judged when it reads the head. Logkeeper itself answers for a head at
/// another version and for one that ended.
fn admit_move(head: &HeadRecord, envelope: &SealEnvelope, input: Option<&RegisterInput>) -> Result<(), RegisterError> {
    use scoped_head_w32_step::{MoveCheck, Posture, move_check};

    let posture = match &head.head {
        Head::Ended { .. } => Posture::Ended,
        Head::Open { .. } => Posture::Open,
        Head::Sealed { .. } => Posture::Sealed,
    };
    match move_check(matches!(envelope.next(), Next::Move { .. }), head.version.0, envelope.expected().0, posture) {
        MoveCheck::Defer => Ok(()),
        MoveCheck::LiveWriter => Err(judge_refusal("A Move cannot adopt a head with a live writer")),
        MoveCheck::Selected => {
            let selected = selected_move(head)?;
            if input.is_some_and(|input| input.consumes(&selected)) { return Ok(()); }
            Err(judge_refusal("The Move seal does not name the selected Move"))
        }
    }
}

/// RTDB's head register: the judge over the plain object store it was built on. It is the head authority a [`Log`]
/// reads and seals through; it is never itself a plain object store, so no caller reaches the head bytes past it.
impl logkeeper::HeadRegister for ScopedHeadRegisters {
    fn reserve_genesis<'a>(
        &'a self, genesis: &'a logkeeper_contract::SegmentGenesis, tag: &'a Tag, envelope: &'a SealEnvelope,
    ) -> BoxFuture<'a, Result<(), RegisterError>> {
        Box::pin(self.reserve_installation(genesis, tag, envelope))
    }

    fn withdraw_genesis<'a>(
        &'a self, genesis: &'a logkeeper_contract::SegmentGenesis, envelope: &'a SealEnvelope,
    ) -> BoxFuture<'a, Result<(), RegisterError>> {
        Box::pin(self.withdraw_installation(genesis, envelope))
    }

    fn get_public<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        // A task-local seal observation never answers a retirement check.
        Box::pin(self.read_head_slot(key, None, None))
    }

    fn excluded_genesis<'a>(
        &'a self, db: &'a LogRef, segment: SegmentId, expected: HeadVersion,
    ) -> BoxFuture<'a, Result<bool, RegisterError>> {
        Box::pin(self.excluded(db, segment, expected))
    }

    fn abandoned_genesis<'a>(
        &'a self, db: &'a LogRef, segment: SegmentId, expected: HeadVersion,
    ) -> BoxFuture<'a, Result<bool, RegisterError>> {
        Box::pin(self.withdrawn(db, segment, expected))
    }

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            if let Some(head) = self.seal_read_head(key) {
                return Ok(Some(head));
            }
            self.read_head_slot(key, None, None).await
        })
    }

    fn get_directory<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move { self.store.get(&self.directory_key(scope)?).await })
    }

    fn put_directory<'a>(
        &'a self, scope: &'a logkeeper_contract::ScopeId, bytes: Bytes, condition: Condition,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            if logkeeper::locator::read_directory_position(&bytes).is_none() { return Err(malformed()); }
            self.store.put_if(&self.directory_key(scope)?, bytes, condition).await
        })
    }

    fn get_cursor<'a>(
        &'a self, db: &'a LogRef, kind: MaintenanceCursor,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let key = self.cursor_key(db, kind)?;
            self.store.get(&key).await
        })
    }

    fn put_cursor<'a>(
        &'a self, db: &'a LogRef, kind: MaintenanceCursor, bytes: Bytes, condition: Condition,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let key = self.cursor_key(db, kind)?;
            if kind.decode(&bytes).is_none() { return Err(malformed()); }
            #[cfg(feature = "sim")]
            let last = Self::sim_retirement_last(kind, &bytes);
            let tag = self.store.put_if(&key, bytes, condition).await?;
            #[cfg(feature = "sim")]
            self.maybe_drop_sim_cursor(db, last)?;
            Ok(tag)
        })
    }

    fn get_with_register_input<'a>(
        &'a self, key: &'a str, db: &'a LogRef, input: &'a Bytes,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            if key != head_key(db) { return Err(malformed()); }
            let input = RegisterInput::decode(db, input)?;
            self.read_head_slot(key, input.turn(), None).await
        })
    }

    fn get_for_seal<'a>(
        &'a self, key: &'a str, envelope: &'a SealEnvelope,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            if key != head_key(envelope.log_ref()) { return Err(malformed()); }
            let input = RegisterInput::from_seal(envelope)?;
            self.read_head_slot(key, input.as_ref().and_then(RegisterInput::turn), Some((envelope, input.as_ref()))).await
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        self.put_head(key, bytes, condition, HeadWrite::Direct)
    }

    fn put_for_seal<'a>(
        &'a self, key: &'a str, bytes: Bytes, condition: Condition, envelope: &'a SealEnvelope,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        self.put_head(key, bytes, condition, HeadWrite::Seal(envelope))
    }
}

impl ScopedHeadRegisters {
    /// Puts the tombstone of a child that was never born at the key of its head, create-only. It decides against every birth
    /// there, and nothing ever replaces it.
    pub async fn retire_unborn(&self, order: RetireUnborn) -> WriteResult<RetireUnbornOutcome> {
        let child = order.child.clone();
        self.require_served(&log_ref(&child)).map_err(read_error)?;
        let key = head_key(&log_ref(&child));
        let receipt = order.receipt();
        match self.store.put_if(&key, receipt.bytes().into(), Condition::Absent).await {
            Ok(_) => return Ok(RetireUnbornOutcome::RetiredUnborn(receipt)),
            // The winner is a head, whose birth may be unfinished, or a tombstone.
            Err(RegisterError::Lost) => self.finish_winner(&key).await,
            Err(RegisterError::Ambiguous) => {}
            Err(error) => return Err(read_error(error).into()),
        }
        let unknown = || WriteError::unknown(UnknownCause::Register);
        let Some(read) = self.load_head(&key).await.map_err(|_| unknown())? else { return Err(unknown()) };
        match UnbornFenceReceipt::decode(&read.head) {
            Some(held) if held == receipt => Ok(RetireUnbornOutcome::RetiredUnborn(receipt)),
            Some(_) => Err(Refusal::JudgeRefused {
                code: crate::errors::FORK_DISPOSITION.name.to_owned(),
                detail: format!("Another decision retired database {} before its birth", child.db),
            }.into()),
            None => {
                let head = decode_public_head(&read.head).ok_or(Refusal::Corrupted)?;
                Ok(RetireUnbornOutcome::Occupied(head))
            }
        }
    }

    /// The tombstone at the head key of `db`, if a retirement holds that key.
    pub async fn unborn_receipt(&self, db: &DbRef) -> ReadResult<Option<UnbornFenceReceipt>> {
        let key = head_key(&log_ref(db));
        let Some(read) = self.load_head(&key).await.map_err(read_error)? else { return Ok(None) };
        let Some(receipt) = UnbornFenceReceipt::decode(&read.head) else { return Ok(None) };
        if log_ref(&receipt.child) != log_ref(db) { return Err(Refusal::Corrupted); }
        Ok(Some(receipt))
    }

    fn directory_key(&self, scope: &logkeeper_contract::ScopeId) -> Result<String, RegisterError> {
        if self.source.get().is_some_and(|bound| &bound.served.owner.scope != scope) {
            return Err(malformed());
        }
        Ok(logkeeper::locator::retirement_directory_key(scope))
    }

    fn require_served(&self, db: &LogRef) -> Result<(), RegisterError> {
        if self.source.get().is_some_and(|bound| {
            !scoped_head_w32_step::serves_scope(bound.served.cluster == db.cluster, bound.served.owner.scope == db.owner.scope)
        }) {
            return Err(malformed());
        }
        Ok(())
    }

    fn cursor_key(&self, db: &LogRef, kind: MaintenanceCursor) -> Result<String, RegisterError> {
        self.require_served(db)?;
        Ok(kind.key(db))
    }

    #[cfg(feature = "sim")]
    fn sim_retirement_last(kind: MaintenanceCursor, bytes: &Bytes) -> Option<SegmentId> {
        match kind {
            MaintenanceCursor::Retirement => kind.decode(bytes).and_then(|(lower, _)| lower.0.checked_sub(1)).map(SegmentId),
            MaintenanceCursor::Orphan => None,
        }
    }

    #[cfg(feature = "sim")]
    fn maybe_drop_sim_cursor(&self, db: &LogRef, last: Option<SegmentId>) -> Result<(), RegisterError> {
        if let Some(last) = last
            && let Some((_, _, hit)) = self.lost_cursor.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
                .take_if(|(log, ids, _)| *log == db.log && ids.contains(&last))
        {
            let _ = hit.send(last);
            return Err(RegisterError::Ambiguous);
        }
        Ok(())
    }

    async fn read_head_slot(
        &self, key: &str, turn: Option<&RestoreTurn>, seal: Option<(&SealEnvelope, Option<&RegisterInput>)>,
    ) -> Result<Option<(Bytes, Tag)>, RegisterError> {
        let read = match seal {
            // The seal compares this tag and writes the slots beside the head, so its read finishes an interrupted birth.
            Some(_) => self.finish_head(key).await?,
            None => self.load_head(key).await?.map(|read| (read.head, read.tag)),
        };
        let Some((bytes, tag)) = read else { return Ok(None); };
        // Logkeeper knows no such object. It settles its own birth by this answer and gives the refusal to the caller.
        if let Some(receipt) = UnbornFenceReceipt::decode(&bytes) { return Err(retired_unborn(key, &receipt)); }
        let (head, epoch, _, raw, _) = visible(&bytes, HeadView::Current(turn))?;
        if let Some((envelope, input)) = seal { admit_move(&head, envelope, input)?; }
        // After the comparison loses, Logkeeper must still read the
        // new version to settle the earlier seal without fencing again.
        if let Some((envelope, _)) = seal
            && restore::checks_seal(turn.map(RestoreTurn::ends), head.version.0, envelope.expected().0)
        {
            private_seal(&bytes, &head, epoch, envelope, None)?;
        }
        Ok(Some((Bytes::copy_from_slice(raw), tag)))
    }

    fn put_head<'a>(
        &'a self, key: &'a str, bytes: Bytes, condition: Condition, write: HeadWrite<'a>,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let next = HeadRecord::decode(&bytes).ok_or_else(malformed)?;
            if key != head_key(&next.log_ref) { return Err(malformed()); }
            if condition == Condition::Absent {
                if !annex_step::birth(next.version.0, matches!(&next.head, Head::Sealed { .. }), next.annex.len()) {
                    return Err(malformed());
                }
                Self::check_birth_annex(&next)?;
            }
            let envelope = match write {
                HeadWrite::Direct => None,
                HeadWrite::Seal(envelope) => {
                    if key != head_key(envelope.log_ref()) || !matches!(&condition, Condition::Matches(_)) {
                        return Err(RegisterError::Lost);
                    }
                    Some(envelope)
                }
            };
            let input = envelope.map(RegisterInput::from_seal).transpose()?.flatten();
            let turn = input.as_ref().and_then(RegisterInput::turn);
            let register_input = envelope.and_then(SealEnvelope::register_input);
            let roll = envelope.and_then(SealEnvelope::roll);
            let current = match &condition {
                Condition::Matches(expected) => Some(self.matching_head(key, expected).await?),
                Condition::Absent => None,
            };
            let on_record = KeepersOnRecord::nothing();
            let held = current.as_ref();
            let prior = held.map(|object| object.bytes().as_ref());
            let before = prior.map(|bytes| {
                let (head, epoch, cut, _, last_seal) = visible(bytes, HeadView::Current(turn))?;
                if !head.log_ref.same_log(&next.log_ref) { return Err(malformed()); }
                if envelope.is_some_and(|seal| head.version != seal.expected()) { return Err(RegisterError::Lost); }
                if envelope.is_some() && !annex_step::successor(
                    head.version.0, next.version.0, matches!(&head.head, Head::Ended { .. }),
                ) {
                    return Err(RegisterError::Lost);
                }
                // An immediate seal must be distinguishable from an
                // annex update, even when it carries identical bytes.
                if envelope.is_some() && head.prepare_nonce(next.nonce).is_none() {
                    return Err(malformed());
                }
                Ok((head, epoch, cut, last_seal))
            }).transpose()?;
            // An End over the parked base takes the restore with it, so the object is written as for any other End. Without
            // the mark there is no restore to take, and the ordinary End decides.
            let ending = turn.is_some_and(RestoreTurn::ends);
            if ending && !prior.is_some_and(restore::marked) { return Err(RegisterError::Lost); }
            let private = if turn.is_some() && !ending {
                let (head, epoch, ..) = before.as_ref().ok_or_else(malformed)?;
                Some(private_seal(prior.ok_or_else(malformed)?, head, *epoch, envelope.ok_or_else(malformed)?, Some(&next))?)
            } else {
                None
            };
            let source = self.cut_source(&next.log_ref);
            let own = matches!(source, CutSource::Own { .. });
            if let CutSource::Own { log, gone } = source {
                // A node's own log is born empty and only rolls Open, until another node ends it. Its slot cannot import
                // a parked cut, a private restore or an annex from another placement.
                let bare = register_input.is_none() && next.annex.is_empty();
                let held = before.as_ref().map(|(head, _, cut, _)| head.log_ref == next.log_ref && *cut == RecordedCut::default());
                let opens = match &next.head {
                    Head::Sealed { proof: DurablePoint::Empty, .. } => Opens::Empty,
                    Head::Open { genesis, .. } => Opens::Segment { base: genesis.base.0, last_allowed: genesis.last_allowed.0 },
                    Head::Ended { cause: EndCause::Closed { memo, held: None, .. }, .. } if memo.is_empty() => Opens::End,
                    _ => Opens::Other,
                };
                if !own_log::admits(log, gone, bare, held, opens) { return Err(malformed()); }
            }
            let prepared = if let Some((head, ..)) = before.as_ref()
                && (head.log_ref.owner != next.log_ref.owner || envelope.is_some_and(|seal| matches!(seal.next(), Next::Move { .. })))
            {
                // The tag matched, so each refusal here is about this head and a read-back would find it unchanged.
                let Some(seal) = envelope else { return Err(judge_refusal("Only a Move seal changes the pool of a head")); };
                let control = selected_move(head)?;
                let adopting = ownership::MoveSeal {
                    names_destination: matches!(seal.next(), Next::Move { to } if *to == next.log_ref.owner),
                    keeps_annex: matches!(seal.annex(), SealAnnex::Keep),
                    consumes: input.as_ref().is_some_and(|input| input.consumes(&control)),
                    leaves_source: head.log_ref.owner != next.log_ref.owner,
                };
                let destination = self.source.get()
                    .is_some_and(|bound| bound.served.owner == next.log_ref.owner && bound.served.cluster == next.log_ref.cluster);
                let unchanged = ownership::Unchanged {
                    feed_key: head.feed_key == next.feed_key,
                    annex: head.annex == next.annex,
                    image: matches!((&head.head, &next.head), (Head::Sealed { .. }, Head::Sealed { .. }) if head.head == next.head),
                };
                match ownership::adopts(adopting, destination, unchanged) {
                    ownership::Adoption::Adopted => Some(seal),
                    ownership::Adoption::Lost => return Err(judge_refusal("The Move seal does not adopt the selected Move")),
                    ownership::Adoption::Malformed => return Err(malformed()),
                }
            } else {
                None
            };
            let birth = if let Some(prior) = prior {
                // The evidence goes with the head that is replaced. The End replaces the base.
                let (replaced, _) = restore::select(prior, ending).ok_or_else(malformed)?;
                split_birth(replaced).ok_or_else(malformed)?.0
            } else { BirthEvidence::default() };
            // The sender chooses the operation. Never reinterpret
            // malformed direct bytes as a seal, or a seal as an annex.
            if let (Some((current, epoch, cut, last_seal)), Some(object)) = (&before, held) && envelope.is_none() {
                if !annex_step::accepts(
                    (current.version.0, current.nonce),
                    (next.version.0, next.nonce),
                    matches!(&current.head, Head::Ended { .. }),
                    current.log_ref == next.log_ref,
                    current.feed_key == next.feed_key,
                    current.head == next.head,
                ) {
                    return Err(malformed());
                }
                if prior.is_some_and(restore::marked) {
                    return Err(RegisterError::Busy);
                }
                let old = Self::require_unfenced_write(current)?;
                let proposed = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
                if !control::admitted(proposed.control.as_ref().map(Control::kind), false, false, false) {
                    return Err(malformed());
                }
                if !annex_step::direct(Self::history(&old), Self::history(&proposed)) {
                    return Err(malformed());
                }
                let annex = encode_with_birth(*epoch, *cut, &bytes, birth, *last_seal)?;
                return self.commit_head(Replaced::unsealed(object), annex, &on_record).await.map(HeadObject::into_tag);
            }
            // A roll names the segment that it replaces. It is one only over that writer's own Open head.
            let rolls = roll.map(|segment| {
                let rolled = match (before.as_ref(), &next.head) {
                    (Some((before, ..)), Head::Open { writer, genesis: next_genesis, .. }) => match &before.head {
                        Head::Open { segment: from, writer: previous, genesis: prior_genesis } => Some(ownership::Rolled {
                            same_database: before.log_ref == next.log_ref,
                            same_writer: *previous == *writer,
                            same_node: prior_genesis.writer_node == next_genesis.writer_node,
                            left: from.0,
                            follows: match &next_genesis.predecessor {
                                Predecessor::Segment { id, .. } => Some(id.0),
                                _ => None,
                            },
                        }),
                        Head::Sealed { .. } | Head::Ended { .. } => None,
                    },
                    _ => None,
                };
                ownership::goes_on(segment.0, rolled)
            });
            let held_epoch = before.as_ref().map_or(0, |(_, epoch, ..)| *epoch);
            let opened = private.as_ref().map_or(next.version.0, |(.., restore_epoch)| *restore_epoch);
            let Some(epoch) = ownership::sealed_epoch(rolls, held_epoch, opened) else {
                return Err(RegisterError::Lost);
            };
            // No drop order ends a node's own log, so its End selects no control. The rule above admitted it.
            if matches!(&next.head, Head::Ended { .. }) && !own {
                let (current, ..) = before.as_ref().ok_or_else(malformed)?;
                if !ownership::may_end(
                    prior.is_some_and(restore::marked) && !ending, current.log_ref == next.log_ref,
                    matches!(&next.head, Head::Ended { cause: EndCause::Lost { .. }, .. }), matches!(&current.head, Head::Open { .. }),
                ) {
                    return Err(RegisterError::Lost);
                }
                // Two controls can name the same predecessor and held batch
                // while selecting different incidents or Drop orders.
                if envelope.is_some_and(|seal| seal.annex_over(&current.annex) != next.annex) {
                    return Err(RegisterError::Lost);
                }
                let recorded = match &next.head {
                    Head::Ended { cause: EndCause::Closed { held, .. }, .. } => held.as_deref(),
                    _ => None,
                };
                if recorded != envelope.and_then(SealEnvelope::recovery) {
                    return Err(RegisterError::Lost);
                }
                if let Some(held) = recorded {
                    let (Head::Open { genesis, .. }, Head::Ended { cause: EndCause::Closed { last: Some(last), .. }, .. }) =
                        (&current.head, &next.head) else { return Err(RegisterError::Lost); };
                    if genesis != last.as_ref() || !next.head.matches_held_terminal(&current.log_ref, held) {
                        return Err(RegisterError::Lost);
                    }
                }
                HeadAnnex::decode(&current.annex).ok_or_else(malformed)?;
                let annex = HeadAnnex::decode(&next.annex).ok_or_else(malformed)?;
                let Some(Control::Terminal { digest }) = annex.control else {
                    return Err(judge_refusal("The End selects no terminal evidence"));
                };
                #[derive(serde::Deserialize)]
                struct TerminalPredecessor {
                    predecessor: u64,
                    held: Option<Vec<u8>>,
                }
                let db = log_address::database(&next.log_ref).map_err(|_| malformed())?;
                let evidence = self.evidence(&db, EvidenceKind::Terminal, digest).await.map_err(unreadable)?;
                let selected: TerminalPredecessor = serde_json::from_slice(&evidence).map_err(|_| malformed())?;
                if selected.predecessor != current.version.0 {
                    return Err(RegisterError::Lost);
                }
                let same = match (&selected.held, recorded) {
                    (Some(bytes), Some(batch)) => BatchSeal::decode(bytes).as_ref() == Some(batch),
                    _ => false,
                };
                if !ownership::selects_held(selected.held.is_some(), recorded.is_some(), same) {
                    return Err(RegisterError::Lost);
                }
                let stated = crate::end_order::stated_order(&evidence).map_err(|_| malformed())?;
                if !ownership::install_order(
                    matches!(&current.head, Head::Ended { .. }), stated.map(|order| *order.bytes()), annex.end_order.map(|order| *order.bytes()),
                ) {
                    return Err(RegisterError::Lost);
                }
            }
            // The register can reject the exact proposal, never rewrite it.
            // A pending append must have been resolved at the old segment's end. Logkeeper lets the recovery of a held batch
            // set no annex, so only that seal keeps one, and its sender settles it on the head that it installed.
            if matches!(next.head, Head::Open { .. })
                && envelope.is_none_or(|seal| seal.recovery().is_none())
                && HeadAnnex::decode(&next.annex).ok_or_else(malformed)?.has_pending_row_deadline_append()
            {
                return Err(malformed());
            }
            // A private birth and its parked cut have one comparison.
            // Verify the exact genesis again against the matched head.
            let supplied;
            let (cut, birth) = if let (Some((current, ..)), Head::Sealed { cut: parked, .. }) = (before.as_ref(), &next.head)
                && matches!(&current.head, Head::Open { .. })
            {
                let opened = self.open_park_cut(&next.log_ref, current.version, parked, &next.annex, register_input).await;
                let (cut, attached) = match opened {
                    Err(refused @ RegisterError::Refused { .. }) => {
                        // A seal that won since the first comparison retires the preparation. Then this one lost.
                        self.matching_head(key, held.ok_or_else(malformed)?.tag()).await?;
                        return Err(refused);
                    }
                    opened => opened?,
                };
                if attached.is_empty() {
                    (cut, birth)
                } else {
                    if private.is_none() || (!birth.birth.is_empty() && birth.birth != attached.as_slice()) {
                        return Err(malformed());
                    }
                    let proof = decode_birth(&current.log_ref, &attached, self.replication).map_err(unreadable)?
                        .ok_or_else(malformed)?;
                    let masks = (
                        masked_through(&current.annex).map_err(unreadable)?, masked_through(&next.annex).map_err(unreadable)?,
                    );
                    seal_preparations::check_park_birth(&current.head, masks.0, parked, masks.1, cut, &proof).map_err(unreadable)?;
                    supplied = attached;
                    (cut, BirthEvidence { birth: &supplied, ..birth })
                }
            } else {
                (self.cut(source, &next, before.as_ref()).await.map_err(cut_refusal)?, birth)
            };
            let prior_annex = before.as_ref().map(|(head, ..)| &head.annex);
            let carried = Self::carried_annex(prior_annex, &next.annex)?;
            let resumed = if let Some(control) = carried.selected_control(ControlKind::Resume) {
                let (current, ..) = before.as_ref().ok_or_else(malformed)?;
                let (Head::Sealed { .. }, Head::Open { genesis, .. }) = (&current.head, &next.head)
                    else { return Err(resume_register_refusal()); };
                let envelope = envelope.ok_or_else(resume_register_refusal)?;
                let wake = Next::Open { checkpoint: None, last_allowed: None };
                if !ownership::wakes(
                    current.log_ref == next.log_ref, current.annex == next.annex, envelope.next() == &wake,
                    matches!(envelope.annex(), SealAnnex::Set(annex) if *annex == next.annex),
                ) {
                    return Err(resume_register_refusal());
                }
                let expected = Versioned::from(current.clone());
                let Planned::Install { base, last_allowed, predecessor } =
                    successor(&expected, wake.clone(), Recovered::NotRun).map_err(unreadable)?
                    else { return Err(malformed()); };
                if !crate::segment_continuity::matches_cold_install(genesis, base, last_allowed, &predecessor) {
                    return Err(resume_register_refusal());
                }
                self.require_prepared_resume(envelope, control).await?;
                true
            } else {
                false
            };
            if !own && !control::admitted(
                carried.control.as_ref().map(Control::kind), prepared.is_some(), matches!(&next.head, Head::Ended { .. }), resumed,
            ) {
                return Err(malformed());
            }
            let replaced = match (held, envelope) {
                (Some(object), Some(seal)) => self.release(object, seal, &next, resumed || prepared.is_some())?,
                (None, None) => Replaced::nothing(key),
                _ => return Err(malformed()),
            };
            if let Some((current, ..)) = before.as_ref() {
                if private.is_none() { self.protect_public(&current.head).await?; }
                self.keep_empty_predecessor(&current.head, &next.head).await?;
            }
            let birth = if rolls.is_some() { birth } else { birth.after_seal(&next.head, epoch) };
            if let Some((pending, ..)) = private {
                if resumed { return Err(malformed()); }
                let working = encode_with_birth(epoch, cut, &bytes, birth, next.version)?;
                let staged = PendingRestore { working: &working, ..pending }.encode()?;
                // The exact turn, working comparison and new header have all
                // passed admission. Only now may this installation say Private.
                let on_record = if matches!(&next.head, Head::Open { .. }) {
                    let object = held.ok_or_else(malformed)?;
                    let version = envelope.ok_or_else(malformed)?.expected();
                    self.record_installed_keepers(&next, object.tag(), version, Some(&pending)).await?
                } else { on_record };
                return self.commit_head(replaced, staged, &on_record).await.map(HeadObject::into_tag);
            }
            self.refuse_an_answering_member(&next).await?;
            let encoded = encode_with_birth(epoch, cut, &bytes, birth, next.version)?;
            let on_record = if matches!(&next.head, Head::Open { .. }) {
                let object = held.ok_or_else(malformed)?;
                let version = envelope.ok_or_else(malformed)?.expected();
                self.record_installed_keepers(&next, object.tag(), version, None).await?
            } else { on_record };
            let tag = self.commit_head(replaced, encoded, &on_record).await?.into_tag();
            if let Some((predecessor, ..)) = before {
                self.retire_seal_preparations(&next.log_ref, predecessor.version).await;
            }
            Ok(tag)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::MemoryRegisters;
    use logkeeper_contract::{EMPTY_CHAIN, FeedKey, LogId};

    const ROOT: Digest32 = [9; 32];

    fn placed() -> (DbRef, LogRef) {
        let db = crate::memory::named("c", "p").db(Uuid::from_u128(1));
        let log = log_ref(&db);
        (db, log)
    }

    /// The head of a log that was just born.
    fn born() -> Head { Head::Sealed { cut: SealedCut::empty(ROOT), proof: DurablePoint::Empty } }

    /// The head of a log that ended there.
    fn ended_unwritten(memo: Bytes) -> Head {
        Head::Ended { cut: SealedCut::empty(ROOT), cause: EndCause::Closed { proof: DurablePoint::Empty, last: None, held: None, memo } }
    }

    fn standing(control: Control) -> HeadAnnex { HeadAnnex { control: Some(control), ..HeadAnnex::default() } }

    pub(super) fn with_scoped_cell(run: impl AsyncFnOnce(crate::memory::KeeperCell)) {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};

        let runtime = DeterministicEffects::new(Seed(20), FaultPlan::empty()).unwrap();
        runtime.block_on(async {
            let effects = runtime.effects();
            let cell = crate::memory::KeeperCell::simulated(
                std::time::Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new()),
                effects.monotonic().clone(), effects.entropy().clone(),
            ).unwrap();
            run(cell).await;
        });
    }

    #[test]
    fn scoped_reopen_replays_served_records_without_opening_them_as_frames() {
        use crate::served::node_served_log;
        use rtdb_served::served::ServedClaim;

        with_scoped_cell(async |cell| {
            let scope = cell.scope();
            let served = node_served_log(scope.cell.clone(), scope.pool.clone(), NodeId(1));
            let open = || {
                let (log, registers) = cell.scoped_handle(1);
                let address = registers.served_database(&log, NodeId(1)).unwrap();
                assert_eq!(address, served);
                (rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
                    log.clone(), log.clone(), address, cell.verifier(), log.monotonic().clone(), logkeeper_contract::ClockBounds::DEFAULT,
                ), registers)
            };
            let db = Uuid::from_u128(42);
            let (first, _) = open();
            first.serve(db, SegmentId(5), Lsn(1), ServedClaim { position: Lsn(3) }).await.unwrap();
            drop(first);
            tokio::time::advance(cell.quiet() * 2).await;

            let (second, registers) = open();
            assert_eq!(second.open().await.unwrap(), vec![db]);
            let observed = registers.read(&served, None).await.unwrap();
            assert_eq!(observed.head.value.recorded(), Lsn(1));
            assert_eq!(observed.cut, RecordedCut::default());
        });
    }

    #[test]
    fn served_selection_requires_the_bound_client_node_and_full_placement() {
        with_scoped_cell(async |cell| {
            let (log, registers) = cell.scoped_handle(1);
            let (replacement, fresh) = cell.scoped_handle(1);
            let served = registers.served_database(&log, NodeId(1)).unwrap();
            assert_eq!(registers.served_database(&log, NodeId(2)), Err(Refusal::NotInScope));
            assert_eq!(registers.served_database(&replacement, NodeId(1)), Err(Refusal::NotInScope));
            assert_eq!(registers.bind_log(&replacement, cell.scope(), LogRecords::Untracked), Err(Refusal::InvalidBasis));
            assert_eq!(fresh.served_database(&replacement, NodeId(1)), Ok(served.clone()));
            let bound = registers.source.get().unwrap();
            assert!(matches!(bound.cut_source(&log_ref(&served)), CutSource::Own { log: OwnLog::Served, gone: false }));
            let mut moved = served.clone();
            moved.pool.name = "other".to_owned().try_into().unwrap();
            assert!(moved.same_database(&served));
            for other in [
                moved,
                DbRef { cell: "other".to_owned().try_into().unwrap(), ..served.clone() },
                DbRef { db: Uuid::from_u128(served.db.as_u128() ^ 1), ..served.clone() },
                crate::served::node_served_log(served.cell.clone(), served.pool.clone(), NodeId(2)),
            ] {
                assert!(matches!(bound.cut_source(&log_ref(&other)), CutSource::Frames { .. }));
            }
        });
    }

    #[test]
    fn replacing_the_node_cannot_carry_an_opaque_cut_across_an_empty_roll() {
        use rtdb_served::served::ServedClaim;

        with_scoped_cell(async |cell| {
            let (log, registers) = cell.scoped_handle(1);
            let served = registers.served_database(&log, NodeId(1)).unwrap();
            let ledger = rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
                log.clone(), log.clone(), served.clone(), cell.verifier(), log.monotonic().clone(), logkeeper_contract::ClockBounds::DEFAULT,
            );
            ledger.serve(Uuid::from_u128(42), SegmentId(5), Lsn(1), ServedClaim { position: Lsn(3) }).await.unwrap();
            drop(ledger);
            tokio::time::advance(cell.quiet() * 2).await;
            let (owner, _) = cell.scoped_handle(1);
            let reopened = rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
                owner.clone(), owner.clone(), served.clone(), cell.verifier(), owner.monotonic().clone(), logkeeper_contract::ClockBounds::DEFAULT,
            );
            assert_eq!(reopened.open().await.unwrap(), vec![Uuid::from_u128(42)]);
            drop(reopened);
            tokio::time::advance(cell.quiet() * 2).await;
            let (owner, _) = cell.scoped_handle(1);
            let rolled = rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
                owner.clone(), owner.clone(), served.clone(), cell.verifier(), owner.monotonic().clone(), logkeeper_contract::ClockBounds::DEFAULT,
            );
            assert_eq!(rolled.open().await.unwrap(), vec![Uuid::from_u128(42)]);
            drop(rolled);
            tokio::time::advance(cell.quiet() * 2).await;
            let (other, judge) = cell.scoped_handle(2);
            let before = judge.read(&served, None).await.unwrap();
            assert_eq!(before.head.value.recorded(), Lsn(1));
            let seal = SealEnvelope::new(&log_ref(&served), before.head.version, Next::Open { checkpoint: None, last_allowed: None });
            let error = other.seal(seal).await.err().unwrap();
            assert_eq!(crate::write_error(error).code, crate::errors::RECORD_OPENING);
            assert_eq!(judge.read(&served, None).await.unwrap(), before);
        });
    }

    /// Every client here is the node itself, whose row would stand.
    struct NoRow;

    impl crate::node_heads::OwnLogsRow for NoRow {
        fn write(&self) -> BoxFuture<'_, rtdb_value::error::Result<()>> { Box::pin(std::future::ready(Ok(()))) }
    }

    #[test]
    fn a_probe_log_rolls_in_the_zones_of_the_served_log_and_takes_no_record() {
        use logkeeper_contract::Record;

        with_scoped_cell(async |cell| {
            let scope = cell.scope();
            let (log, registers) = cell.scoped_handle(1);
            let served = registers.served_database(&log, NodeId(1)).unwrap();
            let probe = crate::probe::node_probe_log(scope.cell.clone(), scope.pool.clone(), NodeId(1));
            let ledger = rtdb_served::served::Revocations::<crate::served::LogDomain>::over(
                log.clone(), log.clone(), served.clone(), cell.verifier(), log.monotonic().clone(), logkeeper_contract::ClockBounds::DEFAULT,
            );
            ledger.open().await.unwrap();
            let serving = registers.read(&served, None).await.unwrap();

            let prober = crate::node_heads::NodeHeads::running(
                log.clone(), Arc::new(NoRow), scope.cell, scope.pool, NodeId(1),
            );
            let first = prober.roll_probe(log.as_ref()).await.unwrap();
            tokio::time::advance(cell.quiet() * 2).await;
            let second = prober.roll_probe(log.as_ref()).await.unwrap();
            assert_ne!(first, second);
            let observed = registers.read(&probe, None).await.unwrap();
            assert_eq!(observed.head.value.recorded(), Lsn(0));
            assert_eq!(registers.read(&served, None).await.unwrap(), serving, "a probe never touches the served log");
            let zones = |head: &Head| match head {
                Head::Open { genesis, .. } => genesis.members.iter()
                    .map(|member| format!("{:?}", member.zone)).collect::<std::collections::BTreeSet<_>>(),
                _ => panic!("a rolled log is open"),
            };
            assert_eq!(zones(&observed.head.value), zones(&serving.head.value));

            tokio::time::advance(cell.quiet() * 2).await;
            let open = SealEnvelope::new(&log_ref(&probe), observed.head.version, Next::Open { checkpoint: None, last_allowed: None });
            assert!(log.seal(open).await.is_err(), "the register takes no segment that could hold a record");
            assert_eq!(registers.read(&probe, None).await.unwrap(), observed);

            let empty = Next::Open { checkpoint: None, last_allowed: Some(Lsn(0)) };
            let sealed = log.seal(SealEnvelope::new(&log_ref(&probe), observed.head.version, empty)).await.unwrap();
            let record = Record::new(Bytes::from_static(b"never"), [0; 32]);
            assert!(sealed.into_parts().1.unwrap().send(Lsn(1), vec![record]).is_err());
        });
    }

    #[test]
    fn a_fenced_page_covers_the_requested_interval_once_in_order() {
        let classify = |opened, rows, from, through| fenced_page(Lsn(opened), rows, from, Lsn(through));
        assert_eq!(classify(25, 5, 25, 29), Some(FencedPage::Complete));
        assert_eq!(classify(25, 4, 25, 29), Some(FencedPage::Short));
        assert_eq!(classify(29, 1, 29, 29), Some(FencedPage::Complete));
        assert_eq!(classify(u64::MAX, 1, u64::MAX, u64::MAX), Some(FencedPage::Complete));
        for (opened, rows) in [(5, 0), (6, 2), (4, 3), (5, 4)] {
            assert_eq!(classify(opened, rows, 5, 7), None);
        }
        assert_eq!(classify(u64::MAX, 2, u64::MAX, u64::MAX), None);
    }

    #[test]
    fn scoped_reopen_refuses_an_invalid_frame_outside_the_bound_served_log() {
        use logkeeper_contract::Record;

        with_scoped_cell(async |cell| {
            let scope = cell.scope();
            let at = scope.db(Uuid::from_u128(42));
            let db = log_ref(&at);
            let (log, registers) = cell.scoped_handle(1);
            let cold = log.birth(&db, Birth::empty(db.log, ROOT)).await.unwrap();
            let hot = |version| SealEnvelope::new(&db, version, Next::Open { checkpoint: None, last_allowed: None });
            let (head, writer) = log.seal(hot(cold.version)).await.unwrap().into_parts();
            let record = Record::new(Bytes::from_static(b"invalid frame"), [0; 32]);
            writer.unwrap().send(Lsn(1), vec![record]).unwrap().await.unwrap();
            tokio::time::advance(cell.quiet() * 2).await;
            let error = log.seal(hot(head.version)).await.err().unwrap();
            assert_eq!(crate::write_error(error).code, crate::errors::RECORD_OPENING);
            assert_eq!(registers.read(&at, None).await.unwrap().head, head);
        });
    }

    #[test]
    fn private_headers_preserve_both_views_and_reject_truncated_or_overstated_bases() {
        let pending = PendingRestore {
            retry: [7; 32], base: b"original", working: b"working",
        };
        let mut bytes = restore::encode([9; HEADER_SIZE], &pending).unwrap();
        assert_eq!(&bytes[..21], b"rtdb/head-pending/v2\x01");
        assert_eq!(&bytes[21..37], &[9; 16]);
        assert_eq!(&bytes[37..69], &[7; 32]);
        assert_eq!(&bytes[69..73], &8u32.to_be_bytes());
        let (base, selected) = restore::select(&bytes, true).unwrap();
        assert_eq!(base, pending.base);
        assert_eq!(selected.as_ref(), Some(&pending));
        let (working, selected) = restore::select(&bytes, false).unwrap();
        assert_eq!(working, pending.working);
        assert_eq!(selected.as_ref(), Some(&pending));
        for len in 20..=73 + pending.base.len() {
            assert_eq!(restore::select(&bytes[..len], false), None);
            assert_eq!(restore::select(&bytes[..len], true), None);
            assert_eq!(restore::unstarted(&bytes[..len]), None);
        }
        bytes[69..73].copy_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(restore::select(&bytes, true), None);
        assert!(restore::marked(&bytes));
    }

    #[test]
    fn an_unedited_claim_keeps_one_copy_and_a_malformed_edit_can_never_open_as_that_claim() {
        let pending = PendingRestore {
            retry: [7; 32], base: b"original", working: b"original",
        };
        let mut bytes = restore::encode([9; HEADER_SIZE], &pending).unwrap();
        assert_eq!(&bytes[..21], b"rtdb/head-pending/v2\0");
        assert_eq!(&bytes[73..], pending.base);
        assert_eq!(restore::decode(&bytes).as_ref(), Some(&pending));
        assert_eq!(restore::unstarted(&bytes), Some(pending.base));
        for len in 20..bytes.len() {
            assert!(restore::marked(&bytes[..len]));
            assert!(restore::decode(&bytes[..len]).is_none());
        }
        bytes.extend_from_slice(pending.base);
        for phase in [0, 1, 2, 255] {
            bytes[20] = phase;
            assert!(restore::select(&bytes, false).is_none());
            assert!(restore::select(&bytes, true).is_none());
            assert!(restore::unstarted(&bytes).is_none());
        }
        bytes[..21].copy_from_slice(b"rtdb/head-restore/v9\0");
        assert!(restore::decode(&bytes).is_none());
        assert!(decode_head_record(&bytes).is_none());
    }

    #[test]
    fn scoped_revisions_cross_the_low_word_without_wraparound() {
        let mut before = encode_with_birth(1, RecordedCut::default(), b"head", BirthEvidence::default(), HeadVersion(1)).unwrap().to_vec();
        let pending = PendingRestore { retry: [0; 32], base: &before, working: &before };
        let mut staged = pending.encode().unwrap().to_vec();
        let original = staged.clone();
        let field = PREFIX..PREFIX + HEADER_SIZE;
        before[field.clone()].copy_from_slice(&u128::from(u64::MAX).to_be_bytes());
        revision::stamp(Some(&before), &mut staged).unwrap();
        assert_eq!(&staged[field.clone()], &(1_u128 << 64).to_be_bytes());
        assert_eq!(&staged[..PREFIX], &original[..PREFIX]);
        assert_eq!(&staged[field.end..], &original[field.end..]);
        before[field].copy_from_slice(&u128::MAX.to_be_bytes());
        let installed = staged.clone();
        assert_eq!(revision::stamp(Some(&before), &mut staged), Err(revision::Failure::Exhausted));
        assert_eq!(staged, installed);
    }

    #[test]
    fn counted_restore_history_rejects_a_gap_or_trailing_mark() {
        use rtdb_value::timestamp::Timestamp;
        let a = RestoreMark { position: 0, at: 4, cap: Timestamp(i64::MIN) };
        let b = RestoreMark { position: 4, at: 7, cap: Timestamp(9) };
        let mut bytes = Vec::new();
        assert!(marks::write(&mut bytes, &[a, b], 7, 7));
        assert_eq!(marks::read(&bytes, 2, 7, 7), Some(vec![a, b]));
        for n in 0..bytes.len() { assert_eq!(marks::read(&bytes[..n], 2, 7, 7), None); }
        assert_eq!(marks::read(&bytes, 1, 7, 7), None);
        assert_eq!(marks::read(&bytes, 3, 7, 7), None);
        assert_eq!(marks::read(&bytes, 2, 8, 8), None);
        assert_eq!(marks::read(&bytes, 2, 8, 7), Some(vec![a, b]));
        assert!(!marks::write(&mut Vec::new(), &[a, RestoreMark { position: 3, ..b }], 7, 7));
    }

    #[test]
    fn a_nested_restore_reopens_the_same_surviving_holes_with_their_cap_times() {
        use rtdb_value::timestamp::Timestamp;
        let a = RestoreMark { position: 0, at: 4, cap: Timestamp(i64::MIN) };
        let b = RestoreMark { position: 4, at: 7, cap: Timestamp(9) };
        let last = RestoreMark { position: 8, at: 10, cap: Timestamp(20) };
        for cap in 0..=11 {
            let next = RestoreMark { position: cap, at: 12, cap: Timestamp(i64::MIN) };
            let kept = marks::prune(vec![a, b], last, cap);
            if marks::undone(&[a, b], last, cap).is_some() {
                assert!(kept.is_none());
                continue;
            }
            let bytes = marks::pack(b"seal", &kept.unwrap(), last.at, cap).unwrap();
            let (_, count, body) = marks::unpack(&bytes).unwrap();
            let reopened = marks::read(body, count, last.at, cap).unwrap();
            for p in 0..=13 {
                assert_eq!(
                    marks::undone(&reopened, next, p),
                    marks::undone(&[a, b, last], next, p),
                );
            }
        }
    }

    #[test]
    fn a_restore_dropped_by_a_later_one_is_covered_and_one_never_listed_is_absent() {
        use rtdb_value::timestamp::Timestamp;
        let a = RestoreMark { position: 2, at: 4, cap: Timestamp(3) };
        let b = RestoreMark { position: 5, at: 7, cap: Timestamp(9) };
        let c = RestoreMark { position: 8, at: 10, cap: Timestamp(20) };
        for mark in [a, b, c] { assert_eq!(marks::shown(&[a, b], c, mark), RestoreShown::Listed); }
        let low = RestoreMark { position: 4, at: 12, cap: Timestamp(3) };
        let kept = marks::prune(vec![a, b], c, low.position).unwrap();
        assert_eq!(kept, [a]);
        assert_eq!(marks::shown(&kept, low, a), RestoreShown::Listed);
        for dropped in [b, c] { assert_eq!(marks::shown(&kept, low, dropped), RestoreShown::Covered); }
        let private = RestoreMark { position: 6, at: 14, cap: Timestamp(12) };
        assert_eq!(marks::shown(&kept, low, private), RestoreShown::Absent, "its marker lies above every listed one");
        let other = RestoreMark { position: 3, ..b };
        assert_eq!(marks::shown(&[a, b], c, other), RestoreShown::Absent, "no later restore reached its cut");
    }

    #[test]
    fn scoped_restore_payload_keeps_the_seal_and_count_before_the_marker_list() {
        use rtdb_value::timestamp::Timestamp;
        let a = RestoreMark { position: 0, at: 4, cap: Timestamp(i64::MIN) };
        let b = RestoreMark { position: 4, at: 7, cap: Timestamp(9) };
        let seal = b"sealed";
        let bytes = marks::pack(seal, &[a, b], 7, 7).unwrap();
        assert_eq!(bytes.len(), 8 + seal.len() + 16 + 24);
        for n in 0..8 + seal.len() { assert!(marks::unpack(&bytes[..n]).is_none()); }
        let (held, count, rest) = marks::unpack(&bytes).unwrap();
        assert_eq!(held, seal);
        assert_eq!(count, 2);
        assert_eq!(marks::read(rest, count, 7, 7), Some(vec![a, b]));
        assert!(marks::pack(seal, &[a, b], 7, 6).is_none());
    }

    #[test]
    fn reload_requires_the_predecessor_when_its_hole_cannot_be_subsumed() {
        assert!(!marks::closes(5, 7, 0));
        assert!(!marks::closes(5, 5, 3));
        assert!(marks::closes(5, 7, 5));
        assert!(marks::closes(5, 2, 0));
        assert!(marks::closes(0, 7, 0));
        assert!(marks::closes(5, 5, 5));
        assert!(!marks::closes(5, 4, 5));
        assert!(!marks::closes(9, 4, 5));
        assert!(marks::closes(9, 5, 5));
        assert!(!marks::closes(0, 7, 5));
    }

    #[test]
    fn restore_publication_checks_the_signed_link_clock_and_independent_physical_slot() {
        use rtdb_value::timestamp::Timestamp;
        let old = RestoreMark { position: 0, cap: Timestamp::MIN, at: 9 };
        let new = RestoreMark { position: 9, cap: Timestamp(10), at: 11 };
        let held = || Some((Vec::new(), old.link(Some(Timestamp(20))), 4));
        let next = new.link(Some(Timestamp(21)));
        assert_eq!(marks::advance(None, None, next, 4), Some(Vec::new()));
        assert!(marks::advance(None, None, next, 0).is_none());
        assert!(marks::advance(None, Some(9), next, 7).is_none());
        assert!(marks::advance(held(), None, next, 7).is_none());
        assert!(marks::advance(held(), Some(8), next, 7).is_none());
        assert!(marks::advance(held(), Some(9), next, 4).is_none());
        for time in [19, 20] {
            let stale = new.link(Some(Timestamp(time)));
            assert!(marks::advance(held(), Some(9), stale, 7).is_none());
        }
        assert_eq!(marks::advance(held(), Some(9), next, 7), Some(vec![old]));
    }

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
    async fn a_denied_cursor_get_reaches_the_maintenance_owner() {
        use logkeeper::HeadRegister;
        let (_, db) = placed();
        for kind in [MaintenanceCursor::Orphan, MaintenanceCursor::Retirement] {
            let denied = RegisterError::Denied { operation: logkeeper_contract::ObjectOperation::Get, object: kind.key(&db) };
            let registers = ScopedHeadRegisters::new(Arc::new(UnacknowledgedHead { observed: Err(denied.clone()) }));
            assert_eq!(registers.get_cursor(&db, kind).await, Err(denied));
        }
    }

    #[tokio::test]
    async fn an_unacknowledged_head_write_wins_only_on_exact_readback() {
        let (_, db) = placed();
        let head = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 1, annex: Bytes::new(),
            head: born(),
        };
        let next = encode_with_birth(1, RecordedCut::default(), &head.bytes(), BirthEvidence::default(), HeadVersion(1)).unwrap();
        let tag = Tag("observed".into());
        for (observed, expected) in [
            (Ok(Some((next.clone(), tag.clone()))), Ok(tag.clone())),
            (Ok(Some((Bytes::from_static(b"different head"), tag))), Err(RegisterError::Ambiguous)),
            (Ok(None), Err(RegisterError::Ambiguous)),
            (Err(RegisterError::Busy), Err(RegisterError::Ambiguous)),
        ] {
            let registers = ScopedHeadRegisters::new(Arc::new(UnacknowledgedHead { observed }));
            assert_eq!(registers.commit_head(Replaced::nothing(&head_key(&head.log_ref)), next.clone(), &KeepersOnRecord::nothing()).await.map(HeadObject::into_tag), expected);
        }
    }

    /// A bucket whose heads a census lists.
    struct HeadBucket(MemoryRegisters);

    impl Objects for HeadBucket {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> { self.0.get(key) }

        fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
            self.0.put_if(key, bytes, condition)
        }
    }

    impl logkeeper_proto::Bucket for HeadBucket {
        fn name(&self) -> &str { "heads" }

        fn versioning(&self) -> BoxFuture<'_, Result<logkeeper_proto::Versioning, RegisterError>> {
            Box::pin(async { Ok(logkeeper_proto::Versioning::Unversioned) })
        }

        fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, RegisterError>> {
            Box::pin(async move { Ok(self.0.keys().into_iter().filter(|key| key.starts_with(prefix)).collect()) })
        }
    }

    /// A cell on one local keeper has a census too. The census runs no policy, so it reads such a head, and a node of the
    /// standard policy does not. A head that contradicts itself is an answer of the listing, with its place.
    #[tokio::test]
    async fn a_census_reads_heads_of_a_single_keeper_and_names_a_damaged_one() {
        let mut genesis = crate::seal_pack::tests::test_genesis(&logkeeper_contract::Signer::from_seed(&[7; 32]), Lsn(1));
        genesis.members.truncate(1);
        let single = genesis.log_ref.clone();
        let damaged = LogRef { log: LogId(8), ..single.clone() };
        let [single_db, damaged_db] = [&single, &damaged].map(|log| log_address::database(log).unwrap());
        let stored = |db: &LogRef, feed_key, head| encode(1, RecordedCut::default(), &HeadRecord {
            log_ref: db.clone(), feed_key, version: HeadVersion(1), nonce: 1, annex: Bytes::new(), head,
        }.bytes());
        let open = stored(&single, genesis.feed_key.clone(), Head::Open { segment: genesis.id(), writer: genesis.writer, genesis: genesis.clone() });
        // It names a root and no checkpoint that holds it.
        let torn = stored(&damaged, FeedKey::for_log(damaged.log), Head::Sealed {
            cut: SealedCut { through: Lsn(1), chain: EMPTY_CHAIN, opaque_root_digest: ROOT }, proof: DurablePoint::Empty,
        });
        let bucket = Arc::new(HeadBucket(MemoryRegisters::new()));
        for (db, bytes) in [(&single, open), (&damaged, torn)] {
            bucket.put_if(&head_key(db), bytes, Condition::Absent).await.unwrap();
        }

        let census = HeadCensus::new(bucket.clone());
        assert_eq!(census.keys().await.unwrap().len(), 2);
        assert!(matches!(census.read(&single_db).await.unwrap().head.value, Head::Open { .. }));
        let CensusHead::Read(id, listed) = census.read_key(&single_db.cell, &head_key(&single)).await.unwrap() else { panic!("a sound head") };
        assert_eq!((id, listed.head.owner.clone()), (single_db.db, single.owner.clone()));
        let CensusHead::Damaged(found) = census.read_key(&damaged_db.cell, &head_key(&damaged)).await.unwrap() else { panic!("a damaged head") };
        assert_eq!(found.db, damaged_db);
        assert_eq!(found.annex(), Some(HeadAnnex::default()));
        assert_eq!(census.read(&damaged_db).await.err(), Some(Refusal::DamagedHead { log: damaged.log }));

        let node = ScopedHeadRegisters::new(bucket);
        assert_eq!(node.read(&single_db, None).await.err(),
            Some(Refusal::OtherReplication { written: Replication::LocalSingleKeeper, here: Replication::Standard }));
    }

    #[test]
    fn a_published_birth_is_identified_by_its_full_bytes_before_rechecking_the_opening() {
        use head_step::{Birth, publication};

        let open = Some((true, true, true));
        assert!(matches!(publication(&[], b"birth", open), Birth::Write));
        assert!(matches!(publication(&[], b"birth", None), Birth::Refused));
        for first in [(false, true, true), (true, false, true), (true, true, false)] {
            assert!(matches!(publication(&[], b"birth", Some(first)), Birth::Busy));
        }
        for head in [None, open, Some((false, false, false))] {
            assert!(matches!(publication(b"birth", b"birth", head), Birth::Stands));
            assert!(matches!(publication(b"birth", b"birtH", head), Birth::Refused));
            assert!(matches!(publication(b"birth", b"birth2", head), Birth::Refused));
        }
    }

    #[test]
    fn a_reader_without_a_policy_takes_the_birth_of_a_single_keeper() {
        use rtdb_frame_evidence::frame_header::{FrameHeader, FrameOpening};
        use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement, LineagePolicy};
        let signer = logkeeper_contract::Signer::from_seed(&[7; 32]);
        let mut genesis = crate::seal_pack::tests::test_genesis(&signer, Lsn(1));
        genesis.members.truncate(1);
        let genesis = logkeeper_testkit::bind_writer(genesis);
        let db = log_address::database(&genesis.log_ref).unwrap();
        let opening = FrameOpening {
            header: FrameHeader::Genesis {
                segment: genesis.id(), coordinates: Default::default(), digest: [3; 32],
                birth: rtdb_history::lineage::Birth::Created {
                    database: rtdb_value::coord::DatabaseId(db.db.into_bytes()),
                    writer_epoch: WriterEpoch(1), lineage_policy: LineagePolicy::Mutable,
                    terms: BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32])),
                },
            },
            record_leaf: [5; 32],
        };
        let root = logkeeper_contract::plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(
            &signer, genesis.id(), Lsn(1), Lsn(0), logkeeper_contract::chain_base(genesis.id()), [8; 32], root, Lsn(1),
        );
        let witness = crate::writer_seal::WriterSeal { genesis: genesis.clone(), seal: Some(seal) };
        let batch = crate::sealed_frame::SealedFrames::open(witness, vec![opening], Replication::LocalSingleKeeper).unwrap();
        let birth = SealedBirth::from_batch(batch).unwrap();
        let record = HeadRecord {
            feed_key: genesis.feed_key.clone(), log_ref: genesis.log_ref.clone(), version: HeadVersion(1), nonce: 1, annex: Bytes::new(),
            head: Head::Open { segment: genesis.id(), writer: genesis.writer, genesis },
        }.bytes();
        let signed = birth.encode().unwrap();
        let evidence = BirthEvidence { birth: &signed, ..BirthEvidence::default() };
        let bytes = encode_with_birth(1, RecordedCut::default(), &record, evidence, HeadVersion(1)).unwrap();
        assert_eq!(decode_written_birth(&db, &bytes), Ok(Some(birth)));
        assert!(matches!(decode_head_birth(&db, &bytes, Replication::Standard),
            Err(Refusal::JudgeRefused { code, .. }) if code == rtdb_frame_evidence::errors::REPLICATION_DIFFERS.name), "a node runs one policy");
    }

    /// Only a judged seal can change who the public head serves. A write that asked nothing about a mark is refused before
    /// it reaches the store, even when it names the object it replaces.
    #[tokio::test]
    async fn a_write_that_judged_no_mark_keeps_the_public_tenure() {
        let (_, db) = placed();
        let key = head_key(&db);
        let head = |version| HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db.clone(), version: HeadVersion(version), nonce: 1,
            annex: Bytes::new(), head: born(),
        };
        let encoded = |epoch, seal, version| encode_with_birth(
            epoch, RecordedCut::default(), &head(version).bytes(), BirthEvidence::default(), HeadVersion(seal),
        ).unwrap();
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        store.put_if(&key, encoded(1, 1, 1), Condition::Absent).await.unwrap();
        let object = registers.head_object(&key).await.unwrap().unwrap();
        for sealed in [encoded(2, 2, 2), encoded(1, 2, 2)] {
            assert!(registers.commit_head(Replaced::unsealed(&object), sealed, &KeepersOnRecord::nothing()).await.is_err());
        }
        assert!(registers.head_object(&key).await.unwrap().as_ref() == Some(&object), "a refused write changes nothing");
        let kept = registers.commit_head(Replaced::unsealed(&object), encoded(1, 1, 2), &KeepersOnRecord::nothing()).await.unwrap();
        assert!(registers.head_object(&key).await.unwrap() == Some(kept), "the answer is the object the write installed");
        assert_eq!(
            registers.commit_head(Replaced::unsealed(&object), encoded(1, 1, 3), &KeepersOnRecord::nothing()).await.map(HeadObject::into_tag),
            Err(RegisterError::Lost), "an object that was replaced names nothing any more",
        );
    }

    #[tokio::test]
    async fn directory_survives_reopen_without_a_head_and_rejects_stale_siblings() {
        use logkeeper::HeadRegister;
        use logkeeper_contract::ScopeId;

        let store = Arc::new(MemoryRegisters::new());
        let open = || ScopedHeadRegisters::new(store.clone());
        let scope = ScopeId::new("one").unwrap();
        let other = ScopeId::new("two").unwrap();
        let a = open();
        let b = open();
        assert_eq!(a.get_directory(&scope).await.unwrap(), None);
        let position = |lower| Bytes::from(logkeeper::locator::directory_position(lower));
        let next = position(7);
        let tag = a.put_directory(&scope, next.clone(), Condition::Absent).await.unwrap();
        assert_eq!(b.get_directory(&other).await.unwrap(), None);
        assert!(b.put_directory(&scope, Bytes::new(), Condition::Matches(tag.clone())).await.is_err());
        let zero = position(0);
        // The number alone, which version 0 stored, and the position of another scan.
        for other in [Bytes::from_static(&[0; 16]), MaintenanceCursor::Retirement.encode(SegmentId(0)).into()] {
            assert_eq!(b.put_directory(&scope, other, Condition::Matches(tag.clone())).await, Err(malformed()));
        }
        b.put_directory(&scope, zero.clone(), Condition::Matches(tag.clone())).await.unwrap();
        assert_eq!(a.put_directory(&scope, next, Condition::Matches(tag)).await, Err(RegisterError::Lost));
        assert_eq!(open().get_directory(&scope).await.unwrap().unwrap().0, zero);
    }

    #[test]
    fn only_the_orphan_slot_accepts_a_bounded_link_checkpoint() {
        use logkeeper::HeadRegister;
        use logkeeper_contract::OrphanWalk;
        use MaintenanceCursor::{Orphan, Retirement};

        with_scoped_cell(async |cell| {
            let scope = cell.scope();
            let at = scope.db(Uuid::from_u128(42));
            let db = log_ref(&at);
            let (log, registers) = cell.scoped_handle(1);
            let cold = log.birth(&db, Birth::empty(db.log, ROOT)).await.unwrap();
            let seal = SealEnvelope::new(&db, cold.version, Next::Open { checkpoint: None, last_allowed: None });
            let (_, writer) = log.seal(seal).await.unwrap().into_parts();
            let writer = writer.unwrap();
            let older = writer.segment().clone();
            let writer = writer.reseal(None).await.unwrap();
            let head = writer.installed_head();
            // The adapter admits shape only. Logkeeper checks the binding against the fresh page.
            let mut walk = OrphanWalk::start(writer.segment(), head.version, &[SegmentId(7)]).unwrap();
            walk.probed(None);
            let (_, chain) = walk.save(SegmentId(0), None, &older).unwrap();
            let payload = |chain: &[u8]| Bytes::from(MaintenanceCursor::encode_orphan(SegmentId(0), chain));
            let (cut_short, payload) = (payload(&chain[..chain.len() - 1]), payload(&chain));
            assert_eq!(registers.get_cursor(&db, Orphan).await, Ok(None), "Logkeeper creates its cursors");
            assert_eq!(registers.put_cursor(&db, Orphan, cut_short.clone(), Condition::Absent).await, Err(malformed()));
            let zero = Bytes::from(Orphan.encode(SegmentId(0)));
            let tag = registers.put_cursor(&db, Orphan, zero.clone(), Condition::Absent).await.unwrap();
            assert_eq!(registers.put_cursor(&db, Orphan, zero.clone(), Condition::Absent).await, Err(RegisterError::Lost));
            let retirement = registers.put_cursor(&db, Retirement, Retirement.encode(SegmentId(0)).into(), Condition::Absent)
                .await.unwrap();
            for other in [Bytes::from_static(&[0; 16]), zero.clone()] {
                assert_eq!(registers.put_cursor(&db, Retirement, other, Condition::Matches(retirement.clone())).await, Err(malformed()));
            }
            assert_eq!(registers.put_cursor(&db, Retirement, payload.clone(), Condition::Matches(retirement)).await, Err(malformed()));
            assert_eq!(registers.put_cursor(&db, Orphan, cut_short, Condition::Matches(tag.clone())).await, Err(malformed()));
            let saved = registers.put_cursor(&db, Orphan, payload.clone(), Condition::Matches(tag.clone())).await.unwrap();
            assert_eq!(registers.put_cursor(&db, Orphan, zero.clone(), Condition::Matches(tag)).await, Err(RegisterError::Lost));
            assert_eq!(registers.get_cursor(&db, Orphan).await.unwrap().unwrap().0, payload);
            registers.put_cursor(&db, Orphan, zero, Condition::Matches(saved)).await.unwrap();
            assert_eq!(&registers.read(&at, None).await.unwrap().head, head);
        });
    }

    #[tokio::test]
    async fn direct_head_updates_require_the_exact_annex_successor() {
        use logkeeper::HeadRegister;

        let (_, db) = placed();
        let registers = ScopedHeadRegisters::new(Arc::new(MemoryRegisters::new()));
        let current = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(1), nonce: 1, annex: Bytes::new(),
            head: born(),
        };
        let key = head_key(&db);
        let nonempty = HeadAnnex { last_masking: Lsn(1), ..HeadAnnex::default() }.encode().unwrap();
        let forged = HeadRecord { annex: nonempty, ..current.clone() };
        assert_eq!(registers.put_if(&key, forged.bytes().into(), Condition::Absent).await, Err(malformed()));
        let tag = registers.put_if(&key, current.bytes().into(), Condition::Absent).await.unwrap();
        let direct = |next: &HeadRecord| registers.put_if(&key, next.bytes().into(), Condition::Matches(tag.clone()));
        let next = HeadRecord { version: HeadVersion(2), ..current.clone() };
        for invalid in [
            current.clone(),
            HeadRecord { version: HeadVersion(3), ..next.clone() },
            HeadRecord { nonce: 2, ..next.clone() },
            HeadRecord { feed_key: FeedKey::for_log(LogId(2)), ..next.clone() },
        ] {
            assert_eq!(direct(&invalid).await, Err(malformed()));
        }
        for control in [
            Control::moving(Uuid::from_u128(3), b"reserved"), Control::Resume(Bytes::from_static(b"reserved")),
            Control::Terminal { digest: EvidenceKind::Terminal.digest(b"reserved") },
        ] {
            let kind = control.kind();
            let annex = standing(control).encode().unwrap();
            let invalid = HeadRecord { annex: annex.clone(), ..next.clone() };
            assert_eq!(direct(&invalid).await, Err(malformed()));
            if !matches!(kind, ControlKind::Resume) {
                let invalid = HeadRecord { nonce: 2, ..invalid };
                let request = SealEnvelope::new(&db, current.version, Next::Open { checkpoint: None, last_allowed: None })
                    .with_annex(annex);
                assert_eq!(registers.put_for_seal(
                    &key, invalid.bytes().into(), Condition::Matches(tag.clone()), &request,
                ).await, Err(malformed()));
            }
        }
        direct(&next).await.unwrap();
        assert_eq!(direct(&next).await, Err(RegisterError::Lost));
    }

    #[tokio::test]
    async fn collection_changes_release_only_the_held_position_at_a_fixed_floor() {
        use logkeeper::HeadRegister;

        let (_, db) = placed();
        let registers = ScopedHeadRegisters::new(Arc::new(MemoryRegisters::new()));
        let current = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(1), nonce: 1, annex: Bytes::new(),
            head: born(),
        };
        let key = head_key(&db);
        let encode = |version, position, collected_before, claim: Option<(u64, i64)>| {
            let annex = HeadAnnex {
                floor: crate::restorable_floor::RestorableFloor { position, time_micros: None },
                collected_before,
                collection_candidate: claim.map(|(at, d)| (at, crate::WitnessedDeadline::from_micros(d))),
                ..HeadAnnex::default()
            };
            Bytes::from(HeadRecord {
                version: HeadVersion(version), annex: annex.encode().unwrap(), ..current.clone()
            }.bytes())
        };
        assert_eq!(registers.put_if(&key, encode(1, 11, 0, Some((7, 20))), Condition::Absent).await, Err(malformed()));
        let born = registers.put_if(&key, current.bytes().into(), Condition::Absent).await.unwrap();
        assert_eq!(registers.put_if(
            &key, encode(2, 11, 0, Some((7, 20))), Condition::Matches(born.clone()),
        ).await, Err(malformed()));
        let raised = registers.put_if(&key, encode(2, 11, 0, None), Condition::Matches(born)).await.unwrap();
        let held = registers.put_if(&key, encode(3, 11, 0, Some((7, 20))), Condition::Matches(raised)).await.unwrap();
        for rejected in [
            encode(4, 10, 0, Some((7, 20))),
            encode(4, 11, 0, Some((7, 19))),
            encode(4, 11, 0, None),
            encode(4, 11, 8, None),
            encode(4, 12, 7, None),
        ] {
            assert_eq!(registers.put_if(&key, rejected, Condition::Matches(held.clone())).await, Err(malformed()));
        }
        let rearmed = registers.put_if(&key, encode(4, 11, 7, Some((11, 30))), Condition::Matches(held)).await.unwrap();
        registers.put_if(&key, encode(5, 11, 11, None), Condition::Matches(rearmed)).await.unwrap();
    }

    #[tokio::test]
    async fn replaying_birth_preserves_independent_sweep_reservations() {
        use logkeeper::HeadRegister;
        use MaintenanceCursor::{Orphan, Retirement};

        let (_, db) = placed();
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let cold = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(1), nonce: 1, annex: Bytes::new(),
            head: born(),
        };
        let key = head_key(&db);
        registers.put_if(&key, cold.bytes().into(), Condition::Absent).await.unwrap();
        let head = registers.get(&key).await.unwrap();
        assert_eq!(registers.get_cursor(&db, Retirement).await, Ok(None), "a birth leaves the cursors to Logkeeper");
        let zero = Bytes::from(Retirement.encode(SegmentId(0)));
        let tag = registers.put_cursor(&db, Retirement, zero.clone(), Condition::Absent).await.unwrap();
        let next = Bytes::from(Retirement.encode(SegmentId(9)));
        registers.put_cursor(&db, Retirement, next.clone(), Condition::Matches(tag.clone())).await.unwrap();
        assert_eq!(registers.put_cursor(&db, Retirement, zero.clone(), Condition::Matches(tag)).await, Err(RegisterError::Lost));

        let reopened = ScopedHeadRegisters::new(store);
        assert_eq!(reopened.put_if(&key, cold.bytes().into(), Condition::Absent).await, Err(RegisterError::Lost));
        assert_eq!(reopened.get_cursor(&db, Retirement).await.unwrap().unwrap().0, next);
        assert_eq!(reopened.get_cursor(&db, Orphan).await, Ok(None));
        assert_eq!(reopened.get(&key).await.unwrap(), head);
    }

    /// A store whose one armed head put loses to `rival`, installed under the same condition, and answers `Ambiguous`.
    struct RivalHead {
        inner: MemoryRegisters,
        rival: Mutex<Option<Bytes>>,
    }

    impl Objects for RivalHead {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
            Objects::get(&self.inner, key)
        }

        fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
            Box::pin(async move {
                let rival = matches!(condition, Condition::Matches(_)).then(|| self.rival.lock().unwrap().take()).flatten();
                let Some(rival) = rival else { return Objects::put_if(&self.inner, key, bytes, condition).await };
                Objects::put_if(&self.inner, key, rival, condition).await?;
                Err(RegisterError::Ambiguous)
            })
        }
    }

    /// A control write of unknown outcome is refused only by its exact successor: another control at the next version
    /// is the definite `HeadMoved`, and one a version later leaves the outcome unknown, since this write may have
    /// landed and been replaced.
    #[tokio::test]
    async fn an_ambiguous_control_write_is_settled_by_its_exact_successor() {
        let (at, db) = placed();
        let key = head_key(&db);
        let cold = HeadRecord {
            log_ref: db.clone(),
            feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(1),
            nonce: 1,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };
        for later_writes in [0, 1] {
            let theirs = Arc::new(MemoryRegisters::new());
            let other = ScopedHeadRegisters::new(theirs.clone());
            logkeeper::HeadRegister::put_if(&other, &key, cold.bytes().into(), Condition::Absent).await.unwrap();
            let control = Some(Control::Resume(Bytes::from_static(b"theirs")));
            let before = other.read(&at, None).await.unwrap();
            let mut won = other.commit_exact_control(&at, &before, ControlBasis::Unfenced, control).await.unwrap();
            for _ in 0..later_writes {
                let next = Some(Control::Resume(Bytes::from_static(b"later")));
                let before = other.read(&at, None).await.unwrap();
                won = other.commit_exact_control(&at, &before, ControlBasis::Resuming, next).await.unwrap();
            }
            let (rival, _) = Objects::get(theirs.as_ref(), &key).await.unwrap().unwrap();

            let store = Arc::new(RivalHead { inner: MemoryRegisters::new(), rival: Mutex::new(None) });
            let registers = ScopedHeadRegisters::new(store.clone());
            logkeeper::HeadRegister::put_if(&registers, &key, cold.bytes().into(), Condition::Absent).await.unwrap();
            let ours = Some(Control::Resume(Bytes::from_static(b"ours")));
            let before = registers.read(&at, None).await.unwrap();
            *store.rival.lock().unwrap() = Some(rival);
            let answer = registers.commit_exact_control(&at, &before, ControlBasis::Unfenced, ours).await;
            if later_writes == 0 {
                assert_eq!(answer, Err(Refusal::HeadMoved { current: Box::new(won) }.into()));
            } else {
                assert_eq!(answer, Err(WriteError::unknown(UnknownCause::Register)));
            }
        }
    }

    /// Selecting a Move or a Resume keeps every version that concludes it and ends the database, and a restore claim
    /// those of its wake, Park and End. One version fewer refuses the first write and leaves the head as it was.
    #[tokio::test]
    async fn a_selection_is_refused_before_it_spends_a_version_its_conclusion_needs() {
        let (at, db) = placed();
        let key = head_key(&db);
        let parked_at = |version| {
            let cold = HeadRecord {
                log_ref: db.clone(),
                feed_key: FeedKey::for_log(db.log),
                version: HeadVersion(version),
                nonce: 1,
                annex: HeadAnnex::default().encode().unwrap(),
                head: born(),
            };
            encode_with_birth(1, RecordedCut::default(), &cold.bytes(), BirthEvidence::default(), HeadVersion(version)).unwrap()
        };
        let controls = [(Control::moving(Uuid::from_u128(3), b"fence"), 3), (Control::Resume(Bytes::from_static(b"resume")), 4)];
        for (control, kept) in controls {
            let kind = control.kind();
            for (version, admitted) in [(u64::MAX - kept - 1, true), (u64::MAX - kept, false)] {
                let store = Arc::new(MemoryRegisters::new());
                let registers = ScopedHeadRegisters::new(store.clone());
                Objects::put_if(store.as_ref(), &key, parked_at(version), Condition::Absent).await.unwrap();
                for (name, value) in registers.birth_slots(&db).unwrap() {
                    Objects::put_if(store.as_ref(), &name, value, Condition::Absent).await.unwrap();
                }
                let before = registers.read(&at, None).await.unwrap();
                let answer = registers.commit_exact_control(&at, &before, ControlBasis::Unfenced, Some(control.clone())).await;
                if admitted {
                    assert_eq!(answer.unwrap().version, HeadVersion(version + 1), "{kind:?}");
                } else {
                    assert_eq!(answer, Err(Refusal::Exhausted.into()), "{kind:?}");
                    assert_eq!(registers.read(&at, None).await.unwrap().head, before.head, "{kind:?}");
                }
            }
        }
        for (version, admitted) in [(u64::MAX - 3, true), (u64::MAX - 2, false)] {
            let store = Arc::new(MemoryRegisters::new());
            let registers = ScopedHeadRegisters::new(store.clone());
            Objects::put_if(store.as_ref(), &key, parked_at(version), Condition::Absent).await.unwrap();
            let claim = registers.begin_restore(&at, HeadVersion(version), [7; 32], 1).await;
            if admitted {
                assert!(claim.is_ok());
            } else {
                assert_eq!(claim.err(), Some(Refusal::Exhausted));
            }
        }
    }

    /// An ambiguous control write never claims `Ok` when a seal (including an end) wins `expected + 1` with the
    /// same annex bytes, nor when an `A -> B -> A` cycle returns those annex bytes at `expected + 2` (F7-01-1).
    #[tokio::test]
    async fn an_ambiguous_control_write_rejects_winning_seal_end_and_aba_return() {
        let (at, db) = placed();
        let key = head_key(&db);
        let cold = HeadRecord {
            log_ref: db.clone(),
            feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(1),
            nonce: 1,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };

        let ours = Some(Control::Resume(Bytes::from_static(b"ours")));
        let expected_annex = HeadAnnex { control: ours.clone(), ..HeadAnnex::default() }.encode().unwrap();

        // Case 1: an End seal wins version 2 carrying the exact same annex bytes -> Refusal::Ended.
        let ended = HeadRecord {
            version: HeadVersion(2),
            nonce: 2,
            annex: expected_annex.clone(),
            head: ended_unwritten(Bytes::new()),
            ..cold.clone()
        };
        let end_bytes = encode_with_birth(
            1, RecordedCut::default(), &ended.bytes(), BirthEvidence::default(), HeadVersion(2),
        ).unwrap();
        let store = Arc::new(RivalHead { inner: MemoryRegisters::new(), rival: Mutex::new(Some(end_bytes)) });
        let registers = ScopedHeadRegisters::new(store);
        logkeeper::HeadRegister::put_if(&registers, &key, cold.bytes().into(), Condition::Absent).await.unwrap();
        let before = registers.read(&at, None).await.unwrap();
        let answer = registers.commit_exact_control(&at, &before, ControlBasis::Unfenced, ours.clone()).await;
        assert_eq!(answer, Err(Refusal::Ended { current: Box::new(ended.into()) }.into()));

        // Case 2: an open seal wins version 2 (last_seal = 2 != 1) with the exact same annex bytes -> Refusal::HeadMoved.
        let open_seal = HeadRecord {
            version: HeadVersion(2),
            nonce: 2,
            annex: expected_annex.clone(),
            ..cold.clone()
        };
        let open_seal_bytes = encode_with_birth(
            2, RecordedCut::default(), &open_seal.bytes(), BirthEvidence::default(), HeadVersion(2),
        ).unwrap();
        let store = Arc::new(RivalHead { inner: MemoryRegisters::new(), rival: Mutex::new(Some(open_seal_bytes)) });
        let registers = ScopedHeadRegisters::new(store);
        logkeeper::HeadRegister::put_if(&registers, &key, cold.bytes().into(), Condition::Absent).await.unwrap();
        let before = registers.read(&at, None).await.unwrap();
        let answer = registers.commit_exact_control(&at, &before, ControlBasis::Unfenced, ours.clone()).await;
        assert_eq!(answer, Err(Refusal::HeadMoved { current: Box::new(open_seal.into()) }.into()));

        // A projected view cannot distinguish these bytes from a successful edit.
        // Keep the full record even when the wrapper carries the prior seal revision.
        let changed_nonce = HeadRecord {
            version: HeadVersion(2), nonce: 3, annex: expected_annex.clone(), ..cold.clone()
        };
        let rival = encode_with_birth(
            1, RecordedCut::default(), &changed_nonce.bytes(), BirthEvidence::default(), HeadVersion(1),
        ).unwrap();
        let store = Arc::new(RivalHead { inner: MemoryRegisters::new(), rival: Mutex::new(Some(rival)) });
        let registers = ScopedHeadRegisters::new(store);
        logkeeper::HeadRegister::put_if(&registers, &key, cold.bytes().into(), Condition::Absent).await.unwrap();
        let before = registers.read(&at, None).await.unwrap();
        let answer = registers.commit_exact_control(&at, &before, ControlBasis::Unfenced, ours.clone()).await;
        assert_eq!(answer, Err(Refusal::HeadMoved { current: Box::new(changed_nonce.into()) }.into()));

        // Case 3: an A -> B -> A return at version 3 carries the exact same annex bytes -> Unknown(Register).
        let aba_return = HeadRecord {
            version: HeadVersion(3),
            nonce: 1,
            annex: expected_annex,
            ..cold.clone()
        };
        let aba_bytes = encode_with_birth(
            1, RecordedCut::default(), &aba_return.bytes(), BirthEvidence::default(), HeadVersion(1),
        ).unwrap();
        let store = Arc::new(RivalHead { inner: MemoryRegisters::new(), rival: Mutex::new(Some(aba_bytes)) });
        let registers = ScopedHeadRegisters::new(store);
        logkeeper::HeadRegister::put_if(&registers, &key, cold.bytes().into(), Condition::Absent).await.unwrap();
        let before = registers.read(&at, None).await.unwrap();
        let answer = registers.commit_exact_control(&at, &before, ControlBasis::Unfenced, ours.clone()).await;
        assert_eq!(answer, Err(WriteError::unknown(UnknownCause::Register)));
    }

    #[tokio::test]
    async fn home_move_seal_binds_the_selected_control_and_preserves_the_annex() {
        use crate::{CellLimits, PoolLog, keeper::{LogTier, Placement}};
        use logkeeper_contract::NodeId;
        use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

        let cluster = logkeeper_contract::ClusterId::new("c").unwrap();
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(cluster.clone()).unwrap();
        let registers = Arc::new(MemoryRegisters::new());
        let keys = Arc::new(MemorySegmentKeys::new());
        keepers.read_keys(keys.copies());
        let open = |name, node: u8| {
            let scope = crate::memory::named("c", name);
            let owner = log_address::group_id(&scope.pool);
            let tier = LogTier::new(
                crate::keeper::KeeperBoundary::standard(keepers.port([node; 32], NodeId(node.into()), cluster.clone(), owner), Placement::Static(keepers.members())),
                registers.clone(), scope.cell.clone(), scope.pool.clone(), 1_000,
                logkeeper::LogConfig::new(std::time::Duration::from_secs(1)), keepers.identities(), keys.clone(),
                crate::keeper::node_ports(&rtdb_effects::system::effects()),
            ).unwrap();
            PoolLog::new(tier.log().unwrap(), keepers.identities(), CellLimits::TEST_DEFAULT, scope)
                .with_scoped_heads(tier.scoped_heads())
        };
        let source = open("source", 1).database(Uuid::from_u128(10));
        let destination = open("destination", 2).database(Uuid::from_u128(10));
        source.create(Bytes::new()).await.unwrap();
        let initial = source.observe_head().await.unwrap();
        let id = Uuid::from_u128(20);
        source.fence_parked_for_move(&initial, id, Bytes::from_static(b"move")).await.unwrap();
        let fenced = source.observe_head().await.unwrap();
        let control = destination.scoped_heads().unwrap().move_seal_control(&destination.db, &fenced, id).await.unwrap();
        let envelope = SealEnvelope::new(
            &destination.log_ref(), fenced.head.version, Next::Move { to: destination.log_ref().owner },
        );

        let judged = |sealed: WriteResult<Sealed>| matches!(sealed,
            Err(WriteError::Definite(Refusal::JudgeRefused { code, .. })) if code == crate::errors::REFUSED_CONFLICT.name);
        assert!(judged(destination.heads().seal(envelope.clone()).await));
        assert!(judged(destination.heads().seal(envelope.clone().with_register_input(RegisterInput::Move([0; 32]).encode())).await));
        let envelope = envelope.with_register_input(RegisterInput::Move(control).encode());
        assert!(destination.heads().seal(envelope.clone().with_annex(fenced.head.annex.clone())).await.is_err());
        assert_eq!(source.observe_head().await.unwrap().head, fenced.head);

        let sealed = destination.heads().seal(envelope).await.unwrap();
        let Sealed::Settled(head) = sealed else { panic!("a parked Home stays parked"); };
        assert_eq!(head.version.0, fenced.head.version.0 + 1);
        assert_eq!(head.owner, destination.log_ref().owner);
        assert_eq!(head.annex, fenced.head.annex);
        assert_eq!(head.value, fenced.head.value);
    }

    #[test]
    fn a_move_over_an_open_head_is_refused_before_its_writer_is_fenced() {
        use logkeeper::HeadRegister;

        with_scoped_cell(async |cell| {
            let scope = cell.scope();
            let db = log_ref(&scope.db(Uuid::from_u128(42)));
            let (log, registers) = cell.scoped_handle(1);
            let cold = log.birth(&db, Birth::empty(db.log, ROOT)).await.unwrap();
            let wake = SealEnvelope::new(&db, cold.version, Next::Open { checkpoint: None, last_allowed: None });
            let (_, writer) = log.seal(wake).await.unwrap().into_parts();
            let writer = writer.unwrap();
            let head = writer.installed_head();
            let refused = judge_refusal("A Move cannot adopt a head with a live writer");
            for control in [None, Some([7; 32])] {
                let next = Next::Move { to: logkeeper_testkit::test_group("other") };
                let mut envelope = SealEnvelope::new(&db, head.version, next);
                if let Some(control) = control { envelope = envelope.with_register_input(RegisterInput::Move(control).encode()); }
                assert_eq!(registers.get_for_seal(&head_key(&db), &envelope).await, Err(refused.clone()));
            }
            assert!(writer.reseal(None).await.is_ok(), "the writer still owns its segment");
        });
    }

    #[tokio::test]
    async fn a_terminal_end_requires_the_exact_tag_and_selected_evidence() {
        let registers = ScopedHeadRegisters::new(Arc::new(MemoryRegisters::new()));
        let (at, db) = placed();
        let key = head_key(&db);
        let mut current = HeadRecord {
            log_ref: db.clone(),
            feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(1),
            nonce: 1,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };
        let original = logkeeper::HeadRegister::put_if(&registers, &key, current.bytes().into(), Condition::Absent).await.unwrap();
        current.version = HeadVersion(2);
        current.annex = standing(Control::Standing(Bytes::from_static(b"control"))).encode().unwrap();
        let tag = logkeeper::HeadRegister::put_if(&registers, &key, current.bytes().into(), Condition::Matches(original.clone())).await.unwrap();

        let envelope = Bytes::from_static(br#"{"predecessor":2,"evidence":"selected ending"}"#);
        let keep = async |body: Bytes| Control::Terminal {
            digest: registers.keep_evidence(&at, EvidenceKind::Terminal, body).await.unwrap(),
        };
        let control = keep(envelope.clone()).await;
        let annex = standing(control.clone()).encode().unwrap();
        let end = HeadRecord {
            version: HeadVersion(3),
            nonce: 2,
            head: ended_unwritten(Bytes::from_static(b"memo")),
            annex: annex.clone(),
            ..current.clone()
        };
        assert_eq!(logkeeper::HeadRegister::put_if(&registers, &key, end.bytes().into(), Condition::Matches(original)).await, Err(RegisterError::Lost));
        let other = keep(Bytes::from_static(br#"{"predecessor":2,"evidence":"other ending"}"#)).await;
        let other_annex = standing(other).encode().unwrap();
        let request = SealEnvelope::new(&db, HeadVersion(2), Next::End(Ending::Closed {
            expected_end: Lsn(0), memo: Bytes::from_static(b"memo"),
        }));
        assert_eq!(logkeeper::HeadRegister::put_if(
            &registers, &key, end.bytes().into(), Condition::Matches(tag.clone()),
        ).await, Err(malformed()));
        assert_eq!(logkeeper::HeadRegister::put_for_seal(
            &registers, &key, end.bytes().into(), Condition::Matches(tag.clone()), &request.clone().with_annex(other_annex),
        ).await, Err(RegisterError::Lost));
        let stale = keep(Bytes::from_static(br#"{"predecessor":1}"#)).await;
        let mismatched = HeadRecord {
            annex: standing(stale).encode().unwrap(),
            ..end.clone()
        };
        assert_eq!(logkeeper::HeadRegister::put_for_seal(
            &registers, &key, mismatched.bytes().into(), Condition::Matches(tag.clone()),
            &request.clone().with_annex(mismatched.annex.clone()),
        ).await, Err(RegisterError::Lost));
        let forged = HeadRecord {
            annex: HeadAnnex {
                floor: crate::restorable_floor::RestorableFloor { position: 11, time_micros: None },
                collected_before: 7,
                control: Some(control),
                ..HeadAnnex::default()
            }.encode().unwrap(),
            ..end.clone()
        };
        assert_eq!(logkeeper::HeadRegister::put_for_seal(
            &registers, &key, forged.bytes().into(), Condition::Matches(tag.clone()),
            &request.clone().with_annex(forged.annex.clone()),
        ).await, Err(malformed()));
        assert_eq!(registers.read(&at, None).await.unwrap().head, current.clone().into());
        let repeated = HeadRecord { nonce: current.nonce, ..end.clone() };
        assert_eq!(logkeeper::HeadRegister::put_for_seal(
            &registers, &key, repeated.bytes().into(), Condition::Matches(tag.clone()), &request.clone().with_annex(annex.clone()),
        ).await, Err(malformed()));
        let sealed = logkeeper::HeadRegister::put_for_seal(
            &registers, &key, end.bytes().into(), Condition::Matches(tag), &request.with_annex(annex.clone()),
        ).await.unwrap();
        let reopened = HeadRecord { version: HeadVersion(4), ..current };
        let request = SealEnvelope::new(&db, end.version, Next::Open { checkpoint: None, last_allowed: None });
        assert_eq!(logkeeper::HeadRegister::put_for_seal(
            &registers, &key, reopened.bytes().into(), Condition::Matches(sealed), &request,
        ).await, Err(RegisterError::Lost));
        let ended = registers.read(&at, None).await.unwrap();
        assert_eq!(ended.head, end.into());
        let selected = registers.terminal_evidence(&at, &annex).await.unwrap();
        assert_eq!(selected, envelope);
    }

    #[tokio::test]
    async fn a_terminal_end_without_selected_evidence_is_refused() {
        let registers = ScopedHeadRegisters::new(Arc::new(MemoryRegisters::new()));
        let (at, db) = placed();
        let key = head_key(&db);
        let cold = HeadRecord {
            log_ref: db.clone(),
            feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(1),
            nonce: 1,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };
        let tag = logkeeper::HeadRegister::put_if(&registers, &key, cold.bytes().into(), Condition::Absent).await.unwrap();
        let memo = Bytes::from_static(b"memo");
        let end = HeadRecord { version: HeadVersion(2), nonce: 2, head: ended_unwritten(memo.clone()), ..cold.clone() };
        let request = SealEnvelope::new(&db, cold.version, Next::End(Ending::Closed { expected_end: Lsn(0), memo }));
        assert_eq!(logkeeper::HeadRegister::put_for_seal(
            &registers, &key, end.bytes().into(), Condition::Matches(tag), &request,
        ).await, Err(judge_refusal("The End selects no terminal evidence")));
        assert_eq!(registers.read(&at, None).await.unwrap().head, cold.into());
    }

    #[tokio::test]
    async fn busy_certification_resumes_the_same_operation() {
        let mut steps = [Err(Refusal::Busy), Err(Refusal::Busy), Ok(Lsn(17))].into_iter();
        let recovered = resume_certification(|| std::future::ready(steps.next().unwrap())).await;
        assert!(matches!(recovered, Ok(Lsn(17))));
        assert!(steps.next().is_none());
    }

    #[tokio::test]
    async fn busy_certification_ends_after_the_longest_admissible_walk() {
        let mut attempts = 0u64;
        let recovered = resume_certification(|| {
            attempts += 1;
            std::future::ready(Err::<Lsn, _>(Refusal::Busy))
        }).await;
        assert_eq!(recovered, Err(Refusal::Busy));
        assert_eq!(attempts, MAX_CERTIFICATION_ATTEMPTS);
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
    fn a_storage_denial_while_certifying_a_cut_stays_a_definite_storage_denial() {
        use logkeeper_contract::ObjectOperation;
        let keeper = Refusal::StorageDenied { operation: ObjectOperation::Put, object: "head/d/00/0000".to_owned() };
        assert_eq!(read_error(cut_refusal(crate::log_error(keeper.clone()))), keeper);
        let store: Anomaly = rtdb_blob::Error::PermissionDenied { key: "registers/x".to_owned(), message: "HTTP 403".to_owned() }.into();
        let refused = read_error(cut_refusal(store));
        assert_eq!(refused, Refusal::StorageDenied { operation: ObjectOperation::Get, object: "registers/x".to_owned() });
        let anomaly = crate::log_anomaly(refused);
        assert_eq!(anomaly.code, rtdb_blob::error::PERMISSION_DENIED);
        assert_eq!(anomaly.retry(), rtdb_value::error::Retry::Never);
    }

    #[test]
    fn a_head_without_the_revision_is_refused() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut before_feed = b"rtdb/head-scope/v3\0".to_vec();
        before_feed.extend_from_slice(&current[PREFIX + 16..]);
        assert_eq!(decode_head_record(&before_feed), None);
        assert_eq!(decode_head_record(&current), Some(record));
    }

    #[test]
    fn one_cut_prefix_delimits_every_shape_and_leaves_the_exact_suffix() {
        for words in 0u8..8 {
            let held = RecordedCut {
                frame_digest: (words & 4 != 0).then_some([13; 32]),
                pending: (words & 2 != 0).then_some((Lsn(u64::MAX), i64::MAX)),
                time_micros: (words & 1 != 0).then_some(i64::MIN),
            };
            let mut raw = Vec::new();
            cut::append(&mut raw, held);
            assert_eq!(raw[0], 128 + words);
            assert_eq!(raw.len(), 1 + 8 * usize::from(words));
            for end in 0..raw.len() {
                assert!(cut::split(&raw[..end]).is_none());
            }
            let suffix = [128, 0, 1, 135];
            raw.extend_from_slice(&suffix);
            assert_eq!(cut::split(&raw), Some((held, &suffix[..])));
            for invalid in [0, 1, 127, 136, 255] {
                raw[0] = invalid;
                assert!(cut::split(&raw).is_none());
            }
        }
    }

    #[test]
    fn a_prepared_attachment_needs_a_private_nonempty_cut_with_a_digest() {
        let held = RecordedCut::parked(Some(i64::MIN), [0; 32]);
        let payload = [128, 0, 1, 135];
        let raw = cut::prepare(1, true, held, &payload).unwrap();
        assert_eq!(cut::reopen(1, true, &raw), Some((held, &payload[..])));
        assert!(cut::reopen(1, false, &raw).is_none());
        assert!(cut::reopen(0, true, &raw).is_none());
        assert!(cut::prepare(1, true, RecordedCut::default(), &payload).is_none());
        assert_eq!(cut::prepare(0, false, held, &[]), Some(vec![128]));
    }

    #[test]
    fn a_head_with_a_scope_but_without_the_recorded_cut_format_is_refused() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let mut legacy = b"rtdb/head-scope/v1\0".to_vec();
        legacy.extend_from_slice(&1u64.to_be_bytes());
        legacy.extend_from_slice(&record.bytes());
        assert_eq!(decode_head_record(&legacy), None);
        assert_eq!(decode_head_record(&encode(1, RecordedCut::default(), &record.bytes())), Some(record));
    }

    #[test]
    fn a_head_without_the_private_restore_format_is_refused() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let mut bytes = encode(1, RecordedCut::default(), &record.bytes()).to_vec();
        bytes[b"rtdb/head-scope/v".len()] = b'2';
        assert_eq!(decode_head_record(&bytes), None);
    }

    #[test]
    fn a_scoped_head_before_the_annex_cutover_is_refused() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let mut bytes = encode(1, RecordedCut::default(), &record.bytes()).to_vec();
        bytes[b"rtdb/head-scope/v".len()] = b'5';
        assert_eq!(decode_head_record(&bytes), None);
    }

    #[test]
    fn a_scoped_head_without_the_loss_evidence_slot_is_refused() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v6\0".to_vec();
        legacy.extend_from_slice(&current[PREFIX..PREFIX + 20]);
        legacy.extend_from_slice(&current[PREFIX + 24..]);
        assert_eq!(decode_head_record(&current), Some(record));
        assert_eq!(decode_head_record(&legacy), None);
    }

    #[test]
    fn scoped_heads_and_private_restores_refuse_legacy_publication_pointers() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v12\0".to_vec();
        legacy.extend_from_slice(&current[PREFIX..PREFIX + HEADER_SIZE]);
        legacy.extend_from_slice(&[0u8; 24]);
        legacy.extend_from_slice(&current[PREFIX + HEADER_SIZE..]);
        assert!(decode_head_record(&legacy).is_none());

        let pending = PendingRestore { retry: [4; 32], base: &current, working: &current }.encode().unwrap();
        let mut legacy = b"rtdb/head-restore/v7\0".to_vec();
        legacy.extend_from_slice(&pending[PREFIX..PREFIX + HEADER_SIZE]);
        legacy.extend_from_slice(&[0u8; 24]);
        legacy.extend_from_slice(&pending[PREFIX + HEADER_SIZE..]);
        assert!(restore::decode(&legacy).is_none());
    }

    #[test]
    fn scoped_heads_and_private_restores_refuse_the_format_before_pending_publication() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v7\0".to_vec();
        legacy.extend_from_slice(&current[PREFIX..PREFIX + 16]);
        legacy.extend_from_slice(&current[PREFIX + HEADER_SIZE..]);
        assert_eq!(decode_head_record(&legacy), None);

        let pending = PendingRestore { retry: [4; 32], base: &current, working: &current }.encode().unwrap();
        let mut legacy = b"rtdb/head-restore/v4\0".to_vec();
        legacy.extend_from_slice(&pending[PREFIX..PREFIX + 16]);
        legacy.extend_from_slice(&pending[PREFIX + HEADER_SIZE..]);
        assert!(restore::decode(&legacy).is_none());
    }

    #[test]
    fn a_scoped_head_without_the_restore_evidence_slot_is_refused() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v9\0".to_vec();
        legacy.extend_from_slice(&current[PREFIX..PREFIX + HEADER_SIZE + 8]);
        legacy.extend_from_slice(&current[PREFIX + HEADER_SIZE + 12..]);
        assert_eq!(decode_head_record(&current), Some(record));
        assert_eq!(decode_head_record(&legacy), None);
    }

    #[test]
    fn a_scoped_head_without_authenticated_restore_openings_is_refused() {
        let (_, db) = placed();
        let record = HeadRecord {
            feed_key: FeedKey::for_log(db.log), log_ref: db, version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let mut legacy = b"rtdb/head-scope/v11\0".to_vec();
        legacy.extend_from_slice(&current[PREFIX..]);
        assert_eq!(decode_head_record(&current), Some(record));
        assert_eq!(decode_head_record(&legacy), None);

        let pending = PendingRestore { retry: [4; 32], base: &current, working: &current }.encode().unwrap();
        let mut legacy_restore = b"rtdb/head-restore/v6\0".to_vec();
        legacy_restore.extend_from_slice(&pending[PREFIX..]);
        assert!(restore::decode(&legacy_restore).is_none());
    }

    #[tokio::test]
    async fn retired_placement_evidence_is_refused_in_both_head_scope_envelopes() {
        let (at, db) = placed();
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log),
            version: HeadVersion(7), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let raw = record.bytes();
        let current = encode_with_birth(5, RecordedCut::default(), &raw, BirthEvidence::default(), HeadVersion(7)).unwrap();
        let chained = encode_with_birth(5, RecordedCut::default(), &raw, BirthEvidence {
            epoch_predecessor: Some((5, [3; 32])), ..Default::default()
        }, HeadVersion(7)).unwrap();
        assert!(current.starts_with(evidence::TAG));
        assert_eq!(current[20], evidence::PLAIN);
        assert_eq!(chained[20], evidence::CHAINED);
        assert_eq!(chained.len(), current.len() + 32);
        let start = PREFIX + HEADER_SIZE;
        assert_eq!(&chained[start..start + 8], &5u64.to_be_bytes());

        for bytes in [&current, &chained] {
            let store = Arc::new(MemoryRegisters::new());
            store.put_if(&head_key(&db), bytes.clone(), Condition::Absent).await.unwrap();
            assert!(ScopedHeadRegisters::new(store).birth(&at).await.unwrap().is_none());
        }

        let mut old = TAG_R79.to_vec();
        old.extend_from_slice(&current[PREFIX..]);
        let mut placed = chained.to_vec();
        placed.splice(start..start, [0; 8]);
        for bytes in [old, placed] {
            let store = Arc::new(MemoryRegisters::new());
            store.put_if(&head_key(&db), Bytes::from(bytes), Condition::Absent).await.unwrap();
            assert_eq!(ScopedHeadRegisters::new(store).birth(&at).await.err(), Some(Refusal::Corrupted));
        }
    }

    #[test]
    fn issuer_handoff_opening_is_bound_to_the_logical_epoch() {
        let birth = BirthEvidence { birth: b"birth", restores: b"restore", epoch_predecessor: Some((5, [3; 32])), ..Default::default() };
        let rolled = encode_with_birth(5, RecordedCut::default(), b"head", birth, HeadVersion(7)).unwrap();
        assert_eq!(rolled[20], evidence::CHAINED);
        let (rolled, ..) = split_birth(&rolled).unwrap();
        assert_eq!(rolled.epoch_predecessor, Some((5, [3; 32])));
        assert_eq!((rolled.birth, rolled.restores), (birth.birth, birth.restores));
        let wrong_epoch = encode_with_birth(8, RecordedCut::default(), b"head", birth, HeadVersion(8)).unwrap();
        assert_eq!(split_birth(&wrong_epoch).unwrap().0.epoch_predecessor, None);
    }

    #[tokio::test]
    async fn an_old_head_without_a_writer_installation_epoch_is_refused() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let (at, db) = placed();
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let bytes = Bytes::from(record.bytes());
        store.put_if(&head_key(&db), bytes, Condition::Absent).await.unwrap();
        assert_eq!(registers.read(&at, None).await, Err(Refusal::Corrupted));
    }

    #[tokio::test]
    async fn a_new_restore_reserves_the_route_to_exposure_and_a_retry_uses_the_same_claim() {
        let (at, db) = placed();
        let key = head_key(&db);
        let version = HeadVersion(u64::MAX - 2);
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), version, nonce: 0,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };
        for left in 0..=4 {
            let store = Arc::new(MemoryRegisters::new());
            let registers = ScopedHeadRegisters::new(store.clone());
            let mut raw = encode(1, RecordedCut::default(), &record.bytes()).to_vec();
            raw[PREFIX..PREFIX + HEADER_SIZE].copy_from_slice(&(u128::MAX - left).to_be_bytes());
            let base = Bytes::from(raw);
            store.put_if(&key, base.clone(), Condition::Absent).await.unwrap();
            let claim = registers.begin_restore(&at, version, [9; 32], 1).await;
            if left < 4 {
                assert!(matches!(claim, Err(Refusal::Exhausted)));
                assert_eq!(store.get(&key).await.unwrap().unwrap().0, base);
                continue;
            }
            let (_, _, first) = claim.unwrap();
            let (_, _, retry) = registers.begin_restore(&at, version, [9; 32], 1).await.unwrap();
            assert_eq!(first.object.bytes(), retry.object.bytes());
            assert!(restore::seal_room(retry.object.bytes(), None));
            retry.cancel_unstarted().await.unwrap();
            assert!(matches!(registers.begin_restore(&at, version, [9; 32], 1).await, Err(Refusal::Exhausted)));
        }
    }

    #[tokio::test]
    async fn a_parked_head_with_a_retired_annex_refuses_the_private_restore_claim() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let (at, db) = placed();
        let base = standing(Control::Standing(Bytes::from_static(b"control"))).encode().unwrap();
        let retired = b"rtdb/head-annex/v8\0\0\x01\0\0\0\0\0\0\0\x01\0\x0cinstallation";
        let annex = Bytes::from([retired.as_slice(), base.as_ref()].concat());
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), version: HeadVersion(1), nonce: 0, annex,
            head: born(),
        };
        store.put_if(&head_key(&db), encode(1, RecordedCut::default(), &record.bytes()), Condition::Absent).await.unwrap();

        let error = registers.begin_restore(&at, record.version, [9; 32], 1).await.err().unwrap();
        assert_eq!(error, Refusal::Corrupted);
        assert_eq!(registers.read(&at, None).await.unwrap().head, record.into());
        assert!(registers.pending_restore(&at).await.unwrap().is_none());
    }

    #[test]
    fn only_the_working_turn_checks_its_own_predecessor_and_exposes_the_selected_image() {
        let held = [9; 32];
        let mut other = held;
        other[31] ^= 1;
        assert!(restore::park_input(true, &held, Some(&held)));
        assert!(!restore::park_input(false, &held, Some(&held)));
        assert!(!restore::park_input(true, &held, Some(&other)));
        assert!(!restore::park_input(true, &held, None));
        assert!(restore::checks_seal(Some(false), 7, 7));
        assert!(!restore::checks_seal(Some(false), 8, 7));
        assert!(!restore::checks_seal(Some(true), 7, 7));
        assert!(!restore::checks_seal(None, 7, 7));
        assert!(restore::selected_image(held, held, 7, 7, true, true, true));
        assert!(!restore::selected_image(held, other, 7, 7, true, true, true));
        assert!(!restore::selected_image(held, held, 7, 8, true, true, true));
        for (pool, head, annex) in [(false, true, true), (true, false, true), (true, true, false)] {
            assert!(!restore::selected_image(held, held, 7, 7, pool, head, annex));
        }
    }

    #[test]
    fn a_register_input_names_its_kind_and_a_move_control_fits_only_a_move() {
        let (_, db) = placed();
        let turn = |length| RegisterInput::Restore(RestoreTurn { db: db.clone(), input: vec![7; length].into() });
        for input in [turn(restore::TURN), turn(restore::ENDING), RegisterInput::Move([7; 32])] {
            assert_eq!(RegisterInput::decode(&db, &input.encode()), Ok(input));
        }
        for bytes in [vec![], vec![0; 33], vec![RegisterInput::MOVE; 32], vec![RegisterInput::RESTORE; 33], vec![3; 33]] {
            assert_eq!(RegisterInput::decode(&db, &bytes.into()), Err(malformed()));
        }
        let wake = SealEnvelope::new(&db, HeadVersion(1), Next::Open { checkpoint: None, last_allowed: None });
        assert_eq!(RegisterInput::from_seal(&wake.with_register_input(RegisterInput::Move([7; 32]).encode())), Err(malformed()));
    }

    #[tokio::test]
    async fn explicit_restore_turn_isolates_pending_restore_from_ordinary_reads() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let (at, db) = placed();
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), version: HeadVersion(7), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(5, RecordedCut::default(), &record.bytes());
        let pending = PendingRestore { retry: [9; 32], base: &current, working: &current }.encode().unwrap();
        store.put_if(&head_key(&db), pending, Condition::Absent).await.unwrap();

        assert!(registers.restore_state(&at, [9; 32], 6).await.unwrap().is_none());
        let (_, _, claim) = registers.restore_state(&at, [9; 32], 5).await.unwrap().unwrap();
        let turn = claim.turn(&registers, &at).unwrap();
        assert_eq!(&turn.input[32..40], &5u64.to_be_bytes());
        assert_eq!(&turn.input[40..], &current[21..37]);
        let mut input = turn.input.to_vec();
        input[0] ^= 1;
        let wrong = RestoreTurn { db: db.clone(), input: input.into() };
        assert_eq!(registers.read(&at, None).await, Err(Refusal::Busy));
        assert_eq!(registers.read(&at, Some(&wrong)).await, Err(Refusal::Busy));
        assert_eq!(registers.read(&at, Some(&turn)).await.unwrap().head.version, HeadVersion(7));
    }

    /// A store whose tags name content, as S3's do: equal bytes have equal tags.
    #[derive(Default)]
    struct ContentTagged(Mutex<std::collections::BTreeMap<String, Bytes>>);

    impl ContentTagged {
        fn tag(bytes: &Bytes) -> Tag { Tag(format!("{:02x?}", logkeeper_contract::root_digest(bytes))) }
    }

    impl Objects for ContentTagged {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
            let held = self.0.lock().unwrap().get(key).map(|bytes| (bytes.clone(), Self::tag(bytes)));
            Box::pin(std::future::ready(Ok(held)))
        }

        fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
            let mut objects = self.0.lock().unwrap();
            let admitted = match (objects.get(key), &condition) {
                (None, Condition::Absent) => true,
                (Some(held), Condition::Matches(tag)) => Self::tag(held) == *tag,
                _ => false,
            };
            let written = if admitted {
                let tag = Self::tag(&bytes);
                objects.insert(key.to_owned(), bytes);
                Ok(tag)
            } else {
                Err(RegisterError::Lost)
            };
            Box::pin(std::future::ready(written))
        }
    }

    /// A restore read the head, armed its due and sent its mark, and the due came first. The mark does not land, the head is
    /// what it was, and the restore reads again. A mark that stands is left to whoever finishes the restore.
    #[tokio::test]
    async fn a_mark_never_lands_after_the_due_that_found_none() {
        let registers = ScopedHeadRegisters::new(Arc::new(ContentTagged::default()));
        let (at, db) = placed();
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), version: HeadVersion(1), nonce: 0,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };
        let base = encode(1, RecordedCut::default(), &record.bytes());
        registers.store.put_if(&head_key(&db), base, Condition::Absent).await.unwrap();

        let RestoreStart::Unmarked(late) = registers.start_restore(&at, HeadVersion(1), [9; 32], 1).await.unwrap()
            else { panic!("no restore is pending"); };
        registers.withdraw_unmarked_restores(&at).await.unwrap();
        assert!(late.mark().await.unwrap().is_none());
        assert_eq!(registers.read(&at, None).await.unwrap().head, record.into());

        registers.begin_restore(&at, HeadVersion(1), [9; 32], 1).await.unwrap();
        assert_eq!(registers.withdraw_unmarked_restores(&at).await, Err(Refusal::Busy));
        assert!(registers.pending_restore(&at).await.unwrap().is_some());
    }

    /// A cancelled private restore returns the register to its base version, and no write sent before the cancel can land
    /// after it, even where a tag names content. Writing the base's old bytes back would admit the delayed claim.
    #[tokio::test]
    async fn a_write_sent_before_a_cancelled_restore_never_lands_after_it() {
        let store = Arc::new(ContentTagged::default());
        let registers = ScopedHeadRegisters::new(store.clone());
        let (at, db) = placed();
        let key = head_key(&db);
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), version: HeadVersion(1), nonce: 0,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };
        let base = encode(1, RecordedCut::default(), &record.bytes());
        let parked = store.put_if(&key, base.clone(), Condition::Absent).await.unwrap();

        let (_, _, delayed) = registers.begin_restore(&at, HeadVersion(1), [9; 32], 1).await.unwrap();
        let (claim, private) = store.get(&key).await.unwrap().unwrap();
        let stamp = PREFIX..PREFIX + HEADER_SIZE;
        assert_eq!(&claim[stamp.clone()], &1u128.to_be_bytes());
        let reopened = ScopedHeadRegisters::new(store.clone());
        let (_, _, recovered) = reopened.restore_state(&at, [9; 32], 1).await.unwrap().unwrap();
        recovered.cancel_unstarted().await.unwrap();
        let (after, _) = store.get(&key).await.unwrap().unwrap();
        assert_eq!(&after[stamp.clone()], &2u128.to_be_bytes());
        assert_eq!(&after[..PREFIX], &base[..PREFIX]);
        assert_eq!(&after[stamp.end..], &base[stamp.end..]);
        assert_eq!(registers.read(&at, None).await.unwrap().head, record.into());
        for sent_under in [&parked, &private] {
            assert_eq!(store.put_if(&key, claim.clone(), Condition::Matches(sent_under.clone())).await, Err(RegisterError::Lost));
        }

        registers.begin_restore(&at, HeadVersion(1), [9; 32], 1).await.unwrap();
        let (again, _) = store.get(&key).await.unwrap().unwrap();
        assert_eq!(&again[stamp], &3u128.to_be_bytes());
        assert_eq!(delayed.cancel_unstarted().await, Err(Refusal::Busy));
        assert_eq!(recovered.cancel_unstarted().await, Err(Refusal::Busy));
        assert_eq!(store.get(&key).await.unwrap().unwrap().0, again);
        assert_eq!(store.put_if(&key, base.clone(), Condition::Matches(private)).await, Err(RegisterError::Lost),
            "the same retry claims again under a tag of its own");

        let control = ContentTagged::default();
        control.put_if(&key, claim.clone(), Condition::Absent).await.unwrap();
        control.put_if(&key, base, Condition::Matches(ContentTagged::tag(&claim))).await.unwrap();
        assert!(control.put_if(&key, claim, Condition::Matches(parked)).await.is_ok());
    }

    /// §2.10-H.19 G11. The eraser can read an unstarted rewind under another turn.
    #[tokio::test]
    async fn a_pending_rewind_is_read_by_the_eraser_and_owned_by_its_retry() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let (at, db) = placed();
        let record = HeadRecord {
            log_ref: db.clone(), feed_key: FeedKey::for_log(db.log), version: HeadVersion(1), nonce: 0, annex: Bytes::new(),
            head: born(),
        };
        let current = encode(1, RecordedCut::default(), &record.bytes());
        let pending = PendingRestore { retry: [9; 32], base: &current, working: &current }.encode().unwrap();
        store.put_if(&head_key(&db), pending, Condition::Absent).await.unwrap();

        let (base, working, unchanged) = registers.pending_restore(&at).await.unwrap().unwrap();
        assert!(unchanged);
        assert_eq!(base, working);
        assert!(registers.restore_state(&at, [8; 32], 1).await.unwrap().is_none());
        assert!(registers.restore_state(&at, [9; 32], 2).await.unwrap().is_none());
        assert!(registers.pending_restore(&at).await.unwrap().is_some(), "another retry's rewind is left alone");
    }

    /// Paired histories (different segment same tenure vs changed branch / node / pool / same-node reincarnation):
    /// - Valid same-writer `rolling_from(S1)` with continuous `Predecessor::Segment(S1)`, same `(db, pool, writer,
    ///   writer_node)` and `version + 1` preserves `writer_epoch`.
    /// - `rolling_from(S1)` with a non-chaining predecessor (changed branch), changed `writer_node`, or changed pool
    ///   is refused (`RegisterError::Lost`).
    /// - A non-rolling same-node takeover (A -> B -> A) strictly advances `writer_epoch` even though writer key and
    ///   pool are identical.
    #[tokio::test]
    async fn roll_epoch_requires_exact_segment_lineage_pool_and_node_and_rejects_changed_branch() {
        use logkeeper_contract::{HeadReads, Heads, NodeId};
        use logkeeper_testkit::MemoryLog;
        use std::time::Duration;

        let world = MemoryLog::world(Duration::from_millis(50));
        let at = crate::memory::named("c", "p").db(Uuid::from_u128(77));
        let db = log_ref(&at);
        let key = head_key(&db);

        let log_a = MemoryLog::handle(&world, [1; 32], NodeId(1), db.cluster.clone(), db.owner.clone());
        let log_b = MemoryLog::handle(&world, [2; 32], NodeId(2), db.cluster.clone(), db.owner.clone());
        let born = log_a.birth(&db, Birth::empty(db.log, ROOT)).await.unwrap();
        let Sealed::Hot { head: hot1, writer: w1 } = log_a
            .seal(SealEnvelope::new(&db, born.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected Hot 1");
        };
        let seg1 = w1.segment().clone();
        let w2 = w1.reseal(None).await.unwrap();
        let seg2 = w2.segment().clone();
        let hot2 = log_a.head(&db).await.unwrap().unwrap();
        // The keepers take the fence of another holder once the last word of this writer is a quiet window old.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let Sealed::Hot { head: hot_b, writer: wb } = log_b
            .seal(SealEnvelope::new(&db, hot2.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected Hot B");
        };
        let seg_b = wb.segment().clone();
        let Sealed::Hot { head: hot_a2, writer: wa2 } = log_a
            .seal(SealEnvelope::new(&db, hot_b.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected Hot A2");
        };
        let seg_a2 = wa2.segment().clone();

        let make_record = |version: HeadVersion, nonce: u128, seg: &SegmentRef, log: &LogRef| HeadRecord {
            log_ref: log.clone(),
            feed_key: seg.genesis.feed_key.clone(),
            version,
            nonce,
            annex: HeadAnnex::default().encode().unwrap(),
            head: Head::Open { segment: seg.id, writer: seg.genesis.writer, genesis: seg.genesis.clone() },
        };

        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let cold = HeadRecord {
            log_ref: db.clone(),
            feed_key: seg1.genesis.feed_key.clone(),
            version: HeadVersion(1),
            nonce: 1,
            annex: HeadAnnex::default().encode().unwrap(),
            head: born(),
        };
        let tag1 = logkeeper::HeadRegister::put_if(&registers, &key, cold.bytes().into(), Condition::Absent).await.unwrap();

        // Install S1 at version 2 -> tenure epoch 2.
        let rec1 = make_record(HeadVersion(2), 2, &seg1, &db);
        let env1 = SealEnvelope::new(&db, HeadVersion(1), Next::Open { checkpoint: None, last_allowed: None });
        logkeeper::HeadRegister::reserve_genesis(&registers, &seg1.genesis, &tag1, &env1).await.unwrap();
        let tag2 = logkeeper::HeadRegister::put_for_seal(&registers, &key, rec1.bytes().into(), Condition::Matches(tag1), &env1).await.unwrap();
        let obs1 = registers.read(&at, None).await.unwrap();
        assert_eq!(obs1.writer_epoch.0, 2);

        // Adverse 1 (changed branch): rolling_from(S1) with Predecessor::Empty (not Segment(S1)) MUST be refused.
        let mut forged_branch_genesis = seg2.genesis.clone();
        forged_branch_genesis.predecessor = Predecessor::Empty { opaque_root_digest: ROOT };
        let forged_branch_seg = SegmentRef::new(forged_branch_genesis);
        let forged_branch = make_record(HeadVersion(3), 30, &forged_branch_seg, &db);
        let roll_env = SealEnvelope::new(&db, HeadVersion(2), Next::Open { checkpoint: None, last_allowed: None }).rolling_from(seg1.id);
        assert_eq!(
            logkeeper::HeadRegister::put_for_seal(&registers, &key, forged_branch.bytes().into(), Condition::Matches(tag2.clone()), &roll_env).await,
            Err(RegisterError::Lost),
        );

        // Adverse 2 (changed writer_node): rolling_from(S1) with same CA key but different NodeId MUST be refused.
        let mut forged_node_genesis = seg2.genesis.clone();
        forged_node_genesis.writer_node = NodeId(99);
        let forged_node_seg = SegmentRef::new(forged_node_genesis);
        let forged_node = make_record(HeadVersion(3), 31, &forged_node_seg, &db);
        assert_eq!(
            logkeeper::HeadRegister::put_for_seal(&registers, &key, forged_node.bytes().into(), Condition::Matches(tag2.clone()), &roll_env).await,
            Err(RegisterError::Lost),
        );

        // Positive (different segment, same tenure): authentic roll S1 -> S2 preserves writer_epoch = 2.
        let rec2 = make_record(HeadVersion(3), 3, &seg2, &db);
        logkeeper::HeadRegister::reserve_genesis(&registers, &seg2.genesis, &tag2, &roll_env).await.unwrap();
        let tag3 = logkeeper::HeadRegister::put_for_seal(&registers, &key, rec2.bytes().into(), Condition::Matches(tag2), &roll_env).await.unwrap();
        let obs2 = registers.read(&at, None).await.unwrap();
        assert_eq!(obs2.head.version, HeadVersion(3));
        assert_eq!(obs2.writer_epoch.0, 2, "authentic same-writer roll preserves tenure epoch");

        // A -> B -> A placement: takeover by B advances epoch to 4, then return to node A advances epoch to 5.
        let rec_b = make_record(HeadVersion(4), 4, &seg_b, &db);
        let env_b = SealEnvelope::new(&db, HeadVersion(3), Next::Open { checkpoint: None, last_allowed: None });
        logkeeper::HeadRegister::reserve_genesis(&registers, &seg_b.genesis, &tag3, &env_b).await.unwrap();
        let tag4 = logkeeper::HeadRegister::put_for_seal(&registers, &key, rec_b.bytes().into(), Condition::Matches(tag3), &env_b).await.unwrap();
        let obs_b = registers.read(&at, None).await.unwrap();
        assert_eq!(obs_b.writer_epoch.0, 4);

        let rec_a2 = make_record(HeadVersion(5), 5, &seg_a2, &db);
        let env_a2 = SealEnvelope::new(&db, HeadVersion(4), Next::Open { checkpoint: None, last_allowed: None });
        logkeeper::HeadRegister::reserve_genesis(&registers, &seg_a2.genesis, &tag4, &env_a2).await.unwrap();
        logkeeper::HeadRegister::put_for_seal(&registers, &key, rec_a2.bytes().into(), Condition::Matches(tag4), &env_a2).await.unwrap();
        let obs_a2 = registers.read(&at, None).await.unwrap();
        assert_eq!(obs_a2.writer_epoch.0, 5, "A -> B -> A return to node A MUST strictly advance writer_epoch");

        // The matchers compare the exact segment or the owned set even without scoped epochs.
        let held = |epoch, scoped| HeldTenure { epoch, scoped };
        assert!(obs1.names_segment(&seg1, held(2, true)).is_some());
        let mut recreated = seg1.clone();
        recreated.genesis.nonce ^= 1;
        assert!(obs1.names_segment(&recreated, held(2, true)).is_none());
        assert!(obs2.names_segment(&seg1, held(2, true)).is_none());
        assert!(obs2.names_segment(&seg2, held(2, true)).is_some());
        assert!(obs2.names_segment(&seg2, held(3, true)).is_none(), "the roll version cannot replace the opening epoch");
        assert!(obs_a2.names_segment(&seg_a2, held(5, true)).is_some());
        assert!(obs_a2.names_segment(&seg_a2, held(2, true)).is_none(), "the returning writer cannot reuse its old epoch");
        assert!(obs_a2.names_tenure(&seg_a2, held(2, true), |_, id| id == seg_a2.id).is_none());
        let rolled = |_: &logkeeper_contract::SegmentGenesis, id: SegmentId| id == seg1.id || id == seg2.id;
        assert!(obs2.names_tenure(&seg1, held(2, true), rolled).is_some());
        assert!(obs_a2.names_tenure(&seg1, held(2, true), rolled).is_none());
        assert!(obs_a2.names_tenure(&seg1, held(2, false), rolled).is_none(),
            "same-node A -> B -> A reincarnation is rejected even when scoped_heads is absent");
        // An opening seat learns the epoch of its own segment and of no later one, not even its node's own next tenure.
        assert_eq!(obs_a2.opened_by(wa2.as_ref()).map(Named::epoch), Some(5));
        assert!(obs_b.opened_by(wa2.as_ref()).is_none() && obs_a2.opened_by(wb.as_ref()).is_none());
        assert!(obs_a2.opened_by(w2.as_ref()).is_none(), "a replaced writer on the same node learns no epoch");
        // A caller that edits its copy of the observation gains no name: the object read is compared again.
        let mut edited = registers.read(&at, None).await.unwrap();
        (edited.projection.head, edited.projection.writer_epoch) = (obs1.head.clone(), WriterEpoch(2));
        assert!(edited.names_segment(&seg1, held(2, true)).is_none() && edited.names_segment(&seg_a2, held(5, true)).is_some());
        let _ = (hot1, hot2, hot_b, hot_a2);
    }

}
