//! Per-database seal-gating state stored in the head annex's control section (Pass C §3.1, T5,
//! T5a, and binding Amendment 8).
//!
//! [`Standing`] replaces the separate `suspension/`, `quarantine/` (status), and `terminal/`
//! (decision) CAS registers. It is written with a seal or via an annex-only CAS on a `Hot` head
//! under the database's turn, and [`Standing::step`] is total over [`Standing::Live`] and refuses
//! every event on [`Standing::Ended`]. [`lawful_step`] and [`carried_step`] judge what it answers.
//!
//! A record that this build does not read in full is refused: a field that it does not know, or a mark that the record leaves out,
//! never counts as the absence of a suspension or a quarantine.
//!
//! Binding Amendment 8 (suspension):
//! - A suspended database holds no seat or writer while idle; an erasure-only seat is transient,
//!   acquired only for an erase.
//! - While `Suspended`, the parked head advances only by ordered erase, restorable-floor raise,
//!   or pool move (preserving [`SuspensionId`]).
//! - Both erase-while-suspended and `Resume` carry a mandatory `expected_head` CAS; any mismatch
//!   returns `(current_head, current_version, suspension_identity)`.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carried_step;
pub mod errors;
#[cfg(any(test, feature = "test-fixtures"))]
pub mod longest;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lawful_step;
#[path = "next_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod next_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parked_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standing_step;

use bytes::Bytes;
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::counter::follows;
use rtdb_value::coord::{Lsn, SuspensionFence, TerminalCut, Version};
use rtdb_value::error::{Anomaly, HeldScope, Result};
use rtdb_writer::WriterAdmission;
use rtdb_log::ScopeRef;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::records::{life_step::{ResumeNumbers, resume_holds_together, suspension_began}, restore_step::{SuspensionOrder, relies},
    witness_step::{HeadPlace, fence_covers, resume_covers, suspension_holds}};
use carried_step::{Carried, carries};
use lawful_step::{Act, Place, Stand, annex_keeps, may_follow};
use parked_step::{EraseStep, Erasures, ParkedHead, ResumeStep, erase_step, resume_step};
use rtdb_log::{EvidenceDigest, EvidenceKind, head_annex::STANDING_TAG};

/// Identity of a held suspension, preserved across pool moves and returned on CAS mismatches
/// (Amendment 8).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuspensionId {
    pub database_id: Uuid,
    pub writer_epoch: u64,
    #[serde(with = "crate::byte_text")]
    pub retry_key: Vec<u8>,
    /// Whose order began the suspension. The order's receipt expires after a day and a suspension does not, so the suspension
    /// itself keeps who may end it.
    pub began_by: SuspensionParty,
}

/// The suspension that a Resume lifts, by the epoch and the retry key of the order that began it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeTarget {
    pub writer_epoch: u64,
    #[serde(with = "crate::byte_text")]
    pub retry_key: Vec<u8>,
    pub by: SuspensionParty,
}

/// Who orders a suspension, or the Resume or Restore that ends one.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum SuspensionParty {
    /// A caller of a hosted cell, by its lifecycle principal. It resumes only what its own order froze, and restores only
    /// under the freeze of a hosted caller.
    Caller { principal: String },
    /// The configured operator of the cell. It ends any suspension.
    Operator { principal: String },
    /// Control, for a fence rebuild.
    Control { principal: String },
}

impl SuspensionParty {
    pub fn caller(principal: &str) -> Self { Self::Caller { principal: principal.to_owned() } }

    pub fn operator(principal: &str) -> Self { Self::Operator { principal: principal.to_owned() } }

    pub(crate) fn judged(&self) -> crate::records::restore_step::Party<'_> {
        use crate::records::restore_step::Party;

        match self {
            Self::Caller { principal } => Party::Caller(principal.as_bytes()),
            Self::Operator { .. } | Self::Control { .. } => Party::Cell,
        }
    }

    /// What this party's order to suspend is.
    pub fn freeze(&self) -> SuspensionOrder {
        match self {
            Self::Caller { .. } | Self::Operator { .. } => SuspensionOrder::Freeze,
            Self::Control { .. } => SuspensionOrder::Rebuild,
        }
    }
}

impl SuspensionId {
    /// When the suspension at `fence` began, in Unix milliseconds, as far as its standing tells by `now`: at the time that a
    /// caller or an operator put into the retry key, and not before the last commit under the fence. The key of a fence
    /// rebuild has no time. `None` where nothing tells.
    pub fn began_at(&self, fence: &SuspensionCut, now: i64) -> Option<i64> {
        let by_control = matches!(&self.began_by, SuspensionParty::Control { .. });
        let issued = self.retry_key.split_first_chunk::<8>().map(|(issued, _)| i64::from_be_bytes(*issued));
        suspension_began(fence.time_micros.map(|micros| micros.div_euclid(1_000)), next_step::order_time(by_control, issued), now)
    }

    /// Admits the Resume of `target`, or refuses it and leaves the suspension as it is. An epoch that a resume or a
    /// restore retired is Gone. Every other refusal is Suspended with the epoch and fence that stand, also when another
    /// caller, an operator or Control began the suspension.
    pub fn admit_resume(
        &self, database: Db, target: &ResumeTarget, relied_on: bool, retired_through: u64, fence: &SuspensionCut, pool: &Pool, cell: &Cell,
    ) -> Result<()> {
        use crate::records::restore_step::{Named, ResumeRefusal, admit_resume};

        let held = Named { database: self.database_id.as_u128(), epoch: self.writer_epoch, retry_key: &self.retry_key };
        let named = Named { database: database.0.as_u128(), epoch: target.writer_epoch, retry_key: &target.retry_key };
        admit_resume(held, self.began_by.judged(), relied_on, named, target.by.judged(), retired_through).map_err(|refusal| match refusal {
            ResumeRefusal::Retired => Anomaly::gone("A resume or a restore retired the suspension that this resume names"),
            ResumeRefusal::OtherOrder => self.refusal(fence, pool, cell),
        })
    }

    /// The refusal of a call that this suspension of a database of `pool` in `cell`, fenced at `fence`, does not admit.
    pub fn refusal(&self, fence: &SuspensionCut, pool: &Pool, cell: &Cell) -> Anomaly {
        Anomaly::suspended(&self.held_scope(pool, cell), Some((fence.cut_version.0, fence.time_micros)))
    }

    pub fn held_scope(&self, pool: &Pool, cell: &Cell) -> HeldScope {
        HeldScope {
            database: *self.database_id.as_bytes(), writer_epoch: self.writer_epoch,
            pool: pool.as_str().to_owned(), cell: cell.as_str().to_owned(),
        }
    }
}

/// The suspension covering a census head or a refused expected-head CAS.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeldSuspension {
    pub scope: ScopeRef,
    #[serde(with = "crate::byte_text")]
    pub retry_key: Vec<u8>,
}

/// A parked head: the end of its log and the version of its register.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParkedCut {
    pub head_position: u64,
    pub head_version: u64,
    pub time_micros: Option<i64>,
    #[serde(with = "crate::byte_text")]
    pub frame_digest: Option<[u8; 32]>,
}

impl ParkedCut {
    /// This head as the cut of a suspension. `version` is that of the record at its end.
    pub fn suspended_at(self, version: Version) -> SuspensionCut {
        let Self { head_position, head_version, time_micros, frame_digest } = self;
        SuspensionCut { head_position, head_version, cut_version: version, time_micros, frame_digest }
    }
}

/// The parked head position and version fixed by a suspension or advanced by an admitted
/// erase / floor raise / pool move while suspended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SuspensionCut {
    /// The last record of the log. No caller is told this number.
    pub head_position: u64,
    /// The version of the head register.
    pub head_version: u64,
    /// The version of the record at `head_position`, which is what callers are told and what they name.
    pub cut_version: Version,
    pub time_micros: Option<i64>,
    #[serde(with = "crate::byte_text")]
    pub frame_digest: Option<[u8; 32]>,
}

/// The writer's exact seal of the batch that holds a cut, and the frame at the cut. The seal names log positions, and the frame
/// states the version. The frame is a header and the hashes that place it in the batch: it holds no record and no key of a row.
///
/// The genesis in the seal carries certificate chains and does not fit a head. It is stored as an object of its own before the
/// head names it, and [`Standing`] holds its [`EvidenceDigest`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeptSeal {
    /// [`rtdb_log::writer_seal::WriterSeal::bytes`].
    pub seal: Vec<u8>,
    /// [`rtdb_log::sealed_frame::FrameProof::encode`].
    pub frame: Vec<u8>,
}

impl KeptSeal {
    pub fn of(cut: &rtdb_log::sealed_frame::SealedFrame) -> Result<Self> {
        let seal = cut.witness.bytes().ok_or_else(rtdb_log::seal_pack::malformed)?;
        Ok(Self { seal, frame: cut.frame.encode()? })
    }

    /// The body of the object that holds this seal: the length of the seal in four bytes, the seal and the frame.
    pub fn encode(&self) -> Result<Bytes> {
        let length = u32::try_from(self.seal.len()).map_err(|_| rtdb_log::seal_pack::malformed())?;
        Ok([&length.to_be_bytes()[..], &self.seal, &self.frame].concat().into())
    }

    pub fn decode(body: &[u8]) -> Result<Self> {
        let parts = || {
            let (length, rest) = body.split_first_chunk::<4>()?;
            rest.split_at_checked(usize::try_from(u32::from_be_bytes(*length)).ok()?)
        };
        let (seal, frame) = parts().ok_or_else(rtdb_log::seal_pack::malformed)?;
        Ok(Self { seal: seal.to_vec(), frame: frame.to_vec() })
    }

    /// The name of the object that [`Self::encode`] is the body of.
    pub fn digest(&self) -> Result<EvidenceDigest> { Ok(EvidenceKind::FenceSeal.digest(&self.encode()?)) }

    pub fn opened(&self, replication: rtdb_log::physical::Replication) -> Result<rtdb_log::sealed_frame::SealedFrame> {
        Ok(rtdb_log::sealed_frame::SealedFrame {
            witness: rtdb_log::writer_seal::WriterSeal::decode(&self.seal).ok_or_else(rtdb_log::seal_pack::malformed)?,
            frame: rtdb_log::sealed_frame::FrameProof::decode(&self.frame, replication)?,
            commit: Default::default(),
        })
    }
}

impl SuspensionCut {
    /// The cut with both of its numbers.
    pub fn fence(&self) -> SuspensionFence {
        SuspensionFence { at: Lsn(self.head_position), version: self.cut_version, time_micros: self.time_micros }
    }

    /// How far the versions of this database lie above its log positions. This record states both numbers, and the distance never
    /// changes.
    pub fn line(&self) -> Result<rtdb_history::frame_header::FrameCoordinates> {
        rtdb_history::frame_header::FrameCoordinates::aligned_at(logkeeper_contract::Lsn(self.head_position), self.cut_version)
    }

    /// The cut as callers are told it.
    pub fn told(&self) -> TerminalCut { self.fence().told() }

    fn parked(&self) -> ParkedHead { ParkedHead { position: self.head_position, version: self.head_version } }

    fn place(&self) -> HeadPlace { HeadPlace { version: self.head_version, position: self.head_position } }
}

/// Mandatory CAS precondition on erase-while-suspended and `Resume` (Amendment 8).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpectedHead {
    pub position: u64,
    pub version: u64,
}

impl ExpectedHead {
    fn parked(&self) -> ParkedHead { ParkedHead { position: self.position, version: self.version } }
}

/// Unified retry key carrying `issued_at_millis` so receipts expire under one per-pool
/// `expired_through` watermark (Pass C §3.2, T37).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptKey {
    pub issued_at_millis: i64,
    pub principal: String,
    pub key: String,
}

impl ReceiptKey {
    /// The receipt key of a caller's `retry_key`, whose first eight bytes are the time that the caller made it, in Unix
    /// milliseconds, big-endian and after 1970. A key without a time, such as a digest, is refused before anything is read or
    /// recorded: a receipt ages from this time, so a guessed one would end the key's promise when nobody can tell.
    /// `check_receipt_admission` bounds the time on both sides.
    pub fn issued(principal: &str, retry_key: &[u8]) -> Result<Self> {
        match retry_key.split_first_chunk::<8>().map(|(issued, _)| i64::from_be_bytes(*issued)) {
            Some(issued_at_millis) if issued_at_millis > 0 => Ok(Self {
                issued_at_millis,
                principal: principal.to_owned(),
                key: rtdb_value::ordered_hex::hex_bytes(retry_key),
            }),
            _ => Err(Anomaly::from_code(crate::errors::RETRY_KEY_TIME,
                "The first 8 bytes of a lifecycle retry key are the time it was made, in Unix milliseconds and big-endian; this key has no time")),
        }
    }

    pub fn suffix(&self) -> [String; 3] {
        [
            format!("{:020}", standing_step::receipt_key_clamped_millis(self.issued_at_millis)),
            self.principal.clone(),
            self.key.clone(),
        ]
    }
}

/// The authenticated desk receipt that owns a Resume.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeOrder {
    pub key: ReceiptKey,
    #[serde(with = "crate::byte_text")]
    pub fingerprint: [u8; 32],
    #[serde(with = "crate::byte_text")]
    pub retry_key: Vec<u8>,
}

/// The exact suspended extent and successor chosen before seating.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumeSelection {
    pub order: ResumeOrder,
    pub pool: rtdb_store::register::Pool,
    pub fence: SuspensionCut,
    pub cut: SuspensionCut,
    pub verified_through: u64,
    pub successor_epoch: u64,
    /// Names the [`KeptSeal`] of the batch that holds `fence`, and `sealed` the one of the batch that holds `cut`.
    #[serde(with = "crate::byte_text")]
    pub fence_sealed: Option<EvidenceDigest>,
    #[serde(with = "crate::byte_text")]
    pub sealed: Option<EvidenceDigest>,
    pub due: rtdb_attachment::due::DueSet,
}

impl ResumeSelection {
    fn ordered(&self, identity: &SuspensionId, retired: u64) -> bool {
        let resume = ResumeNumbers {
            fence_version: self.fence.head_version, fence_position: self.fence.head_position,
            cut_version: self.cut.head_version, cut_position: self.cut.head_position,
            verified_through: self.verified_through, successor_epoch: self.successor_epoch,
        };
        resume_holds_together(resume, identity.writer_epoch, retired)
    }

    /// The suspension that this Resume selected, given back over the same parked cut before a writer was seated. What the
    /// Resume retired stays retired. An admitted Resume ended the Drop that relied on the suspension. The fence rebuild that
    /// `identity` names goes on from it.
    fn withdrawn(&self, identity: &SuspensionId, retired_through: u64, next_head_version: u64) -> Service {
        Service::Suspended {
            identity: identity.clone(),
            fence: self.fence,
            cut: SuspensionCut { head_version: next_head_version, ..self.cut },
            verified_through: self.verified_through,
            non_erase_at: None,
            retired_through,
            fence_sealed: self.fence_sealed,
            relied_on: relies(identity.began_by.freeze()),
        }
    }
}

/// Completion retained with otherwise-serving standing until the desk can replay it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletedResume {
    pub identity: SuspensionId,
    pub selected: ResumeSelection,
    pub completion_version: u64,
}

impl CompletedResume {
    /// Whether an order to resume `target` in `database` at `expected` gets this Resume as its answer, whatever its key: it
    /// names the suspension that this Resume ended, at the cut that it resumed, and its party could have ended it.
    pub fn answers(&self, database: Db, target: &ResumeTarget, expected: TerminalCut) -> bool {
        use crate::records::restore_step::{Named, resume_answers};

        let SuspensionId { database_id, writer_epoch, retry_key, began_by } = &self.identity;
        resume_answers(
            Named { database: database_id.as_u128(), epoch: *writer_epoch, retry_key }, began_by.judged(),
            (self.selected.cut.cut_version.0, self.selected.cut.time_micros),
            Named { database: database.0.as_u128(), epoch: target.writer_epoch, retry_key: &target.retry_key }, target.by.judged(),
            (expected.position, expected.time_micros),
        )
    }
}

/// Service sub-state of a [`Standing::Live`] database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Service {
    /// Normal serving (or cold/parked) state; `retired_through` records the highest writer epoch
    /// retired by any prior resume.
    Serving {
        retired_through: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        resumed: Option<Box<CompletedResume>>,
    },
    /// Admission narrowed to erasure-only and draining wider commits before parking into
    /// [`Service::Suspended`].
    Suspending {
        identity: SuspensionId,
        cut: SuspensionCut,
        retired_through: u64,
    },
    /// Parked and suspended: holds no idle writer/seat (Amendment 8).
    /// Admits only transient erase-only seats (with `expected_head` CAS), restorable-floor raises,
    /// pool moves (preserving `identity`), and `Resume` (with `expected_head` CAS).
    Suspended {
        identity: SuspensionId,
        fence: SuspensionCut,
        cut: SuspensionCut,
        verified_through: u64,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        non_erase_at: Option<u64>,
        retired_through: u64,
        /// Names the [`KeptSeal`] of the batch that holds `fence`, taken and stored before the head parked. Absent only at position zero.
        /// Erases move the head and release the segment the fence is in, so every later answer reads this one.
        #[serde(with = "crate::byte_text")]
        fence_sealed: Option<EvidenceDigest>,
        /// A Drop or a fence rebuild goes on from this suspension, so only the operator or that act ends it
        /// ([`Standing::relied_on_by`]).
        relied_on: bool,
    },
    /// Resuming: retires every epoch up to `retired_through`; once a successor epoch seats above
    /// `retired_through`, transitions to [`Service::Serving`].
    Resuming {
        identity: SuspensionId,
        retired_through: u64,
        selected: Box<ResumeSelection>,
    },
}

impl Default for Service {
    fn default() -> Self { Self::Serving { retired_through: 0, resumed: None } }
}

impl Service {
    pub const fn retired_through(&self) -> u64 {
        match self {
            Self::Serving { retired_through, .. }
            | Self::Suspending { retired_through, .. }
            | Self::Suspended { retired_through, .. }
            | Self::Resuming { retired_through, .. } => *retired_through,
        }
    }

    /// True only when no idle seat or writer may be held (Amendment 8).
    pub const fn requires_idle_parked(&self) -> bool {
        matches!(self, Self::Suspended { .. })
    }
}

/// Quarantine mark recorded in `Standing` when the writer reports equivocation.
/// Full genesis/held/sent bytes live in the create-only quarantine evidence cell record referenced
/// by `evidence_digest`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Quarantine {
    #[serde(with = "crate::byte_text")]
    pub evidence_digest: [u8; 32],
    pub verified_through: Option<u64>,
}

/// Terminal decision sealed in an `End{Terminal}` (or `Dropped` / `Moved` / `Lost`) head.
/// Once in [`Standing::Ended`], every further event is refused.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TerminalDecision {
    Dropped { end_position: u64 },
    Sealed {
        successor: Uuid,
        #[serde(with = "crate::byte_text")]
        capture_digest: [u8; 32],
        end_position: u64,
        #[serde(with = "crate::byte_text")]
        evidence_digest: [u8; 32],
    },
    Split {
        #[serde(with = "crate::byte_text::children")]
        children: Vec<(Uuid, [u8; 32])>,
        end_position: u64,
        #[serde(with = "crate::byte_text")]
        evidence_digest: [u8; 32],
    },
    Lost { successor: Uuid, end_position: u64 },
}

/// Seal-gating control state stored in the head annex's control section.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Standing {
    Live {
        service: Service,
        #[serde(deserialize_with = "Deserialize::deserialize")]
        quarantine: Option<Quarantine>,
        /// The keeper id of the last pool move that a desk refused while this head was quarantined. No fence of that move
        /// can take the head, whoever still carries it and whatever becomes of the quarantine.
        #[serde(deserialize_with = "Deserialize::deserialize")]
        retired_move: Option<Uuid>,
        /// The database was born, and nobody was told so yet. Whoever publishes it clears this by an edit of the head, and
        /// only then tells its caller. The timer of an unbound birth ends only a head that still says it, at the version
        /// that it read, so one of the two wins.
        unbound: bool,
    },
    Ended(TerminalDecision),
}

impl Default for Standing {
    fn default() -> Self {
        Self::Live { service: Service::default(), quarantine: None, retired_move: None, unbound: false }
    }
}

/// Every control-plane event that transitions [`Standing`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StandingEvent {
    /// Begin suspending after draining wider commits under the turn.
    BeginSuspend { identity: SuspensionId, cut: SuspensionCut },
    /// Complete parking the database into `Suspended` (no idle seat), with the exact seal of its fence.
    CompleteSuspend { identity: SuspensionId, cut: SuspensionCut, fence_sealed: Option<EvidenceDigest> },
    /// Transient erase-only act while `Suspended`, gated by mandatory `expected_head` CAS.
    EraseWhileSuspended {
        expected_head: ExpectedHead,
        next_cut: SuspensionCut,
        writer_epoch: u64,
        non_erase_at: Option<u64>,
    },
    /// Restorable-floor raise while `Live` (admitted while `Suspended`, advancing `head_version`).
    RaiseFloor { next_head_version: u64 },
    /// Pool move of a `Live` database (admitted while `Suspended`, preserving `SuspensionId`).
    PoolMove { next_head_version: u64 },
    /// Resume a `Suspended` database, gated by mandatory `expected_head` CAS.
    BeginResume { expected_head: ExpectedHead, retire_through: u64, selected: Box<ResumeSelection> },
    /// Finish resuming once a successor writer epoch above `retired_through` is seated.
    CompleteResume { successor_epoch: u64, completion_version: u64 },
    /// Record writer equivocation quarantine (withdraws writer; blocks terminal seal). It retires the seat of a Resume
    /// that has not completed: the register refuses every seal while a Resume is selected, so a mark that kept it
    /// could be neither dropped nor, without a corroborated held batch, cleared.
    RecordQuarantine(Quarantine),
    /// Show the head of a restore in place of the head that `replaced_epoch` wrote. A suspension ends with the history it
    /// fixed, so it retires that epoch as a resume does.
    Restore { replaced_epoch: u64 },
    /// Quarantine a Resume whose successor has not seated, retaining the parked suspension.
    QuarantineUnseatedResume { mark: Quarantine, next_head_version: u64 },
    /// Give the parked suspension back from a Resume that seated no writer and cannot be finished. The caller compares the
    /// parked head that the selection stands on, so a writer that is seated at the same time wins or loses to it.
    /// A Suspend that ordered this under a name of its own takes the suspension over, so the withdrawn order, which names the old
    /// one, lifts nothing when it comes again.
    WithdrawResume { next_head_version: u64, taken_over_by: Option<SuspensionId> },
    /// Advance the verified recovery bound.
    VerifyQuarantine { verified_through: u64 },
    /// Operator-admitted clearance of quarantine.
    ClearQuarantine,
    /// Refuse the pool move `id` for good (`lawful_step::retires`): under a quarantine, or over the fence of that
    /// very move, which `fenced` names. Elsewhere the move can still be made.
    RetireMove { id: Uuid, fenced: Option<Uuid> },
    /// Seal a terminal decision (`End{Terminal}` / `Dropped` / `Moved` / `Lost`).
    End(TerminalDecision),
}

impl StandingEvent {
    fn act_service(&self) -> Option<Act> {
        match self {
            Self::BeginSuspend { .. } => Some(Act::BeginSuspend),
            Self::CompleteSuspend { .. } => Some(Act::CompleteSuspend),
            Self::EraseWhileSuspended { .. } => Some(Act::Erase),
            Self::RaiseFloor { .. } | Self::PoolMove { .. } => Some(Act::Move),
            Self::BeginResume { .. } => Some(Act::BeginResume),
            Self::CompleteResume { .. } => Some(Act::CompleteResume),
            Self::Restore { .. } => Some(Act::Restore),
            _ => None,
        }
    }

    fn act_quarantine(&self) -> Option<Act> {
        match self {
            Self::RecordQuarantine(_) => Some(Act::RecordQuarantine),
            Self::QuarantineUnseatedResume { .. } => Some(Act::QuarantineUnseatedResume),
            Self::VerifyQuarantine { .. } => Some(Act::VerifyQuarantine),
            Self::ClearQuarantine => Some(Act::ClearQuarantine),
            _ => None,
        }
    }

    fn act(&self) -> Act {
        if let Some(act) = self.act_service().or_else(|| self.act_quarantine()) { return act; }
        match self {
            Self::WithdrawResume { .. } => Act::WithdrawResume,
            Self::RetireMove { fenced, .. } => next_step::retiring_act(fenced.is_some()),
            _ => Act::End,
        }
    }
}

/// Typed refusal returned by [`Standing::step`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StandingRefusal {
    /// The database is already `Ended`; no event is admitted.
    Ended(TerminalDecision),
    /// A terminal decision or serving resume is blocked while quarantined.
    Quarantined,
    ResumeBusy { fingerprint: [u8; 32] },
    /// The database is not in a service state that admits this transition.
    InvalidState { expected: &'static str },
    /// `expected_head` CAS failed on erase-while-suspended or `Resume` (Amendment 8).
    HeadMismatch {
        current_head: u64,
        current_version: u64,
        suspension_identity: SuspensionId,
    },
    /// A non-erase record was observed above the suspension fence; cannot resume cleanly.
    NonEraseObserved { position: u64 },
    /// The Resume selects a successor epoch at or below `retired_through`. The database stays suspended.
    EpochRetired { retired_through: u64, attempted: u64 },
}

impl StandingRefusal {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Ended(_) => Anomaly::gone("The database has already ended"),
            Self::Quarantined => Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, "The database is quarantined and refuses this lifecycle transition"),
            Self::ResumeBusy { fingerprint } => Anomaly::from_code(rtdb_log::errors::RESUMING, "The database has a pending Resume")
                .with_context("resume-id", rtdb_value::ordered_hex::hex_bytes(&fingerprint).into())
                .with_prior_use_unknown(),
            Self::InvalidState { expected } => Anomaly::from_code(crate::standing::errors::STANDING_STATE, format!("Standing state does not admit this transition (expected {expected})")),
            Self::HeadMismatch { current_head, current_version, suspension_identity } => Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!(
                "The head of the database suspended under epoch {} moved to position {current_head}, version {current_version}, before this operation",
                suspension_identity.writer_epoch,
            )),
            Self::NonEraseObserved { position } => Anomaly::from_code(crate::standing::errors::STANDING_NON_ERASE_RECORD, format!("Non-erase record observed at position {position} past the suspension fence")),
            Self::EpochRetired { retired_through, attempted } => Anomaly::from_code(crate::standing::errors::STANDING_STATE, format!(
                "The Resume selects writer epoch {attempted}, which is retired at or below {retired_through}; select it again"
            )),
        }
    }
}

impl Standing {
    fn check_live_standing_place(&self) -> Result<()> {
        let check = standing_step::live_standing_place_valid(
            matches!(self, Self::Ended(_)),
            matches!(self, Self::Live { service: Service::Suspending { .. }, .. }),
        );
        match check {
            standing_step::LivePlaceCheck::Admitted => Ok(()),
            standing_step::LivePlaceCheck::UnexpectedEnded => Err(Anomaly::from_code(
                crate::standing::errors::STANDING_STATE,
                "A head without an End states that its database ended",
            )),
            standing_step::LivePlaceCheck::UnsealedSuspension => Err(Anomaly::from_code(
                crate::standing::errors::STANDING_STATE,
                "The head contains an unsealed suspension",
            )),
        }
    }

    fn check_live_standing_covers(&self, database: Uuid, here: HeadPlace) -> Result<()> {
        match self {
            Self::Live { service: Service::Suspended { identity, fence, .. }, .. }
                if !fence_covers(identity.database_id == database, fence.place(), here) =>
            {
                Err(Anomaly::from_code(crate::standing::errors::STANDING_STATE, "The suspension fence does not cover this head"))
            }
            Self::Live { service: Service::Resuming { identity, selected, .. }, .. }
                if !resume_covers(identity.database_id == database, selected.cut.place(), here) =>
            {
                Err(Anomaly::from_code(crate::standing::errors::STANDING_STATE, "The pending Resume does not cover this head"))
            }
            Self::Live { service: Service::Serving { resumed: Some(done), .. }, .. }
                if !standing_step::completed_resume_belongs_to_head(
                    done.identity.database_id == database, done.completion_version, here.version,
                ) =>
            {
                Err(Anomaly::from_code(crate::standing::errors::STANDING_STATE, "The completed Resume does not belong to this head"))
            }
            _ => Ok(()),
        }
    }

    pub async fn read_live(log: &rtdb_log::DatabaseLog, head: &logkeeper_contract::Versioned<logkeeper_contract::Head>) -> Result<Self> {
        if standing_step::live_head_is_ended(matches!(&head.value, rtdb_log::physical::Head::Ended { .. })) {
            return Err(Anomaly::ended());
        }
        log.require_not_moving(head).await.map_err(rtdb_log::log_error)?;
        let control = log.control_annex(head).await.map_err(rtdb_log::log_error)?;
        let standing = Self::decode(&control)?;
        let here = HeadPlace { version: head.version.0, position: head.value.recorded().0 };
        standing.check_live_standing_place()?;
        standing.check_live_standing_covers(log.database(), here)?;
        Ok(standing)
    }

    /// Suspends at `cut`. `fence_sealed` names the stored [`KeptSeal`] of the batch that holds it.
    pub fn suspend_at(&self, identity: SuspensionId, cut: SuspensionCut, fence_sealed: Option<EvidenceDigest>) -> Result<Self> {
        let suspending = self.step(StandingEvent::BeginSuspend { identity: identity.clone(), cut })
            .map_err(StandingRefusal::into_anomaly)?;
        suspending.step(StandingEvent::CompleteSuspend { identity, cut, fence_sealed }).map_err(StandingRefusal::into_anomaly)
    }

    /// This standing once `order` relies on its suspension, at the head version `next_head_version`. `None` when that changes
    /// nothing: the order relies on none ([`relies`]), or an act relied on this one already. The mark ends with the suspension.
    pub fn relied_on_by(&self, order: SuspensionOrder, next_head_version: u64) -> Result<Option<Self>> {
        let is_unrelied = matches!(self, Self::Live { service: Service::Suspended { relied_on: false, .. }, .. });
        if !standing_step::relied_on_update_needed(is_unrelied, relies(order)) { return Ok(None); }
        let mut next = self.step(StandingEvent::RaiseFloor { next_head_version }).map_err(StandingRefusal::into_anomaly)?;
        if let Self::Live { service: Service::Suspended { relied_on, .. }, .. } = &mut next { *relied_on = true; }
        Ok(Some(next))
    }

    /// Whether an order relies on this suspension, so that no caller can resume the database ([`Self::relied_on_by`]).
    pub fn is_relied_on(&self) -> bool {
        matches!(self, Self::Live { service: Service::Suspended { relied_on: true, .. }, .. })
    }

    /// Refuses an edit of the head annex that would begin or end a suspension, a Resume or the database. Each of those has a seal
    /// of its own.
    pub fn require_annex_preserves_suspension(&self, next: &Self) -> Result<()> {
        let one_suspension = match (self, next) {
            (
                Self::Live { service: Service::Suspended { identity: current, fence: sealed, fence_sealed: kept, .. }, .. },
                Self::Live { service: Service::Suspended { identity, fence, fence_sealed, .. }, .. },
            ) => next_step::one_suspension(identity == current, fence == sealed, fence_sealed == kept),
            _ => false,
        };
        if !annex_keeps(self.stand(), next.stand(), one_suspension) {
            return Err(Anomaly::from_code(crate::standing::errors::STANDING_STATE,
                "An edit of the head annex begins and ends no suspension, no Resume and no database"));
        }
        Ok(())
    }

    fn stand(&self) -> Stand {
        match self {
            Self::Live { service, quarantine, unbound, .. } => Stand {
                place: match service {
                    Service::Serving { .. } => Place::Serving,
                    Service::Suspending { .. } => Place::Suspending,
                    Service::Suspended { .. } => Place::Suspended,
                    Service::Resuming { .. } => Place::Resuming,
                },
                quarantined: quarantine.is_some(),
                retired: standing_step::stand_retired_floor(false, service.retired_through()),
                unbound: *unbound,
            },
            Self::Ended(_) => Stand {
                place: Place::Ended,
                quarantined: false,
                retired: standing_step::stand_retired_floor(true, 0),
                unbound: false,
            },
        }
    }

    /// The order of the suspension that this standing names, its fence with the seal kept of it once that is sealed, and
    /// whether an act relies on it.
    fn suspension(&self) -> Option<(&SuspensionId, Option<(&SuspensionCut, Option<EvidenceDigest>)>, bool)> {
        let Self::Live { service, .. } = self else { return None };
        match service {
            Service::Serving { .. } => None,
            Service::Suspending { identity, .. } => Some((identity, None, false)),
            Service::Suspended { identity, fence, fence_sealed, relied_on, .. } =>
                Some((identity, Some((fence, *fence_sealed)), *relied_on)),
            Service::Resuming { identity, selected, .. } =>
                Some((identity, Some((&selected.fence, selected.fence_sealed)), false)),
        }
    }

    fn quarantine_mark(&self) -> Option<Quarantine> {
        match self { Self::Live { quarantine, .. } => *quarantine, Self::Ended(_) => None }
    }

    fn retired_move_id(&self) -> Option<Uuid> {
        match self { Self::Live { retired_move, .. } => *retired_move, Self::Ended(_) => None }
    }

    fn carried(&self, next: &Self) -> Carried {
        let (before, after) = (self.suspension(), next.suspension());
        let (marked, marks) = (self.quarantine_mark(), next.quarantine_mark());
        let order_pair = before.zip(after);
        let fence_pair = before.and_then(|(_, fence, _)| fence).zip(after.and_then(|(_, fence, _)| fence));
        let mark_pair = marked.zip(marks);
        Carried {
            same_order: standing_step::carried_optional_matches(order_pair.is_some(), order_pair.is_some_and(|((b, ..), (a, ..))| b == a)),
            same_fence: standing_step::carried_optional_matches(fence_pair.is_some(), fence_pair.is_some_and(|(b, a)| b == a)),
            rebuild: after.is_some_and(|(identity, ..)| relies(identity.began_by.freeze())),
            relied_before: before.is_some_and(|(.., relied)| relied),
            relied_after: after.is_some_and(|(.., relied)| relied),
            same_move: self.retired_move_id() == next.retired_move_id(),
            same_evidence: standing_step::carried_optional_matches(mark_pair.is_some(), mark_pair.is_some_and(|(b, a)| b.evidence_digest == a.evidence_digest)),
            verified_before: marked.and_then(|mark| mark.verified_through),
            verified_after: marks.and_then(|mark| mark.verified_through),
        }
    }

    /// Total pure state transition over `Standing::Live`, refusing every event on `Standing::Ended`.
    pub fn step(&self, event: StandingEvent) -> std::result::Result<Self, StandingRefusal> {
        let act = event.act();
        let next = self.next(event)?;
        let (from, to) = (self.stand(), next.stand());
        if !may_follow(from, act, to) || !carries(from.place, act, to.place, self.carried(&next)) {
            return Err(StandingRefusal::InvalidState { expected: "a standing that may follow" });
        }
        Ok(next)
    }

    fn next(&self, event: StandingEvent) -> std::result::Result<Self, StandingRefusal> {
        let (service, quarantine, retired_move, unbound) = match self {
            Self::Live { service, quarantine, retired_move, unbound } => (service, quarantine, retired_move, unbound),
            Self::Ended(decision) => return Err(StandingRefusal::Ended(decision.clone())),
        };

        if let Service::Resuming { selected, .. } = service
            && !next_step::passes_resume(event.act())
        {
            return Err(StandingRefusal::ResumeBusy { fingerprint: selected.order.fingerprint });
        }
        match event {
            StandingEvent::BeginSuspend { identity, cut } => match service {
                Service::Serving { retired_through, .. } => Ok(Self::Live {
                    service: Service::Suspending { identity, cut, retired_through: *retired_through },
                    quarantine: *quarantine,
                    retired_move: *retired_move, unbound: *unbound,
                }),
                Service::Suspending { identity: existing, .. } if *existing == identity => Ok(self.clone()),
                _ => Err(StandingRefusal::InvalidState { expected: "serving" }),
            },

            StandingEvent::CompleteSuspend { identity, cut, fence_sealed } => match service {
                Service::Suspending { identity: existing, retired_through, .. } if *existing == identity => {
                    let relied_on = relies(identity.began_by.freeze());
                    Ok(Self::Live {
                        service: Service::Suspended {
                            identity,
                            fence: cut,
                            cut,
                            verified_through: cut.head_position,
                            non_erase_at: None,
                            retired_through: *retired_through,
                            fence_sealed,
                            relied_on,
                        },
                        quarantine: *quarantine,
                        retired_move: *retired_move, unbound: *unbound,
                    })
                }
                Service::Suspended { identity: existing, .. } if *existing == identity => Ok(self.clone()),
                _ => Err(StandingRefusal::InvalidState { expected: "suspending" }),
            },

            StandingEvent::EraseWhileSuspended { expected_head, next_cut, writer_epoch, non_erase_at } => match service {
                Service::Suspended { identity, fence, cut, verified_through, non_erase_at: existing_non_erase, retired_through, fence_sealed, relied_on } => {
                    let held = Erasures { verified: *verified_through, non_erase: *existing_non_erase, retired: *retired_through };
                    let step = erase_step(cut.parked(), held, expected_head.parked(), next_cut.parked(), writer_epoch, non_erase_at);
                    let next = match step {
                        EraseStep::Moved => return Err(StandingRefusal::HeadMismatch {
                            current_head: cut.head_position,
                            current_version: cut.head_version,
                            suspension_identity: identity.clone(),
                        }),
                        EraseStep::NotNext => {
                            return Err(StandingRefusal::InvalidState { expected: "the successor of the erase-only seat" });
                        }
                        EraseStep::Next(next) => next,
                    };
                    Ok(Self::Live {
                        service: Service::Suspended {
                            identity: identity.clone(),
                            fence: *fence,
                            cut: next_cut,
                            verified_through: next.verified,
                            non_erase_at: next.non_erase,
                            retired_through: next.retired,
                            fence_sealed: *fence_sealed,
                            relied_on: *relied_on,
                        },
                        quarantine: *quarantine,
                        retired_move: *retired_move, unbound: *unbound,
                    })
                }
                _ => Err(StandingRefusal::InvalidState { expected: "suspended" }),
            },

            StandingEvent::RaiseFloor { next_head_version } | StandingEvent::PoolMove { next_head_version } => {
                // Preserve the SuspensionId and cut position while advancing head_version (Amendment 8).
                let next_service = match service {
                    Service::Serving { .. } => service.clone(),
                    Service::Suspending { identity, cut, retired_through } => Service::Suspending {
                        identity: identity.clone(),
                        cut: SuspensionCut { head_version: next_head_version, ..*cut },
                        retired_through: *retired_through,
                    },
                    Service::Suspended { identity, fence, cut, verified_through, non_erase_at, retired_through, fence_sealed, relied_on } => {
                        Service::Suspended {
                            identity: identity.clone(),
                            fence: *fence,
                            cut: SuspensionCut { head_version: next_head_version, ..*cut },
                            verified_through: *verified_through,
                            non_erase_at: *non_erase_at,
                            retired_through: *retired_through,
                            fence_sealed: *fence_sealed,
                            relied_on: *relied_on,
                        }
                    }
                    Service::Resuming { selected, .. } => {
                        return Err(StandingRefusal::ResumeBusy { fingerprint: selected.order.fingerprint });
                    }
                };
                Ok(Self::Live { service: next_service, quarantine: *quarantine, retired_move: *retired_move, unbound: *unbound })
            }

            StandingEvent::Restore { replaced_epoch } => match service {
                Service::Serving { .. } => Ok(self.clone()),
                Service::Suspended { retired_through, .. } => Ok(Self::Live {
                    service: Service::Serving { retired_through: (*retired_through).max(replaced_epoch), resumed: None },
                    quarantine: *quarantine,
                    retired_move: *retired_move, unbound: *unbound,
                }),
                _ => Err(StandingRefusal::InvalidState { expected: "serving or suspended" }),
            },

            StandingEvent::BeginResume { expected_head, retire_through, selected } => {
                if quarantine.is_some() {
                    return Err(StandingRefusal::Quarantined);
                }
                let Service::Suspended { identity, fence, cut, verified_through, non_erase_at, retired_through, fence_sealed, relied_on: _ } = service else {
                    return Err(StandingRefusal::InvalidState { expected: "suspended" });
                };
                let held = Erasures { verified: *verified_through, non_erase: *non_erase_at, retired: *retired_through };
                let selects = selected.fence == *fence && selected.cut.head_version == expected_head.version
                    && selected.cut.head_position == expected_head.position && selected.verified_through == *verified_through;
                // The caller must compare the exact observed keeper version again when it seals BeginResume.
                let retired_through = match resume_step(
                    cut.parked(), held, expected_head.parked(), selects, retire_through, identity.writer_epoch, selected.successor_epoch,
                ) {
                    ResumeStep::NonErase(position) => return Err(StandingRefusal::NonEraseObserved { position }),
                    ResumeStep::Moved => return Err(StandingRefusal::HeadMismatch {
                        current_head: cut.head_position,
                        current_version: cut.head_version,
                        suspension_identity: identity.clone(),
                    }),
                    ResumeStep::Retired(retired_through) => {
                        return Err(StandingRefusal::EpochRetired { retired_through, attempted: selected.successor_epoch });
                    }
                    ResumeStep::After(retired_through) => retired_through,
                };
                match next_step::selection(selected.fence_sealed == *fence_sealed, selected.ordered(identity, retired_through)) {
                    next_step::Selection::Admitted => {}
                    next_step::Selection::OtherSeal => {
                        return Err(StandingRefusal::InvalidState { expected: "the seal kept with the suspension" });
                    }
                    next_step::Selection::Unordered => {
                        return Err(StandingRefusal::InvalidState { expected: "an ordered Resume selection" });
                    }
                }
                Ok(Self::Live {
                    service: Service::Resuming { identity: identity.clone(), retired_through, selected },
                    quarantine: None,
                    retired_move: *retired_move, unbound: *unbound,
                })
            }

            StandingEvent::CompleteResume { successor_epoch, completion_version } => {
                if quarantine.is_some() { return Err(StandingRefusal::Quarantined); }
                let Service::Resuming { identity, retired_through, selected } = service else {
                    return Err(StandingRefusal::InvalidState { expected: "resuming" });
                };
                if successor_epoch != selected.successor_epoch {
                    return Err(StandingRefusal::InvalidState { expected: "the selected Resume successor" });
                }
                if !follows(completion_version, successor_epoch) {
                    return Err(StandingRefusal::InvalidState { expected: "the revision after the Resume seat" });
                }
                Ok(Self::Live {
                    service: Service::Serving {
                        retired_through: *retired_through,
                        resumed: Some(Box::new(CompletedResume {
                            identity: identity.clone(), selected: (**selected).clone(), completion_version,
                        })),
                    },
                    quarantine: None,
                    retired_move: *retired_move, unbound: *unbound,
                })
            }

            StandingEvent::RecordQuarantine(mark) => Ok(Self::Live {
                service: match service {
                    Service::Resuming { selected, .. } => Service::Serving {
                        retired_through: selected.successor_epoch,
                        resumed: None,
                    },
                    _ => service.clone(),
                },
                quarantine: Some(quarantine.unwrap_or(mark)),
                retired_move: *retired_move, unbound: *unbound,
            }),

            StandingEvent::QuarantineUnseatedResume { mark, next_head_version } => {
                let Service::Resuming { identity, retired_through, selected } = service else {
                    return Err(StandingRefusal::InvalidState { expected: "resuming" });
                };
                Ok(Self::Live {
                    service: selected.withdrawn(identity, *retired_through, next_head_version),
                    quarantine: Some(quarantine.unwrap_or(mark)),
                    retired_move: *retired_move, unbound: *unbound,
                })
            }

            StandingEvent::WithdrawResume { next_head_version, taken_over_by } => {
                let Service::Resuming { identity, retired_through, selected } = service else {
                    return Err(StandingRefusal::InvalidState { expected: "resuming" });
                };
                let database = identity.database_id;
                let identity = taken_over_by.as_ref().unwrap_or(identity);
                if !next_step::same_database(database.as_u128(), identity.database_id.as_u128()) {
                    return Err(StandingRefusal::InvalidState { expected: "a suspension of this database" });
                }
                Ok(Self::Live {
                    service: selected.withdrawn(identity, *retired_through, next_head_version),
                    quarantine: *quarantine,
                    retired_move: *retired_move, unbound: *unbound,
                })
            }

            StandingEvent::VerifyQuarantine { verified_through } => match quarantine {
                Some(existing) => Ok(Self::Live {
                    service: service.clone(),
                    quarantine: Some(Quarantine {
                        evidence_digest: existing.evidence_digest,
                        verified_through: Some(next_step::verified_through(existing.verified_through, verified_through)),
                    }),
                    retired_move: *retired_move, unbound: *unbound,
                }),
                None => Err(StandingRefusal::InvalidState { expected: "quarantined" }),
            },

            StandingEvent::ClearQuarantine => Ok(Self::Live {
                service: service.clone(),
                quarantine: None,
                retired_move: *retired_move, unbound: *unbound,
            }),

            StandingEvent::RetireMove { id, fenced } => {
                if !lawful_step::retires(quarantine.is_some(), id.as_u128(), fenced.map(|fenced| fenced.as_u128())) {
                    return Err(StandingRefusal::InvalidState { expected: "quarantined, or fenced for this move" });
                }
                Ok(Self::Live { service: service.clone(), quarantine: *quarantine, retired_move: Some(id), unbound: *unbound })
            }

            StandingEvent::End(decision) => {
                // Terminal seal requests are refused while quarantined; operator-approved drops
                // clear quarantine or use explicit DropQuarantined (Pass C §3.2).
                if quarantine.is_some() && matches!(decision, TerminalDecision::Sealed { .. } | TerminalDecision::Split { .. }) {
                    return Err(StandingRefusal::Quarantined);
                }
                Ok(Self::Ended(decision))
            }
        }
    }

    pub fn require_not_resuming(&self) -> Result<()> {
        if let Self::Live { service: Service::Resuming { selected, .. }, .. } = self {
            return Err(StandingRefusal::ResumeBusy { fingerprint: selected.order.fingerprint }.into_anomaly());
        }
        Ok(())
    }

    /// The standing of a restored head that replaces this one, written by `replaced_epoch`. `None` keeps this one.
    pub fn after_restore(&self, replaced_epoch: u64) -> Result<Option<Self>> {
        let next = self.step(StandingEvent::Restore { replaced_epoch }).map_err(StandingRefusal::into_anomaly)?;
        Ok(standing_step::after_restore_changed(next != *self).then_some(next))
    }

    pub fn is_ended(&self) -> bool { matches!(self, Self::Ended(_)) }
    /// The standing that a database is born with, before a name or a route publishes it.
    pub fn at_birth() -> Self {
        Self::Live { service: Service::default(), quarantine: None, retired_move: None, unbound: true }
    }
    /// Whether nobody was told yet that the database was born.
    pub fn is_unbound(&self) -> bool { matches!(self, Self::Live { unbound: true, .. }) }
    /// This standing once the database is published. Nothing else changes with it.
    pub fn bound(&self) -> Self {
        let mut next = self.clone();
        if let Self::Live { unbound, .. } = &mut next { *unbound = false; }
        next
    }
    /// Whether a Resume is selected and not complete.
    pub fn is_resuming(&self) -> bool { matches!(self, Self::Live { service: Service::Resuming { .. }, .. }) }
    /// Whether the Resume of another order than `order` is selected and not complete.
    pub fn is_resuming_for_another(&self, order: &ResumeOrder) -> bool {
        let (is_resuming, order_eq) = match self {
            Self::Live { service: Service::Resuming { selected, .. }, .. } => (true, selected.order == *order),
            _ => (false, false),
        };
        standing_step::resuming_for_another_order(is_resuming, order_eq)
    }
    pub fn is_quarantined(&self) -> bool { matches!(self, Self::Live { quarantine: Some(_), .. }) }

    /// Whether a desk refused the pool move `id` on this head.
    pub fn retired_move(&self, id: Uuid) -> bool {
        let retired = self.retired_move_id();
        standing_step::retired_move_matches(retired.is_some(), retired == Some(id))
    }

    pub fn is_suspended(&self) -> bool { matches!(self, Self::Live { service: Service::Suspended { .. }, .. }) }

    /// The name of the [`KeptSeal`] of the batch that holds the suspension fence. `None` where no suspension stands, and for a
    /// fence at position zero, which no batch holds.
    pub fn fence_sealed(&self) -> Option<EvidenceDigest> {
        match self {
            Self::Live { service: Service::Suspended { fence_sealed, .. }, .. } => *fence_sealed,
            Self::Live { service: Service::Resuming { selected, .. }, .. } => selected.fence_sealed,
            Self::Live { service: Service::Serving { .. } | Service::Suspending { .. }, .. } | Self::Ended(_) => None,
        }
    }

    pub fn held_at(&self, db: rtdb_store::register::Db, version: u64, position: u64) -> Option<HeldSuspension> {
        let Self::Live {
            service: Service::Suspended { identity, fence, verified_through, non_erase_at: None, .. }, ..
        } = self else { return None; };
        let at = HeadPlace { version, position };
        suspension_holds(identity.database_id == db.0, fence.place(), *verified_through, at).then(|| HeldSuspension {
            scope: ScopeRef { database_id: db, writer_epoch: identity.writer_epoch },
            retry_key: identity.retry_key.clone(),
        })
    }

    pub fn require_due_work(&self, log: &rtdb_log::DatabaseLog) -> Result<()> {
        self.require_unquarantined(rtdb_store::register::Db(log.database()))?;
        self.require_not_resuming()?;
        self.writer_admission().require_unsuspended(&log.db)
    }

    /// Refuses `db` while this standing records a quarantine: a quarantined database has no writer and serves no
    /// adapter reader until its quarantine is cleared.
    pub fn require_unquarantined(&self, db: rtdb_store::register::Db) -> Result<()> {
        if standing_step::quarantine_refuses_access(self.is_quarantined()) { Err(quarantined(db)) } else { Ok(()) }
    }

    /// What this live standing admits of a writer epoch's calls: a suspending or suspended database admits no commit
    /// but an erase, and refuses every other call with its suspension's scope and fence. An ended standing admits
    /// nothing; its head's `End` answers first.
    pub fn writer_admission(&self) -> WriterAdmission {
        match self {
            Self::Live { service: Service::Suspending { identity, cut, retired_through }
                | Service::Suspended { identity, fence: cut, retired_through, .. }, .. } => WriterAdmission::Suspended {
                scope: ScopeRef { database_id: rtdb_store::register::Db(identity.database_id), writer_epoch: identity.writer_epoch },
                fence: Some(cut.fence()),
                retired_through: *retired_through,
            },
            Self::Live { service, .. } => WriterAdmission::Serving {
                retired_through: standing_step::stand_retired_floor(false, service.retired_through()),
            },
            Self::Ended(_) => WriterAdmission::Serving {
                retired_through: standing_step::stand_retired_floor(true, 0),
            },
        }
    }

    /// An adapter reader's scope check over this standing: the database must be unquarantined, `writer_epoch` the
    /// head's unretired `current_epoch`, and the database unsuspended.
    pub fn require_reader_scope(&self, db: &rtdb_domain::placement::DbRef, current_epoch: rtdb_value::coord::WriterEpoch, writer_epoch: u64) -> Result<()> {
        self.require_unquarantined(Db(db.db))?;
        self.require_not_resuming()?;
        self.writer_admission().require_scope(db, current_epoch.0, writer_epoch)
    }

    /// Encodes `Standing` for the head annex's opaque control section.
    /// The default live state (`Serving { retired_through: 0 }`, unquarantined) encodes to empty
    /// bytes so untouched heads pay zero annex overhead.
    pub fn encode(&self) -> Result<Bytes> {
        if standing_step::standing_encode_is_empty(*self == Self::default()) {
            return Ok(Bytes::new());
        }
        let body = serde_json::to_vec(self)
            .map_err(|error| Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string()))?;
        let mut out = Vec::with_capacity(STANDING_TAG.len() + body.len());
        out.extend_from_slice(STANDING_TAG);
        out.extend_from_slice(&body);
        Ok(out.into())
    }

    /// Decodes `Standing` from the head annex's control section, refusing unknown tags.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if standing_step::standing_decode_is_empty(bytes.is_empty()) {
            return Ok(Self::default());
        }
        let body = bytes.strip_prefix(STANDING_TAG).ok_or_else(|| {
            Anomaly::from_code(rtdb_store::errors::FORMAT_UNSUPPORTED, "Unknown Standing control annex tag")
        })?;
        let standing: Self = serde_json::from_slice(body)
            .map_err(|error| Anomaly::from_code(rtdb_store::errors::CODEC, error.to_string()))?;
        let ordered = match &standing {
            Self::Live { service: Service::Resuming { identity, retired_through, selected }, quarantine, .. } =>
                standing_step::decoded_resuming_valid(quarantine.is_some(), selected.ordered(identity, *retired_through)),
            Self::Live { service: Service::Serving { resumed: Some(done), retired_through }, .. } =>
                standing_step::decoded_completed_resume_valid(
                    done.selected.ordered(&done.identity, *retired_through),
                    follows(done.completion_version, done.selected.successor_epoch),
                ),
            _ => true,
        };
        if !ordered {
            return Err(Anomaly::from_code(crate::standing::errors::STANDING_STATE, "The Resume revisions are discontinuous"));
        }
        Ok(standing)
    }
}

pub fn quarantined(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("Database {db} is quarantined after a writer equivocation"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id() -> SuspensionId {
        SuspensionId { database_id: Uuid::from_u128(1), writer_epoch: 5, retry_key: b"suspend-1".to_vec(), began_by: SuspensionParty::caller("owner") }
    }

    /// A cut of an imported database, whose versions lie 100 above the positions of its log.
    fn cut(position: u64, version: u64) -> SuspensionCut {
        ParkedCut { head_position: position, head_version: version, time_micros: Some(1_000), frame_digest: Some([7; 32]) }
            .suspended_at(Version(position + 100))
    }

    fn kept(byte: u8) -> EvidenceDigest { EvidenceDigest::stored([byte; 32]) }

    /// Unrun.
    #[test]
    fn a_suspension_began_when_its_order_was_made_and_not_when_the_database_was_last_written() {
        let now = 1_800_000_000_000;
        let keyed = |issued: i64, began_by| SuspensionId { retry_key: [&issued.to_be_bytes()[..], b"rest"].concat(), began_by, ..id() };
        let caller = || SuspensionParty::caller("owner");
        assert_eq!(keyed(now - 5, caller()).began_at(&cut(10, 5), now), Some(now - 5));
        assert_eq!(keyed(now + 5, caller()).began_at(&cut(10, 5), now), Some(1), "a time that has not come tells nothing");
        assert_eq!(keyed(now - 5, SuspensionParty::Control { principal: "control".into() }).began_at(&cut(10, 5), now), Some(1));
        assert_eq!(id().began_at(&SuspensionCut { time_micros: None, ..cut(0, 5) }, now), None);
    }

    /// Unrun. The genesis in a seal carries a certificate of each member with its chain, and the head names the seal by digest only.
    #[test]
    fn the_longest_standing_of_each_kind_fits_in_the_room_that_an_annex_has_for_it() {
        let chains = KeptSeal { seal: vec![255; 5 * 3 * 1_200], frame: vec![255; 512] };
        assert_eq!(KeptSeal::decode(&chains.encode().unwrap()).unwrap(), chains);
        for standing in [longest::suspended(), longest::resuming(), longest::resumed()] {
            let body = standing.encode().unwrap();
            assert_eq!(Standing::decode(&body).unwrap(), standing);
            assert!(body.len() <= rtdb_log::head_annex::CONTROL_ROOM, "{}", body.len());
        }
    }

    /// Unrun.
    #[test]
    fn a_kept_seal_that_is_cut_short_is_refused() {
        let body = KeptSeal { seal: vec![1; 9], frame: Vec::new() }.encode().unwrap();
        assert!(KeptSeal::decode(&body[..body.len() - 1]).is_err());
        assert!(KeptSeal::decode(&body[..3]).is_err());
    }

    /// Unrun. `rtdb-log` reads the fence out of this encoding, and the floor of the history stops there.
    #[test]
    fn the_log_reads_the_fence_until_the_suspension_ends() {
        use rtdb_log::head_annex::suspension_fence;

        let fence = Some(Some(SuspensionFence { at: Lsn(10), version: Version(110), time_micros: Some(1_000) }));
        let read = |standing: &Standing| suspension_fence(&standing.encode().unwrap());
        assert_eq!(read(&Standing::default()), Some(None));
        let suspended = Standing::default().suspend_at(id(), cut(10, 5), Some(kept(5))).unwrap();
        let moved = suspended.step(StandingEvent::PoolMove { next_head_version: 6 }).unwrap();
        let erased = moved.step(StandingEvent::EraseWhileSuspended {
            expected_head: ExpectedHead { position: 10, version: 6 }, next_cut: cut(12, 8), writer_epoch: 7, non_erase_at: None,
        }).unwrap();
        for standing in [&suspended, &moved, &erased] {
            assert_eq!(read(standing), fence, "an erase, a floor raise and a move keep the fence");
        }
        assert_eq!(read(&erased.after_restore(8).unwrap().unwrap()), Some(None), "a restore ends the suspension");
        assert_eq!(read(&erased.step(StandingEvent::End(TerminalDecision::Dropped { end_position: 12 })).unwrap()), Some(None));
        assert_eq!(suspension_fence(b"another control"), None);
    }

    #[test]
    fn suspension_preserves_identity_across_floor_raise_pool_move_and_enforces_cas() {
        let standing = Standing::default();
        let suspending = standing.step(StandingEvent::BeginSuspend { identity: id(), cut: cut(10, 5) }).unwrap();
        let suspended = suspending.step(StandingEvent::CompleteSuspend {
            identity: id(), cut: cut(10, 5), fence_sealed: Some(kept(5)),
        }).unwrap();
        assert!(suspended.is_suspended());
        assert!(matches!(&suspended, Standing::Live { service, .. } if service.requires_idle_parked()));

        // Floor raise and pool move stay admitted while suspended and preserve SuspensionId.
        let floored = suspended.step(StandingEvent::RaiseFloor { next_head_version: 6 }).unwrap();
        let moved = floored.step(StandingEvent::PoolMove { next_head_version: 7 }).unwrap();
        match &moved {
            Standing::Live { service: Service::Suspended { identity, cut: current, .. }, .. } => {
                assert_eq!(identity, &id());
                assert_eq!(current.head_position, 10);
                assert_eq!(current.head_version, 7);
            }
            other => panic!("expected suspended after move, got {other:?}"),
        }

        // Erase-while-suspended with stale expected_head returns current head, version and identity.
        let mismatch = moved.step(StandingEvent::EraseWhileSuspended {
            expected_head: ExpectedHead { position: 10, version: 5 },
            next_cut: cut(11, 8),
            writer_epoch: 8,
            non_erase_at: None,
        }).unwrap_err();
        assert_eq!(mismatch, StandingRefusal::HeadMismatch {
            current_head: 10,
            current_version: 7,
            suspension_identity: id(),
        });

        // Matching expected_head advances the suspended cut transiently.
        let erased = moved.step(StandingEvent::EraseWhileSuspended {
            expected_head: ExpectedHead { position: 10, version: 7 },
            next_cut: cut(11, 8),
            writer_epoch: 8,
            non_erase_at: None,
        }).unwrap();

        assert!(matches!(&erased, Standing::Live {
            service: Service::Suspended { retired_through: 8, verified_through: 11, fence_sealed: Some(held), .. }, ..
        } if *held == kept(5)), "a floor raise, a move and an erase keep the seal of the fence");

        let selected = Box::new(ResumeSelection {
            order: ResumeOrder {
                key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() },
                fingerprint: [2; 32], retry_key: vec![3; 16],
            },
            pool: rtdb_store::register::Pool::new("pool"),
            fence: cut(10, 5), cut: cut(11, 8), verified_through: 11,
            successor_epoch: 10, fence_sealed: Some(kept(5)), sealed: Some(kept(11)), due: rtdb_attachment::due::DueSet::empty(),
        });
        assert_eq!(
            erased.step(StandingEvent::BeginResume {
                expected_head: ExpectedHead { position: 10, version: 7 }, retire_through: 8, selected: selected.clone(),
            }),
            Err(StandingRefusal::HeadMismatch { current_head: 11, current_version: 8, suspension_identity: id() })
        );

        let another = Box::new(ResumeSelection { fence_sealed: Some(kept(6)), ..(*selected).clone() });
        assert_eq!(
            erased.step(StandingEvent::BeginResume {
                expected_head: ExpectedHead { position: 11, version: 8 }, retire_through: 8, selected: another,
            }),
            Err(StandingRefusal::InvalidState { expected: "the seal kept with the suspension" }),
        );
        let resuming = erased.step(StandingEvent::BeginResume {
            expected_head: ExpectedHead { position: 11, version: 8 }, retire_through: 8, selected,
        }).unwrap();
        assert_eq!(
            resuming.step(StandingEvent::CompleteResume { successor_epoch: 8, completion_version: 11 }),
            Err(StandingRefusal::InvalidState { expected: "the selected Resume successor" }),
        );
        assert!(resuming.step(StandingEvent::CompleteResume { successor_epoch: 10, completion_version: 12 }).is_err());
        let serving = resuming.step(StandingEvent::CompleteResume { successor_epoch: 10, completion_version: 11 }).unwrap();
        assert_eq!(Standing::decode(&serving.encode().unwrap()).unwrap(), serving);
        let mut skipped = serving.clone();
        let Standing::Live { service: Service::Serving { resumed: Some(done), .. }, .. } = &mut skipped else { unreachable!() };
        done.selected.cut.head_version -= 1;
        assert!(Standing::decode(&skipped.encode().unwrap()).is_err());
        let mut late = serving.clone();
        let Standing::Live { service: Service::Serving { resumed: Some(done), .. }, .. } = &mut late else { unreachable!() };
        done.completion_version += 1;
        assert!(Standing::decode(&late.encode().unwrap()).is_err());
        assert!(matches!(serving, Standing::Live { service: Service::Serving { retired_through: 8, resumed: Some(_) }, quarantine: None, .. }));
    }

    #[test]
    fn a_quarantine_retires_the_seat_of_an_uncompleted_resume_and_can_be_cleared() {
        let parked_cut = cut(10, 5);
        let suspended = Standing::default().suspend_at(id(), parked_cut, Some(kept(5))).unwrap();
        let selected = ResumeSelection {
            order: ResumeOrder {
                key: ReceiptKey { issued_at_millis: 1, principal: "owner".into(), key: "resume".into() },
                fingerprint: [2; 32], retry_key: vec![3; 16],
            },
            pool: rtdb_store::register::Pool::new("pool"),
            fence: parked_cut, cut: cut(10, 7), verified_through: 10,
            successor_epoch: 9, fence_sealed: Some(kept(5)), sealed: Some(kept(5)), due: rtdb_attachment::due::DueSet::empty(),
        };
        let resuming = suspended.step(StandingEvent::BeginResume {
            expected_head: ExpectedHead { position: 10, version: 7 },
            retire_through: 5,
            selected: Box::new(selected),
        }).unwrap();
        let busy = StandingRefusal::ResumeBusy { fingerprint: [2; 32] };
        assert_eq!(resuming.step(StandingEvent::RaiseFloor { next_head_version: 11 }), Err(busy.clone()));
        assert_eq!(resuming.step(StandingEvent::PoolMove { next_head_version: 11 }), Err(busy));

        let withdrawn = resuming.step(StandingEvent::WithdrawResume { next_head_version: 9, taken_over_by: None }).unwrap();
        assert_eq!(withdrawn, Standing::Live {
            service: Service::Suspended {
                identity: id(), fence: parked_cut, cut: cut(10, 9), verified_through: 10, non_erase_at: None,
                retired_through: 5, fence_sealed: Some(kept(5)), relied_on: false,
            },
            quarantine: None, retired_move: None, unbound: false,
        });
        assert_eq!(Standing::decode(&withdrawn.encode().unwrap()).unwrap(), withdrawn);
        assert!(withdrawn.step(StandingEvent::WithdrawResume { next_head_version: 10, taken_over_by: None }).is_err(), "nothing is left to withdraw");
        let later = SuspensionId { retry_key: b"later".to_vec(), ..id() };
        let taken = resuming.step(StandingEvent::WithdrawResume { next_head_version: 9, taken_over_by: Some(later.clone()) }).unwrap();
        assert!(matches!(&taken, Standing::Live {
            service: Service::Suspended { identity, fence, retired_through: 5, relied_on: false, .. }, ..
        } if *identity == later && *fence == parked_cut));
        let rebuild = SuspensionId { began_by: SuspensionParty::Control { principal: "control".into() }, ..later.clone() };
        let rebuilt = resuming.step(StandingEvent::WithdrawResume { next_head_version: 9, taken_over_by: Some(rebuild) }).unwrap();
        assert!(rebuilt.is_relied_on(), "a fence rebuild goes on from the suspension that it took over");
        assert_eq!(Standing::decode(&taken.encode().unwrap()).unwrap(), taken);
        withdrawn.step(StandingEvent::End(TerminalDecision::Dropped { end_position: 10 })).unwrap();

        let mark = Quarantine { evidence_digest: [9; 32], verified_through: None };
        let unseated = resuming.step(StandingEvent::QuarantineUnseatedResume { mark, next_head_version: 9 }).unwrap();
        assert!(matches!(unseated, Standing::Live {
            service: Service::Suspended { identity, fence, cut: restored, retired_through: 5, fence_sealed: Some(held), .. },
            quarantine: Some(recorded),
            ..
        } if held == kept(5) && identity == id() && fence == parked_cut && restored == cut(10, 9) && recorded == mark));

        let quarantined = resuming.step(StandingEvent::RecordQuarantine(mark)).unwrap();
        assert_eq!(quarantined, Standing::Live {
            service: Service::Serving { retired_through: 9, resumed: None }, quarantine: Some(mark),
            retired_move: None, unbound: false,
        });
        assert_eq!(Standing::decode(&quarantined.encode().unwrap()).unwrap(), quarantined);
        let Standing::Live { service: pending, .. } = &resuming else { unreachable!() };
        let kept = Standing::Live { service: pending.clone(), quarantine: Some(mark), retired_move: None, unbound: false };
        assert!(Standing::decode(&kept.encode().unwrap()).is_err(), "no head keeps a pending Resume under a mark");
        assert_eq!(
            quarantined.step(StandingEvent::CompleteResume { successor_epoch: 9, completion_version: 11 }),
            Err(StandingRefusal::Quarantined),
        );
        let verified = quarantined.step(StandingEvent::VerifyQuarantine { verified_through: 12 }).unwrap();
        assert!(matches!(&verified, Standing::Live {
            service: Service::Serving { retired_through: 9, resumed: None },
            quarantine: Some(Quarantine { verified_through: Some(12), .. }),
            ..
        }));
        let cleared = verified.step(StandingEvent::ClearQuarantine).unwrap();
        assert!(!cleared.is_quarantined());
        let end = TerminalDecision::Dropped { end_position: 12 };
        assert_eq!(cleared.step(StandingEvent::End(end.clone())).unwrap(), Standing::Ended(end));
    }

    #[test]
    fn quarantine_blocks_terminal_seal_and_ended_refuses_all_events() {
        let q = Quarantine { evidence_digest: [9; 32], verified_through: None };
        let quarantined = Standing::default().step(StandingEvent::RecordQuarantine(q)).unwrap();
        assert!(quarantined.is_quarantined());
        let decision = TerminalDecision::Sealed {
            successor: Uuid::from_u128(2),
            capture_digest: [3; 32],
            end_position: 12,
            evidence_digest: [4; 32],
        };
        assert_eq!(quarantined.step(StandingEvent::End(decision.clone())), Err(StandingRefusal::Quarantined));

        let cleared = quarantined.step(StandingEvent::ClearQuarantine).unwrap();
        let ended = cleared.step(StandingEvent::End(decision.clone())).unwrap();
        assert!(ended.is_ended());
        assert_eq!(ended.step(StandingEvent::RaiseFloor { next_head_version: 2 }), Err(StandingRefusal::Ended(decision.clone())));
        assert_eq!(ended.step(StandingEvent::ClearQuarantine), Err(StandingRefusal::Ended(decision)));
    }

    #[test]
    fn a_suspension_admits_reads_only_as_suspended_with_its_scope_and_fence_and_a_quarantine_refuses_readers() {
        let db = rtdb_domain::placement::Scope {
            cell: "cell".to_owned().try_into().unwrap(),
            pool: rtdb_domain::placement::PoolId::new("domain".to_owned().try_into().unwrap(), "pool".to_owned().try_into().unwrap()),
        }.db(Uuid::from_u128(1));
        let suspended = Standing::default()
            .step(StandingEvent::BeginSuspend { identity: id(), cut: cut(9, 5) })
            .and_then(|suspending| suspending.step(StandingEvent::CompleteSuspend { identity: id(), cut: cut(9, 5), fence_sealed: Some(kept(5)) }))
            .unwrap();
        let WriterAdmission::Suspended { scope, fence, .. } = suspended.writer_admission() else {
            panic!("a suspended standing admits only as suspended");
        };
        assert_eq!(scope.writer_epoch, id().writer_epoch);
        assert_eq!(fence.map(|fence| (fence.at, fence.version)), Some((Lsn(9), Version(109))));
        let refused = id().refusal(&cut(9, 5), &Pool::new("pool"), &Cell::new("cell"));
        assert_eq!(refused.suspension_fence(), Some((109, Some(1_000))), "a caller is told the version, and names it again");
        assert_eq!(suspended.require_reader_scope(&db, rtdb_value::coord::WriterEpoch(7), 7).unwrap_err().code.name, rtdb_value::error::SUSPENDED);
        assert!(Standing::default().require_reader_scope(&db, rtdb_value::coord::WriterEpoch(7), 7).is_ok());
        let quarantined = Standing::Live {
            service: Service::default(),
            quarantine: Some(Quarantine { evidence_digest: [1; 32], verified_through: None }),
            retired_move: None, unbound: false,
        };
        assert_eq!(quarantined.require_reader_scope(&db, rtdb_value::coord::WriterEpoch(7), 7).unwrap_err().code.name, rtdb_value::error::WRITER_QUARANTINED);
        // The log refuses a seal over this mark, and reads it from the same bytes.
        let suspended_too = suspended.step(StandingEvent::RecordQuarantine(Quarantine {
            evidence_digest: [1; 32], verified_through: None,
        }));
        for (standing, marked) in [(&quarantined, true), (&suspended, false), (&Standing::default(), false),
            (&Standing::Ended(TerminalDecision::Dropped { end_position: 1 }), false)]
        {
            assert_eq!(rtdb_log::head_annex::quarantined(&standing.encode().unwrap()), Some(marked), "{standing:?}");
        }
        assert_eq!(rtdb_log::head_annex::quarantined(&suspended_too.unwrap().encode().unwrap()), Some(true));
        assert_eq!(rtdb_log::head_annex::quarantined(b"unknown"), None);
    }

    #[test]
    fn standing_encoding_round_trips_and_refuses_unknown_tag() {
        assert!(Standing::default().encode().unwrap().is_empty());
        assert_eq!(Standing::decode(&[]).unwrap(), Standing::default());

        let suspended = Standing::default()
            .step(StandingEvent::BeginSuspend { identity: id(), cut: cut(10, 5) }).unwrap()
            .step(StandingEvent::CompleteSuspend { identity: id(), cut: cut(10, 5), fence_sealed: Some(kept(5)) }).unwrap();
        let bytes = suspended.encode().unwrap();
        assert_eq!(Standing::decode(&bytes).unwrap(), suspended);
        for tag in [b"rtdb/standing/v0\0{}".as_slice(), b"rtdb/standing/v1\0{}".as_slice(), b"rtdb/standing/v2\0{}".as_slice(),
            b"rtdb/standing/v3\0{}".as_slice(), b"rtdb/standing/v4\0{}".as_slice()] {
            assert_eq!(Standing::decode(tag).unwrap_err().code.name, "rtdb.directory/format-unsupported");
        }
    }

    #[test]
    fn a_retired_move_outlives_the_quarantine_it_was_refused_under() {
        let retired = Uuid::from_u128(7);
        assert_eq!(
            Standing::default().step(StandingEvent::RetireMove { id: retired, fenced: None }),
            Err(StandingRefusal::InvalidState { expected: "quarantined, or fenced for this move" }),
        );
        let marked = Standing::default()
            .step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None })).unwrap()
            .step(StandingEvent::RetireMove { id: retired, fenced: None }).unwrap();
        assert!(marked.is_quarantined() && marked.retired_move(retired) && !marked.retired_move(Uuid::from_u128(8)));
        let mut standing = marked;
        for event in [
            StandingEvent::VerifyQuarantine { verified_through: 3 },
            StandingEvent::ClearQuarantine,
            StandingEvent::BeginSuspend { identity: id(), cut: cut(10, 5) },
            StandingEvent::CompleteSuspend { identity: id(), cut: cut(10, 5), fence_sealed: Some(kept(5)) },
            StandingEvent::RaiseFloor { next_head_version: 6 },
            StandingEvent::PoolMove { next_head_version: 7 },
            StandingEvent::Restore { replaced_epoch: 7 },
            StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [8; 32], verified_through: None }),
        ] {
            standing = standing.step(event.clone()).unwrap();
            assert!(standing.retired_move(retired), "{event:?}");
            assert_eq!(Standing::decode(&standing.encode().unwrap()).unwrap(), standing);
        }
    }

    /// Unrun.
    #[test]
    fn a_fence_is_taken_back_only_for_its_own_move() {
        let (own, other) = (Uuid::from_u128(7), Uuid::from_u128(8));
        let retire = |fenced| StandingEvent::RetireMove { id: own, fenced };
        let back = Standing::default().step(retire(Some(own))).unwrap();
        assert!(back.retired_move(own) && !back.is_quarantined());
        assert_eq!(back, Standing::Live { service: Service::default(), quarantine: None, retired_move: Some(own), unbound: false });
        let refused = Err(StandingRefusal::InvalidState { expected: "quarantined, or fenced for this move" });
        assert_eq!(Standing::default().step(retire(Some(other))), refused);
        assert_eq!(Standing::default().step(retire(None)), refused);
    }

    /// Unrun.
    #[test]
    fn every_event_keeps_the_mark_of_an_unpublished_birth_and_only_its_publication_clears_it() {
        let born = Standing::at_birth();
        assert!(born.is_unbound() && !Standing::default().is_unbound());
        assert_eq!(born.bound(), Standing::default());
        assert_eq!(Standing::decode(&born.encode().unwrap()).unwrap(), born);
        let mut standing = born;
        for event in [
            StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None }),
            StandingEvent::RetireMove { id: Uuid::from_u128(7), fenced: None },
            StandingEvent::ClearQuarantine,
            StandingEvent::BeginSuspend { identity: id(), cut: cut(10, 5) },
            StandingEvent::CompleteSuspend { identity: id(), cut: cut(10, 5), fence_sealed: Some(kept(5)) },
            StandingEvent::RaiseFloor { next_head_version: 6 },
            StandingEvent::PoolMove { next_head_version: 7 },
            StandingEvent::Restore { replaced_epoch: 7 },
        ] {
            standing = standing.step(event.clone()).unwrap();
            assert!(standing.is_unbound(), "{event:?}");
            let published = standing.bound();
            assert!(!published.is_unbound());
            standing.require_annex_preserves_suspension(&published).unwrap_or_else(|refused| {
                assert!(matches!(event, StandingEvent::BeginSuspend { .. }), "{event:?}: {refused}");
            });
            assert!(published.require_annex_preserves_suspension(&standing).is_err(), "nobody takes a publication back");
        }
        let ended = standing.step(StandingEvent::End(TerminalDecision::Dropped { end_position: 10 })).unwrap();
        assert!(!ended.is_unbound());
    }

    /// Unrun.
    #[test]
    fn a_record_that_is_not_read_in_full_is_refused() {
        let suspended = Standing::default().suspend_at(id(), cut(10, 5), Some(kept(5))).unwrap();
        let marked = suspended.step(StandingEvent::RecordQuarantine(Quarantine { evidence_digest: [9; 32], verified_through: None })).unwrap();
        for standing in [&suspended, &marked] {
            let written = standing.encode().unwrap();
            assert_eq!(Standing::decode(&written).unwrap(), *standing);
            let body: serde_json::Value = serde_json::from_slice(written.strip_prefix(STANDING_TAG).unwrap()).unwrap();
            let read = |body: &serde_json::Value| Standing::decode(&[STANDING_TAG, &serde_json::to_vec(body).unwrap()].concat());
            for (at, field) in [("/Live", "quarantine"), ("/Live", "retired_move"), ("/Live", "unbound"),
                ("/Live/service/Suspended", "non_erase_at"), ("/Live/service/Suspended", "fence_sealed")] {
                let mut short = body.clone();
                short.pointer_mut(at).unwrap().as_object_mut().unwrap().remove(field).unwrap();
                assert!(read(&short).is_err(), "{field} is left out");
            }
            for at in ["/Live", "/Live/service/Suspended"] {
                let mut later = body.clone();
                later.pointer_mut(at).unwrap().as_object_mut().unwrap().insert("later_mark".into(), true.into());
                assert!(read(&later).is_err(), "an unknown field in {at}");
            }
        }
    }
}
