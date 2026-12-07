use {rtdb_budget::kernel::Op, rtdb_value::coord::Version};
use super::{PPM, arm_timely, rearm_due};
use super::state::{Erase, ErasureState, Scope};
use super::rotation::Rotation;
use super::clip::ClippedErase;
use super::receipt::CommittedReceipt;
use rtdb_budget::kernel::DatabaseId as HistoryDatabaseId;

pub const DEFAULT_ERASURE_DELAY_MICROS: i64 = 120_000_000;

const NANOS_PER_MICRO: u128 = 1_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArmedErase {
    pub erase: Erase,
    pub deadline: Deadline,
    pub from: u64,
    pub to: u64,
    pub(super) rotation: Option<Rotation>,
    pub(super) clip: Option<ClippedErase>,
    pub(super) receipt: Option<CommittedReceipt>,
}

impl ArmedErase {
    pub fn rotation(&self) -> Option<u64> {
        self.rotation.map(|rotation| rotation.cut)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeadlineImage {
    pub identity: CommittedErase,
    pub attempt: u64,
    pub due_micros: i64,
    pub acknowledged: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Arm {
    Acknowledged(i64),
    Propose {
        next: Box<ErasureState>,
        attempt: ArmAttempt,
        born: Option<u64>,
    },
}

pub fn arm(
    state: &ErasureState,
    erase: Erase,
    readback: CommittedErase,
    sample: ArmSample,
    policy: ArmPolicy,
) -> Result<Arm, ArmRefusal> {
    if readback.database_id != state.identity
        || erase.at != readback.position
        || erase.bound > erase.at
    {
        return Err(ArmRefusal::AnotherErasure);
    }
    let mut next = state.clone();
    if let Some(previous) = next.armed.get_mut(&erase.at) {
        if previous.erase != erase || previous.deadline.proposal.erase != readback {
            return Err(ArmRefusal::AnotherErasure);
        }
        if let Some(due) = previous.deadline.acknowledged_at() {
            return Ok(Arm::Acknowledged(due));
        }
        let (deadline, attempt) =
            ArmAttempt::propose(readback, Some(previous.deadline), sample, policy)?;
        previous.deadline = deadline;
        return Ok(Arm::Propose {
            next: Box::new(next),
            attempt,
            born: None,
        });
    }
    if state.disposal.is_some() {
        return Err(ArmRefusal::AnotherErasure);
    }
    let to = state.current.checked_add(1).ok_or(ArmRefusal::Exhausted)?;
    let at = erase.at;
    let (deadline, attempt) = ArmAttempt::propose(readback, None, sample, policy)?;
    next.current = to;
    next.armed.insert(
        at,
        ArmedErase {
            erase,
            deadline,
            from: state.current,
            to,
            rotation: None,
            clip: None,
            receipt: None,
        },
    );
    Ok(Arm::Propose {
        next: Box::new(next),
        attempt,
        born: Some(to),
    })
}

pub fn confirm_arm(
    state: &ErasureState,
    attempt: ArmAttempt,
    monotonic_end_ns: u64,
) -> Result<ErasureState, ArmRefusal> {
    let mut next = state.clone();
    let entry = next
        .armed
        .get_mut(&attempt.proposal.erase.position)
        .ok_or(ArmRefusal::ReplacedAttempt)?;
    entry.deadline = attempt.confirm(entry.deadline, monotonic_end_ns)?;
    Ok(next)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArmPolicy {
    budget_ns_scaled: u128,
    minimum_rate: u128,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArmRefusal {
    DeadlineTooShort,
    Exhausted,
    AlreadyConfirmed,
    AnotherErasure,
    MixedEraseBounds,
    ReplacedAttempt,
    MonotonicClockRegressed,
    Late,
}

impl ArmPolicy {
    pub fn for_lease(
        lease_micros: u64,
        drift_ppm: u32,
        wall_error_micros: u64,
    ) -> Result<Self, ArmRefusal> {
        let min_rate = PPM
            .checked_sub(u128::from(drift_ppm))
            .filter(|rate| *rate > 0)
            .ok_or(ArmRefusal::DeadlineTooShort)?;
        let delay_after_skew = (DEFAULT_ERASURE_DELAY_MICROS as u128)
            .checked_sub(2 * u128::from(wall_error_micros))
            .ok_or(ArmRefusal::DeadlineTooShort)?;
        let budget_micros_scaled = (delay_after_skew * min_rate)
            .checked_sub(u128::from(lease_micros) * PPM)
            .filter(|margin| *margin > 0)
            .ok_or(ArmRefusal::DeadlineTooShort)?;
        Ok(Self {
            budget_ns_scaled: budget_micros_scaled * NANOS_PER_MICRO,
            minimum_rate: min_rate,
        })
    }

    pub fn commit_slack_micros(self) -> u64 {
        (self.budget_ns_scaled / (NANOS_PER_MICRO * self.minimum_rate)) as u64
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArmSample {
    pub wall_micros: i64,
    pub monotonic_ns: u64,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct CommittedErase {
    pub database_id: HistoryDatabaseId,
    pub position: u64,
    pub digest: [u8; 32],
}

/// Call with the batch and stored digest from the same applied log record.
pub fn committed_batch_erase<V>(
    database_id: HistoryDatabaseId,
    position: Version,
    stored_digest: rtdb_budget::kernel::Digest,
    batch: &rtdb_budget::kernel::Batch<V>,
) -> Result<Option<(Erase, CommittedErase)>, ArmRefusal> {
    let mut operations = batch.ops.iter().filter_map(|operation| match operation {
        Op::Erase { scope, bound } => Some((scope, *bound)),
        _ => None,
    });
    let Some((first, bound)) = operations.next() else {
        return Ok(None);
    };
    let mut scopes = vec![first];
    for (scope, scope_bound) in operations {
        if scope_bound != bound {
            return Err(ArmRefusal::MixedEraseBounds);
        }
        scopes.push(scope);
    }
    if bound > position {
        return Err(ArmRefusal::MixedEraseBounds);
    }
    let scope = Scope::from_entities(scopes.into_iter().flat_map(|scope| {
        scope
            .iids
            .iter()
            .copied()
            .map(|iid| (scope.table.clone(), iid))
    }));
    let erase = Erase {
        at: position.0,
        scope,
        bound: bound.0,
    };
    let readback = CommittedErase {
        database_id,
        position: position.0,
        digest: stored_digest,
    };
    Ok(Some((erase, readback)))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Proposal {
    pub(super) erase: CommittedErase,
    attempt: u64,
    due_micros: i64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Deadline {
    pub(super) proposal: Proposal,
    ready: bool,
}

impl Deadline {
    pub fn proposed_at(self) -> i64 {
        self.proposal.due_micros
    }

    pub fn acknowledged_at(self) -> Option<i64> {
        self.ready.then_some(self.proposed_at())
    }

    /// The log port supplies a conservative lower bound on true commit time for this record.
    pub fn certify_commit_bound(
        self,
        committed: CommittedErase,
        commit_not_before_micros: i64,
        policy: ArmPolicy,
    ) -> Option<i64> {
        if self.proposal.erase != committed {
            return None;
        }
        let deadline = self.acknowledged_at()?;
        let end = i128::from(commit_not_before_micros)
            + i128::from(DEFAULT_ERASURE_DELAY_MICROS)
            + i128::from(policy.commit_slack_micros());
        (i128::from(deadline) <= end).then_some(deadline)
    }

    pub(super) fn deadline_image(self) -> DeadlineImage {
        DeadlineImage {
            identity: self.proposal.erase,
            attempt: self.proposal.attempt,
            due_micros: self.proposed_at(),
            acknowledged: self.ready,
        }
    }
}

impl DeadlineImage {
    pub(super) fn restored_deadline(self) -> Deadline {
        Deadline {
            proposal: Proposal {
                erase: self.identity,
                attempt: self.attempt,
                due_micros: self.due_micros,
            },
            ready: self.acknowledged,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArmAttempt {
    proposal: Proposal,
    lease_and_skew: ArmPolicy,
    monotonic_start_ns: u64,
}

impl ArmAttempt {
    pub fn propose(
        erase: CommittedErase,
        previous: Option<Deadline>,
        sample: ArmSample,
        policy: ArmPolicy,
    ) -> Result<(Deadline, Self), ArmRefusal> {
        let due_micros = sample
            .wall_micros
            .checked_add(DEFAULT_ERASURE_DELAY_MICROS)
            .ok_or(ArmRefusal::Exhausted)?;
        let proposal = match previous {
            None => Proposal {
                erase,
                attempt: 0,
                due_micros,
            },
            Some(previous) if previous.proposal.erase != erase => {
                return Err(ArmRefusal::AnotherErasure);
            }
            Some(previous) if previous.ready => return Err(ArmRefusal::AlreadyConfirmed),
            Some(previous) => Proposal {
                erase,
                attempt: previous
                    .proposal
                    .attempt
                    .checked_add(1)
                    .ok_or(ArmRefusal::Exhausted)?,
                due_micros: rearm_due(previous.proposed_at(), due_micros),
            },
        };
        Ok((
            Deadline {
                proposal,
                ready: false,
            },
            Self {
                proposal,
                lease_and_skew: policy,
                monotonic_start_ns: sample.monotonic_ns,
            },
        ))
    }

    /// The end stamp is taken after acknowledgement of the exact proposal CAS.
    pub fn confirm(
        self,
        installed: Deadline,
        monotonic_end_ns: u64,
    ) -> Result<Deadline, ArmRefusal> {
        if installed.proposal != self.proposal {
            return Err(ArmRefusal::ReplacedAttempt);
        }
        if installed.ready {
            return Ok(installed);
        }
        let elapsed_ns = monotonic_end_ns
            .checked_sub(self.monotonic_start_ns)
            .ok_or(ArmRefusal::MonotonicClockRegressed)?;
        if !arm_timely(elapsed_ns, self.lease_and_skew.budget_ns_scaled) {
            return Err(ArmRefusal::Late);
        }
        Ok(Deadline {
            ready: true,
            ..installed
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LedgerArmRefusal {
    Erasure(ArmRefusal),
    Ledger(crate::Refusal),
    WrongLedgerEntry,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LedgerArm {
    Acknowledged(i64),
    Propose {
        ledger: Box<crate::State>,
        erase: Box<ErasureState>,
        attempt: ArmAttempt,
    },
}

pub fn arm_in_ledger(
    installed: crate::Installed<'_>,
    state: &ErasureState,
    producer: rtdb_budget::kernel::DatabaseId,
    recorded: RecordedErase,
    erase: Erase,
    readback: CommittedErase,
    sample: ArmSample,
    policy: ArmPolicy,
) -> Result<LedgerArm, LedgerArmRefusal> {
    let ledger = installed.state;
    let Some((_, entry)) = recorded.entry_for(ledger.database()).filter(|_| state.identity == ledger.database()) else {
        return Err(LedgerArmRefusal::Ledger(crate::Refusal::WrongKeyDomain));
    };
    if entry != readback.position {
        return Err(LedgerArmRefusal::WrongLedgerEntry);
    }
    if recorded.at.max(recorded.masked_through) > ledger.head() {
        return Err(LedgerArmRefusal::Ledger(crate::Refusal::BeyondHead {
            head: ledger.head(),
        }));
    }
    match arm(state, erase, readback, sample, policy).map_err(LedgerArmRefusal::Erasure)? {
        Arm::Acknowledged(due) => Ok(LedgerArm::Acknowledged(due)),
        Arm::Propose {
            next,
            attempt,
            born,
        } => {
            let ledger = match born {
                Some(generation) => ledger
                    .allocate_key(installed, producer, ledger.database(), generation)
                    .map_err(LedgerArmRefusal::Ledger)?,
                None => ledger.clone(),
            };
            Ok(LedgerArm::Propose {
                ledger: Box::new(ledger),
                erase: next,
                attempt,
            })
        }
    }
}

/// The record covered by a placed erase receipt can precede its terminal by one position.
pub(super) fn receipt_positions(position: u64) -> [u64; 2] {
    [position, position.saturating_sub(1)]
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LedgerEntry {
    Recorded(u64),
    Write(u64),
    MissingNotice,
}

pub fn ledger_entry(position: u64, written: &[u64], owed: Option<u64>) -> LedgerEntry {
    let positions = receipt_positions(position);
    if let Some(at) = positions.into_iter().find(|at| written.contains(at)) {
        LedgerEntry::Recorded(at)
    } else if let Some(at) = owed.filter(|at| positions.contains(at)) {
        LedgerEntry::Write(at)
    } else {
        LedgerEntry::MissingNotice
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordEraseRefusal {
    WrongPosition,
    InvalidReceipt,
    Unmasked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RecordedErase {
    database: HistoryDatabaseId,
    at: u64,
    ledger_at: u64,
    masked_through: u64,
}

impl RecordedErase {
    pub(crate) fn entry_for(self, database: HistoryDatabaseId) -> Option<(u64, u64)> {
        (self.database == database).then_some((self.at, self.ledger_at))
    }
}

pub fn admit_erase_recorded(
    database: HistoryDatabaseId,
    at: u64,
    ledger_at: u64,
    masked_through: u64,
    pending: Option<(u64, Option<crate::erase::settlement::Erasure>)>,
) -> Result<RecordedErase, RecordEraseRefusal> {
    use crate::erase::settlement::Erasure;

    match pending {
        Some((position, Some(Erasure::Pending))) if position == at => {
            if !receipt_positions(at).contains(&ledger_at) || masked_through < ledger_at {
                return Err(RecordEraseRefusal::Unmasked);
            }
            Ok(RecordedErase { database, at, ledger_at, masked_through })
        }
        Some((position, _)) if position == at => Err(RecordEraseRefusal::InvalidReceipt),
        _ => Err(RecordEraseRefusal::WrongPosition),
    }
}
