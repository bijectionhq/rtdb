use std::collections::{BTreeMap, BTreeSet};
use rtdb_budget::kernel::{ErasureProfile, Op, Receipt};
use super::state::{ErasureState, key_name};
use super::arm::{Arm, ArmAttempt, ArmPolicy, ArmRefusal, ArmSample, CommittedErase, DEFAULT_ERASURE_DELAY_MICROS, Deadline, DeadlineImage};
use super::clip::{ClipOp, ClipRoot, EraseProgressError, key_generations};
use super::receipt::settlement_versions;
use rtdb_budget::kernel::DatabaseId as HistoryDatabaseId;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalPlan {
    pub through: u64,
    pub destroy: BTreeSet<u64>,
    pub retain: BTreeMap<u64, BTreeSet<HistoryDatabaseId>>,
    pub delay_micros: i64,
}

impl DisposalPlan {
    pub fn plan_bytes(&self, database_id: HistoryDatabaseId) -> Vec<u8> {
        let mut fields = b"RTDB-disposal-plan\x01".to_vec();
        fields.extend_from_slice(&database_id.0);
        fields.extend_from_slice(&self.through.to_be_bytes());
        fields.extend_from_slice(&self.delay_micros.to_be_bytes());
        fields.extend_from_slice(&(self.destroy.len() as u64).to_be_bytes());
        for generation in &self.destroy {
            fields.extend_from_slice(&generation.to_be_bytes());
        }
        fields.extend_from_slice(&(self.retain.len() as u64).to_be_bytes());
        for (generation, db_writers) in &self.retain {
            fields.extend_from_slice(&generation.to_be_bytes());
            fields.extend_from_slice(&(db_writers.len() as u64).to_be_bytes());
            for db_writer in db_writers {
                fields.extend_from_slice(&db_writer.0);
            }
        }
        fields
    }

    pub fn disposal_op<V>(
        &self,
        database_id: HistoryDatabaseId,
        digest: impl FnOnce(&[u8]) -> rtdb_budget::kernel::Digest,
    ) -> Op<V> {
        Op::Receipt(Receipt::DisposalPlan {
            database_id,
            plan: digest(&self.plan_bytes(database_id)),
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalRecord {
    pub(super) plan: DisposalPlan,
    pub(super) database_id: HistoryDatabaseId,
    pub(super) position: u64,
    pub(super) digest: rtdb_budget::kernel::Digest,
}

impl DisposalRecord {
    pub fn from_readback<V>(
        plan: DisposalPlan,
        position: u64,
        record_digest: rtdb_budget::kernel::Digest,
        operation: &Op<V>,
        digest: impl FnOnce(&[u8]) -> rtdb_budget::kernel::Digest,
    ) -> Option<Self> {
        let Op::Receipt(Receipt::DisposalPlan {
            database_id,
            plan: evidence,
        }) = operation
        else {
            return None;
        };
        (plan.through.checked_add(1) == Some(position)
            && digest(&plan.plan_bytes(*database_id)) == *evidence)
            .then_some(Self {
                plan,
                database_id: *database_id,
                position,
                digest: record_digest,
            })
    }

    pub fn plan(&self) -> &DisposalPlan {
        &self.plan
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TerminalReadback {
    pub database_id: HistoryDatabaseId,
    pub final_database_position: u64,
    pub last_record_digest: [u8; 32],
    pub terminal_digest: [u8; 32],
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArmedDisposal {
    pub(super) receipt: DisposalRecord,
    pub(super) terminal: TerminalReadback,
    pub(super) deadline: Deadline,
}

impl ArmedDisposal {
    pub fn plan_receipt(&self) -> &DisposalRecord {
        &self.receipt
    }

    pub fn deadline(&self) -> Deadline {
        self.deadline
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalArmImage {
    pub plan: DisposalPlan,
    pub plan_record_position: u64,
    pub plan_record_digest: rtdb_budget::kernel::Digest,
    pub terminal: TerminalReadback,
    pub deadline: DeadlineImage,
}

pub fn disposal_inventory(
    through: u64,
    born_keys: impl IntoIterator<Item = u64>,
    mut retained_by_fork: impl FnMut(u64) -> BTreeSet<HistoryDatabaseId>,
) -> DisposalPlan {
    let mut retain = BTreeMap::new();
    let mut destroy = BTreeSet::new();
    for generation in born_keys.into_iter().collect::<BTreeSet<_>>() {
        let db_writers = retained_by_fork(generation);
        if db_writers.is_empty() {
            destroy.insert(generation);
        } else {
            retain.insert(generation, db_writers);
        }
    }
    DisposalPlan {
        through,
        destroy,
        retain,
        delay_micros: DEFAULT_ERASURE_DELAY_MICROS,
    }
}

pub(super) fn live_fork_coverages(
    ledger: &crate::State,
    edges: &dyn crate::Edges,
) -> Result<Vec<(HistoryDatabaseId, crate::Reach)>, EraseProgressError> {
    ledger
        .roots()
        .filter_map(|(root_id, root)| {
            let crate::Owner::Fork(child) = root.owner else {
                return None;
            };
            let closure = crate::graph::reach_target(ledger, edges, &root.target);
            Some(if closure.known() {
                Ok((child, closure))
            } else {
                Err(EraseProgressError::UnknownForkCoverage(root_id))
            })
        })
        .collect()
}

pub fn plan_disposal_in_ledger(
    ledger: &crate::State,
    edges: &dyn crate::Edges,
) -> Result<DisposalPlan, EraseProgressError> {
    if !intake_complete(edges, ledger.head()) {
        return Err(EraseProgressError::UnknownIntakeCoverage);
    }
    let forks = live_fork_coverages(ledger, edges)?;
    let keys = key_generations(ledger).map(|(generation, _)| generation);
    Ok(disposal_inventory(ledger.head(), keys, |generation| {
        let key = key_name(ledger.database(), generation);
        forks
            .iter()
            .filter(|(_, closure)| closure.contains(&key))
            .map(|(database_id, _)| *database_id)
            .collect()
    }))
}

fn intake_complete(edges: &dyn crate::Edges, through: crate::Position) -> bool {
    edges.source_heads().is_some_and(|heads| heads.iter().all(|(source, head)| {
        edges.intake_at(source, through).is_some_and(|resolved| resolved >= *head)
    }))
}

pub fn disposal_receipt(
    receipt: &DisposalRecord,
    terminal: TerminalReadback,
) -> Option<&DisposalRecord> {
    let plan = &receipt.plan;
    (plan.through.checked_add(1) == Some(receipt.position)
        && plan.delay_micros == DEFAULT_ERASURE_DELAY_MICROS
        && plan.retain.iter().all(|(generation, db_writers)| {
            !db_writers.is_empty() && !plan.destroy.contains(generation)
        })
        && receipt.database_id == terminal.database_id
        && receipt.position == terminal.final_database_position
        && receipt.digest == terminal.last_record_digest)
        .then_some(receipt)
}

pub fn arm_disposal(
    state: &ErasureState,
    receipt: DisposalRecord,
    end: TerminalReadback,
    sample: ArmSample,
    policy: ArmPolicy,
) -> Result<Arm, ArmRefusal> {
    if end.database_id != state.identity {
        return Err(ArmRefusal::AnotherErasure);
    }
    disposal_receipt(&receipt, end).ok_or(ArmRefusal::AnotherErasure)?;
    let previous = match state.disposal() {
        Some(arm) if arm.plan_receipt() == &receipt && arm.terminal == end => {
            Some(arm.deadline())
        }
        Some(_) => return Err(ArmRefusal::AnotherErasure),
        None => None,
    };
    if let Some(due) = previous.and_then(Deadline::acknowledged_at) {
        return Ok(Arm::Acknowledged(due));
    }
    let identity = CommittedErase {
        database_id: end.database_id,
        position: end.final_database_position,
        digest: end.terminal_digest,
    };
    let (deadline, attempt) = ArmAttempt::propose(identity, previous, sample, policy)?;
    let mut next = state.clone();
    next.disposal = Some(ArmedDisposal {
        receipt,
        terminal: end,
        deadline,
    });
    Ok(Arm::Propose {
        next: Box::new(next),
        attempt,
        born: None,
    })
}

pub fn confirm_disposal(
    state: &ErasureState,
    attempt: ArmAttempt,
    monotonic_end_ns: u64,
) -> Result<ErasureState, ArmRefusal> {
    let mut next = state.clone();
    let armed = next.disposal.as_mut().ok_or(ArmRefusal::ReplacedAttempt)?;
    armed.deadline = attempt.confirm(armed.deadline, monotonic_end_ns)?;
    Ok(next)
}

pub fn dispose_plan<R>(
    state: &ErasureState,
    now_micros: i64,
    live_roots: impl IntoIterator<Item = ClipRoot<R>>,
) -> Option<Vec<ClipOp<R>>> {
    let due = state.disposal()?.deadline().acknowledged_at()?;
    (now_micros >= due).then(|| {
        live_roots
            .into_iter()
            .filter(|root| root.fork_cut.is_none())
            .map(|root| ClipOp::EndDisposed(root.root))
            .collect()
    })
}

pub(super) fn disposal_inventory_matches(ledger: &crate::State, plan: &DisposalPlan) -> bool {
    let planned: BTreeSet<_> = plan
        .destroy
        .iter()
        .chain(plan.retain.keys())
        .copied()
        .collect();
    key_generations(ledger)
        .map(|(generation, _)| generation)
        .eq(planned)
}

pub struct DisposalAuthorization<'a> {
    ledger: &'a crate::State,
    terminal: TerminalReadback,
    deadline: i64,
}

impl DisposalAuthorization<'_> {
    pub fn authorizes(&self, ledger: &crate::State) -> bool {
        std::ptr::eq(self.ledger, ledger)
    }

    pub fn terminal(&self) -> TerminalReadback {
        self.terminal
    }

    pub fn deadline(&self) -> i64 {
        self.deadline
    }
}

pub fn authorize_disposal<'a>(
    installed: crate::Installed<'a>,
    state: &ErasureState,
    edges: &dyn crate::Edges,
    now_micros: i64,
) -> Option<DisposalAuthorization<'a>> {
    let ledger = installed.state;
    let (disposal, deadline) = due_disposal(state, ledger, now_micros)?;
    if !intake_complete(edges, ledger.head()) {
        return None;
    }
    Some(DisposalAuthorization {
        ledger,
        terminal: disposal.terminal,
        deadline,
    })
}

fn due_disposal<'a>(
    state: &'a ErasureState,
    ledger: &crate::State,
    now_micros: i64,
) -> Option<(&'a ArmedDisposal, i64)> {
    let disposal = state.disposal()?;
    let deadline = disposal.deadline().acknowledged_at()?;
    (state.identity == ledger.database()
        && now_micros >= deadline
        && ledger.head() == disposal.terminal.final_database_position
        && disposal_inventory_matches(ledger, disposal.plan_receipt().plan()))
    .then_some((disposal, deadline))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalCompletion {
    pub plan: DisposalPlan,
    pub final_database_position: u64,
    pub terminal_digest: rtdb_budget::kernel::Digest,
    pub deadline: i64,
    pub settlement_versions: BTreeMap<u64, u64>,
    pub qualified: bool,
}

pub fn disposal_completion(
    state: &ErasureState,
    ledger: &crate::State,
    now_micros: i64,
    settlement_version: impl FnMut(rtdb_budget::kernel::Name) -> Option<u64>,
) -> Option<DisposalCompletion> {
    let (disposal, deadline) = due_disposal(state, ledger, now_micros)?;
    if ledger
        .roots()
        .any(|(_, root)| !matches!(root.owner, crate::Owner::Fork(_)))
    {
        return None;
    }
    let plan = disposal.plan_receipt().plan();
    let settlement_versions = settlement_versions(ledger, &plan.destroy, settlement_version)?;
    Some(DisposalCompletion {
        plan: plan.clone(),
        final_database_position: disposal.terminal.final_database_position,
        terminal_digest: disposal.terminal.terminal_digest,
        deadline,
        settlement_versions,
        qualified: state.profile == ErasureProfile::Qualified,
    })
}
