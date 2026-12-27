//! Passive, single-place counter procedures. Only the ordering judge can supply live inputs.
use std::{collections::BTreeMap, sync::Arc};
use rtdb_domain::retry_identity::RetryIdentity;
use sha2::{Digest as _, Sha256};
use crate::submit::{Alternative, BoundedAdd, BoundedAddGroup, Condition, HistoryWindow, Submit};

#[path = "procedure_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod procedure_step;
use procedure_step::Admission;

pub type ProcedureDigest = [u8; 32];

/// Maximum number of predecessor states in one finite transition.
pub const MAX_TRANSITION_STATES: u32 = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub struct Limits {
    pub fuel: u64,
    pub memory_bytes: u32,
    pub reads: u16,
    pub writes: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Refusal {
    UnknownProcedure, InvalidPlan, InvalidArgs, Fuel, Memory, Reads, Writes, Epoch,
}

pub struct ExecProcedure {
    pub digest: ProcedureDigest,
    /// Positive big-endian i64 multiplier for the registered deltas.
    /// A finite transition fixes its delta, so its multiplier must be one.
    pub canonical_args: [u8; 8],
    pub database_id: [u8; 32],
    pub retry_key: RetryIdentity,
    pub epoch: u64,
    /// None selects the live cut without a commit-time restriction.
    pub within: Option<HistoryWindow>,
}

/// Trusted runtime adapter, never guest code. The artifact includes ABI and export.
/// Implementations must meter guest fuel and memory, import no ambient capabilities,
/// perform no I/O or locking and map traps to false. Only the declared cells are exposed.
pub trait ShardProcedure: Send + Sync + std::fmt::Debug {
    fn artifact(&self) -> &[u8];
    fn accepts(&self, previous: &[i64], amount: i64, remaining: Limits) -> bool;
}

#[derive(Clone, Debug)]
pub(crate) enum Invocation {
    Recorded(ProcedureDigest),
    Live { digest: ProcedureDigest, amount: i64, plan: Arc<Plan> },
}

impl PartialEq for Invocation {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Recorded(a), Self::Recorded(b)) => a == b,
            (Self::Live { digest: a, amount: x, .. }, Self::Live { digest: b, amount: y, .. }) => a == b && x == y,
            _ => false,
        }
    }
}
impl Eq for Invocation {}

impl Invocation {
    pub fn digest(&self) -> ProcedureDigest {
        match self {
            Self::Recorded(digest) | Self::Live { digest, .. } => *digest,
        }
    }
}

#[derive(Debug)]
enum Evaluator {
    Bounds,
    Guest(Arc<dyn ShardProcedure>),
    Transition(Box<[u8]>),
}

#[derive(Debug)]
pub(crate) struct Plan {
    group: BoundedAddGroup,
    remaining: Limits,
    evaluator: Evaluator,
}

impl Plan {
    /// A state outside a finite table refuses the call. A false entry instead
    /// selects the empty alternative and records that choice under the key.
    pub fn accepts_state(&self, previous: i64) -> Option<bool> {
        match &self.evaluator {
            Evaluator::Transition(table) => {
                let first = self.group.adds().first()?.min;
                table.get(procedure_step::table_place(previous, first)?).map(|&entry| procedure_step::is_enabled(entry))
            }
            Evaluator::Bounds | Evaluator::Guest(_) => Some(true),
        }
    }

    pub fn guest(&self) -> Option<(&dyn ShardProcedure, Limits)> {
        match &self.evaluator {
            Evaluator::Guest(vm) => Some((vm.as_ref(), self.remaining)),
            Evaluator::Bounds | Evaluator::Transition(_) => None,
        }
    }
}

#[derive(Default)]
pub struct Registry(BTreeMap<ProcedureDigest, Arc<Plan>>);

impl Registry {
    /// Register before sharing the immutable registry with the shard's authenticated ingress.
    pub fn register(&mut self, cells: Vec<BoundedAdd>, limits: Limits, evaluator: Option<Arc<dyn ShardProcedure>>) -> Result<ProcedureDigest, Refusal> {
        self.install(cells, limits, |hash, _| match evaluator {
            None => {
                hash.update([0]);
                Ok(Evaluator::Bounds)
            }
            Some(vm) => {
                hash.update([1]);
                hash.update(vm.artifact());
                Ok(Evaluator::Guest(vm))
            }
        })
    }

    fn install(
        &mut self, cells: Vec<BoundedAdd>, limits: Limits,
        specialize: impl FnOnce(&mut Sha256, &mut Limits) -> Result<Evaluator, Refusal>,
    ) -> Result<ProcedureDigest, Refusal> {
        let group = admitted_group(cells, limits)?;
        let encoded = serde_json::to_vec(&(group.adds(), limits)).map_err(|_| Refusal::InvalidPlan)?;
        let mut remaining = after_plan(limits, encoded.len(), group.adds().len())?;
        let mut hash = Sha256::new_with_prefix(b"rtdb/shard-procedure/v1\0");
        hash.update(encoded);
        let evaluator = specialize(&mut hash, &mut remaining)?;
        let digest = hash.finalize().into();
        self.0.entry(digest).or_insert_with(|| Arc::new(Plan { group, remaining, evaluator }));
        Ok(digest)
    }

    pub fn bind(&self, call: ExecProcedure) -> Result<Submit, Refusal> {
        let plan = self.0.get(&call.digest).ok_or(Refusal::UnknownProcedure)?;
        let amount = i64::from_be_bytes(call.canonical_args);
        let finite = matches!(&plan.evaluator, Evaluator::Transition(_));
        if !procedure_step::admits_amount(amount, finite) { return Err(Refusal::InvalidArgs); }
        let group = plan.group.scaled(amount, Invocation::Live {
            digest: call.digest, amount, plan: Arc::clone(plan),
        }).ok_or(Refusal::InvalidArgs)?;
        Ok(Submit {
            database_id: call.database_id, retry_key: call.retry_key, within: call.within,
            guards: vec![], ops: vec![], fence_lineage: None, blinding: None,
            alternative: Some(Alternative { condition: Condition::Adds(group), on_false: vec![] }),
        })
    }

    /// Install a fixed signed step on one bounded counter. The trusted installer
    /// supplies an opaque artifact identity and a decision at every predecessor
    /// in the inclusive bounds. Only the decision table reaches the writer.
    /// Every enabled step must remain in the domain, including at the endpoints.
    /// A failed callback publishes no plan.
    pub fn register_transition(
        &mut self, cell: BoundedAdd, limits: Limits, artifact: &[u8],
        enabled: impl FnMut(i64) -> Result<bool, Refusal>,
    ) -> Result<ProcedureDigest, Refusal> {
        let count = procedure_step::state_count(cell.min, cell.max, MAX_TRANSITION_STATES).ok_or(Refusal::InvalidPlan)?;
        if artifact.is_empty() { return Err(Refusal::InvalidPlan); }
        let length = u32::try_from(artifact.len()).map_err(|_| Refusal::Memory)?;
        let image = procedure_step::image_bytes(length, count).ok_or(Refusal::Memory)?;
        let step = Step { first: cell.min, last: cell.max, delta: cell.delta };
        self.install(vec![cell], limits, |hash, remaining| {
            remaining.fuel = procedure_step::fuel_after_lookup(remaining.fuel).ok_or(Refusal::Fuel)?;
            remaining.memory_bytes = procedure_step::memory_after_table(remaining.memory_bytes, image).ok_or(Refusal::Memory)?;
            let table = decisions(step, count, enabled)?;
            hash.update([2]);
            hash.update(length.to_be_bytes());
            hash.update(artifact);
            hash.update(&table);
            Ok(Evaluator::Transition(table.into_boxed_slice()))
        })
    }
}

/// The signed step of a finite transition and the inclusive bounds of its counter.
#[derive(Clone, Copy)]
struct Step { first: i64, last: i64, delta: i64 }

/// One byte for each state in order, asked of the installer.
fn decisions(step: Step, count: u32, mut enabled: impl FnMut(i64) -> Result<bool, Refusal>) -> Result<Vec<u8>, Refusal> {
    let mut table = Vec::with_capacity(count as usize);
    for state in step.first..=step.last {
        let accepted = enabled(state)?;
        if !procedure_step::may_decide(accepted, state, step.delta, step.first, step.last) { return Err(Refusal::InvalidPlan); }
        table.push(u8::from(accepted));
    }
    Ok(table)
}

/// The cells of a plan, all in the place of the first and each of them able to move.
fn admitted_group(cells: Vec<BoundedAdd>, limits: Limits) -> Result<BoundedAddGroup, Refusal> {
    match procedure_step::admission(cells.len(), limits.reads, limits.writes) {
        Admission::Admitted => {}
        Admission::Reads => return Err(Refusal::Reads),
        Admission::Writes => return Err(Refusal::Writes),
    }
    let first = cells.first().ok_or(Refusal::InvalidPlan)?;
    let sound = cells.iter().all(|c| procedure_step::is_cell(c.place == first.place, c.min, c.max, c.delta));
    if !procedure_step::is_bounded(cells.len()) || !sound { return Err(Refusal::InvalidPlan); }
    BoundedAddGroup::new(cells).ok_or(Refusal::InvalidPlan)
}

/// What a plan of so many `cells`, whose encoding has so many bytes, leaves to its evaluator.
fn after_plan(limits: Limits, encoded: usize, cells: usize) -> Result<Limits, Refusal> {
    let encoded = u32::try_from(encoded).map_err(|_| Refusal::Memory)?;
    Ok(Limits {
        reads: 0,
        writes: 0,
        fuel: procedure_step::fuel_after_plan(limits.fuel, cells).ok_or(Refusal::Fuel)?,
        memory_bytes: procedure_step::memory_after_plan(limits.memory_bytes, encoded, cells).ok_or(Refusal::Memory)?,
    })
}
