//! Passive, single-place counter procedures. Only the ordering judge can supply live inputs.
use std::{collections::BTreeMap, sync::Arc};
use rtdb_value::retry_identity::RetryIdentity;
use sha2::{Digest as _, Sha256};
use crate::submit::{Alternative, BoundedAdd, BoundedAddGroup, Condition, HistoryWindow, Submit};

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
                let index = usize::try_from(previous.checked_sub(first)?).ok()?;
                table.get(index).map(|&entry| entry == 1)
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
        let n = cells.len();
        if n > usize::from(limits.reads) { return Err(Refusal::Reads); }
        if n > usize::from(limits.writes) { return Err(Refusal::Writes); }
        let first = cells.first().ok_or(Refusal::InvalidPlan)?;
        if n > 256 || cells.iter().any(|c| c.place != first.place || c.min > c.max || c.delta == 0) {
            return Err(Refusal::InvalidPlan);
        }
        let group = BoundedAddGroup::new(cells).ok_or(Refusal::InvalidPlan)?;
        let encoded = serde_json::to_vec(&(group.adds(), limits)).map_err(|_| Refusal::InvalidPlan)?;
        let bytes = u32::try_from(encoded.len()).map_err(|_| Refusal::Memory)?;
        let mut remaining = Limits {
            reads: 0, writes: 0,
            fuel: limits.fuel.checked_sub(1 + 3 * n as u64).ok_or(Refusal::Fuel)?,
            memory_bytes: limits.memory_bytes.checked_sub(bytes).and_then(|b| b.checked_sub(8 + 8 * n as u32)).ok_or(Refusal::Memory)?,
        };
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
        if amount <= 0 || (matches!(&plan.evaluator, Evaluator::Transition(_)) && amount != 1) { return Err(Refusal::InvalidArgs); }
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
        mut enabled: impl FnMut(i64) -> Result<bool, Refusal>,
    ) -> Result<ProcedureDigest, Refusal> {
        let (first, last, delta) = (cell.min, cell.max, cell.delta);
        let count = u32::try_from(i128::from(last) - i128::from(first) + 1).map_err(|_| Refusal::InvalidPlan)?;
        if artifact.is_empty() || !(1..=MAX_TRANSITION_STATES).contains(&count) {
            return Err(Refusal::InvalidPlan);
        }
        let length = u32::try_from(artifact.len()).map_err(|_| Refusal::Memory)?;
        let image_bytes = length.checked_add(4 + count).ok_or(Refusal::Memory)?;
        self.install(vec![cell], limits, |hash, remaining| {
            remaining.fuel = remaining.fuel.checked_sub(1).ok_or(Refusal::Fuel)?;
            remaining.memory_bytes = remaining.memory_bytes.checked_sub(image_bytes).ok_or(Refusal::Memory)?;
            let domain = first..=last;
            let mut table = Vec::with_capacity(count as usize);
            for state in domain.clone() {
                let accepted = enabled(state)?;
                if accepted && !state.checked_add(delta).is_some_and(|next| domain.contains(&next)) {
                    return Err(Refusal::InvalidPlan);
                }
                table.push(u8::from(accepted));
            }
            hash.update([2]);
            hash.update(length.to_be_bytes());
            hash.update(artifact);
            hash.update(&table);
            Ok(Evaluator::Transition(table.into_boxed_slice()))
        })
    }
}
