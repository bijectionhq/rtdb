//! Passive, single-place counter procedures. Only the ordering judge can supply live inputs.
use std::{collections::BTreeMap, sync::Arc};
use rtdb_value::retry_identity::RetryIdentity;
use sha2::{Digest as _, Sha256};
use crate::submit::{Alternative, BoundedAdd, BoundedAddGroup, Condition, HistoryWindow, Submit};

pub type ProcedureDigest = [u8; 32];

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
    Inventory(Box<[u8]>),
}

#[derive(Debug)]
pub(crate) struct Plan {
    group: BoundedAddGroup,
    remaining: Limits,
    evaluator: Evaluator,
}

impl Plan {
    pub fn inventory(&self) -> Option<&[u8]> {
        match &self.evaluator {
            Evaluator::Inventory(table) => Some(table),
            Evaluator::Bounds | Evaluator::Guest(_) => None,
        }
    }

    pub fn guest(&self) -> Option<(&dyn ShardProcedure, Limits)> {
        match &self.evaluator {
            Evaluator::Guest(vm) => Some((vm.as_ref(), self.remaining)),
            Evaluator::Bounds | Evaluator::Inventory(_) => None,
        }
    }
}

#[derive(Default)]
pub struct Registry(BTreeMap<ProcedureDigest, Arc<Plan>>);

impl Registry {
    /// Register before sharing the immutable registry with the shard's authenticated ingress.
    pub fn register(&mut self, cells: Vec<BoundedAdd>, limits: Limits, evaluator: Option<Arc<dyn ShardProcedure>>) -> Result<ProcedureDigest, Refusal> {
        self.install(cells, limits, |hash| match evaluator {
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
        specialize: impl FnOnce(&mut Sha256) -> Result<Evaluator, Refusal>,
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
        let remaining = Limits {
            reads: 0, writes: 0,
            fuel: limits.fuel.checked_sub(1 + 3 * n as u64).ok_or(Refusal::Fuel)?,
            memory_bytes: limits.memory_bytes.checked_sub(bytes).and_then(|b| b.checked_sub(8 + 8 * n as u32)).ok_or(Refusal::Memory)?,
        };
        let mut hash = Sha256::new_with_prefix(b"rtdb/shard-procedure/v1\0");
        hash.update(encoded);
        let evaluator = specialize(&mut hash)?;
        let digest = hash.finalize().into();
        self.0.entry(digest).or_insert_with(|| Arc::new(Plan { group, remaining, evaluator }));
        Ok(digest)
    }

    pub fn bind(&self, call: ExecProcedure) -> Result<Submit, Refusal> {
        let plan = self.0.get(&call.digest).ok_or(Refusal::UnknownProcedure)?;
        let amount = i64::from_be_bytes(call.canonical_args);
        if amount <= 0 || (plan.inventory().is_some() && amount != 1) { return Err(Refusal::InvalidArgs); }
        let group = plan.group.scaled(amount, Invocation::Live {
            digest: call.digest, amount, plan: Arc::clone(plan),
        }).ok_or(Refusal::InvalidArgs)?;
        Ok(Submit {
            database_id: call.database_id, retry_key: call.retry_key, within: call.within,
            guards: vec![], ops: vec![], fence_lineage: None, blinding: None,
            alternative: Some(Alternative { condition: Condition::Adds(group), on_false: vec![] }),
        })
    }
}

/// Digest framing for the specialized Tier-1 boolean export.
const HEADER: &[u8] = b"bijection/inventory/v1\0";

impl Registry {
    /// The trusted installer authenticates the target and supplies the admitted
    /// export's answer at each stock. An unavailable answer must return an error.
    pub fn register_inventory(
        &mut self, cell: BoundedAdd, limits: Limits, ir: ProcedureDigest, runtime: ProcedureDigest,
        export: &str, mut evaluate: impl FnMut(i64) -> Result<bool, Refusal>,
    ) -> Result<ProcedureDigest, Refusal> {
        let length = u16::try_from(export.len()).map_err(|_| Refusal::InvalidPlan)?;
        if length == 0 || cell.delta != -1 || cell.min != 0 || !(1..=4095).contains(&cell.max) {
            return Err(Refusal::InvalidPlan);
        }
        let capacity = cell.max;
        let image_bytes = HEADER.len() as u32 + 64 + 2 + u32::from(length) + capacity as u32 + 1;
        let fuel = limits.fuel.checked_sub(1).ok_or(Refusal::Fuel)?;
        let memory_bytes = limits.memory_bytes.checked_sub(image_bytes).ok_or(Refusal::Memory)?;
        self.install(vec![cell], Limits { fuel, memory_bytes, ..limits }, |hash| {
            let mut table = Vec::with_capacity(capacity as usize + 1);
            for stock in 0..=capacity {
                let accepted = evaluate(stock)?;
                if stock == 0 && accepted { return Err(Refusal::InvalidPlan); }
                table.push(u8::from(accepted));
            }
            hash.update([2]);
            hash.update(HEADER);
            hash.update(ir);
            hash.update(runtime);
            hash.update(length.to_be_bytes());
            hash.update(export.as_bytes());
            hash.update(&table);
            Ok(Evaluator::Inventory(table.into_boxed_slice()))
        })
    }
}
