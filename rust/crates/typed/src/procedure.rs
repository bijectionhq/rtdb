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
pub(crate) struct Invocation {
    pub digest: ProcedureDigest,
    amount: i64,
    remaining: Limits,
    evaluator: Option<Arc<dyn ShardProcedure>>,
}

impl PartialEq for Invocation {
    fn eq(&self, other: &Self) -> bool { self.digest == other.digest && self.amount == other.amount }
}
impl Eq for Invocation {}

impl Invocation {
    pub fn accepts(&self, previous: &[i64]) -> bool {
        self.evaluator.as_ref().is_none_or(|vm| vm.accepts(previous, self.amount, self.remaining))
    }
}

struct Plan {
    cells: Vec<BoundedAdd>,
    remaining: Limits,
    evaluator: Option<Arc<dyn ShardProcedure>>,
}

#[derive(Default)]
pub struct Registry(BTreeMap<ProcedureDigest, Plan>);

impl Registry {
    /// Register before sharing the immutable registry with the shard's authenticated ingress.
    pub fn register(&mut self, cells: Vec<BoundedAdd>, limits: Limits, evaluator: Option<Arc<dyn ShardProcedure>>) -> Result<ProcedureDigest, Refusal> {
        let n = cells.len();
        if n > usize::from(limits.reads) { return Err(Refusal::Reads); }
        if n > usize::from(limits.writes) { return Err(Refusal::Writes); }
        let first = cells.first().ok_or(Refusal::InvalidPlan)?;
        if n > 256 || cells.iter().any(|c| c.place != first.place || c.min > c.max || c.delta == 0)
            || BoundedAddGroup::new(cells.clone()).is_none() {
            return Err(Refusal::InvalidPlan);
        }
        let encoded = serde_json::to_vec(&(&cells, limits)).map_err(|_| Refusal::InvalidPlan)?;
        let bytes = u32::try_from(encoded.len()).map_err(|_| Refusal::Memory)?;
        let remaining = Limits {
            reads: 0, writes: 0,
            fuel: limits.fuel.checked_sub(1 + 3 * n as u64).ok_or(Refusal::Fuel)?,
            memory_bytes: limits.memory_bytes.checked_sub(bytes).and_then(|b| b.checked_sub(8 + 8 * n as u32)).ok_or(Refusal::Memory)?,
        };
        let mut hash = Sha256::new_with_prefix(b"rtdb/shard-procedure/v1\0");
        hash.update(encoded);
        hash.update([u8::from(evaluator.is_some())]);
        if let Some(vm) = &evaluator { hash.update(vm.artifact()); }
        let digest = hash.finalize().into();
        self.0.entry(digest).or_insert(Plan { cells, remaining, evaluator });
        Ok(digest)
    }

    pub fn bind(&self, call: ExecProcedure) -> Result<Submit, Refusal> {
        let plan = self.0.get(&call.digest).ok_or(Refusal::UnknownProcedure)?;
        let amount = i64::from_be_bytes(call.canonical_args);
        if amount <= 0 { return Err(Refusal::InvalidArgs); }
        let mut cells = plan.cells.clone();
        for cell in &mut cells {
            cell.delta = cell.delta.checked_mul(amount).ok_or(Refusal::InvalidArgs)?;
        }
        let mut group = BoundedAddGroup::new(cells).ok_or(Refusal::InvalidPlan)?;
        group.procedure = Some(Invocation {
            digest: call.digest, amount, remaining: plan.remaining, evaluator: plan.evaluator.clone(),
        });
        Ok(Submit {
            database_id: call.database_id, retry_key: call.retry_key, within: call.within,
            guards: vec![], ops: vec![], fence_lineage: None,
            alternative: Some(Alternative { condition: Condition::Adds(group), on_false: vec![] }),
        })
    }
}

/// Installation format for an exhaustively specialized Tier-1 boolean export.
/// Header, IR digest, runtime digest, export length (big endian), UTF-8 export,
/// then one canonical boolean for each stock value starting at zero.
const HEADER: &[u8] = b"bijection/inventory/v1\0";

#[derive(Debug)]
struct InventoryGuard {
    image: Vec<u8>,
    start: usize,
}

impl ShardProcedure for InventoryGuard {
    fn artifact(&self) -> &[u8] { &self.image }

    fn accepts(&self, previous: &[i64], amount: i64, _: Limits) -> bool {
        let [stock] = previous else { return false };
        amount == 1 && usize::try_from(*stock).ok().and_then(|i| self.image[self.start..].get(i)) == Some(&1)
    }
}

impl Registry {
    /// Trusted deployment installs a verified export for a single inventory cell.
    pub fn register_inventory(&mut self, cell: BoundedAdd, limits: Limits, image: Vec<u8>) -> Result<ProcedureDigest, Refusal> {
        let prefix = HEADER.len() + 64;
        if !image.starts_with(HEADER) || image.len() < prefix + 2 || cell.delta != -1 || cell.min != 0 {
            return Err(Refusal::InvalidPlan);
        }
        let length = usize::from(u16::from_be_bytes([image[prefix], image[prefix + 1]]));
        let start = prefix + 2 + length;
        if length == 0 || start >= image.len() || std::str::from_utf8(&image[prefix+2..start]).is_err()
            || image.len() - start > 4096 || image[start..].iter().any(|b| *b > 1)
            || cell.max != (image.len() - start - 1) as i64 {
            return Err(Refusal::InvalidPlan);
        }
        let fuel = limits.fuel.checked_sub(1).ok_or(Refusal::Fuel)?;
        let memory_bytes = limits.memory_bytes.checked_sub(image.len() as u32).ok_or(Refusal::Memory)?;
        self.register(vec![cell], Limits { fuel, memory_bytes, ..limits }, Some(Arc::new(InventoryGuard { image, start })))
    }
}
