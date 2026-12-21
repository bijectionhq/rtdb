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
        self.install(cells, limits, evaluator.map_or(Evaluator::Bounds, Evaluator::Guest), &[])
    }

    fn install(&mut self, cells: Vec<BoundedAdd>, limits: Limits, evaluator: Evaluator, header: &[u8]) -> Result<ProcedureDigest, Refusal> {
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
        match &evaluator {
            Evaluator::Bounds => hash.update([0]),
            Evaluator::Guest(vm) => { hash.update([1]); hash.update(vm.artifact()); }
            Evaluator::Inventory(table) => { hash.update([2]); hash.update(header); hash.update(table); }
        }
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
            guards: vec![], ops: vec![], fence_lineage: None,
            alternative: Some(Alternative { condition: Condition::Adds(group), on_false: vec![] }),
        })
    }
}

/// Installation format for an exhaustively specialized Tier-1 boolean export.
/// Header, IR digest, runtime digest, export length (big endian), UTF-8 export,
/// then one canonical boolean for each stock value starting at zero.
const HEADER: &[u8] = b"bijection/inventory/v1\0";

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
            || !(2..=4096).contains(&(image.len() - start)) || image[start] != 0 || image[start..].iter().any(|b| *b > 1)
            || cell.max != (image.len() - start - 1) as i64 {
            return Err(Refusal::InvalidPlan);
        }
        let fuel = limits.fuel.checked_sub(1).ok_or(Refusal::Fuel)?;
        let memory_bytes = limits.memory_bytes.checked_sub(image.len() as u32).ok_or(Refusal::Memory)?;
        self.install(vec![cell], Limits { fuel, memory_bytes, ..limits },
            Evaluator::Inventory(image[start..].into()), &image[..start])
    }
}
