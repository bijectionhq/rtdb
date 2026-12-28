//! An in-memory three-region witness table for tests: one linearizable item map, regional replicas that refuse
//! service once their region is lost or isolated from both others, and scripted cross-region write faults.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
    sync::Arc,
};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_value::error::{Anomaly, Result};

use super::{Put, Stored, WitnessRegisters};
use rtdb_domain::witness_key::WitnessKey;
use rtdb_keys::errors::KEY_HOME;

/// A scripted outcome for the next put a region sends.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteFault {
    /// The put applies, then its reply is lost.
    AppliedReplyLost,
    /// The put loses to a concurrent write from another region and does not apply.
    ReplicatedWriteConflict,
}

struct Table {
    items: BTreeMap<WitnessKey, Stored>,
    lost: BTreeSet<String>,
    faults: BTreeMap<String, VecDeque<WriteFault>>,
}

/// The table's three regions and their shared committed items.
pub struct MemoryWitnessTable {
    regions: [String; 3],
    table: Mutex<Table>,
}

impl MemoryWitnessTable {
    pub fn new(regions: [&str; 3]) -> Arc<Self> {
        Arc::new(Self {
            regions: regions.map(str::to_owned),
            table: Mutex::new(Table { items: BTreeMap::new(), lost: BTreeSet::new(), faults: BTreeMap::new() }),
        })
    }

    /// The replica a process in `region` reads and writes.
    pub fn replica(self: &Arc<Self>, region: &str) -> Arc<MemoryReplica> {
        assert!(self.regions.iter().any(|known| known == region), "unknown witness region");
        Arc::new(MemoryReplica { table: Arc::clone(self), region: region.to_owned() })
    }

    /// Lose `region`: its replica stops serving, and the other two keep a quorum.
    pub fn lose(&self, region: &str) {
        self.table.lock().lost.insert(region.to_owned());
    }

    pub fn fault_next_put(&self, region: &str, fault: WriteFault) {
        self.table.lock().faults.entry(region.to_owned()).or_default().push_back(fault);
    }

    fn serving(&self, table: &Table, region: &str) -> Result<()> {
        let alive = self.regions.iter().filter(|known| !table.lost.contains(*known)).count();
        if table.lost.contains(region) || alive < 2 {
            return Err(Anomaly::from_code(KEY_HOME, "The witness replica cannot reach a quorum"));
        }
        Ok(())
    }
}

/// One region's replica of the table.
pub struct MemoryReplica {
    table: Arc<MemoryWitnessTable>,
    region: String,
}

#[async_trait]
impl WitnessRegisters for MemoryReplica {
    async fn get(&self, key: &WitnessKey) -> Result<Option<Stored>> {
        let table = self.table.table.lock();
        self.table.serving(&table, &self.region)?;
        Ok(table.items.get(key).cloned())
    }

    async fn put(&self, key: &WitnessKey, expected: Option<NonZeroU64>, value: &[u8]) -> Result<Put> {
        let mut table = self.table.table.lock();
        self.table.serving(&table, &self.region)?;
        let fault = table.faults.get_mut(&self.region).and_then(VecDeque::pop_front);
        if fault == Some(WriteFault::ReplicatedWriteConflict) {
            return Err(Anomaly::from_code(KEY_HOME, "Replicated write conflict"));
        }
        let current = table.items.get(key).map(|stored| stored.version);
        if current != expected {
            return Ok(Put::Refused);
        }
        let version = expected.map_or(Some(NonZeroU64::MIN), |version| version.checked_add(1))
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "Witness version exhausted"))?;
        table.items.insert(key.clone(), Stored { version, value: value.to_vec() });
        match fault {
            Some(WriteFault::AppliedReplyLost) => Err(Anomaly::from_code(KEY_HOME, "The witness reply was lost")),
            _ => Ok(Put::Applied),
        }
    }
}
