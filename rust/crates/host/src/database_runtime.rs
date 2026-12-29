//! Installs the hosted database's base runtime and authenticated facts.

use std::sync::Arc;

use rtdb_cell::maintenance::due_store::DueStore;
use rtdb_fold_persisted::HeadExtension;
use {rtdb_history::admission::SchemaInventory, rtdb_frame_evidence::frame_facts::FrameFacts};
use rtdb_domain::{storage_domain::StorageDomain, write_fence::CellWriteFence};
use rtdb_store::register::{Cell, NodeId, Pool};
use rtdb_keys::keyrings::KeyLeaseTime;
use rtdb_value::error::Result;
use rtdb_writer::{OpenerInterpreters, PoolPorts};

pub struct Installation;

pub fn install() -> Installation {
    Installation
}

impl Installation {

    pub fn frame_facts(&self) -> &'static dyn FrameFacts {
        self.interpreters().frames
    }

    pub(crate) fn head_codec(&self) -> &'static dyn HeadExtension {
        self.interpreters().head
    }

    pub(crate) fn schemas(&self) -> Result<SchemaInventory> {
        self.head_codec().inventory()
    }

    pub fn pool_ports(
        &self, registers: &DueStore, cell: &Cell, pool: &Pool, node: &NodeId, domain: &StorageDomain,
        lease: Arc<dyn KeyLeaseTime>, write_fence: Option<Arc<dyn CellWriteFence>>,
    ) -> PoolPorts {
        let due_reporter = rtdb_cell::maintenance::due_runner::CellDueReporter::new(registers.clone(), cell.clone(), pool.clone(), node.as_str());
        rtdb_cell::databases::pool_ports(registers.directory(), due_reporter, domain, lease, write_fence)
    }

    pub fn interpreters(&self) -> OpenerInterpreters {
        OpenerInterpreters::aligned()
    }
}
