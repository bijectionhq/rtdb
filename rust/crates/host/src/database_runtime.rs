//! Installs the hosted database's base runtime and authenticated facts.

use std::sync::Arc;

use rtdb_adapter_api::evidence::certificate::{ClientState, CutVerifier};
use rtdb_cell::registers::Registers;
use rtdb_fold_persisted::{BaseHead, HeadExtension};
use rtdb_format::log_record::AlignedRecordFacts;
use rtdb_history::{admission::SchemaInventory, frame_facts::{AlignedFacts, FrameFacts}};
use rtdb_keys::StorageDomain;
use rtdb_store::register::{NodeId, Pool};
use rtdb_unit_store::keyrings::LeaseClock;
use rtdb_value::error::Result;
use rtdb_writer::{PoolPorts, runtime::DatabaseRuntimes};

pub struct Installation;

pub fn install() -> Installation {
    Installation
}

impl Installation {
    pub fn cut_verifier(&self) -> Option<&'static dyn CutVerifier> {
        None
    }

    pub fn frame_facts(&self) -> &'static dyn FrameFacts {
        &AlignedFacts
    }

    pub fn evidence_client(&self) -> ClientState {
        ClientState::installed(self.cut_verifier(), Default::default())
    }

    pub(crate) fn head_codec(&self) -> &'static dyn HeadExtension {
        &BaseHead
    }

    pub(crate) fn schemas(&self) -> Result<SchemaInventory> {
        self.head_codec().inventory()
    }

    pub fn pool_ports(
        &self, registers: &Registers, pool: &Pool, node: &NodeId, domain: &StorageDomain,
        lease: Arc<dyn LeaseClock>,
    ) -> PoolPorts {
        self.writer_ports(rtdb_cell::databases::pool_ports(registers, pool, node, domain, lease))
    }

    pub fn writer_ports(&self, mut ports: PoolPorts) -> PoolPorts {
        ports.head_extension = Some(self.head_codec());
        ports.database_runtimes = DatabaseRuntimes::default();
        ports.frame_facts = Some(self.frame_facts());
        ports.record_facts = Some(&AlignedRecordFacts);
        ports
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_installs_only_the_base_interpreters() {
        let runtime = install();
        let ports = runtime.writer_ports(PoolPorts::default());
        assert!(ports.head_extension.is_some());
        assert!(ports.frame_facts.is_some());
        assert!(ports.record_facts.is_some());
        assert!(runtime.cut_verifier().is_none());
    }
}
