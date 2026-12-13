//! Installs the hosted database runtime and its extensions.

use std::sync::Arc;

use rtdb_adapter_api::evidence::certificate::{ClientState, CutVerifier};
use rtdb_adapter_server::cell::heads::route::NodeHeads;
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::agent::Agent;
use rtdb_cell::control::AdminExtension;
use rtdb_cell::due_runner::DueExtension;
use rtdb_cell::head_access::IdleBeacon;
use rtdb_cell::lifecycle::extension::LifecycleExtension;
use rtdb_cell::membership::Membership;
use rtdb_cell::peer::ExtensionProtocol;
use rtdb_cell::pool_reads::{FollowerHome, OwnerFeedHome};
use rtdb_cell::registers::Registers;
use rtdb_cell::shard_node::forwarded::SeatedRequests;
use rtdb_effects::Effects;
use rtdb_history::admission::SchemaInventory;
use rtdb_history::frame_facts::{AlignedFacts, FrameFacts};
use rtdb_format::log_record::{AlignedRecordFacts, RecordFacts};
use rtdb_fold_persisted::{BaseHead, HeadExtension};
use rtdb_identity::NodeIdentity;
use rtdb_keys::StorageDomain;
use rtdb_log::PoolLog;
use rtdb_net::Network;
use rtdb_session::node_runtime::Node;
use rtdb_store::register::{NodeId, Pool, RegisterFamily};
use rtdb_unit_store::{cache::BufferPool, keyrings::LeaseClock};
use rtdb_value::error::Result;
use rtdb_writer::{DatabaseOpener, PoolPorts, plane::{NoPlane, Plane}, runtime::DatabaseRuntimes};

use crate::driver::HostDriver;

mod operator;
pub use operator::{OperatorCommand, OperatorFlags};

#[cfg(feature = "shard")]
mod placed;

/// How the database runtime serves its owned streams.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Options {
    #[default]
    Local,
    #[cfg(feature = "shard")]
    Remote,
}

/// A passive installation shared by the process's writer and follower opens.
pub struct Installation {
    heads: Option<&'static dyn HeadExtension>,
    extension: Option<Box<dyn Extension>>,
}

pub fn install() -> Installation {
    let extension: Option<Box<dyn Extension>> = {
        #[cfg(feature = "shard")]
        { Some(Box::new(placed::Extension)) }
        #[cfg(not(feature = "shard"))]
        { None }
    };
    let heads = Some(extension.as_ref().map_or(&BaseHead as &dyn HeadExtension, |extension| extension.heads()));
    Installation { heads, extension }
}

#[derive(Clone, Copy)]
pub(crate) struct PoolRuntime<'a> {
    pub network: &'a Arc<dyn Network>,
    pub identity: &'a NodeIdentity,
    pub registers: &'a Registers,
    pub log: &'a PoolLog,
    pub pool: &'a Pool,
    pub effects: &'a Effects,
}

trait Extension: Send + Sync {
    fn heads(&self) -> &'static dyn HeadExtension;
    fn cut_verifier(&self) -> &'static dyn CutVerifier;
    fn frame_facts(&self) -> &'static dyn FrameFacts;
    fn runtime_factory(&self) -> Arc<dyn rtdb_writer::runtime::RuntimeFactory>;
    fn record_facts(&self) -> &'static dyn RecordFacts;
    fn operator_commands(&self) -> &'static [OperatorCommand];
    fn admin(&self) -> &'static dyn AdminExtension;
    fn due_handler(&self) -> &'static dyn DueExtension;
    fn register_families(&self) -> &'static [RegisterFamily];
    fn node_list_grants(&self) -> &'static [NodeListGrant];
    fn plane(&self, node: Option<&NodeId>) -> Arc<dyn Plane>;
    fn connect_node(&self, pool: PoolRuntime<'_>, options: Options) -> Result<Box<dyn NodeExtension>>;
    fn connect_follower(&self, pool: PoolRuntime<'_>) -> Result<FollowerInstall>;
}

pub(crate) struct FollowerInstall {
    pub home: Arc<dyn FollowerHome>,
    pub runtimes: DatabaseRuntimes,
}

/// A list-only register-space grant supplied by the runtime.
pub struct NodeListGrant {
    pub sid: &'static str,
    pub root_prefix: &'static str,
}

impl Installation {
    pub fn due_handler(&self) -> Option<&'static dyn DueExtension> {
        self.extension.as_ref().map(|extension| extension.due_handler())
    }

    pub fn register_families(&self) -> &'static [RegisterFamily] {
        self.extension.as_ref().map_or(&[], |extension| extension.register_families())
    }

    pub fn node_list_grants(&self) -> &'static [NodeListGrant] {
        self.extension.as_ref().map_or(&[], |extension| extension.node_list_grants())
    }


    pub fn operator_commands(&self) -> &'static [OperatorCommand] {
        self.extension.as_ref().map_or(&[], |extension| extension.operator_commands())
    }

    pub(crate) fn admin(&self) -> Option<&'static dyn AdminExtension> {
        self.extension.as_ref().map(|extension| extension.admin())
    }

    pub fn lifecycle_extension(&self) -> Option<&'static dyn LifecycleExtension> {
        self.admin().map(|extension| extension as &'static dyn LifecycleExtension)
    }

    /// The placed cut verifier this installation composes, or none: the wire client, the adapter heads and the adapter
    /// lifecycle receive it here and refuse a placed opening typed without one.
    pub fn cut_verifier(&self) -> Option<&'static dyn CutVerifier> {
        self.extension.as_ref().map(|extension| extension.cut_verifier())
    }

    pub fn frame_facts(&self) -> &'static dyn FrameFacts {
        self.extension.as_ref().map_or(&AlignedFacts, |extension| extension.frame_facts())
    }

    pub fn evidence_client(&self) -> ClientState {
        ClientState::installed(self.cut_verifier(), Default::default())
    }

    pub(crate) fn head_codec(&self) -> &'static dyn HeadExtension {
        self.heads.unwrap_or(&BaseHead)
    }

    pub(crate) fn schemas(&self) -> Result<SchemaInventory> {
        self.head_codec().inventory()
    }

    pub fn pool_ports(
        &self, registers: &Registers, pool: &Pool, node: &NodeId, domain: &StorageDomain,
        lease: Arc<dyn LeaseClock>,
    ) -> PoolPorts {
        self.writer_ports(rtdb_cell::databases::pool_ports(registers, pool, node, domain, lease), Some(node))
    }

    pub fn writer_ports(&self, mut ports: PoolPorts, node: Option<&NodeId>) -> PoolPorts {
        let plane = match &self.extension {
            Some(extension) => extension.plane(node),
            None => Arc::new(NoPlane),
        };
        ports.plane = Some(plane);
        ports.head_extension = self.heads;
        ports.database_runtimes = self.extension.as_ref().map_or_else(Default::default, |extension| {
            rtdb_writer::runtime::DatabaseRuntimes::with_placed(extension.runtime_factory())
        });
        ports.frame_facts = Some(self.frame_facts());
        ports.record_facts = Some(self.extension.as_ref().map_or(&AlignedRecordFacts, |extension| extension.record_facts()));
        ports
    }

    pub(crate) fn connect_node(&self, pool: PoolRuntime<'_>, options: Options) -> Result<Option<Box<dyn NodeExtension>>> {
        match &self.extension {
            Some(extension) => extension.connect_node(pool, options).map(Some),
            None => Ok(None),
        }
    }

    pub(crate) fn connect_follower(&self, pool: PoolRuntime<'_>) -> Result<Option<FollowerInstall>> {
        self.extension.as_ref().map(|extension| extension.connect_follower(pool)).transpose()
    }
}

pub(crate) trait NodeExtension: Send + Sync {
    fn owner_feed_home(&self) -> Option<OwnerFeedHome>;
    fn idle_beacon(&self) -> Arc<dyn IdleBeacon>;
    fn prepare_listener(&mut self);
    fn attach_opener(
        &mut self, opener: DatabaseOpener, node: &NodeId, pool: PoolRuntime<'_>, membership: &Arc<Membership>,
    ) -> DatabaseOpener;
    fn attach_readers(&mut self, heads: &NodeHeads, opener: &DatabaseOpener, pool: PoolRuntime<'_>);
    fn remote_seats(&self) -> bool;
    fn attach_router(
        &self, runtime: Node, heads: &NodeHeads, pool: PoolRuntime<'_>, membership: &Arc<Membership>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Node>;
    fn attach_agent(&self, agent: &Agent);
    fn launch(
        self: Box<Self>, driver: &mut HostDriver, pool: PoolRuntime<'_>, agent: &Arc<Agent>, buffers: Arc<BufferPool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<PeerServices>;
}

#[derive(Default)]
pub(crate) struct PeerServices {
    pub protocols: Vec<Arc<dyn ExtensionProtocol>>,
    pub requests: Option<Arc<SeatedRequests>>,
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_opt_in_installs_the_extension() {
        let runtime = install();
        assert_eq!(runtime.extension.is_some(), cfg!(feature = "shard"));
        assert!(runtime.writer_ports(PoolPorts::default(), None).plane.is_some());
        assert_eq!(runtime.admin().is_some(), cfg!(feature = "shard"));
        assert_eq!(runtime.due_handler().is_some(), cfg!(feature = "shard"));
        assert_eq!(runtime.operator_commands().is_empty(), !cfg!(feature = "shard"));
        assert_eq!(runtime.register_families().is_empty(), !cfg!(feature = "shard"));
        assert_eq!(runtime.node_list_grants().is_empty(), !cfg!(feature = "shard"));
    }
}
