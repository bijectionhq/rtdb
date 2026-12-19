//! Concrete passive `SessionHost` holding node-wide collaborators (Pass N §3.1, I09-22, I09-28).
//!
//! Replaces the single-implementation host traits and literal `"xtdb"` system-database assumptions.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_observe::ExecutionObserver;

use crate::node_runtime::Node;
use crate::portable::SessionStateKeyring;
use crate::shared_plans::SharedPlans;

/// Passive, shared, read-only container of node-wide collaborators needed to construct a [`crate::session::Session`].
/// Host assembly builds one per node; its frontends seal portable session state under its keyring.
#[derive(Clone)]
pub struct SessionHost {
    node: Node,
    keyring: Arc<SessionStateKeyring>,
}

impl SessionHost {
    pub fn new(node: Node, keyring: Arc<SessionStateKeyring>) -> Self {
        Self { node: node.with_session_keyring(Arc::clone(&keyring)), keyring }
    }

    pub fn node(&self) -> &Node {
        &self.node
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        self.node.memory()
    }

    pub fn wall(&self) -> &Arc<dyn WallClock> {
        self.node.clock()
    }

    pub fn monotonic(&self) -> Arc<dyn Monotonic> {
        self.node.monotonic()
    }

    pub fn keyring(&self) -> &Arc<SessionStateKeyring> {
        &self.keyring
    }

    pub fn shared_plans(&self) -> &Arc<SharedPlans> {
        self.node.shared_plans()
    }

    pub fn execution_observer(&self) -> Option<Arc<dyn ExecutionObserver>> {
        self.node.execution_observer()
    }

    /// The database holding the node's roles and users.
    pub fn system_database(&self) -> &str {
        self.node.system_database()
    }
}
