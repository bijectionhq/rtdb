//! Concrete passive `SessionHost` holding node-wide collaborators (Pass N §3.1, I09-22, I09-28).
//!
//! Replaces the single-implementation host traits and literal `"xtdb"` system-database assumptions.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::{Monotonic, WallClock};
use rtdb_observe::ExecutionObserver;

use crate::node_runtime::Node;
use crate::portable::SessionStateKeyring;
use crate::shared_plans::SharedPlans;

/// Passive, shared, read-only container of node-wide collaborators needed to construct a [`crate::session::Session`].
#[derive(Clone)]
pub struct SessionHost {
    node: Node,
    keyring: Arc<SessionStateKeyring>,
    system_database: Arc<str>,
}

impl SessionHost {
    pub fn new(
        node: Node,
        keyring: Arc<SessionStateKeyring>,
        system_database: impl Into<Arc<str>>,
    ) -> Self {
        Self {
            node,
            keyring,
            system_database: system_database.into(),
        }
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

    pub fn system_database(&self) -> &str {
        &self.system_database
    }
}
