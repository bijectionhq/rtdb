//! Consume the admitted read at the peer boundary before running the lifecycle act.

use std::sync::Arc;
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_registers::records::LifecycleOutcome;
use rtdb_value::error::Result;

use crate::lifecycle::acts::{LifecycleActs, TerminalSeal};
use super::lifecycle_read::HostLifecycleRead;

impl LifecycleActs {
    pub(super) async fn seal_peer_terminal(
        self: &Arc<Self>, read: HostLifecycleRead<TerminalSeal>, right: &DispatchBudget,
    ) -> Result<LifecycleOutcome> {
        self.seal_terminal_for_caller(read.into_request(), Some(right)).await
    }
}
