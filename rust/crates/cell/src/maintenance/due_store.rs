//! The pool's maintenance queue uses the cell directory and its register provider.

use std::sync::Arc;

#[cfg(any(test, feature = "test-support"))]
use rtdb_blob::RegisterSpace;

use crate::maintenance::asked_dues::PoolDues;
use crate::maintenance::due_queue::{DueBucketMaps, DueRegisters};
use crate::maintenance::due_runner::LocalTimerNotices;
use rtdb_cell_registers::records::ControlRecords;
use rtdb_cell_registers::registers::Registers;

/// Process-local timer state, shared across every clone that arms or runs these timers.
#[derive(Clone)]
pub struct DueStore {
    directory: Registers,
    entropy: Arc<dyn bijection_effects::Entropy>,
    timer_maps: Arc<DueBucketMaps>,
    timer_notices: Arc<LocalTimerNotices>,
    peers: Option<Arc<dyn PoolDues>>,
}

#[cfg(any(test, feature = "test-support"))]
impl DueStore {
    pub fn new(space: RegisterSpace) -> Self { Self::memory_over(Registers::new(space)) }

    pub fn in_memory() -> Self { Self::memory_over(Registers::in_memory()) }

    fn memory_over(directory: Registers) -> Self {
        Self::on(directory, rtdb_effects::system::entropy())
    }
}

impl DueStore {
    pub fn on(
        directory: Registers, entropy: Arc<dyn bijection_effects::Entropy>,
    ) -> Self {
        Self { directory, entropy, timer_maps: Arc::default(), timer_notices: Arc::default(), peers: None }
    }

    /// A node's store: it writes its own pool's queue and asks the others through `peers`.
    pub fn with_peers(self, peers: Arc<dyn PoolDues>) -> Self { Self { peers: Some(peers), ..self } }

    pub(crate) fn peers(&self) -> Option<&dyn PoolDues> { self.peers.as_deref() }

    pub fn directory(&self) -> &Registers { &self.directory }


    pub fn control_records(&self) -> ControlRecords { self.directory.control_records() }

    pub fn timers(&self) -> DueRegisters<'_> {
        DueRegisters {
            entropy: self.entropy.as_ref(), store: self.directory.shared(), maps: &self.timer_maps,
            notices: &self.timer_notices,
        }
    }


    pub(crate) fn timer_notices(&self) -> &LocalTimerNotices { &self.timer_notices }
}
