//! A due queue and fired index share the cell's directory and its register provider.

use std::sync::Arc;

use rtdb_blob::RegisterSpace;

use crate::asked_dues::PoolDues;
use crate::due_queue::{DueBucketMaps, DueRegisters};
use crate::due_runner::LocalTimerNotices;
use crate::fired_dues::FiredDues;
use rtdb_cell_records::records::ControlRecords;
use rtdb_cell_records::registers::Registers;

/// Process-local timer state, shared across every clone that arms or runs these timers.
#[derive(Clone)]
pub struct DueStore {
    directory: Registers,
    entropy: Arc<dyn logkeeper_contract::effects::Entropy>,
    timer_maps: Arc<DueBucketMaps>,
    timer_notices: Arc<LocalTimerNotices>,
    peers: Option<Arc<dyn PoolDues>>,
}

impl DueStore {
    pub fn new(space: RegisterSpace) -> Self { Self::on(Registers::new(space), rtdb_effects::system::entropy()) }

    pub fn in_memory() -> Self { Self::on(Registers::in_memory(), rtdb_effects::system::entropy()) }

    pub fn on(directory: Registers, entropy: Arc<dyn logkeeper_contract::effects::Entropy>) -> Self {
        Self { directory, entropy, timer_maps: Arc::default(), timer_notices: Arc::default(), peers: None }
    }

    /// A node's store: it writes its own pool's queue and asks the others through `peers`.
    pub fn with_peers(self, peers: Arc<dyn PoolDues>) -> Self { Self { peers: Some(peers), ..self } }

    pub(crate) fn peers(&self) -> Option<&dyn PoolDues> { self.peers.as_deref() }

    pub fn directory(&self) -> &Registers { &self.directory }

    pub fn control_records(&self) -> ControlRecords { self.directory.control_records() }

    pub fn timers(&self) -> DueRegisters<'_> {
        DueRegisters { entropy: self.entropy.as_ref(), store: self.directory.shared().objects(), maps: &self.timer_maps, notices: &self.timer_notices }
    }

    /// The pool's index of fired, unclaimed row deadlines.
    pub fn fired_dues(&self) -> FiredDues<'_> { FiredDues { store: self.directory.shared().objects() } }

    pub(crate) fn timer_notices(&self) -> &LocalTimerNotices { &self.timer_notices }
}
