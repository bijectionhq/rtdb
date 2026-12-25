//! A due queue and fired index share the cell's directory and its register provider.

use std::sync::Arc;

use rtdb_blob::RegisterSpace;
use rtdb_keys::database_secret::DatabaseSecrets;
use rtdb_row_deadlines::DeadlineStore;

use crate::asked_dues::PoolDues;
use crate::due_queue::{DueBucketMaps, DueRegisters};
use crate::due_runner::LocalTimerNotices;
use crate::fired_dues::FiredDues;
use crate::stray_keys::StrayKeys;
use rtdb_cell_records::records::ControlRecords;
use rtdb_cell_records::registers::Registers;

/// Process-local timer state, shared across every clone that arms or runs these timers.
#[derive(Clone)]
pub struct DueStore {
    directory: Registers,
    deadlines: DeadlineStore,
    entropy: Arc<dyn logkeeper_contract::effects::Entropy>,
    timer_maps: Arc<DueBucketMaps>,
    timer_notices: Arc<LocalTimerNotices>,
    strays: Arc<StrayKeys>,
    peers: Option<Arc<dyn PoolDues>>,
}

impl DueStore {
    /// A store for tests: its deadline indexes are sealed by the secrets of memory media.
    pub fn new(space: RegisterSpace) -> Self { Self::memory_over(Registers::new(space)) }

    pub fn in_memory() -> Self { Self::memory_over(Registers::in_memory()) }

    fn memory_over(directory: Registers) -> Self {
        Self::on(directory, rtdb_effects::system::entropy(), Some(Arc::new(DatabaseSecrets::memory())))
    }

    /// `secrets` seal the deadline indexes. A process that opens no database holds none.
    pub fn on(
        directory: Registers, entropy: Arc<dyn logkeeper_contract::effects::Entropy>, secrets: Option<Arc<DatabaseSecrets>>,
    ) -> Self {
        let deadlines = DeadlineStore::new(directory.shared().objects().clone(), secrets);
        Self { directory, deadlines, entropy, timer_maps: Arc::default(), timer_notices: Arc::default(), strays: Arc::default(), peers: None }
    }

    /// A node's store: it writes its own pool's queue and asks the others through `peers`.
    pub fn with_peers(self, peers: Arc<dyn PoolDues>) -> Self { Self { peers: Some(peers), ..self } }

    pub(crate) fn peers(&self) -> Option<&dyn PoolDues> { self.peers.as_deref() }

    pub fn directory(&self) -> &Registers { &self.directory }

    /// The deadline indexes of the cell's databases.
    pub fn deadlines(&self) -> &DeadlineStore { &self.deadlines }

    pub fn control_records(&self) -> ControlRecords { self.directory.control_records() }

    pub fn timers(&self) -> DueRegisters<'_> {
        DueRegisters {
            entropy: self.entropy.as_ref(), store: self.directory.shared().objects(), maps: &self.timer_maps,
            notices: &self.timer_notices, strays: &self.strays,
        }
    }

    /// The pool's index of fired, unclaimed row deadlines.
    pub fn fired_dues(&self) -> FiredDues<'_> { FiredDues { store: self.directory.shared().objects(), strays: &self.strays } }

    pub(crate) fn timer_notices(&self) -> &LocalTimerNotices { &self.timer_notices }
}
