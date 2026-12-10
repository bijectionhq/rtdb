//! Cell routing, names, membership and timer queues over the byte store.
//!
//! All control-plane register families are declared once in [`crate::records::ControlFamily`]
//! using [`rtdb_store::register::RegisterFamily`], emitting
//! `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no format-version segment and
//! no duplicated key table or Terraform family list (Pass C §3.6, T45–T47).
//!
//! Who writes a database is decided by `head/<pool>/<db>` alone, through Logkeeper's seal
//! (`logkeeper_contract::Heads::seal`); nothing here does. Every record carries a format number
//! inside its envelope; a reader refuses a format it does not know.

use std::sync::Arc;

use rtdb_blob::RegisterSpace;
use rtdb_store::directory::Registers as SharedRegisters;
use sha2::{Digest, Sha256};

/// The ring position of any key: the first eight bytes of its SHA-256, as sixteen hex digits. Members sit at the
/// position of their rank id, a database at the position of its id, a timer prefix at its own.
pub fn ring_position(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    digest[..8].iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The cell's typed register ports over its register objects.
#[derive(Clone)]
pub struct Registers {
    shared: SharedRegisters,
    timer_maps: Arc<crate::due_queue::ShardMaps>,
    timer_notices: Arc<crate::due_runner::LocalTimerNotices>,
}

impl Registers {
    pub fn new(space: RegisterSpace) -> Self { Self::on(SharedRegisters::new(space)) }

    /// The registers of a fresh in-memory provider leaf.
    pub fn in_memory() -> Self { Self::on(SharedRegisters::in_memory()) }

    fn on(shared: SharedRegisters) -> Self {
        Self { shared, timer_maps: Arc::default(), timer_notices: Arc::default() }
    }

    pub fn shared(&self) -> &SharedRegisters { &self.shared }

    pub fn control_records(&self) -> crate::records::ControlRecords {
        crate::records::ControlRecords::on(self.shared.objects().clone())
    }

    pub fn timers(&self) -> crate::due_queue::DueRegisters<'_> {
        crate::due_queue::DueRegisters { store: self.shared.objects(), maps: &self.timer_maps, notices: &self.timer_notices }
    }

    /// The pool's index of fired, unclaimed row deadlines.
    pub fn fired_dues(&self) -> crate::fired_dues::FiredDues<'_> {
        crate::fired_dues::FiredDues { store: self.shared.objects() }
    }

    /// The pool's reverse index from a shard's own database to its home.
    pub fn shard_homes(&self) -> crate::shard_homes::ShardHomes<'_> {
        crate::shard_homes::ShardHomes { store: self.shared.objects() }
    }

    pub(crate) fn timer_notices(&self) -> &crate::due_runner::LocalTimerNotices { &self.timer_notices }
}
