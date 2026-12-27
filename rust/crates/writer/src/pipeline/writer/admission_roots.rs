//! The grant roots that a cell observes, as its writers ask for them.

use rtdb_schema_vocab::event::EventAdmission;
use rtdb_value::error::Result;

/// Answers whether the roots that a write was admitted under still stand.
pub trait AdmissionRoots: Send + Sync {
    /// Refuses, to retry, a write whose Permit was given under earlier grant roots than this node observes now. The
    /// versions decide, so the time that the write waited for its turn does not matter (Lean `RTDB.Trust.RootStaleness`).
    fn require_current(&self, admission: &EventAdmission) -> Result<()>;
}
