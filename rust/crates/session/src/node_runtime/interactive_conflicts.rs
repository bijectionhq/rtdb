use rtdb_value::error::Anomaly;

/// Passive: the transactions refused at commit after their client read inside them, on one node.
/// The node owns it (`DatabaseFactory`) and every attachment it opens shares it, so two nodes in one process, a
/// simulation's or a test's, never count each other's refusals (lane 14, wave-4 census S1).
#[derive(Debug, Default)]
pub struct InteractiveConflicts(std::sync::atomic::AtomicU64);

impl InteractiveConflicts {
    /// The refusals counted so far.
    pub fn count(&self) -> u64 { self.0.load(std::sync::atomic::Ordering::Relaxed) }

    /// The database changed after a transaction read it: only its client can tell whether what it read still holds.
    /// Counts the refusal.
    pub(crate) fn refuse(&self) -> Anomaly {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Anomaly::from_code(
            crate::errors::SERIALIZATION_FAILURE,
            "The database changed after the transaction read it",
        )
    }
}
