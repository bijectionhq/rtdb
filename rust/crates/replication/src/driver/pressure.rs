use std::sync::{Arc, atomic::{AtomicU32, Ordering}};

use rtdb_index::catalog::{Admission, BoundedCatalog, Limits, UnpublishedBudget};
use rtdb_types::Result;

/// The database's unpublished budget and compaction backlog, shared by the submit path and the driver, and the
/// separate budget serving reads reserve from.
pub(crate) struct Pressure {
    budget: Arc<UnpublishedBudget>,
    reads: Arc<UnpublishedBudget>,
    max_l0: AtomicU32,
}

impl Pressure {
    pub(crate) fn new(limits: Limits) -> Result<Self> {
        let reads = UnpublishedBudget::new(Limits { unpublished_bytes: limits.unpublished_bytes, l0_files_per_table: u32::MAX })?;
        Ok(Self { budget: UnpublishedBudget::new(limits)?, reads, max_l0: AtomicU32::new(0) })
    }

    pub(crate) fn limits(&self) -> &Limits { self.budget.limits() }

    /// Runs before the request reaches the source log, so a refusal leaves no record, receipt or charge.
    /// The backlog gate reads the largest L0 count of any table: the tables a request touches are unknown until it is decoded.
    pub(crate) fn admit(&self, batch: u64) -> Result<Admission> {
        self.budget.admit(batch, self.max_l0.load(Ordering::Acquire))
    }

    /// A serving read's reservation, which neither `U` nor the compaction backlog limits.
    pub(crate) fn admit_read(&self) -> Result<Admission> { self.reads.admit(0, 0) }

    /// The live index's retained bytes, which a flush cut releases by absorbing.
    pub(crate) fn set_live(&self, bytes: u64) { self.budget.set_live(bytes); }

    pub(crate) fn observe(&self, catalog: &BoundedCatalog) {
        let max = catalog.tables().map(|table| catalog.l0_count(table)).max().unwrap_or(0);
        self.max_l0.store(max, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::OverloadCause;

    use super::*;

    #[test]
    fn a_batch_over_the_unpublished_budget_is_refused_as_overloaded() {
        let pressure = Pressure::new(Limits { unpublished_bytes: 100, l0_files_per_table: 4 }).unwrap();
        pressure.set_live(60);
        let refused = pressure.admit(41).unwrap_err();
        assert_eq!(refused.overload_cause(), Some(OverloadCause::UnpublishedBytes));
        let _admitted = pressure.admit(40).unwrap();
        assert_eq!(pressure.admit(1).unwrap_err().overload_cause(), Some(OverloadCause::UnpublishedBytes));
    }

    #[test]
    fn a_read_is_admitted_while_the_unpublished_budget_is_full() {
        let pressure = Pressure::new(Limits { unpublished_bytes: 100, l0_files_per_table: 4 }).unwrap();
        pressure.set_live(101);
        assert_eq!(pressure.admit(0).unwrap_err().overload_cause(), Some(OverloadCause::UnpublishedBytes));
        let _read = pressure.admit_read().unwrap();
    }
}
