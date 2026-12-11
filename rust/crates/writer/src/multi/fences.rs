//! Home-side cell authorization for uncommon tenure-fence operations.

use std::collections::BTreeSet;

use rtdb_fold_persisted::history::DbHead;
use rtdb_store::register::Cell;
use rtdb_tx::transact::{FenceAdmission, GuardedWrite};
use rtdb_typed::{
    fence::{FenceNamespace, FenceWrite, LineageStamp},
    submit::Mutation,
};
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};

/// Conditional cell registers used by the home while making an ordered decision.
#[async_trait::async_trait]
pub trait FenceRegisters: Send + Sync {
    async fn enroll(
        &self, cell: &Cell, namespace: FenceNamespace, ledger: DatabaseId, database: DatabaseId,
    ) -> Result<()>;

    async fn current_lineage(&self, cell: &Cell, namespace: FenceNamespace) -> Result<LineageStamp>;
}

impl super::WriterCore {
    /// Authorizes the rare arms at the ordered predecessor. Claims and steady-state raises do no register I/O.
    pub async fn authorize_fence_writes(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        let Some((principal, submit)) = request.adapter_submit() else { return Ok(request) };
        let namespace = FenceNamespace::of_principal(*principal);
        let operations: Vec<_> = submit.all_ops().filter_map(|op| match op {
            Mutation::Fence(write) if write.issuer().is_some() => Some(write),
            _ => None,
        }).collect();
        if operations.is_empty() || request.validates_only() {
            return Ok(request);
        }
        let registers = self.options.fence_registers.as_ref().ok_or_else(registers_unavailable)?;
        let seat = self.db_log.seat().ok_or_else(super::no_writer)?;
        let cell = Cell::new(seat.log.scope().cell.as_str());
        let database = DatabaseId::from_uuid(seat.log.database());
        let incarnation = head.fence_incarnation();
        let enrolled: BTreeSet<_> = operations.iter().filter_map(|op| {
            let ledger = op.ledger();
            let issued = op.issuer()?;
            head.fence_floors().enrollment(namespace, ledger)
                .is_none_or(|tag| tag.store_epoch != issued.store_epoch).then_some(ledger)
        }).collect();

        for &ledger in &enrolled {
            registers.enroll(&cell, namespace, ledger, database).await?;
        }
        let current_lineage = registers.current_lineage(&cell, namespace).await?;

        if operations.iter().any(|op| matches!(op, FenceWrite::Stamp { stamp, ledger: true } if
            stamp == &current_lineage && stamp.issuer().lineage.ledger == database))
        {
            seat.log.mark_lineage_stamp(seat.epoch.0, namespace.0).await.map_err(rtdb_log::write_error)?;
        }

        request.with_fence_admission(FenceAdmission { incarnation, namespace, enrolled, current_lineage })
    }
}

fn registers_unavailable() -> Anomaly {
    Anomaly::from_code(
        rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE,
        "The cell fence registers are unavailable",
    )
}
