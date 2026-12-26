use std::time::Duration;

use rtdb_typed::{
    model::IndexStageExpiry,
    submit::{BoundSeedPage, ExpiryEntry, LedgerRow, SWEEP_PRINCIPAL, Submit},
};
use rtdb_value::{
    coord::{DatabaseId, LogId},
    error::{Anomaly, ForbiddenKind, Kind, Result},
    labels::DecisionVisibility,
    retry_identity::RetryIdentity,
    timestamp::Timestamp,
};

use super::{GuardedWrite, Receipt, Role, TransactionOrder, WriterCore, WriterHandle, no_writer, plan_step, ports::AfterCutControl};

/// How long a page's retry key is comparable. A page is tried again within one order alone.
const PAGE_RETRY_WINDOW: Duration = Duration::from_secs(60);

/// One host maintenance order. The request travels inside the permit so a queued use cannot substitute its target.
pub(in crate::pipeline) struct MaintenancePermit {
    database: [u8; 16],
    epoch: u64,
    request: GuardedWrite,
}

impl MaintenancePermit {
    fn mint(database: [u8; 16], epoch: u64, nominate: impl FnOnce([u8; 32]) -> Submit) -> Self {
        let submit = nominate(LogId::of(DatabaseId(database)).bytes());
        let request = GuardedWrite::adapter_admitted(SWEEP_PRINCIPAL, submit, DecisionVisibility::unrestricted());
        Self { database, epoch, request }
    }

    pub(super) fn check(&self, writer: &WriterCore, request: &GuardedWrite) -> Result<()> {
        if !plan_step::permit_target_matches(self.database == writer.database_id(), std::ptr::eq(&self.request, request)) {
            return Err(maintenance_required());
        }
        writer.write_view().require_adapter_epoch(self.epoch)?;
        if !plan_step::epoch_matches(writer.authority()?.epoch.0, self.epoch) {
            return Err(no_writer());
        }
        Ok(())
    }

    pub(super) async fn execute(self, writer: &mut WriterCore) -> Result<Receipt> {
        self.check(writer, &self.request)?;
        writer.apply_serial_transaction(&self.request, TransactionOrder::Maintenance(&self), rtdb_tx::adapter::FreshPremises::NONE).await
            .map(|resolved| resolved.into_receipt())
    }
}

impl WriterHandle {
    /// Nominates expiry of one exact staged index through the host's maintenance port.
    pub async fn expire_index_stage(&self, nomination: IndexStageExpiry) -> Result<Receipt> {
        let Role::Writer(epoch) = self.status().role else { return Err(no_writer()); };
        let mut attempt = [0; 32];
        self.buffers.object_store().keys().entropy().fill_bytes(&mut attempt).map_err(rtdb_effects::entropy_failed)?;
        let permit = MaintenancePermit::mint(self.database_id(), epoch.0,
            |log| Submit::expire_index_stage(log, nomination, attempt));
        self.call_after_cut(|reply| AfterCutControl::ExpireIndexStage { permit, reply }).await
    }
}

impl WriterCore {
    /// The retry key of one page. A page names rows, and its receipt keeps the key past an erase of them, so the key is drawn and
    /// not derived from the page, and it ends with its receipt after [`PAGE_RETRY_WINDOW`]. The next page has another key and is
    /// decided from what is stored then.
    async fn page_key(&self) -> Result<RetryIdentity> {
        let window = PAGE_RETRY_WINDOW.min(self.history_window()?);
        let window = i64::try_from(window.as_micros()).unwrap_or(i64::MAX);
        let horizon = Timestamp(self.keeper_time().await?.lower().0.saturating_add(window));
        let mut nonce = [0; 32];
        self.buffers.object_store().keys().entropy().fill_bytes(&mut nonce).map_err(rtdb_effects::entropy_failed)?;
        RetryIdentity::bounded(horizon, nonce)
    }

    /// Orders an exact page nominated by this writer's automatic-expiry worker.
    pub(in crate::pipeline) async fn order_expiry_sweep(&mut self, entries: Vec<ExpiryEntry>) -> Result<Receipt> {
        let key = self.page_key().await?;
        let permit = MaintenancePermit::mint(self.database_id(), self.authority()?.epoch.0,
            |log| Submit::sweep(log, key, entries));
        permit.execute(self).await
    }

    /// Orders an exact page nominated by this writer's reclamation of ended bound generations.
    pub(in crate::pipeline) async fn order_bound_reclaim(&mut self, rows: Vec<LedgerRow>) -> Result<Receipt> {
        let key = self.page_key().await?;
        let permit = MaintenancePermit::mint(self.database_id(), self.authority()?.epoch.0,
            |log| Submit::reclaim_bounds(log, key, rows));
        permit.execute(self).await
    }

    /// Orders the page this writer read for a bound begun on a table with rows.
    pub(in crate::pipeline) async fn order_bound_seed(&mut self, page: BoundSeedPage) -> Result<Receipt> {
        let key = self.page_key().await?;
        let permit = MaintenancePermit::mint(self.database_id(), self.authority()?.epoch.0, |log| Submit::seed_bound(log, key, page));
        permit.execute(self).await
    }
}

pub(super) fn require_public_submit(submit: &Submit) -> Result<()> {
    if !plan_step::public_submit_allowed(
        submit.names_sweep().is_some(), submit.names_index_expiry().is_some(),
        submit.names_bound_reclaim().is_some(), submit.names_bound_seed().is_some(),
    ) {
        return Err(maintenance_required());
    }
    Ok(())
}

fn maintenance_required() -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
        "The operation requires the host's maintenance authority")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Cell, DATABASE};

    #[tokio::test]
    async fn maintenance_permit_refuses_a_foreign_database_and_departed_epoch() {
        let cell = Cell::new();
        let foreign = uuid::Uuid::from_u128(42);
        cell.create(DATABASE).await;
        cell.create(foreign).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let mut other = cell.writer(foreign, 1).await;
        let epoch = writer.writes().adapter_writer().await.unwrap().epoch;
        let key = RetryIdentity::perpetual([1; 16]).unwrap();
        let nominate = |log| Submit::sweep(log, key.clone(), Vec::new());

        let permit = MaintenancePermit::mint(writer.database_id(), epoch, nominate);
        let substituted = permit.request.clone();
        let denied = permit.check(&writer, &substituted).unwrap_err();
        assert!(denied.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied)));
        let before = other.head().cut();
        let foreign = permit.execute(&mut other).await.unwrap_err();
        assert!(foreign.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied)));
        assert_eq!(other.head().cut(), before);

        let permit = MaintenancePermit::mint(writer.database_id(), epoch + 1, nominate);
        let before = writer.head().cut();
        let stale = permit.execute(&mut writer).await.unwrap_err();
        assert_eq!(stale.code.name, rtdb_value::error::ADAPTER_FENCED);
        assert_eq!(writer.head().cut(), before);
    }
}
