use rtdb_domain::typed_tables::IndexActivation;
use rtdb_typed_model::submit::{BoundSeedPage, ExpiryEntry, LedgerRow, SWEEP_PRINCIPAL, Submit};
use {rtdb_storage_encoding::coord::{DatabaseId, LogId}, rtdb_value::{error::{Anomaly, ForbiddenKind, Kind, Result}, timestamp::Timestamp}, rtdb_domain::{scope::DecisionScope, retry_identity::RetryIdentity}};

use super::{GuardedWrite, Receipt, Role, TransactionOrder, WriterCore, WriterHandle, no_writer, plan_step, ports::AfterCutControl};

/// One host maintenance order. The request travels inside the permit so a queued use cannot substitute its target.
pub(in crate::pipeline) struct MaintenancePermit {
    database: [u8; 16],
    epoch: u64,
    request: GuardedWrite,
}

impl MaintenancePermit {
    fn mint(database: [u8; 16], epoch: u64, nominate: impl FnOnce([u8; 32]) -> Submit) -> Self {
        let submit = nominate(LogId::of(DatabaseId(database)).bytes());
        let request = GuardedWrite::adapter_admitted(SWEEP_PRINCIPAL, submit, DecisionScope::unrestricted());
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
        writer.apply_serial_transaction(&self.request, TransactionOrder::Maintenance(&self), rtdb_tx_contract::premises::FreshPremises::NONE).await
            .map(|resolved| resolved.into_receipt())
    }
}

impl WriterHandle {
    /// Nominates activation of one exact declaration through the host's maintenance port.
    pub async fn activate_index_stage(&self, nomination: IndexActivation) -> Result<Receipt> {
        let Role::Writer(epoch) = self.status().role else { return Err(no_writer()); };
        let mut attempt = [0; 32];
        self.buffers.object_store().keys().entropy().fill_bytes(&mut attempt).map_err(|_| rtdb_value::errors::entropy_failed())?;
        let permit = MaintenancePermit::mint(self.database_id(), epoch.0,
            |log| Submit::activate_index_stage(log, nomination, attempt));
        self.call_after_cut(|reply| AfterCutControl::ActivateIndexStage { permit, reply }).await
    }
}

impl WriterCore {
    #[cfg(test)]
    pub(in crate::pipeline) async fn activate_pending_index(&mut self) -> Result<Receipt> {
        let head = self.head();
        let pending = rtdb_writer_index::index_stages::standing_index_stages(&head, &self.buffers(), &self.options.memory, head.cut()).await?;
        let [work] = pending.as_slice() else { panic!("expected one pending declaration") };
        let mut attempt = [0; 32];
        self.buffers.object_store().keys().entropy().fill_bytes(&mut attempt).map_err(|_| rtdb_value::errors::entropy_failed())?;
        let permit = MaintenancePermit::mint(self.database_id(), self.authority()?.epoch.0,
            |log| Submit::activate_index_stage(log, work.clone(), attempt));
        permit.execute(self).await
    }

    /// The retry key of one page. A page names rows, and its receipt keeps the key past an erase of them, so the key is drawn and
    /// not derived from the page, and it ends with its receipt after the shared maintenance window. The next page has another key and is
    /// decided from what is stored then.
    async fn page_key(&self) -> Result<RetryIdentity> {
        let history = self.history_window()?;
        let lower = self.keeper_time().await?.lower().timestamp();
        let mut nonce = [0; 32];
        self.buffers.object_store().keys().entropy().fill_bytes(&mut nonce).map_err(|_| rtdb_value::errors::entropy_failed())?;
        rtdb_typed_model::submit::maintenance_key(Timestamp(lower.0), history, nonce)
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
        submit.names_sweep().is_some(), submit.names_index_activation().is_some(),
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
