use rtdb_tx::transact::{Receipt, ScopedTransact, Transact};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp};

use super::{AttemptError, MultiDatabase, Planned, obligation_sink, receipt_for};

#[derive(Clone, Copy)]
pub(super) enum TransactionOrder<'a> {
    Local,
    Scoped(ScopedTransact<'a>),
    Granted { epoch: u64, expiry: Timestamp },
}

impl<'a> TransactionOrder<'a> {
    fn scope(self) -> Option<ScopedTransact<'a>> {
        match self {
            Self::Scoped(scope) => Some(scope),
            Self::Local | Self::Granted { .. } => None,
        }
    }
}

impl MultiDatabase {
    /// Applies a transaction inside an operation that already owns this database.
    pub async fn apply_transaction(&mut self, request: &Transact) -> Result<Receipt> {
        self.apply_serial_transaction(request, TransactionOrder::Local).await
    }

    pub(super) async fn apply_serial_transaction(&mut self, request: &Transact, order: TransactionOrder<'_>) -> Result<Receipt> {
        let mut attempts = 0usize;
        let receipt = loop {
            match Box::pin(self.resolve_serial_transaction(request, order)).await {
                Ok(receipt) => break receipt,
                Err(error) => {
                    Box::pin(self.writes().recover_after_failure()).await;
                    if error.code == super::CENSUS_FENCE_ADVANCED && attempts < 3 {
                        attempts += 1;
                        continue;
                    }
                    return Err(error);
                }
            }
        };
        if matches!(order, TransactionOrder::Granted { .. }) {
            return Ok(receipt);
        }

        let revoked = obligation_sink::revoked_groups(request);
        if !revoked.is_empty() {
            // A retry also owes the durable record of the key destroy.
            let owed = self.erasure().owe_committed_revocations(&revoked).await;
            if let Err(error) = self.erasure_work().revoke_custody_keys().await {
                tracing::warn!(db_id = %self.options.database, %error, "A revoked custody group's key was not destroyed yet");
            }
            self.erasure().arm_obligations().await;
            owed?;
        }
        self.write_view().project_receipt(receipt, order.scope()).await
    }

    async fn require_transaction_order(&self, order: TransactionOrder<'_>) -> Result<()> {
        if let TransactionOrder::Granted { epoch, expiry } = order {
            self.require_scope(epoch).await?;
            if (self.clock)() >= expiry {
                return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.auth/workload-grant",
                    "The workload grant expired before the writer decision"));
            }
        }
        Ok(())
    }

    async fn resolve_serial_transaction(
        &mut self,
        request: &Transact,
        order: TransactionOrder<'_>,
    ) -> Result<Receipt> {
        self.refresh().await?;
        self.require_transaction_order(order).await?;
        let scope = order.scope();
        if request.uses_erasure() {
            self.erasure_work().finish_pending_erasure().await?;
        }
        let claims = self
            .custody
            .tokens()
            .verify_claims_in(request.claims(), scope.map(|scope| scope.labels))
            .await;
        let planned = match self.writes().decide_one(request, scope, &claims).await {
            Err(error) if error.code == rtdb_fold_persisted::meta::UNIT_UNREADABLE => {
                self.erasure_work().follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.erasure_work().refresh_ledgers_now().await?;
                self.writes().decide_one(request, scope, &claims).await?
            }
            planned => planned?,
        };
        if let Err(error) = self.require_transaction_order(order).await {
            return Err(match planned {
                Planned::Answer(_) => error,
                Planned::Append(_) => self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)),
            });
        }
        let write = match planned {
            Planned::Answer(receipt) => return self.erasure_work().complete_erase_receipt(receipt, scope).await,
            Planned::Append(write) => write,
        };
        let writer_epoch = self.authority()?;
        let original = write.at;
        let (upper, receipts) = self.writes().commit_one(writer_epoch, write).await?;
        if request.uses_erasure() {
            self.erasure().write_owed_ledger_entry(self.state().stream.version(original)?.0).await?;
            // A cut older than the erase hides its rows only through the ledger, so its reads take the entry before
            // the erase is acknowledged.
            self.erasure_work().refresh_ledgers().await?;
            self.publish_exact_mirror();
        }
        if request.window.before.is_none() {
            let receipt = receipt_for(receipts, self.state().stream.version(original)?.0, &request.key)?;
            return self.erasure_work().complete_erase_receipt(receipt, scope).await;
        }
        let (terminal, _) = self.writes()
            .decide_terminal(writer_epoch, original, upper)
            .map_err(|error| self.writes().begin_write_recovery(AttemptError::Local(error)))?;
        let position = terminal.at;
        let (_, receipts) = self.writes().commit_one(writer_epoch, terminal).await?;
        let receipt = receipt_for(receipts, self.state().stream.version(position)?.0, &request.key)?;
        self.erasure_work().complete_erase_receipt(receipt, scope).await
    }
}
