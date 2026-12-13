use std::num::NonZeroU64;

use logkeeper_contract::{CellId, DbId, DbRef, Head};
use rtdb_identity::PoolAddress;
use rtdb_log::scoped_head::HeadObservation;
use rtdb_value::error::{ConflictKind, Kind};

use super::*;
use crate::records::{IssuerRotation, RotationProgress};

pub struct RotateEscrowIssuer {
    pub database: Db,
    pub expected_writer_epoch: NonZeroU64,
    pub expected_issuer_revision: NonZeroU64,
    pub expected_entry_revision: NonZeroU64,
    pub new_principal: [u8; 32],
    pub retry_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EscrowIssuerRotated {
    pub writer_epoch: NonZeroU64,
    pub issuer_revision: NonZeroU64,
}

impl ControlPlane {
    /// Runs on the Control operator listener, after admission under its own cell's Control mTLS role.
    pub async fn rotate_escrow_issuer(&self, request: RotateEscrowIssuer) -> Result<EscrowIssuerRotated> {
        if request.database.0.is_nil() || request.retry_key.is_empty() {
            return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "An issuer rotation requires a nonzero database ID and a retry key"));
        }
        let order = IssuerRotation {
            database: request.database,
            expected_writer_epoch: request.expected_writer_epoch,
            expected_issuer_revision: request.expected_issuer_revision,
            expected_entry_revision: request.expected_entry_revision,
            principal: request.new_principal,
            retry: RetryId::new("cell-control/escrow-issuer", &request.retry_key),
        };
        let records = self.desk.records();
        let cell = self.desk.cell();
        let founder = records.issuer_founder(cell, order.database).await?;
        let progress = match records.issuer_rotation_progress(cell, founder, &order).await? {
            Some(progress) => progress,
            None => {
                let (_, head) = self.issuer_head(order.database).await?;
                if head.writer_epoch != order.expected_writer_epoch.get() || !matches!(&head.head.value, Head::Hot { .. }) {
                    // A concurrent exact repeat can have reserved and completed since the first read.
                    if let Some(progress) = records.issuer_rotation_progress(cell, founder, &order).await? { progress }
                    else { return Err(stale_epoch()); }
                } else {
                    records.reserve_issuer_rotation(cell, founder, &order).await?
                }
            }
        };
        if let RotationProgress::Complete { writer_epoch, issuer_revision } = progress {
            return Ok(EscrowIssuerRotated { writer_epoch, issuer_revision });
        }

        let (pool, head) = self.issuer_head(order.database).await?;
        if head.writer_epoch == order.expected_writer_epoch.get() || matches!(&head.head.value, Head::Cold(_)) {
            self.dispatch_issuer_handoff(&pool, &head, &order).await?;
        }
        let (_, successor) = self.issuer_head(order.database).await?;
        if successor.writer_epoch <= order.expected_writer_epoch.get() { return Err(handoff_unavailable()); }
        self.bind_issuer_head(founder, order.database, &successor).await?;
        match records.issuer_rotation_progress(cell, founder, &order).await? {
            Some(RotationProgress::Complete { writer_epoch, issuer_revision }) => Ok(EscrowIssuerRotated { writer_epoch, issuer_revision }),
            _ => Err(handoff_unavailable()),
        }
    }

    async fn dispatch_issuer_handoff(&self, pool: &Pool, head: &HeadObservation, order: &IssuerRotation) -> Result<()> {
        let preferred = match &head.head.value { Head::Hot { writer, .. } => Some(*writer), _ => None };
        let request = peer::Request::FenceEscrowIssuer { database: order.database, writer_epoch: order.expected_writer_epoch };
        let mut targets: Vec<_> = self.edge.ranked_members(pool.as_str(), &order.database.to_string()).collect();
        targets.sort_by_key(|target| target.record.writer_key() != preferred);
        let mut failure = handoff_unavailable();
        for target in targets.into_iter().take(CANDIDATES) {
            let member = &target.record;
            let Some(writer) = member.writer_key() else { continue; };
            match self.dialer.request_member(member.addr(), pool, &member.node, writer, &request).await {
                Ok(Answer::Done) => return Ok(()),
                Ok(Answer::Refused(error)) | Err(error) => failure = error,
                Ok(other) => failure = unexpected_control_answer(&other),
            }
        }
        // Keeper or transport errors can arrive after another writer has taken the handoff.
        let (_, current) = self.issuer_head(order.database).await?;
        if current.writer_epoch > order.expected_writer_epoch.get() { Ok(()) } else { Err(failure) }
    }

    async fn issuer_head(&self, database: Db) -> Result<(Pool, HeadObservation)> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let pool = records.birth_pool(cell, database).await?.ok_or_else(handoff_unavailable)?;
        let address = DbRef {
            cell: CellId::new(cell.as_str()).ok_or_else(handoff_unavailable)?,
            pool: records.log_pool(&pool).await?,
            db: DbId(database.0.as_u128()),
        };
        let head = self.heads.read(&address).await.map_err(rtdb_log::log_error)?;
        if head.head.pool != address.pool { return Err(handoff_unavailable()); }
        Ok((pool, head))
    }

    async fn bind_issuer_head(&self, founder: Db, database: Db, head: &HeadObservation) -> Result<()> {
        let epoch = NonZeroU64::new(head.writer_epoch).ok_or_else(handoff_unavailable)?;
        let predecessor_end = head.epoch_predecessor().ok_or_else(handoff_unavailable)?;
        self.desk.records().bind_issuer_epoch(
            self.desk.cell(), founder, database, epoch, predecessor_end, self.dialer.identity(),
        ).await
    }

    pub(super) async fn observe_issuer_epoch(
        &self, database: Db, caller: &PoolAddress, writer: [u8; 32], epoch: NonZeroU64,
    ) -> Result<()> {
        let (pool, head) = self.issuer_head(database).await?;
        if caller.cell.as_str() != self.desk.cell().as_str() || caller.pool() != pool.as_str()
            || head.writer_epoch != epoch.get() || !matches!(&head.head.value, Head::Hot { writer: current, .. } if *current == writer)
        {
            return Err(stale_epoch());
        }
        let founder = self.desk.records().issuer_founder(self.desk.cell(), database).await?;
        self.bind_issuer_head(founder, database, &head).await
    }
}

impl ControlLifecycleClient {
    pub(crate) async fn bind_escrow_issuer_epoch(&self, database: Db, writer_epoch: NonZeroU64) -> Result<()> {
        let key = database.to_string();
        match self.ask(&key, peer::Request::BindEscrowIssuerEpoch { database, writer_epoch }).await? {
            Answer::Done => Ok(()),
            other => Err(unexpected_control_answer(&other)),
        }
    }
}

fn stale_epoch() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::WriterEpochStale).code(), "The escrow issuer handoff has another writer epoch")
}

fn handoff_unavailable() -> Anomaly {
    Anomaly::from_code(crate::errors::ACT_OUTCOME, "The fenced issuer handoff is not yet confirmed")
}
