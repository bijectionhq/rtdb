use std::{collections::BTreeSet, sync::{Arc, Weak}};

use async_trait::async_trait;
use rtdb_cell::{LocalCatalog, PlacementToken};
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_cell::database_handle::read_progress::InflightBasis;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::ServingAttachment;
use crate::connection::REOPEN_WAIT;

pub struct HeldQueryDelivery<A: ServingAttachment> {
    clock: &'static dyn rtdb_budget::runtime::HostClock,
    catalog: Arc<LocalCatalog<A>>,
    name: String,
    attachment: Weak<A>,
    /// The placement the producing attachment continued.
    token: Arc<PlacementToken>,
    groups: BTreeSet<CustodyGroupId>,
    /// What the read delivers under, where it holds a snapshot of rows.
    inflight: Option<InflightBasis>,
}

impl<A: ServingAttachment> HeldQueryDelivery<A> {
    pub fn new(
        clock: &'static dyn rtdb_budget::runtime::HostClock,
        catalog: Arc<LocalCatalog<A>>,
        name: String,
        attachment: Weak<A>,
        token: Arc<PlacementToken>,
        groups: BTreeSet<CustodyGroupId>,
        inflight: Option<InflightBasis>,
    ) -> Self {
        Self { clock, catalog, name, attachment, token, groups, inflight }
    }

    /// The attachment that delivers: the producing one while it is current, or the one a reopen replaced it with in
    /// the same placement, waited for up to [`REOPEN_WAIT`]. A roll changes neither masking nor custody, which
    /// production bound; any other attachment, or none, is refused.
    pub async fn delivering(&self) -> Result<Arc<A>> {
        if let Some(attachment) = self.attachment.upgrade()
            && self.catalog.with_current_attachment(&attachment, || Ok(())).is_ok()
        {
            return Ok(attachment);
        }
        let token = &self.token;
        let deadline = Instant::from_std(self.clock.runtime_now()) + REOPEN_WAIT;
        loop {
            if let Ok(current) = self.catalog.database(&self.name)
                && current.placement_token().continues(token)
            {
                return Ok(current);
            }
            if !self.catalog.reopen_settled(&self.name, deadline).await { return Err(interrupted()); }
        }
    }
}

#[async_trait]
impl<A: ServingAttachment> rtdb_query::QueryDeliveryGuard for HeldQueryDelivery<A> {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let query = attachment.serving().query();
        query.check_read_delivery(None, &self.groups, cancellation).await?;
        if let Some(basis) = &self.inflight { query.check_erased_since(basis, cancellation).await?; }
        self.catalog.with_current_attachment(&attachment, || Ok(()))
    }

    async fn release_permit(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_keys::plaintext_delivery::ReleasePermit>> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let query = attachment.serving().query();
        let permit = query.release_read(None, &self.groups, cancellation).await?;
        if let Some(basis) = &self.inflight { query.check_erased_since(basis, cancellation).await?; }
        self.catalog.with_current_attachment(&attachment, || Ok(permit))
    }
}

impl<A: ServingAttachment> rtdb_keys::plaintext_delivery::PlaintextReleaseCheck for HeldQueryDelivery<A> {
    fn require_current(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async { rtdb_query::QueryDeliveryGuard::check(self, &CancellationToken::new()).await })
    }
}

fn interrupted() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled")
}
