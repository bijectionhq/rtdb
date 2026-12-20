use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_database::attached::{LocalCatalog, AttachmentGeneration};
use rtdb_database::read_progress::InflightBasis;
use rtdb_value::error::{Anomaly, Result};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use rtdb_database::serving::ServingAttachment;
use crate::connection::REOPEN_WAIT;

pub struct HeldQueryDelivery<A: ServingAttachment> {
    monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
    catalog: Arc<LocalCatalog<A>>,
    name: String,
    attachment: Weak<A>,
    /// The placement the producing attachment continued.
    token: Arc<AttachmentGeneration>,
    /// The position and family closure the read was captured under, judged before every delivery.
    inflight: InflightBasis,
}

impl<A: ServingAttachment> HeldQueryDelivery<A> {
    pub fn new(
        monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
        catalog: Arc<LocalCatalog<A>>,
        producer: &Arc<A>,
        inflight: InflightBasis,
    ) -> Self {
        Self {
            monotonic,
            catalog,
            name: producer.name().to_owned(),
            attachment: Arc::downgrade(producer),
            token: Arc::clone(producer.attachment_generation()),
            inflight,
        }
    }

    /// The attachment that delivers: the producing one while it is current, or the one a reopen replaced it with in
    /// the same placement, waited for up to [`REOPEN_WAIT`]. A roll does not change masking, which
    /// production bound; any other attachment, or none, is refused.
    pub async fn delivering(&self) -> Result<Arc<A>> {
        if let Some(attachment) = self.attachment.upgrade()
            && self.catalog.with_current_attachment(&attachment, || Ok(())).is_ok()
        {
            return Ok(attachment);
        }
        let token = &self.token;
        let deadline = tokio::time::Instant::from_std(self.monotonic.now().saturating_add(REOPEN_WAIT).into_std());
        loop {
            if let Ok(current) = self.catalog.database(&self.name)
                && current.attachment_generation().continues(token)
            {
                return Ok(current);
            }
            if !self.catalog.reopen_settled(&self.name, token, deadline).await { return Err(interrupted()); }
        }
    }
}

#[async_trait]
impl<A: ServingAttachment> rtdb_query::QueryDeliveryGuard for HeldQueryDelivery<A> {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let placed = attachment.placed();
        placed.check_read_delivery(None, cancellation).await?;
        placed.check_erased_since(&self.inflight, cancellation).await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))
    }

    async fn release_hold(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_database::delivery::ReleaseHold>> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let placed = attachment.placed();
        let permit = placed.release_read(None, cancellation).await?;
        placed.check_erased_since(&self.inflight, cancellation).await?;
        self.catalog.with_current_attachment(&attachment, || Ok(permit))
    }
}

impl<A: ServingAttachment> rtdb_database::delivery::PlaintextReleaseCheck for HeldQueryDelivery<A> {
    fn require_current(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async { rtdb_query::QueryDeliveryGuard::check(self, &CancellationToken::new()).await })
    }
}

fn interrupted() -> Anomaly {
    Anomaly::from_code(rtdb_database::errors::REQUEST_CANCELLED, "The request was cancelled")
}
