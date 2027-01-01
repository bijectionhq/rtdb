#[path = "held_query_delivery_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_query_delivery_step;
use held_query_delivery_step as step;

use std::sync::{Arc, Weak};

use async_trait::async_trait;
use rtdb_database::attached::LocalCatalog;
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_domain::region_answer::RegionServed;
use rtdb_database::read_progress::InflightBasis;
use rtdb_value::error::Result;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use rtdb_database::serving::ServingAttachment;
use crate::attached_session::REOPEN_WAIT;

pub struct HeldQueryDelivery<A: ServingAttachment> {
    monotonic: Arc<dyn bijection_effects::Monotonic>,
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
        monotonic: Arc<dyn bijection_effects::Monotonic>,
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
    /// production bound; any other attachment, or none, is refused as not held here.
    pub async fn delivering(&self) -> Result<Arc<A>> {
        match self.current_producer() {
            Some(attachment) => Ok(attachment),
            None => self.reopened_producer().await,
        }
    }

    async fn reopened_producer(&self) -> Result<Arc<A>> {
        let deadline = self.monotonic.now().saturating_add(REOPEN_WAIT);
        loop {
            if let Some(current) = self.replacement() { return Ok(current); }
            self.reopen_settled(deadline).await?;
        }
    }

    /// The producing attachment, while the catalog still holds it.
    fn current_producer(&self) -> Option<Arc<A>> {
        let producer = self.attachment.upgrade().map(|attachment| {
            let current = self.catalog.with_current_attachment(&attachment, || Ok(())).is_ok();
            (attachment, current)
        });
        step::delivery_candidate(producer)
    }

    /// The attachment that holds the name now, where it continues the placement of the producer.
    fn replacement(&self) -> Option<Arc<A>> {
        let token = &self.token;
        let replacement = self.catalog.database(&self.name).map(|current| {
            let continues = current.attachment_generation().continues(token);
            (current, continues)
        });
        step::replacement(replacement)
    }

    /// Waits for a reopen under way to settle, and refuses where none is or the time is up.
    async fn reopen_settled(&self, deadline: bijection_effects::Tick) -> Result<()> {
        let token = &self.token;
        if !self.catalog.reopen_settled(&self.name, token, self.monotonic.as_ref(), deadline).await {
            return Err(rtdb_history::attachment::errors::not_held(&self.name));
        }
        Ok(())
    }
}

#[async_trait]
impl<A: ServingAttachment> rtdb_query::QueryDeliveryGuard for HeldQueryDelivery<A> {
    async fn check(&self, cancellation: &CancellationToken) -> Result<RegionServed> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let region = attachment.placed().check_erased_since(&self.inflight, cancellation).await?;
        self.catalog.with_current_attachment(&attachment, || Ok(region))
    }

    async fn still_reads(&self, lost: &rtdb_query::LostFile) -> Result<bool> {
        let finding = match step::plan(self.delivering().await, lost) {
            step::Action::Inspect(attachment, file) => {
                step::observe(crate::restart::still_reads(attachment.placed().handle(), file).await)
            }
            step::Action::Report(finding) => finding,
        };
        step::report(finding)
    }
}
