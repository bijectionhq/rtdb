//! Transport custody for the adapter response.
use async_trait::async_trait;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{AnswerRead, DeliveryGrant};

/// The session's custody grant for handing one adapter response frame to the transport.
pub struct AdapterReadGrant(DeliveryGrant);

impl AdapterReadGrant {
    pub fn is_bounded(&self) -> bool {
        self.0.is_bounded()
    }

    pub fn transport(&self) -> &DeliveryGrant {
        &self.0
    }

    pub fn into_transport(self) -> DeliveryGrant {
        self.0
    }
}

impl From<DeliveryGrant> for AdapterReadGrant {
    fn from(delivery: DeliveryGrant) -> Self {
        Self(delivery)
    }
}

/// Acquires custody for one frame from the retained view that admitted the read.
#[async_trait]
pub trait AdapterReadDelivery: Send + Sync {
    async fn grant(&self, cancellation: &CancellationToken) -> Result<AdapterReadGrant>;
}

#[async_trait]
impl AdapterReadDelivery for AnswerRead {
    async fn grant(&self, _: &CancellationToken) -> Result<AdapterReadGrant> {
        self.grant().await.map(AdapterReadGrant::from)
    }
}

