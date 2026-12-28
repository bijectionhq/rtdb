//! Opened statement read handle and checked materialized delivery.

use std::sync::Arc;

use rtdb_query::{DeliveryGuard, QueryContext};
use rtdb_value::error::{Anomaly, Result};

use crate::statement_read::statement_read_step;

/// An opened read used to inspect its catalog or enforce delivery.
#[derive(Clone)]
pub struct StatementRead(pub(crate) Arc<QueryContext>);

impl StatementRead {
    pub(crate) fn new(context: Arc<QueryContext>) -> Self {
        Self(context)
    }

    pub fn check_delivery(&self) -> impl Future<Output = Result<()>> + Send + use<> {
        let context = Arc::clone(&self.0);
        async move { guarded(context.delivery_guard())?; context.check_delivery().await }
    }

    pub(crate) async fn materialize<T>(
        self, work: impl Future<Output = Result<T>>,
    ) -> Result<(T, MaterializedDelivery)> {
        let (answer, delivery) = self.0.materialize(work).await?;
        Ok((answer, MaterializedDelivery(delivery)))
    }
}

fn guarded(guard: &DeliveryGuard) -> Result<()> {
    let absence = match guard {
        DeliveryGuard::Judged(_) => None,
        DeliveryGuard::Unguarded(why) => Some(why),
    };
    statement_read_step::require_guard(absence).map_err(|why| Anomaly::from_code(
        crate::errors::UNGUARDED_DELIVERY, format!("The statement carries no delivery guard: {why:?}"),
    ))
}

/// Checked egress for a fully materialized result.
pub struct MaterializedDelivery(rtdb_query::MaterializedDelivery);

impl MaterializedDelivery {
    pub async fn grant(&self) -> Result<()> {
        guarded(self.0.guard())?;
        self.0.check().await
    }
}
