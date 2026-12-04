use std::{collections::BTreeSet, sync::{Arc, Weak}};

use async_trait::async_trait;
use rtdb_cell::LocalCatalog;
use rtdb_fold::meta::{CustodyGroupId, erase_inflight::InflightBasis};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::Database;

pub(crate) struct MultiSqlDelivery {
    pub(crate) clock: &'static dyn rtdb_types::HostClock,
    pub(crate) catalog: Arc<LocalCatalog<Database>>,
    pub(crate) name: String,
    pub(crate) attachment: Weak<Database>,
    /// The placement the producing attachment continued.
    pub(crate) token: Arc<rtdb_cell::PlacementToken>,
    pub(crate) groups: BTreeSet<CustodyGroupId>,
    /// What the read delivers under, where it holds a snapshot of rows.
    pub(crate) inflight: Option<InflightBasis>,
}

impl MultiSqlDelivery {
    /// The attachment that delivers: the producing one while it is current, or the one a reopen replaced it with in
    /// the same placement, waited for up to [`rtdb_session::REOPEN_WAIT`]. A roll changes neither masking nor custody, which
    /// production bound; any other attachment, or none, is refused.
    async fn delivering(&self) -> Result<Arc<Database>> {
        if let Some(attachment) = self.attachment.upgrade()
            && self.catalog.with_current_attachment(&attachment, || Ok(())).is_ok()
        {
            return Ok(attachment);
        }
        let token = &self.token;
        let deadline = Instant::from_std(self.clock.runtime_now()) + rtdb_session::REOPEN_WAIT;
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
impl rtdb_query::QueryDeliveryGuard for MultiSqlDelivery {
    async fn check(&self, cancellation: &CancellationToken) -> Result<()> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let driver = attachment.serving_driver();
        driver.check_read_delivery(None, &self.groups, cancellation).await?;
        if let Some(basis) = &self.inflight { driver.check_erased_since(basis, cancellation).await?; }
        self.catalog.with_current_attachment(&attachment, || Ok(()))
    }

    async fn release_permit(&self, cancellation: &CancellationToken) -> Result<Option<rtdb_keys::storage::sealing::ReleasePermit>> {
        let attachment = self.delivering().await?;
        self.catalog.with_current_attachment(&attachment, || Ok(()))?;
        let driver = attachment.serving_driver();
        let permit = driver.release_read(None, &self.groups, cancellation).await?;
        if let Some(basis) = &self.inflight { driver.check_erased_since(basis, cancellation).await?; }
        self.catalog.with_current_attachment(&attachment, || Ok(permit))
    }
}

#[async_trait]
impl rtdb_keys::storage::sealing::PlaintextReleaseCheck for MultiSqlDelivery {
    async fn require_current(&self) -> Result<()> {
        rtdb_query::QueryDeliveryGuard::check(self, &CancellationToken::new()).await
    }
}

fn interrupted() -> Anomaly {
    Anomaly::new(AnomalyCategory::Interrupted, "rtdb/request-cancelled", "The request was cancelled")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_session::serving::MultiServing;
    use rtdb_testkit::placed::TestCell;
    use rtdb_types::Timestamp;
    use uuid::Uuid;

    struct Placed;
    impl rtdb_tx::TransactionAuthorization for Placed { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
    impl rtdb_maintenance::CollectionObserver for Placed { fn table_failed(&self, _: Option<&rtdb_types::TableRef>, _: &Anomaly) {} }
    impl rtdb_plan::CatalogUsers for Placed {
        fn users(&self) -> Result<rtdb_observe::CatalogRows<rtdb_plan::CatalogUser>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
        fn is_superuser(&self, _: &str) -> bool { false }
    }
    impl rtdb_observe::CatalogMetrics for Placed {
        fn metrics(&self) -> Result<rtdb_observe::CatalogRows<rtdb_observe::CatalogMetric>> { Ok(rtdb_observe::CatalogRows::new(Vec::new(), Arc::new(()))) }
    }

    /// Attaches a reader of `db_id` to `node` as `name`, as the head CAS to `version` installing `segment` placed it.
    async fn attach(node: &crate::Node, cell: &TestCell, name: &str, db_id: Uuid, version: u64, segment: u128) -> Arc<Database> {
        let serving = Arc::new(MultiServing::new(cell.reader(db_id).await, Arc::clone(&cell.memory)));
        let permit = node.try_reserve_placed_open().unwrap().unwrap();
        let placement = crate::ApplicationPlacement { installation: db_id, directory_epoch: version, segment };
        node.attach_multi(name.into(), serving, placement, permit).await.unwrap()
    }

    #[tokio::test]
    async fn sql_delivery_continues_onto_a_reopened_attachment_and_refuses_one_placed_afresh() {
        let services = crate::NodeServices::local(Arc::new(Placed), Arc::new(Placed), Arc::new(Placed), &rtdb_metrics::ProcessClock);
        let (node, driver) = crate::Node::open(crate::NodeOptions::default(), services)
            .await.unwrap();
        tokio::spawn(driver.run());
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        let db_id = Uuid::from_u128(7);
        cell.create(db_id).await;
        let produced = attach(&node, &cell, "tenant", db_id, 2, 1).await;
        let delivery = |attachment: &Arc<Database>| MultiSqlDelivery {
            clock: node.runtime_clock(),
            catalog: Arc::clone(node.catalog()), name: "tenant".into(), attachment: Arc::downgrade(attachment),
            token: Arc::clone(attachment.placement_token()), groups: BTreeSet::new(), inflight: None,
        };
        let under_a = delivery(&produced);
        assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &produced), "the producing attachment delivers while current");

        let reopened = {
            let _reopen = node.reopen("tenant");
            node.detach_local("tenant".into()).await.unwrap();
            attach(&node, &cell, "tenant", db_id, 3, 2).await
        };
        assert!(Arc::ptr_eq(&under_a.delivering().await.unwrap(), &reopened), "a reopen continues the placement it was produced in");

        node.detach_local("tenant".into()).await.unwrap();
        let placed_afresh = attach(&node, &cell, "tenant", db_id, 4, 3).await;
        assert!(!placed_afresh.placement_token().continues(reopened.placement_token()));
        assert_eq!(under_a.delivering().await.err().map(|error| error.code), Some("rtdb/request-cancelled".into()),
            "an attachment placed afresh, as a park and a wake leave it, does not deliver what the old placement produced");
    }
}
