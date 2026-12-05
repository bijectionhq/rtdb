use async_trait::async_trait;
use rtdb_observe::{CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogUser { pub name: String, pub superuser: bool }

/// Captures configured users without exposing credentials.
pub trait CatalogUsers: Send + Sync {
    fn users(&self) -> Result<CatalogRows<CatalogUser>>;
    fn is_superuser(&self, user: &str) -> bool;
}
#[async_trait]
pub trait CatalogRuntime: CatalogUsers + CatalogMetrics {
    /// Memberships use the current primary-database watermark, independently of the outer query basis.
    /// All children and resources complete within this future, which query cancellation may drop.
    async fn memberships(&self) -> Result<CatalogRows<(String, String)>>;
    async fn open_inspection(&self, _database: &str, _request: crate::InspectionRequest) -> Result<Box<dyn crate::CatalogInspection>> {
        Err(rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.query/catalog-inspection-unavailable", "Catalog runtime does not provide storage or log inspection"))
    }
}
