use rtdb_typed_model::erase::binding::{BindingRef, DescendantBindingProbe};

use rtdb_value::coord::DatabaseId;

/// One submitted request's authenticated member-read scope.
#[async_trait::async_trait]
pub trait DescendantBindingReader: Send + Sync {
    async fn probe(&self, descendant: DatabaseId, bindings: &[BindingRef]) -> rtdb_value::error::Result<Vec<DescendantBindingProbe>>;
}
