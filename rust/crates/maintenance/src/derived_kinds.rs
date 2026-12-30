use std::sync::Arc;

use crate::typed_projections::TypedProjections;
use rtdb_fold_persisted::index::{NoIndexes, Projections};

/// The signed projections maintained by a domain.
#[derive(Clone)]
pub struct DerivedKinds {
    sections: Arc<dyn Projections>,
}

impl Default for DerivedKinds {
    fn default() -> Self {
        Self { sections: Arc::new(NoIndexes) }
    }
}

impl DerivedKinds {
    /// Materialize the signed projections missing from files owned by the domain.
    pub fn typed() -> Self {
        Self { sections: Arc::new(TypedProjections) }
    }

    pub(crate) fn sections(&self) -> &Arc<dyn Projections> { &self.sections }
}
