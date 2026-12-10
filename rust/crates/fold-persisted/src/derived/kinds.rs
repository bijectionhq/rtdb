use std::sync::Arc;

use crate::index::{NoIndexes, Projections};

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
    pub fn with_sections(mut self, sections: Arc<dyn Projections>) -> Self {
        self.sections = sections;
        self
    }

    pub fn sections(&self) -> &Arc<dyn Projections> { &self.sections }
}
