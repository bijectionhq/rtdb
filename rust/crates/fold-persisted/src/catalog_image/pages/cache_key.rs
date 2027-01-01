use crate::HeadExtension;

use super::PageRef;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) struct CacheKey {
    pub(super) page: PageRef,
    pub(super) lineage: [u8; 32],
    codec: std::any::TypeId,
}

impl CacheKey {
    pub(super) fn new(page: PageRef, lineage: [u8; 32], codec: &'static dyn HeadExtension) -> Self {
        Self { page, lineage, codec: codec.type_id() }
    }
}
