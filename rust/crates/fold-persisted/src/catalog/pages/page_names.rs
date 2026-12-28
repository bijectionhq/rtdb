use rtdb_storage_encoding::coord::SpaceId;

use crate::catalog::decision::PageAllocation;

use super::PageRef;

/// Allocates content-addressed page references within one database's object space.
pub(super) trait PageNames {
    fn database_id(&self) -> SpaceId;
    fn name_bytes(&mut self, bytes: &[u8]) -> PageAllocation<PageRef>;
}
