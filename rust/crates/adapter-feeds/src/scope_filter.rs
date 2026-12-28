use rtdb_domain::scope::ScopeTagColumn;
use rtdb_storage_encoding::coord::Cut as Basis;
use rtdb_storage_encoding::id::TableRef;

use crate::read_capture::CapturedHead;

pub fn scope_column_at_cut<'a>(head: &'a CapturedHead, table: &TableRef, basis: Basis) -> Option<&'a ScopeTagColumn> {
    head.fold().meta.definition_at_version(table, basis.version())?.visibility.as_ref()
}

