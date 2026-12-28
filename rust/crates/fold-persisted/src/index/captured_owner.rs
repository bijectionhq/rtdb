use rtdb_schema_vocab::index_declaration::IndexDeclaration;
use rtdb_storage_encoding::{coord::Cut, id::TableRef};
use rtdb_value::error::Result;

use crate::{head::HeadState, meta::BranchTable, snapshot::Snapshot};

/// One admitted read of an owner, as a capture of its index sections asks it.
///
/// Every answer is at the cut that the read was admitted at, its private writes included.
pub trait CapturedOwner: Sync {
    /// Refuses unless the read holds the whole log of the owner of `table`.
    fn require_pinned(&self, table: &TableRef) -> Result<()>;
    /// The head that the read filters.
    fn head(&self) -> &HeadState;
    fn basis(&self) -> Cut;
    fn snapshot(&self) -> &Snapshot;
    fn definition(&self, table: &TableRef) -> Option<&BranchTable>;
    /// The ordered or active side-index declaration in force.
    fn declaration(&self, table: &TableRef, name: &str) -> Option<IndexDeclaration>;
}
