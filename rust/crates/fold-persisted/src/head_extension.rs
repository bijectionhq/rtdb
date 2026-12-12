//! The section schemas, snapshot fold and root obligations installed for a database.

use rtdb_history::{Entry, admission::SchemaInventory};
use rtdb_value::{coord::Version, error::Result, object::ObjectRef};

use crate::{catalog::roots::base_inventory, history::DbHead};

pub trait HeadExtension: Send + Sync {
    fn register_schemas(&self, inventory: &mut SchemaInventory) -> Result<()>;

    fn open(&self, snapshots: &Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead> {
        DbHead::restore_through(snapshots, inventory, frontier)
    }

    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<Entry> {
        head.index().admitted().require_readable_by(inventory)?;
        head.snapshots()
    }

    fn referenced_roots(&self, _head: &DbHead) -> Result<Vec<ObjectRef>> {
        Ok(Vec::new())
    }
}

impl dyn HeadExtension + '_ {
    pub fn inventory(&self) -> Result<SchemaInventory> {
        let mut inventory = base_inventory();
        self.register_schemas(&mut inventory)?;
        Ok(inventory)
    }
}

/// The ordinary head and its shared section families.
pub struct BaseHead;

impl HeadExtension for BaseHead {
    fn register_schemas(&self, _inventory: &mut SchemaInventory) -> Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted};
    use rtdb_value::{error::{Kind, UnsupportedKind}, schema::Schema};
    use crate::history::PlacementSnapshot;

    #[test]
    fn the_base_head_refuses_an_authenticated_unavailable_section_family() {
        let extension: &dyn HeadExtension = &BaseHead;
        let inventory = extension.inventory().unwrap();
        let admission = SchemaAdmitted::from_single(PlacementSnapshot::NAME, PlacementSnapshot::ID);
        let head = DbHead::genesis([1; 16]);
        let snapshots = extension.checkpoint(&head, &inventory).unwrap();
        let admitted = admission.encode().unwrap();
        let mut sections = snapshots.sections().to_vec();
        let name = <AdmittedSchemas as rtdb_history::Register<SchemaInventory>>::SNAPSHOT;
        let section = sections.iter_mut().find(|section| section.family() == name).unwrap();
        *section = rtdb_value::schema::Framed::from_parts(name.to_owned(), section.schema(), admitted);
        let snapshots = Entry::new(sections).unwrap();
        let error = extension.open(&snapshots, &inventory, Version(0)).err().unwrap();
        assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
    }
}
