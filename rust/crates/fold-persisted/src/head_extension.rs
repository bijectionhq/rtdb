//! The section schemas, snapshot fold and root obligations installed for a database.

use rtdb_history::{Entry, admission::SchemaInventory};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Result;

use crate::{catalog::{inventory::base_inventory, placed}, history::DbHead};

/// Opens and checkpoints a Home head under its schema inventory.
pub trait HeadExtension: std::any::Any + Send + Sync {
    fn inventory(&self) -> Result<SchemaInventory>;
    fn open(&self, snapshots: &Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead>;
    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<Entry>;
}

pub struct BaseHead;

impl HeadExtension for BaseHead {
    fn inventory(&self) -> Result<SchemaInventory> { Ok(base_inventory()) }

    fn open(&self, snapshots: &Entry, inventory: &SchemaInventory, frontier: Version) -> Result<DbHead> {
        if let Some(section) = snapshots.sections().iter().find(|section| placed([(section.family(), section.schema())])) {
            return Err(rtdb_storage_encoding::schema::behind_schema(section.family(), section.schema()));
        }
        DbHead::open_checkpoint(snapshots, inventory, frontier)
    }

    fn checkpoint(&self, head: &DbHead, inventory: &SchemaInventory) -> Result<Entry> {
        head.admitted_schemas().require_readable_by(inventory)?;
        Entry::new(head.base_checkpoint_sections()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted};
    use rtdb_storage_encoding::schema::Schema;
    use rtdb_value::error::{Kind, UnsupportedKind};

    #[test]
    fn base_head_open_and_checkpoint_refuse_retired_family_sections() {
        let inventory = base_inventory();
        let admitted = crate::history::test_admission::admit_retired_family(&DbHead::genesis([1; 16])).unwrap();
        let write = BaseHead.checkpoint(&admitted, &inventory).unwrap_err();
        assert!(write.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));

        let snapshot = BaseHead.checkpoint(&DbHead::genesis([1; 16]), &inventory).unwrap();
        let section = rtdb_storage_encoding::schema::Framed::from_parts(
            "rtdb.fold.PlacedHeadSnapshot".into(), rtdb_storage_encoding::schema::SchemaId([0x83; 32]), Vec::new(),
        );
        let placed = Entry::new(snapshot.sections().iter().cloned().chain([section]).collect()).unwrap();
        let read = BaseHead.open(&placed, &inventory, Version(0)).err().unwrap();
        assert!(read.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
    }

    #[test]
    fn the_base_head_refuses_an_authenticated_unavailable_section_family() {
        let extension: &dyn HeadExtension = &BaseHead;
        let inventory = extension.inventory().unwrap();
        let admission = SchemaAdmitted::from_single(crate::catalog::RETIRED_RESTORE_CAUSE, rtdb_storage_encoding::schema::SchemaId([0x83; 32]));
        let head = DbHead::genesis([1; 16]);
        let snapshots = extension.checkpoint(&head, &inventory).unwrap();
        let admitted = admission.encode().unwrap();
        let mut sections = snapshots.sections().to_vec();
        let name = <AdmittedSchemas as rtdb_history::Register<SchemaInventory>>::SNAPSHOT;
        let section = sections.iter_mut().find(|section| section.family() == name).unwrap();
        *section = rtdb_storage_encoding::schema::Framed::from_parts(name.to_owned(), section.schema(), admitted);
        let snapshots = Entry::new(sections).unwrap();
        let error = extension.open(&snapshots, &inventory, Version(0)).err().unwrap();
        assert!(error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)));
    }
}
