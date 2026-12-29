//! A retired family identity for boundary refusal tests.

use rtdb_history::admission::{SchemaAdmitted, SchemaInventory};
use rtdb_storage_encoding::schema::Schema;
use rtdb_value::error::Result;

use crate::history::DbHead;

pub fn admit_retired_family(head: &DbHead) -> Result<DbHead> {
    let mut inventory = crate::catalog::roots::base_inventory();
    register_retired_family(&mut inventory)?;
    head.admit_schemas(SchemaAdmitted::from_single(RetiredAdmission::NAME, RetiredAdmission::ID), &inventory)
}

pub fn register_retired_family(inventory: &mut SchemaInventory) -> Result<()> {
    inventory.add_lazy::<RetiredAdmission>()
}

struct RetiredAdmission;

impl rtdb_storage_encoding::schema::Schema for RetiredAdmission {
    const NAME: &'static str = crate::catalog::RETIRED_RESTORE_CAUSE;
    const ID: rtdb_storage_encoding::schema::SchemaId = rtdb_storage_encoding::schema::SchemaId([0x83; 32]);

    fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() {
            Ok(Self)
        } else {
            Err(rtdb_storage_encoding::schema::behind_schema(Self::NAME, Self::ID))
        }
    }
}
