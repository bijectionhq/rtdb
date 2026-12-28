use {
    rtdb_storage_encoding::id::Iid,
    rtdb_value::error::{Anomaly, Result},
    rtdb_storage_encoding::id::{EntityId, TableRef},
    rtdb_keys::lineage::LineageKeys,
};

use rtdb_catalog::TableOids;

/// How fold metadata names a row without holding its id or its table's name: by the table's catalog oid and the row's
/// keyed iid.
/// A fork child inherits its parent's oids and lineage key, so an address its parent folded names the same row in it.
#[derive(Clone, Copy)]
pub struct Addresses<'a> {
    catalog: &'a dyn TableOids,
    iids: &'a LineageKeys,
}

impl<'a> Addresses<'a> {
    pub fn new(catalog: &'a dyn TableOids, iids: &'a LineageKeys) -> Self { Self { catalog, iids } }

    /// The oid of `table`, which the catalog must already hold.
    pub fn oid(&self, table: &TableRef) -> Result<u32> {
        self.registered(table).ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNREGISTERED_ADDRESS, "Fold metadata addresses a table the catalog holds no oid for")
                .with_context("table", table.to_string().into())
        })
    }

    pub fn registered(&self, table: &TableRef) -> Option<u32> { self.catalog.oid(table) }

    pub fn iid(&self, table: &TableRef, id: &EntityId) -> Iid { self.iids.table(table).of(id) }

    /// The table `oid` names, read from the catalog's sealed schema.
    pub fn table(&self, oid: u32) -> Option<&'a TableRef> { self.catalog.table_of(oid) }
}
