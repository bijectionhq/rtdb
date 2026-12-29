use crate::v1::tables::Table;
use rtdb_schema::model::TableName;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.schema@ == table.schema@, out.name@ == table.name@,
))]
pub fn table_to_wire(table: &TableName) -> Table {
    Table { schema: table.schema.clone(), name: table.name.clone() }
}
