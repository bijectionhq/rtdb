use crate::v1::tables::Table;
use rtdb_schema::model::TableName;

pub fn table_to_wire(table: &TableName) -> Table {
    Table { schema: table.schema.clone(), name: table.name.clone() }
}
