use std::sync::Arc;

use rtdb_plan::{CatalogAccess, PhysicalNode, Relation, ScanRoute};
use rtdb_types::TableRef;

enum TableSource {
    Stored,
    Catalog(CatalogAccess),
}

fn table_source(table: &TableRef) -> TableSource {
    if table.schema == "xt" && matches!(table.table.as_str(), "source_log_msgs" | "replica_log_msgs") {
        TableSource::Catalog(CatalogAccess::Inspection)
    } else if crate::system::definition(table).is_some() {
        TableSource::Catalog(CatalogAccess::System)
    } else {
        TableSource::Stored
    }
}

pub fn persisted_table(table: &TableRef) -> bool {
    matches!(table_source(table), TableSource::Stored)
}

pub fn lower(relation: Arc<Relation>) -> Arc<PhysicalNode> {
    PhysicalNode::lower(relation, &|scan| match table_source(&scan.table.name.table) {
        TableSource::Stored => ScanRoute::Stored,
        TableSource::Catalog(source) => ScanRoute::Catalog(source),
    })
}
