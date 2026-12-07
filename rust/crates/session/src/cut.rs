//! Routing a serving read's statements across shards (SHARD-v1 §4) by binding them against home's catalog at the
//! admitted cut, before any table is opened.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::database_handle::read_capture::CapturedHead;
use rtdb_format::log_record::shard::ShardId;
use rtdb_plan::{Catalog, QualifiedTable, Statement, TableBinding};
use rtdb_cell::database_handle::placement::Placement;
use rtdb_plan::access::{IdentityParameters, ScanKeys};
use rtdb_value::error::Result;

/// The shards the statements of `sql` touch (SHARD-v1 §4), routed against home's `head`: each query by its scans'
/// `PLACE BY` predicates ([`ScanKeys`]), and a statement that is not a query to `every` shard. Binding runs against the
/// catalog at the admitted cut, before any table is opened (Pass J §3.1).
pub fn statement_shards(
    head: &CapturedHead, database: &str, sql: &str, every: &BTreeSet<ShardId>, memory: &Arc<MemoryBudget>,
) -> Result<BTreeSet<ShardId>> {
    let placement = head.shard_placement();
    let catalog = Lookups { head, database };
    let mut shards = BTreeSet::new();
    for statement in rtdb_sql::parse_in(sql, memory)? {
        let prepared = statement.bind(&catalog, &rtdb_sql::PrepareOptions::default())?;
        let Statement::Query(relation) = &prepared.statement else { return Ok(every.clone()) };
        let relation = rtdb_plan::prepare(Arc::clone(relation), false)?;
        let keys = ScanKeys::of(&relation, &NoParameters, |name| Ok(head.row_iids(&name.table)))?;
        shards.extend(Placement::new(placement).read_shards(keys.places().as_ref()));
    }
    // A shard the placement names that no writer runs for here is kept, so the read is refused rather than short.
    Ok(if shards.is_empty() { BTreeSet::from([ShardId::HOME]) } else { shards })
}

/// The statements of `sql`, bound against `head`'s catalog: what a write's route reads (SHARD-v1 §3).
pub(crate) fn bound_statements(head: &CapturedHead, database: &str, sql: &str, memory: &Arc<MemoryBudget>) -> Result<Vec<Statement>> {
    let catalog = Lookups { head, database };
    rtdb_sql::parse_in(sql, memory)?.into_iter()
        .map(|statement| Ok(statement.bind(&catalog, &rtdb_sql::PrepareOptions::default())?.statement))
        .collect()
}

/// A statement routed before it is executed binds no parameter values: a parameter bounds no place.
pub(crate) struct NoParameters;

impl IdentityParameters for NoParameters {
    fn known(&self, _index: usize) -> Option<&rtdb_value::value::Value> { None }
    fn arrow_cell(&self, _index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { None }
}

struct Lookups<'a> {
    head: &'a CapturedHead,
    database: &'a str,
}

impl Lookups<'_> {
    fn binding(&self, name: QualifiedTable) -> TableBinding {
        let (oid, columns) = self.head.table_shape(&name.table);
        TableBinding::new(name, oid, columns)
    }
}

impl Catalog for Lookups<'_> {
    fn default_database(&self) -> &str { self.database }
    fn databases(&self) -> BTreeSet<String> { BTreeSet::from([self.database.to_owned()]) }
    fn table(&self, name: &QualifiedTable) -> Result<Option<TableBinding>> {
        if name.database != self.database || !self.head.contains_table(&name.table) { return Ok(None); }
        Ok(Some(self.binding(name.clone())))
    }
    fn tables(&self, database: &str) -> Result<Vec<TableBinding>> {
        if database != self.database { return Ok(Vec::new()); }
        Ok(self.head.tables().into_iter()
            .map(|table| self.binding(QualifiedTable { database: database.to_owned(), table }))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, sync::Arc};

    use rtdb_columnar::object_keys::legacy_database_id;
    use rtdb_fold_persisted::catalog::PageCache;
    use rtdb_fold_persisted::head::HeadState;
    use rtdb_fold_persisted::meta::FoldMeta;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::ObjectStore;

    use super::statement_shards;

    #[test]
    fn a_statement_that_does_not_bind_returns_its_bind_error() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = HeadState::empty(legacy_database_id(uuid::Uuid::from_bytes([7; 16])), FoldMeta::new([7; 16]), &store,
            PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
        let every = BTreeSet::from([ShardId::HOME]);
        assert!(statement_shards(&head.into(), "xtdb", "SELECT * FROM missing", &every, &memory).is_err());
    }
}
