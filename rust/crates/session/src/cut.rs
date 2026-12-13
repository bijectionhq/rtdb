//! Statement bindings for the session write route.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_database::read_capture::CapturedHead;
use rtdb_plan::{Catalog, QualifiedTable, Statement, TableBinding};
use rtdb_plan::access::IdentityParameters;
use rtdb_value::error::Result;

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
    use super::bound_statements;

    #[test]
    fn a_statement_that_does_not_bind_returns_its_bind_error() {
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let head = rtdb_database::read_capture::CapturedHead::empty_in_memory([7; 16]);
        assert!(bound_statements(&head, "xtdb", "SELECT * FROM missing", &memory).is_err());
    }
}
