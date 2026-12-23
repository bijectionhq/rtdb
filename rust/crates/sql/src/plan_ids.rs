use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{Binder, Catalog, Expr, Field, Relation};
use rtdb_value::{logical::LogicalType, error::Result};

use crate::bind::error;

pub(crate) struct PlanIds {
    binder: Binder,
    next_symbol: u64,
    next_rewrite_symbol: u64,
    next_parameter: usize,
}

impl PlanIds {
    pub(crate) fn new(next_parameter: usize) -> Self {
        Self { binder: Binder::default(), next_symbol: 0, next_rewrite_symbol: 0, next_parameter }
    }

    pub(crate) fn field(&mut self, name: impl Into<String>, qualifier: Option<String>, data_type: LogicalType) -> Result<Field> {
        self.binder.field(name, qualifier, data_type)
    }

    pub(crate) fn parameter(&mut self, index: usize, data_type: LogicalType) -> Expr {
        self.binder.parameter(index, data_type)
    }

    pub(crate) fn parameter_types(&self) -> &BTreeMap<usize, LogicalType> {
        self.binder.parameter_types()
    }

    pub(crate) fn compile_inline(
        &mut self, memory: &Arc<rtdb_budget::memory::MemoryBudget>, query: &rtdb_xtql::Query, catalog: &dyn Catalog,
        arguments: &[(usize, LogicalType)], timezone: &str,
    ) -> Result<Arc<Relation>> {
        rtdb_xtql::compile_query_in(query, catalog, &mut self.binder, &mut self.next_parameter, arguments, timezone, memory)
    }

    pub(crate) fn symbol(&mut self, name: &str) -> Result<String> {
        Ok(format!("{name}.{}", self.allocate_symbol()?))
    }

    pub(crate) fn allocate_symbol(&mut self) -> Result<u64> {
        self.next_symbol = rtdb_value::counter::next_u64(self.next_symbol, || error("SQL symbol counter overflow"))?;
        Ok(self.next_symbol)
    }

    pub(crate) fn rewrite_symbol(&mut self) -> Result<String> {
        let name = format!("_unnest_{}", self.next_rewrite_symbol);
        self.next_rewrite_symbol = rtdb_value::counter::next_u64(self.next_rewrite_symbol, || error("SQL rewrite symbol counter overflow"))?;
        Ok(name)
    }

    pub(crate) fn internal_parameter(&mut self) -> Result<usize> {
        let index = self.next_parameter;
        self.next_parameter = rtdb_value::counter::next_usize(index, || error("Parameter identifier space is exhausted"))?;
        Ok(index)
    }

    pub(crate) fn parameter_capture(&mut self, field: &Field) -> Result<(Expr, (usize, Expr))> {
        let index = self.internal_parameter()?;
        Ok((Expr::Parameter { index, data_type: field.data_type.clone() }, (index, field.expression())))
    }
}
