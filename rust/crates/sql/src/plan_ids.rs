use std::{collections::BTreeMap, sync::Arc};

use rtdb_plan::{Binder, Catalog, EmbeddedQuery, EmbeddedScope, Expr, Field, Relation};
use {rtdb_storage_encoding::logical::LogicalType, rtdb_value::error::Result};

use crate::errors::error;

pub(crate) struct PlanIds {
    binder: Binder,
    next_symbol: u64,
    next_parameter: usize,
}

impl PlanIds {
    pub(crate) fn new(next_parameter: usize) -> Self {
        Self { binder: Binder::default(), next_symbol: 0, next_parameter }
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
        &mut self, memory: &Arc<rtdb_budget::memory::MemoryBudget>, query: &dyn EmbeddedQuery, catalog: &dyn Catalog,
        arguments: &[(usize, LogicalType)], timezone: &str,
    ) -> Result<Arc<Relation>> {
        query.plan(EmbeddedScope {
            catalog, binder: &mut self.binder, next_parameter: &mut self.next_parameter, arguments, timezone, memory,
        })
    }

    pub(crate) fn symbol(&mut self, name: &str) -> Result<String> {
        Ok(format!("{name}.{}", self.allocate_symbol()?))
    }

    pub(crate) fn allocate_symbol(&mut self) -> Result<u64> {
        self.next_symbol = rtdb_storage_encoding::counter::next_u64(self.next_symbol, || error("SQL symbol counter overflow"))?;
        Ok(self.next_symbol)
    }

    pub(crate) fn internal_parameter(&mut self) -> Result<usize> {
        let index = self.next_parameter;
        self.next_parameter = rtdb_storage_encoding::counter::next_usize(index, || error("Parameter identifier space is exhausted"))?;
        Ok(index)
    }

    pub(crate) fn parameter_capture(&mut self, field: &Field) -> Result<(Expr, (usize, Expr))> {
        let index = self.internal_parameter()?;
        Ok((Expr::Parameter { index, data_type: field.data_type.clone() }, (index, field.expression())))
    }
}
