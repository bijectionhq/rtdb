use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::tree_size::{TreeHeight, TreeSize};
use rtdb_plan::{Binder, Catalog, Expr, Field, Relation};
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType};

use crate::bind::error;

pub(crate) struct PlanIds {
    binder: Binder,
    next_symbol: u64,
    next_parameter: usize,
    height: TreeHeight,
    size: TreeSize,
}

/// How tall a relation is, and how many columns its relations have together.
#[derive(Clone, Copy)]
pub(crate) struct TreeMeasure { pub(crate) levels: usize, pub(crate) columns: usize }

impl PlanIds {
    pub(crate) fn new(next_parameter: usize) -> Self {
        Self { binder: Binder::default(), next_symbol: 0, next_parameter, height: TreeHeight::new(), size: TreeSize::new() }
    }

    /// Puts `count` more relations over the one being bound. A plan is dropped, compared and rewritten by functions that
    /// call themselves once a level, so a plan that is too tall is refused before it is built.
    pub(crate) fn levels(&mut self, count: usize) -> Result<()> {
        for _ in 0..count {
            if !self.height.grow() {
                return Err(Anomaly::from_code(rtdb_plan::errors::QUERY_TOO_LARGE, "The statement nests too many relations in one another"));
            }
        }
        Ok(())
    }

    /// Counts the columns of a relation before it is built.
    pub(crate) fn columns(&mut self, count: usize) -> Result<()> {
        if self.size.add(count) { return Ok(()); }
        Err(Anomaly::from_code(rtdb_plan::errors::QUERY_TOO_LARGE, "The relations of the statement have too many columns together"))
    }

    /// Starts a relation of its own beside the one being bound, and gives back what [`Self::close_tree`] needs to end it.
    #[must_use]
    pub(crate) fn open_tree(&mut self) -> usize { self.height.open() }

    pub(crate) fn close_tree(&mut self, enclosing: usize) { self.height.close(enclosing); }

    /// The columns of all relations so far.
    pub(crate) fn columns_so_far(&self) -> usize { self.size.columns_so_far() }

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
        let relation = rtdb_xtql::compile_query_in(query, catalog, &mut self.binder, &mut self.next_parameter, arguments, timezone, memory)?;
        self.columns(relation.schema().len())?;
        Ok(relation)
    }

    pub(crate) fn symbol(&mut self, name: &str) -> Result<String> {
        Ok(format!("{name}.{}", self.allocate_symbol()?))
    }

    pub(crate) fn allocate_symbol(&mut self) -> Result<u64> {
        self.next_symbol = rtdb_value::counter::next_u64(self.next_symbol, || error("SQL symbol counter overflow"))?;
        Ok(self.next_symbol)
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
