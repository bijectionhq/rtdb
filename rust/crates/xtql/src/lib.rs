mod ast;
mod bind;
mod cast;
mod edn;
mod literal;
mod regex_replace;

pub use ast::{Binding, Clause, Expr, From, Query, RelationInput, SubqueryKind, Tail, TemporalFilter, parse_query_in};
pub use bind::{CompileOptions, compile_in, compile_query_in};
pub use edn::{Edn, EdnKind, read, read_in};

use rtdb_value::error::Anomaly;

#[derive(Clone, Copy)]
pub(crate) struct FormAllocation<'a>(pub(crate) &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>);
impl<'a> FormAllocation<'a> {
    pub(crate) fn memory(self) -> &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget> {
        self.0
    }
    pub(crate) fn builder(self) -> rtdb_plan::RegexFormBuilder<'a> {
        rtdb_plan::RegexFormBuilder::new_in(self.0)
    }
    pub(crate) fn copy(self, recipe: &rtdb_plan::RegexReplacement) -> rtdb_value::error::Result<rtdb_plan::RegexReplacement> {
        recipe.copy_in(self.0)
    }
}

fn error(code: &str, message: impl Into<String>) -> Anomaly { Anomaly::incorrect(code, message) }
