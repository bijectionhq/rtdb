use std::sync::Arc;

use rtdb_budget::{credit::Credit, memory::MemoryBudget};
use rtdb_plan::{EmbeddedLanguage, EmbeddedQuery, EmbeddedScope, Relation};
use rtdb_value::error::Result;

use crate::{Query, compile_query_in, parse_query_in, read_in};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod embedded_w41_step;

/// XTQL as the language that an SQL statement embeds.
#[derive(Clone, Copy, Debug)]
pub struct Xtql;

impl EmbeddedLanguage for Xtql {
    fn read(&self, text: &str, memory: &Arc<MemoryBudget>) -> Result<Arc<dyn EmbeddedQuery>> {
        let credit = Credit::with_chunk(memory, 0);
        let form = read_in(text, &credit)?;
        Ok(Arc::new(parse_query_in(&form, memory)?))
    }
}

impl EmbeddedQuery for Query {
    fn arity(&self) -> Option<usize> {
        embedded_w41_step::arity_of(match self {
            Self::Function { parameters, .. } => Some(parameters.as_slice()),
            _ => None,
        })
    }

    fn node_bytes(&self) -> usize { std::mem::size_of::<Self>() }

    fn plan(&self, scope: EmbeddedScope<'_>) -> Result<Arc<Relation>> {
        compile_query_in(self, scope.catalog, scope.binder, scope.next_parameter, scope.arguments, scope.timezone, scope.memory)
    }
}
