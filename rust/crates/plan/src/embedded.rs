//! The port through which a statement of one query language plans a query of another that it embeds.
//!
//! The binder of SQL knows this port alone. Whoever prepares a statement says which language it embeds.

use std::{fmt::Debug, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType};

use crate::{Binder, Catalog, Relation};

/// A query language whose text a statement of another language may embed.
pub trait EmbeddedLanguage: Send + Sync {
    /// Reads one query. Its reader charges `memory`.
    fn read(&self, text: &str, memory: &Arc<MemoryBudget>) -> Result<Arc<dyn EmbeddedQuery>>;
}

/// One embedded query that was read and not yet planned.
pub trait EmbeddedQuery: Debug + Send + Sync {
    /// How many arguments the query takes, or `None` if it is no function.
    fn arity(&self) -> Option<usize>;

    /// The bytes of the query itself, which its holder charges.
    fn node_bytes(&self) -> usize;

    /// Plans the query inside the statement that `scope` describes.
    fn plan(&self, scope: EmbeddedScope<'_>) -> Result<Arc<Relation>>;
}

/// What an embedded query shares with the statement around it. One allocator of columns and parameters serves both, so
/// that neither captures a name of the other.
pub struct EmbeddedScope<'a> {
    pub catalog: &'a dyn Catalog,
    pub binder: &'a mut Binder,
    pub next_parameter: &'a mut usize,
    /// The parameters of the statement that the arguments of the query are, with their types.
    pub arguments: &'a [(usize, LogicalType)],
    pub timezone: &'a str,
    pub memory: &'a Arc<MemoryBudget>,
}
