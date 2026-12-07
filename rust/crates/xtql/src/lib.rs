mod ast;
mod bind;
mod cast;
mod edn;
mod literal;

pub use ast::{Binding, Clause, Expr, From, Query, RelationInput, SubqueryKind, Tail, TemporalFilter, parse_query_in};
pub use bind::{CompileOptions, compile_in, compile_query_in};
pub use edn::{Edn, EdnKind, read, read_in};

use rtdb_value::error::Anomaly;

fn error(code: &str, message: impl Into<String>) -> Anomaly { Anomaly::incorrect(code, message) }
