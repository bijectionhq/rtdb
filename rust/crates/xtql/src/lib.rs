#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod ast;
mod bind;
mod cast;
mod edn;
mod literal;
pub mod errors;

pub use ast::{Binding, Clause, Expr, From, Query, RelationInput, SubqueryKind, Tail, TemporalFilter, parse_query_in};
pub use bind::{CompileOptions, compile_in, compile_query_in, union_all};
pub use edn::{Edn, EdnKind, read, read_in};

use rtdb_value::error::Anomaly;

fn error(code: rtdb_value::error::Code, message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(code, message) }
