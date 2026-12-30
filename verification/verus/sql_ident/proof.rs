#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/sql-syntax/src/ident/quoting.rs"]
pub mod production;
pub use production as quoting;

#[path = "../../../rust/crates/sql-syntax/src/ident/unquoted.rs"]
mod unquoted;

#[path = "../../../rust/crates/sql-syntax/src/ident/lexicon.rs"]
mod lexicon;

#[path = "../../../rust/crates/sql-syntax/src/ident/qualified.rs"]
mod qualified;

#[path = "../../../rust/crates/sql-syntax/src/lexer/lexer_step.rs"]
mod lexer_step;

mod laws;

fn main() {}
