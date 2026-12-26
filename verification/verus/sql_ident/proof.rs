#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/sql-ident/src/quoting.rs"]
pub mod production;
pub use production as quoting;

#[path = "../../../rust/crates/sql-ident/src/unquoted.rs"]
mod unquoted;

#[path = "../../../rust/crates/sql-ident/src/lexicon.rs"]
mod lexicon;

#[path = "../../../rust/crates/sql-ident/src/qualified.rs"]
mod qualified;

#[path = "../../../rust/crates/sql-syntax/src/lexer/lexer_step.rs"]
mod lexer_step;

mod laws;

fn main() {}
