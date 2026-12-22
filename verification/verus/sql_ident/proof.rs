#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/sql-ident/src/quoting.rs"]
mod production;

#[path = "../../../rust/crates/sql-ident/src/unquoted.rs"]
mod unquoted;

#[path = "../../../rust/crates/sql-ident/src/lexicon.rs"]
mod lexicon;

fn main() {}
