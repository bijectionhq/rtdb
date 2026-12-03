#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format;

mod catalog {
    pub use crate::publication_identity::same_publication_digest;
}

#[path = "../../../rust/crates/replication/src/catalog_cut.rs"]
mod catalog_cut;
#[path = "../../../rust/crates/format/src/publication_identity.rs"]
mod publication_identity;

mod laws;

fn main() {}
