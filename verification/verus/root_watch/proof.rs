#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/trust/src/capability/versions.rs"]
mod versions;
#[path = "../../../rust/crates/trust/src/root_watch.rs"]
mod root_watch;
mod capability { pub use crate::versions::RootVersions; }

fn main() {}
