#![feature(proc_macro_hygiene)]

pub mod lineage {
    #[derive(Clone, Copy, PartialEq, Eq)]
    pub enum ForkPurpose {
        Branch,
        Continue,
    }
}

#[path = "../../../rust/crates/history/src/succession.rs"]
mod succession;

mod laws;

fn main() {}
