#![feature(proc_macro_hygiene)]

mod kernel_laws;
#[path = "../../../rust/crates/fold-core/src/kafka/fence.rs"]
mod kernel;
#[path = "../../../rust/crates/fold-core/src/kafka/term.rs"]
mod term_types;

pub struct Anomaly;
pub type Result<T> = std::result::Result<T, Anomaly>;

impl Anomaly {
    pub fn fault(_code: &str, _message: &str) -> Self { Self }
}

fn main() {}
