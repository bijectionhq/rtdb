#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/store/src/fork_upload/staging_step.rs"]
mod staging_step;

mod laws;

fn main() {}
