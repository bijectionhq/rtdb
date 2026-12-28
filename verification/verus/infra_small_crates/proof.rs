#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/page_layout/layout_step.rs"]
pub mod layout_step;

#[path = "../../../rust/crates/identity-issuer/src/issuer_step.rs"]
pub mod issuer_step;

#[path = "../../../rust/crates/cli/src/cli_step.rs"]
pub mod cli_step;

#[path = "../../../rust/crates/scratch/src/scratch_step.rs"]
pub mod scratch_step;

#[path = "../../../rust/crates/identity-aws/src/aws_step.rs"]
pub mod aws_step;

#[path = "../../../rust/crates/observe/src/observe_step.rs"]
pub mod observe_step;

#[path = "../../../rust/crates/outbound/src/outbound_step.rs"]
pub mod outbound_step;

mod laws;

fn main() {}
