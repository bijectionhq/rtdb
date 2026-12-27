#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/buffer-pool/src/cms/cms_step.rs"]
mod cms_step;
#[path = "../../../rust/crates/lsm-compactor/src/scheduler/scheduler_step.rs"]
mod scheduler_step;
#[path = "../../../rust/crates/typed/src/changes/page_admit_step.rs"]
mod page_admit_step;
#[path = "../../../rust/crates/database/src/feeds/adapter_read/adapter_read_w30_step.rs"]
mod adapter_read_w30_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decisions_w30_step.rs"]
mod decisions_w30_step;

mod laws;

fn main() {}
