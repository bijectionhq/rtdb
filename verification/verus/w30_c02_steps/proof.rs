#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/sstable/src/table/table_step.rs"]
mod table_step;
#[path = "../../../rust/crates/vlog/src/vlog/vlog_step.rs"]
mod vlog_step;
#[path = "../../../rust/crates/uring-shell/src/os_backend/os_backend_step.rs"]
mod os_backend_step;
#[path = "../../../rust/crates/uring-shell/src/os_backend/linux/linux_step.rs"]
mod linux_step;

mod laws;

fn main() {}
