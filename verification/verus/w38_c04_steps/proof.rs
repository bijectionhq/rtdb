#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/wire/src/status/plain/plain_step.rs"]
mod plain_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/recovery_certificate_read/recovery_certificate_read_w38_step.rs"]
mod recovery_certificate_read_w38_step;
#[path = "../../../rust/crates/typed/src/submit/sorts.rs"]
mod sorts;

mod laws;

fn main() {}
