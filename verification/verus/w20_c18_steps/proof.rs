#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/grpc/src/login_step.rs"]
mod login_step;
#[path = "../../../rust/crates/query/src/operators/vectorized_join/vectorized_join_step.rs"]
mod vectorized_join_step;
#[path = "../../../rust/crates/lang/src/functions/spatial_step.rs"]
mod spatial_step;
#[path = "../../../rust/crates/query/src/query_cpu_step.rs"]
mod query_cpu_step;
#[path = "../../../rust/crates/storage-encoding/src/read_token_step.rs"]
mod read_token_step;
#[path = "../../../rust/crates/keys/src/keyrings/ggm_step.rs"]
mod ggm_step;

mod laws;

fn main() {}
