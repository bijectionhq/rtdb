#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/deploy/src/aws_credentials/life_step.rs"]
mod life_step;
#[path = "../../../rust/crates/keys/src/keyrings/keyring/keyring_step.rs"]
mod keyring_step;
#[path = "../../../rust/crates/cell/src/lifecycle/copy_export_step.rs"]
mod copy_export_step;
#[path = "../../../rust/crates/deploy/src/aws_credentials/credential_step.rs"]
mod credential_step;
#[path = "../../../rust/crates/grpc/src/origin_step.rs"]
mod origin_step;
#[path = "../../../rust/crates/keys/src/keyrings/keyring/rotation_step.rs"]
mod rotation_step;
#[path = "../../../rust/crates/tx/src/transact/peer_step.rs"]
mod peer_step;
#[path = "../../../rust/crates/typed/src/maintained/joined_buckets_step.rs"]
mod joined_buckets_step;

mod laws;

fn main() {}
