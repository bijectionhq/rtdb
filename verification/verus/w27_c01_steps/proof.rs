#![feature(proc_macro_hygiene)]

extern crate self as rtdb_effects;

#[path = "../../../rust/crates/effects/src/actor/exclusive.rs"]
pub mod exclusive;
pub mod actor { pub use crate::exclusive; }

#[path = "../../../rust/crates/host/src/driver/supervision.rs"]
mod supervision;
use supervision::{HostAct, HostSource, Supervising};
use supervision::supervision_step;

#[path = "../../../rust/crates/storage-encoding/src/merkle_bounds.rs"]
mod merkle_bounds;

pub type Hash = [u8; 32];
#[path = "../../../rust/crates/storage-encoding/src/merkle/shape.rs"]
mod shape;
#[path = "../../../rust/crates/storage-encoding/src/merkle/opening.rs"]
mod opening;

#[path = "../../../rust/crates/writer/src/pipeline/fork/projection_step.rs"]
mod projection_step;
#[path = "../../../rust/crates/writer/src/speculation/candidate_step.rs"]
mod candidate_step;

mod laws;

fn main() {}
