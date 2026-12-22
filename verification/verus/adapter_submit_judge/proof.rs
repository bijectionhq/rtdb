#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/judge/judge_step.rs"]
mod production;

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;
#[path = "../../../rust/crates/typed/src/submit/erasure.rs"]
mod erasure;
#[path = "../../../rust/crates/typed/src/submit/fit.rs"]
mod fit;
#[path = "../../../rust/crates/typed/src/bound/exposure.rs"]
mod exposure;
#[path = "../../../rust/crates/typed/src/judge/bounds/prefix.rs"]
mod prefix;
#[path = "../../../rust/crates/value/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/typed/src/bound/scope.rs"]
mod scope;

#[path = "../../../rust/crates/index/src/kept_total/coverage.rs"]
mod coverage;

mod laws;

fn main() {}
