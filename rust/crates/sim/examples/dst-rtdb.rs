#![recursion_limit = "256"]

//! The simulations of RTDB as a program for `stack dst`. It is an example because only those may use what tests use.

#[path = "../tests/cluster/mod.rs"]
mod cluster;

use std::process::ExitCode;

use dst_engine::program::{main as program, suite};

fn main() -> ExitCode {
    program(&[suite("rtdb-cluster", cluster::DEPTH, cluster::MUST, cluster::start)
        .leaves_out(&["dst_engine"])
        .model_states(cluster::MODEL_STATES)], &dst_engine::Catalogue::linked())
}
