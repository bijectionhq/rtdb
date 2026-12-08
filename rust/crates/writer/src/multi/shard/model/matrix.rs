//! The scenario matrix (SHARD-v1 §10 "N-shard testkit"): one scenario, run at N ∈ {1, 2, 4}, each over several seeds.
//!
//! A [`Topology`] is the shard count, a seed and the number of splits to draw mid-run. Its placement puts the declared
//! `PLACE BY` tables' prefix space at random on the N shards; undeclared tables stay at `HOME`. At N = 1 there is no
//! placement and no split, and the scenario must behave exactly as today.
//!
//! [`shard_matrix!`](crate::multi::shard::model::matrix::shard_matrix) turns a scenario into one test per shard count. The seed count comes from
//! `RTDB_SHARD_SEEDS` (default 8), so the final pass can widen it without editing tests.

use std::future::Future;

use super::harness::Config;
use super::placement::Placement;
use super::rng::{Rng, component};

/// The shard counts every scenario runs at.
pub const SHARD_COUNTS: [u32; 3] = [1, 2, 4];

/// Splits a topology draws during a run at N > 1.
pub const SPLITS: u32 = 2;

/// One cell of the matrix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Topology {
    pub shards: u32,
    pub seed: u64,
    pub splits: u32,
}

impl Topology {
    pub fn new(shards: u32, seed: u64) -> Self {
        let shards = shards.max(1);
        Self { shards, seed, splits: if shards > 1 { SPLITS } else { 0 } }
    }

    /// N = 1, where every new path must be inert.
    pub fn is_base_case(&self) -> bool {
        self.shards == 1
    }

    /// The topology's placement of the declared tables, under home epoch `home_epoch`.
    pub fn placement(&self, home_epoch: u64) -> Placement {
        Placement::random(self.shards, home_epoch, &mut Rng::of(self.seed, component::PLACEMENT))
    }

    /// The harness configuration of this topology.
    pub fn config(&self) -> Config {
        Config::new(self.shards, self.seed).with_splits(self.splits)
    }
}

/// How many seeds each shard count runs: `RTDB_SHARD_SEEDS`, 8 by default.
pub fn seed_count() -> u64 {
    std::env::var("RTDB_SHARD_SEEDS").ok().and_then(|seeds| seeds.parse().ok()).filter(|&seeds| seeds > 0).unwrap_or(8)
}

/// The topologies of one shard count.
pub fn topologies(shards: u32) -> impl Iterator<Item = Topology> {
    (1..=seed_count()).map(move |seed| Topology::new(shards, seed))
}

/// Runs `scenario` at every topology of `shards` shards, naming the topology of a failure.
pub fn run_matrix(shards: u32, scenario: impl Fn(Topology)) {
    for topology in topologies(shards) {
        eprintln!("shard matrix: {topology:?}");
        scenario(topology);
    }
}

/// Runs an async scenario to completion on a fresh current-thread runtime.
pub fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a test runtime builds").block_on(future)
}

/// Expands a scenario `fn name(topology) { … }` (or `async fn`) into a module `name` with the tests `n1`, `n2` and
/// `n4`, each running the scenario at that shard count over every seed.
macro_rules! shard_matrix {
    ($(#[$meta:meta])* fn $name:ident($topology:ident) $body:block) => {
        $(#[$meta])*
        mod $name {
            #[allow(unused_imports)]
            use super::*;

            fn scenario($topology: $crate::multi::shard::model::matrix::Topology) $body

            #[test]
            fn n1() { $crate::multi::shard::model::matrix::run_matrix(1, scenario) }

            #[test]
            fn n2() { $crate::multi::shard::model::matrix::run_matrix(2, scenario) }

            #[test]
            fn n4() { $crate::multi::shard::model::matrix::run_matrix(4, scenario) }
        }
    };
    ($(#[$meta:meta])* async fn $name:ident($topology:ident) $body:block) => {
        $(#[$meta])*
        mod $name {
            #[allow(unused_imports)]
            use super::*;

            async fn scenario($topology: $crate::multi::shard::model::matrix::Topology) $body

            fn blocking(topology: $crate::multi::shard::model::matrix::Topology) { $crate::multi::shard::model::matrix::block_on(scenario(topology)) }

            #[test]
            fn n1() { $crate::multi::shard::model::matrix::run_matrix(1, blocking) }

            #[test]
            fn n2() { $crate::multi::shard::model::matrix::run_matrix(2, blocking) }

            #[test]
            fn n4() { $crate::multi::shard::model::matrix::run_matrix(4, blocking) }
        }
    };
}

pub(crate) use shard_matrix;
