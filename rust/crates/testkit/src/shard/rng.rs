//! The harness's one source of choice: a small generator seeded per component, so a seed names one run and each part
//! of a run (workload, placement, schedule) draws from its own stream.
//!
//! The component mix is `rtdb_simulation::plan::component_seed`'s (SplitMix64 over the seed and the component), so a
//! seed means the same here as in the cell simulations. The crate graph keeps the two test-support roots apart (no
//! normal edge between `testkit` and `simulation`), so it is restated rather than imported.

/// SplitMix64 of `seed` under `component`, as the cell simulations derive their component seeds.
pub fn component_seed(seed: u64, component: u64) -> u64 {
    let seed = seed.wrapping_add(component.wrapping_mul(0xA24B_AED4_963E_E407));
    let mixed = (seed ^ 0x5DEE_CE66_D1CE_4E5B).wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    mixed ^ (mixed >> 31)
}

/// The components a run draws from, each its own stream under the run's seed.
pub mod component {
    pub const WORKLOAD: u64 = 1;
    pub const PLACEMENT: u64 = 2;
    pub const SCHEDULE: u64 = 3;
    pub const SPLITS: u64 = 4;
    pub const LINKS: u64 = 5;
}

/// A deterministic xorshift generator. Never zero.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rng(u64);

impl Rng {
    /// The stream of `component` under `seed`.
    pub fn of(seed: u64, component: u64) -> Self {
        Self(component_seed(seed, component) | 1)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// A draw in `0..bound`, 0 for an empty bound.
    pub fn below(&mut self, bound: u64) -> u64 {
        if bound == 0 { 0 } else { self.next_u64() % bound }
    }

    /// An index into a collection of `len` items, 0 for an empty one.
    pub fn index(&mut self, len: usize) -> usize {
        self.below(len as u64) as usize
    }

    /// True with probability `per_mille / 1000`.
    pub fn chance(&mut self, per_mille: u32) -> bool {
        self.below(1_000) < u64::from(per_mille)
    }

    /// An index drawn with the given weights, `None` when every weight is 0.
    pub fn weighted(&mut self, weights: &[u32]) -> Option<usize> {
        let total: u64 = weights.iter().map(|&weight| u64::from(weight)).sum();
        if total == 0 { return None; }
        let mut draw = self.below(total);
        for (index, &weight) in weights.iter().enumerate() {
            if draw < u64::from(weight) { return Some(index); }
            draw -= u64::from(weight);
        }
        None
    }

    /// Shuffles `items` in place (Fisher-Yates).
    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for index in (1..items.len()).rev() {
            let other = self.index(index + 1);
            items.swap(index, other);
        }
    }
}
