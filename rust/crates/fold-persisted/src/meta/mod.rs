#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock;
mod fold_meta;

pub use fold_meta::*;
