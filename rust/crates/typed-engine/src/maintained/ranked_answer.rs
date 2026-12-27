//! The snapshot of a maintained ranked watch, and its digest.

mod layout;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout_step;
mod leaf;

pub use layout::{RankedEntry, RankedSnapshot};
pub(crate) use layout::digest;
