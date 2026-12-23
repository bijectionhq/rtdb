//! The snapshot of a maintained ranked watch, and its digest.

mod layout;
mod leaf;

pub use layout::{RankedEntry, RankedSnapshot};
pub(crate) use layout::digest;
