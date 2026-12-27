#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod keyset;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod observed;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod step_parts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page;
pub(crate) mod position;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod selection;

pub use selection::ordered_position;
