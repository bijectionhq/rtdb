#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod filter_frame;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod filter_step;
pub use filter_frame::{bits_for, read_filter, write_filter};
pub use filter_step::{admits_entry, mark_entry};
#[cfg(verus_keep_ghost)]
pub use filter_step::admits;
pub use filter_frame::{MAX_BITS, Misread, stated_bits};
pub use filter_step::{admits_iid, mark_iid};
