//! The Arrow IPC files of stored objects: their pages, what a read takes of an event page, and the blocks that an erase puts in place of others.

mod event_projection;
mod file;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_cut;
pub mod pages;
mod prepared;
mod projection;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step;

pub use file::{ArrowFile, PageDecoder, PageProjection, SparseFile, restore_spill_page_schema};
pub use prepared::{encode_padded_page, write_prepared_file};

#[cfg(test)]
mod tests;
