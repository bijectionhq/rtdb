//! The writer derives automatic expiry from the folded expiry tables.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expiry_w35_step;
mod invitation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod invitation_step;
mod owner;
pub use invitation::ExpiryInvitation;
pub(super) use owner::{OwnerExpiry, STUCK_RETRY, never_fits};

use rtdb_fold_persisted::HeadState;
use rtdb_typed_index::seek as index;
use {rtdb_value::error::Anomaly, rtdb_storage_encoding::id::TableRef};

use super::WriterCore;


/// Delay before retrying a failed seek/append or checking a keeper clock behind the local wall clock.
pub(super) const CLOCK_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

pub fn expiry_indexes(head: &HeadState) -> impl Iterator<Item = &TableRef> {
    head.meta.tables(head.cut().basis)
        .map(|(table, _)| table)
        .filter(move |table| index::expiry_table(table).is_some() && holds_rows(head, table))
}

/// Whether `head` holds rows of `table` in memory or in its catalog.
fn holds_rows(head: &HeadState, table: &TableRef) -> bool {
    let snapshot = head.snapshot();
    expiry_w35_step::holds_rows(
        snapshot.iter_segments(table).next().is_some(),
        head.catalog().flushed(table).is_some(),
        snapshot.trie_catalog().has_current_tries(table),
    )
}


pub fn sweep_error(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::EXPIRY_SWEEP, message)
}
