//! Passive staging directory and the ports that order its held publications.

use rtdb_typed_model::submit::{AdapterWriter, SubmitGrant};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod balance;
mod directory;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod directory_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stock;
pub(crate) use balance::permits;
pub use directory::{Directory, PreparedStagePart, StagedPart};
pub(crate) use directory::{ReleaseSlot, release_refusal, stored_body};

/// Writer binding and scoped grant established by the adapter before enqueueing an operation.
#[derive(Clone, Copy, Debug)]
pub struct PublicationAdmission {
    pub writer: AdapterWriter,
    pub grant: Option<SubmitGrant>,
    /// The digest of the wire request a Publish orders, as `AdapterSubmitOptions::request` is for a Submit.
    pub request: Option<rtdb_value::hash::Digest>,
}
