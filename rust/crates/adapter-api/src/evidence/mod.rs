//! Pool-signed floor and purge receipts for the data protocol.
//!
//! The caller supplies the pool signer for signing or the selected signer slot for verification.
//! After verification, the caller checks the returned cell and pool against the expected scope.

pub mod floors;
pub mod publication;
pub mod purge;
