//! Pool-signed floor and purge receipts for the data protocol, and the one verifier of a reply's cut evidence.
//!
//! The caller supplies the pool signer for signing or the selected signer slot for verification.
//! After verification, the caller checks the returned cell and pool against the expected scope.
//! [`certificate`] judges a reply's cut certificate or single-log evidence (R79 §3.3).

pub mod certificate;
pub mod floors;
pub mod globals;
pub mod publication;
pub mod purge;
pub mod read_selection;
pub mod member_read;
pub mod tenancy;
