//! Signed floor and purge evidence and the verifier of a reply's cut evidence.
//!
//! The caller supplies the pool signer for signing or the selected signer slot for verification.
//! After verification, the caller checks the returned cell and pool against the expected scope.
//! [`certificate`] judges a reply's cut certificate or single-log evidence (R79 §3.3).
//! Custody dependency evidence uses the opening admitted for its cut.

use rtdb_crypto::cbor::Writer;

pub mod answer;
pub mod audit;
pub mod certificate;
pub mod clock_bounds;
pub mod commit;
pub mod cut;
pub mod database_end;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_end_step;
pub mod failover;
pub mod floors;
pub mod fork_discard;
#[path = "../../../wire/limit.rs"]
pub mod limit;
pub mod lineage;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod observation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_step;
pub mod pool_signer;
pub mod purge;
pub mod read_selection;
pub mod reply;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reply_step;
pub mod request;
pub mod recovery_certificate;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod recovery_certificate_step;
pub mod recovery_certificate_read;
pub mod recovery_envelope;
pub mod member_read;

pub mod edep;

pub mod routes;
pub mod retired_wire;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retired_wire_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seal_step;

/// The bytes that `fill` writes.
fn cbor(fill: impl FnOnce(&mut Writer) -> &mut Writer) -> Vec<u8> {
    let mut out = Writer::new();
    fill(&mut out);
    out.finish()
}
