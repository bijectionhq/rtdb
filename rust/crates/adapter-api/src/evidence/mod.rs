//! Signed floor and purge evidence and the verifier of a reply's cut evidence.
//!
//! The caller supplies the pool signer for signing or the selected signer slot for verification.
//! After verification, the caller checks the returned cell and pool against the expected scope.
//! [`certificate`] judges a reply's cut certificate or single-log evidence (R79 §3.3).
//! Custody dependency evidence uses the opening admitted for its cut.

use std::convert::Infallible;

use minicbor::{Encoder, encode::Error};

pub mod answer;
pub mod audit;
pub mod certificate;
pub mod clock_bounds;
pub mod commit;
pub mod cut;
pub mod database_end;
pub mod floors;
pub mod observation;
pub mod publication;
pub mod purge;
pub mod read_selection;
pub mod reply;
pub mod request;
pub mod recovery_certificate;
pub mod recovery_certificate_read;
pub mod member_read;

pub mod edep;

pub mod retired_wire;

/// The bytes that `fill` writes.
#[allow(clippy::expect_used, reason = "A write to a Vec cannot fail, and no statement here encodes a value that refuses.")]
fn cbor(fill: impl FnOnce(&mut Encoder<Vec<u8>>) -> Result<&mut Encoder<Vec<u8>>, Error<Infallible>>) -> Vec<u8> {
    let mut encoder = Encoder::new(Vec::new());
    fill(&mut encoder).expect("Vec write");
    encoder.into_writer()
}
