//! Trust-anchor validation shared by client evidence and process certificates.
use rtdb_net::tls::validation::PeerChainVerifier;
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{CertificateDer, pem::PemObject};

pub(crate) fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_domain::errors::INVALID_CERTIFICATE, message)
}

pub(crate) fn parse(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    CertificateDer::pem_slice_iter(pem)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| invalid("Invalid trust anchor PEM"))
}

pub(crate) fn verifier(roots: &[CertificateDer<'_>]) -> Result<PeerChainVerifier> {
    if !crate::trust_step::has_anchor(roots.len()) {
        return Err(invalid("No trust anchors"));
    }
    PeerChainVerifier::new(roots).map_err(|_| invalid("Invalid trust anchor"))
}
