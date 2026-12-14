//! A certificate chain as issued: the leaf first, then intermediates.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine;
use rtdb_crypto::{KeyDigest, PublicKey};
use rtdb_value::error::Result;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use x509_parser::{certificate::X509Certificate, extensions::GeneralName, parse_x509_certificate};

use crate::{NodeSubject, SubjectCodec, subject::invalid};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Certificate {
    chain: Vec<CertificateDer<'static>>,
}

/// The parts of a leaf that the rest of this crate needs, read without
/// validating the chain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Leaf {
    pub subject: NodeSubject,
    pub not_before: SystemTime,
    pub not_after: SystemTime,
    pub key: KeyDigest,
}

impl Certificate {
    pub fn new(chain: Vec<CertificateDer<'static>>) -> Result<Self> {
        if chain.is_empty() {
            return Err(invalid("An empty certificate chain"));
        }
        let certificate = Self { chain };
        parse_certificate(&certificate.chain[0])?;
        Ok(certificate)
    }

    pub fn from_pem(pem: &[u8]) -> Result<Self> {
        let chain = CertificateDer::pem_slice_iter(pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| invalid("Invalid certificate PEM"))?;
        Self::new(chain)
    }

    pub fn chain(&self) -> &[CertificateDer<'static>] {
        &self.chain
    }

    pub fn to_pem(&self) -> String {
        self.chain
            .iter()
            .map(|certificate| pem("CERTIFICATE", certificate.as_ref()))
            .collect()
    }

    pub(crate) fn not_before(&self) -> Result<SystemTime> {
        valid_from(&self.chain[0])
    }
}

pub(crate) fn parse_certificate<'a>(der: &'a CertificateDer<'_>) -> Result<X509Certificate<'a>> {
    let (rest, certificate) =
        parse_x509_certificate(der.as_ref()).map_err(|_| invalid("Unparseable certificate"))?;
    if !rest.is_empty() {
        return Err(invalid("Trailing certificate bytes"));
    }
    Ok(certificate)
}

pub(crate) fn valid_from(der: &CertificateDer<'_>) -> Result<SystemTime> {
    instant(parse_certificate(der)?.validity().not_before.timestamp())
}

pub(crate) fn valid_until(der: &CertificateDer<'_>) -> Result<SystemTime> {
    instant(parse_certificate(der)?.validity().not_after.timestamp())
}

pub(crate) fn parse_leaf(der: &CertificateDer<'_>, codec: &dyn SubjectCodec) -> Result<Leaf> {
    let certificate = parse_certificate(der)?;
    let san = certificate
        .subject_alternative_name()
        .map_err(|_| invalid("Malformed subject alternative names"))?
        .ok_or_else(|| invalid("The certificate has no subject alternative names"))?;
    let subject = codec.decode(&mut san.value.general_names.iter().filter_map(|name| match name {
        GeneralName::URI(uri) => Some(*uri),
        _ => None,
    }))?;
    let validity = certificate.validity();
    Ok(Leaf {
        subject,
        not_before: instant(validity.not_before.timestamp())?,
        not_after: instant(validity.not_after.timestamp())?,
        key: PublicKey::from_spki(certificate.public_key().raw)?.digest(),
    })
}

fn instant(seconds: i64) -> Result<SystemTime> {
    u64::try_from(seconds)
        .ok()
        .and_then(|seconds| UNIX_EPOCH.checked_add(Duration::from_secs(seconds)))
        .ok_or_else(|| invalid("A certificate validity bound precedes 1970"))
}

pub(crate) fn pem(label: &str, der: &[u8]) -> String {
    let encoded = base64::engine::general_purpose::STANDARD.encode(der);
    let mut out = format!("-----BEGIN {label}-----\n");
    for line in encoded.as_bytes().chunks(64) {
        out.push_str(std::str::from_utf8(line).expect("base64 is ASCII"));
        out.push('\n');
    }
    out.push_str(&format!("-----END {label}-----\n"));
    out
}
