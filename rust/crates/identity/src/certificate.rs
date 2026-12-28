//! A certificate chain as issued: the leaf first, then intermediates.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bijection_effects::WallTime;
use rtdb_net::tls::pem;
use rtdb_crypto::{KeyDigest, PublicKey};
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{CertificateDer, pem::PemObject};
use x509_parser::{certificate::X509Certificate, extensions::GeneralName, parse_x509_certificate};

use crate::peer_step;
use rtdb_identity_records::{NodeSubject, SubjectCodec, names_step::{self, Name}, subject::invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certificate_step;
use certificate_step::{Issuer, NameRefusal};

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
        parse_certificate(leaf(&chain)?)?;
        Ok(Self { chain })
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
            .map(|certificate| pem::encode("CERTIFICATE", certificate.as_ref()))
            .collect()
    }

    pub(crate) fn not_before(&self) -> Result<SystemTime> {
        valid_from(leaf(&self.chain)?)
    }
}

/// The certificate of the peer itself, which a chain begins with.
pub(crate) fn leaf<'a, 'der>(chain: &'a [CertificateDer<'der>]) -> Result<&'a CertificateDer<'der>> {
    chain.first().ok_or_else(|| invalid("An empty certificate chain"))
}

pub(crate) fn parse_certificate<'a>(der: &'a CertificateDer<'_>) -> Result<X509Certificate<'a>> {
    let (rest, certificate) =
        parse_x509_certificate(der.as_ref()).map_err(|_| invalid("Unparseable certificate"))?;
    if !certificate_step::is_whole(rest.len()) {
        return Err(invalid("Trailing certificate bytes"));
    }
    Ok(certificate)
}

fn general_names<'a, 'der>(certificate: &'a X509Certificate<'der>) -> Result<&'a [GeneralName<'der>]> {
    let san = certificate.subject_alternative_name()
        .map_err(|_| invalid("Malformed subject alternative names"))?
        .ok_or_else(|| invalid("The certificate has no subject alternative names"))?;
    Ok(&san.value.general_names)
}

/// The alternative names of a certificate as plain values. None is left out.
pub(crate) fn alternative_names<'der>(certificate: &X509Certificate<'der>) -> Result<Vec<Name<'der>>> {
    Ok(general_names(certificate)?.iter().map(|name| match name {
        GeneralName::URI(uri) => Name::Uri(uri.as_bytes()),
        GeneralName::DNSName(_) | GeneralName::RFC822Name(_) | GeneralName::IPAddress(_) | GeneralName::DirectoryName(_) => Name::Known,
        GeneralName::OtherName(..) | GeneralName::X400Address(_) | GeneralName::EDIPartyName(_) | GeneralName::RegisteredID(_) => Name::Foreign,
        GeneralName::Invalid(..) => Name::Unreadable,
    }).collect())
}

/// Every URI of a certificate of our own issuers, where all of its alternative names were understood.
pub(crate) fn uris<'der>(certificate: &X509Certificate<'der>) -> Result<Vec<&'der str>> {
    admitted_uris(certificate, Issuer::Ours)
}

/// Every URI of a certificate of a customer's issuer, which can carry names for other programs.
pub(crate) fn client_uris<'der>(certificate: &X509Certificate<'der>) -> Result<Vec<&'der str>> {
    admitted_uris(certificate, Issuer::Customer)
}

fn admitted_uris<'der>(certificate: &X509Certificate<'der>, issuer: Issuer) -> Result<Vec<&'der str>> {
    let names = alternative_names(certificate)?;
    match certificate_step::name_refusal(issuer, names_step::all_understood(&names), names_step::all_readable(&names)) {
        None => every_uri(certificate),
        Some(NameRefusal::Unknown) => Err(invalid("The certificate carries a name of an unknown form")),
        Some(NameRefusal::Unreadable) => Err(invalid("The certificate carries a name that cannot be read")),
    }
}

fn every_uri<'der>(certificate: &X509Certificate<'der>) -> Result<Vec<&'der str>> {
    Ok(general_names(certificate)?.iter().filter_map(|name| match name {
        GeneralName::URI(uri) => Some(*uri),
        _ => None,
    }).collect())
}

/// The text of a part of a URI.
pub(crate) fn text(value: &[u8]) -> Result<&str> {
    std::str::from_utf8(value).map_err(|_| invalid("A certificate URI is no text"))
}

pub(crate) fn valid_from(der: &CertificateDer<'_>) -> Result<SystemTime> {
    instant(parse_certificate(der)?.validity().not_before.timestamp())
}

pub(crate) fn valid_until(der: &CertificateDer<'_>) -> Result<SystemTime> {
    instant(parse_certificate(der)?.validity().not_after.timestamp())
}

/// The end of a chain: that of its certificate that ends first.
pub(crate) fn chain_end(chain: &[CertificateDer<'_>]) -> Result<SystemTime> {
    let ends = chain.iter().map(valid_until).collect::<Result<Vec<_>>>()?;
    let micros: Vec<i64> = ends.iter().map(|end| WallTime::from_system_time(*end).as_micros()).collect();
    peer_step::first_end(&micros).and_then(|first| ends.get(first)).copied()
        .ok_or_else(|| invalid("An empty certificate chain"))
}

pub(crate) fn parse_leaf(der: &CertificateDer<'_>, codec: &dyn SubjectCodec) -> Result<Leaf> {
    let certificate = parse_certificate(der)?;
    let subject = codec.decode(&mut uris(&certificate)?.into_iter())?;
    let validity = certificate.validity();
    let bounds = certificate_step::bounds_since_epoch(validity.not_before.timestamp(), validity.not_after.timestamp());
    let (not_before, not_after) = bounds.ok_or_else(out_of_time)?;
    Ok(Leaf {
        subject,
        not_before: at_second(not_before)?,
        not_after: at_second(not_after)?,
        key: PublicKey::from_spki(certificate.public_key().raw)?.digest(),
    })
}

fn instant(seconds: i64) -> Result<SystemTime> {
    at_second(certificate_step::since_epoch(seconds).ok_or_else(out_of_time)?)
}

fn at_second(since_epoch: u64) -> Result<SystemTime> {
    UNIX_EPOCH.checked_add(Duration::from_secs(since_epoch)).ok_or_else(out_of_time)
}

fn out_of_time() -> Anomaly {
    invalid("A certificate validity bound precedes 1970")
}
