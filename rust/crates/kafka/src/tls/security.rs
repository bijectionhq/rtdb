#[cfg(test)]
use std::ptr;
use foreign_types::ForeignTypeRef;
#[cfg(test)]
use foreign_types::ForeignType;
use openssl::{nid::Nid, pkey::{Id, PKeyRef, Public}, x509::X509Ref};
#[cfg(test)]
use openssl::asn1::Asn1BitString;
use rtdb_value::error::Result;
use super::invalid;

mod client;
pub(crate) use client::java_client_chain_eligible;
mod peer;
pub(crate) use peer::permits_client_certificate;
mod native;
pub(crate) use native::configure as configure_native;

#[derive(Clone, Copy)]
struct Key { algorithm: Id, bits: Option<u32> }
impl Key {
    fn of(key: &PKeyRef<Public>) -> Self {
        let algorithm = key.id();
        let missing = algorithm == Id::DSA && unsafe { EVP_PKEY_missing_parameters(key.as_ptr()) } != 0;
        Self { algorithm, bits: if missing { None } else { Some(key.bits()) } }
    }
    fn check(self) -> Result<()> {
        let minimum = match self.algorithm { Id::RSA | Id::DSA | Id::DH | Id::DHX => 1024, Id::EC => 224, _ => return Ok(()) };
        if self.bits.is_some_and(|bits| bits < minimum) { return Err(invalid("TLS certificate public key is disabled by the pinned Java security policy")); }
        Ok(())
    }
    fn inherit(self, issuer: Option<Self>) -> Result<Self> {
        if self.algorithm == Id::DSA && self.bits.is_none() {
            if let Some(issuer) = issuer {
                if issuer.algorithm != Id::DSA || issuer.bits.is_none() { return Err(invalid("TLS DSA certificate cannot inherit issuer parameters")); }
                return Ok(Self { bits: issuer.bits, ..self });
            }
        }
        Ok(self)
    }
}

pub(crate) fn verify_public_key(certificate: &X509Ref) -> Result<()> {
    Key::of(certificate.public_key().map_err(invalid)?.as_ref()).check()
}

#[cfg(test)]
pub(crate) fn verify_client_chain(chain: &[&X509Ref]) -> Result<()> {
    verify_client_chain_with_usage(chain, |certificate| key_usage(certificate).map_err(super::TlsConfigError::from_invalid_anomaly))
        .map_err(super::TlsConfigError::into_anomaly)
}

fn verify_client_chain_with_usage(chain: &[&X509Ref], usage: impl Fn(&X509Ref) -> super::TlsConfigResult<()>) -> super::TlsConfigResult<()> {
    let mut issuer: Option<Key> = None;
    for certificate in chain.iter().rev() {
        usage(certificate)?;
        signature(certificate).map_err(super::TlsConfigError::from_invalid_anomaly)?;
        let key = Key::of(certificate.public_key().map_err(super::TlsConfigError::invalid)?.as_ref());
        key.check().map_err(super::TlsConfigError::from_invalid_anomaly)?;
        if let Some(issuer) = issuer { issuer.check().map_err(super::TlsConfigError::from_invalid_anomaly)?; }
        issuer = Some(key.inherit(issuer).map_err(super::TlsConfigError::from_invalid_anomaly)?);
    }
    Ok(())
}

#[cfg(test)]
fn key_usage(certificate: &X509Ref) -> Result<()> {
    let mut critical = -1;
    let usage = unsafe { openssl_sys::X509_get_ext_d2i(certificate.as_ptr(), Nid::KEY_USAGE.as_raw(), &mut critical, ptr::null_mut()) };
    if usage.is_null() {
        return if critical == -1 { Ok(()) } else { Err(invalid("TLS certificate has an invalid key-usage extension")) };
    }
    let usage = unsafe { Asn1BitString::from_ptr(usage.cast()) };
    if usage.as_slice().first().is_none_or(|bits| bits & 0xfe == 0) { return Err(invalid("TLS certificate key usage permits no cryptographic primitive")); }
    Ok(())
}

fn signature(certificate: &X509Ref) -> Result<()> {
    let algorithm = certificate.signature_algorithm().object().nid();
    if let Some(algorithms) = algorithm.signature_algorithms()
        && matches!(algorithms.digest, Nid::MD2 | Nid::MD5)
    {
        return Err(invalid("TLS certificate digest is disabled by the pinned Java security policy"));
    }
    Ok(())
}

unsafe extern "C" { fn EVP_PKEY_missing_parameters(key: *const openssl_sys::EVP_PKEY) -> i32; }

#[cfg(test)]
mod tests;
