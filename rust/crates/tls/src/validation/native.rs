use std::{ffi::{c_char, c_void}, ptr, sync::{Arc, OnceLock}, time::SystemTime};

use foreign_types::{ForeignType, ForeignTypeRef};
use openssl::{error::ErrorStack, ex_data::Index, ssl::{Ssl, SslContextBuilder, SslRef}, stack::{Stack, StackRef}, x509::{X509, X509NameRef, X509Ref}};
use rtdb_budget::memory::MemoryReservation;
use rtdb_value::error::{Anomaly, Result};
use rustls::pki_types::{CertificateDer, UnixTime};
use webpki::{EndEntityCert, KeyUsage};

use super::PeerChainVerifier;

/// Install the webpki path validator on an OpenSSL client context.
///
/// The reservation must outlive the context and every connection created from it.
pub unsafe fn configure_outbound(context: &mut SslContextBuilder, budget: &Arc<MemoryReservation>) -> Result<()> {
    charges_index()?;
    unsafe { SSL_CTX_set_cert_verify_callback(context.as_ptr(), Some(verify), Arc::as_ptr(budget).cast_mut().cast()); }
    Ok(())
}

unsafe extern "C" fn verify(context: *mut openssl_sys::X509_STORE_CTX, opaque: *mut c_void) -> i32 {
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let reservation = unsafe { &*opaque.cast::<MemoryReservation>() };
        unsafe { verify_context(context, reservation) }
    }));
    match result {
        Ok(Ok(())) => 1,
        _ => {
            unsafe { openssl_sys::X509_STORE_CTX_set_error(context, openssl_sys::X509_V_ERR_APPLICATION_VERIFICATION); }
            0
        }
    }
}

unsafe fn verify_context(context: *mut openssl_sys::X509_STORE_CTX, reservation: &MemoryReservation) -> Result<()> {
    let parameters = unsafe { X509_STORE_CTX_get0_param(context) };
    if parameters.is_null() {
        return Err(invalid("TLS verification parameters are absent"));
    }
    let flags = unsafe { openssl_sys::X509_VERIFY_PARAM_get_flags(parameters) };
    if flags & (openssl_sys::X509_V_FLAG_CRL_CHECK | openssl_sys::X509_V_FLAG_CRL_CHECK_ALL) != 0 {
        return Err(invalid("The native TLS path verifier does not support OpenSSL CRL flags"));
    }
    let leaf = unsafe { X509_STORE_CTX_get0_cert(context) };
    if leaf.is_null() {
        return Err(invalid("TLS peer supplied no certificate"));
    }
    let leaf = unsafe { X509Ref::from_ptr(leaf) };
    let untrusted = unsafe { X509_STORE_CTX_get0_untrusted(context) };
    let untrusted = (!untrusted.is_null()).then(|| unsafe { StackRef::<X509>::from_ptr(untrusted) });
    let candidates = || untrusted.into_iter().flatten().filter(|certificate| certificate.as_ptr() != leaf.as_ptr());
    let bound = std::iter::once(leaf).chain(candidates()).try_fold(65_536usize, certificate_bound)?;
    let memory = reservation.budget();
    let charge = memory.reserve(bound)?;
    let intermediates = candidates().map(encode).collect::<Result<Vec<_>>>()?;
    let leaf_der = encode(leaf)?;

    // The store is the only source of trust anchors. Lookups also load hashed CA directories.
    let mut issuer_names = Vec::<&X509NameRef>::new();
    let mut root_charges = Vec::new();
    let mut native_roots = Vec::new();
    let mut roots = Vec::new();
    for certificate in std::iter::once(leaf).chain(candidates()) {
        let issuer = certificate.issuer_name();
        if issuer_names.iter().any(|name| name.as_ptr() == issuer.as_ptr()
            || unsafe { openssl_sys::X509_NAME_cmp(name.as_ptr(), issuer.as_ptr()) } == 0)
        {
            continue;
        }
        issuer_names.push(issuer);
        let matches = unsafe { X509_STORE_CTX_get1_certs(context, issuer.as_ptr()) };
        if matches.is_null() {
            continue;
        }
        let matches = unsafe { Stack::<X509>::from_ptr(matches) };
        let bound = matches.iter().try_fold(0, certificate_bound)?;
        root_charges.push(memory.reserve(bound)?);
        for anchor in matches {
            roots.push(encode(&anchor)?);
            native_roots.push(anchor);
        }
    }
    let verifier = PeerChainVerifier::new(&roots).map_err(invalid)?;
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_err(invalid)?;
    let certificate = EndEntityCert::try_from(&leaf_der).map_err(invalid)?;
    let path = verifier.verify_path(&certificate, &intermediates, UnixTime::since_unix_epoch(now), KeyUsage::server_auth())
        .map_err(invalid)?;
    let anchor_index = verifier.roots.roots.iter().position(|anchor| ptr::eq(anchor, path.anchor()))
        .ok_or_else(|| invalid("TLS verifier returned an unknown trust anchor"))?;
    unsafe { verify_names(context, leaf)?; }

    let intermediates = path.intermediate_certificates()
        .map(|certificate| X509::from_der(certificate.der().as_ref()).map_err(invalid))
        .collect::<Result<Vec<_>>>()?;
    let path = std::iter::once(leaf).chain(intermediates.iter().map(X509::as_ref))
        .chain(std::iter::once(native_roots[anchor_index].as_ref()));
    unsafe { retain_chain(context, path, charge) }
}

fn encode(certificate: &X509Ref) -> Result<CertificateDer<'static>> {
    certificate.to_der().map(CertificateDer::from).map_err(invalid)
}

fn certificate_bound(bytes: usize, certificate: &X509Ref) -> Result<usize> {
    let length = unsafe { openssl_sys::i2d_X509(certificate.as_ptr(), ptr::null_mut()) };
    usize::try_from(length).ok().filter(|length| *length > 0)
        .and_then(|length| length.checked_mul(32)).and_then(|length| bytes.checked_add(length))
        .ok_or_else(|| invalid("TLS peer chain exceeds allocation range"))
}

fn invalid(cause: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect("xtdb.kafka/invalid-tls-config", cause.to_string())
}

unsafe fn retain_chain<'a>(context: *mut openssl_sys::X509_STORE_CTX, verified: impl IntoIterator<Item = &'a X509Ref>, charge: Arc<MemoryReservation>) -> Result<()> {
    let mut chain = Stack::new().map_err(invalid)?;
    for certificate in verified { chain.push(certificate.to_owned()).map_err(invalid)?; }
    let ssl = unsafe { openssl_sys::X509_STORE_CTX_get_ex_data(context, openssl_sys::SSL_get_ex_data_X509_STORE_CTX_idx()) }.cast::<openssl_sys::SSL>();
    if ssl.is_null() { return Err(invalid("TLS verifier has no owning connection")); }
    let ssl = unsafe { SslRef::from_ptr_mut(ssl) };
    let index = charges_index()?;
    if let Some(charges) = ssl.ex_data_mut(index) { charges.push(charge); } else { ssl.set_ex_data(index, vec![charge]); }
    unsafe { X509_STORE_CTX_set0_verified_chain(context, chain.as_ptr()); }
    std::mem::forget(chain);
    unsafe { openssl_sys::X509_STORE_CTX_set_error(context, openssl_sys::X509_V_OK); }
    Ok(())
}

fn charges_index() -> Result<Index<Ssl, Vec<Arc<MemoryReservation>>>> {
    static INDEX: OnceLock<std::result::Result<Index<Ssl, Vec<Arc<MemoryReservation>>>, ErrorStack>> = OnceLock::new();
    INDEX.get_or_init(Ssl::new_ex_index).as_ref().copied().map_err(invalid)
}

unsafe fn verify_names(context: *mut openssl_sys::X509_STORE_CTX, certificate: &X509Ref) -> Result<()> {
    let parameters = unsafe { X509_STORE_CTX_get0_param(context) };
    if parameters.is_null() { return Err(invalid("TLS verification parameters are absent")); }
    let flags = unsafe { X509_VERIFY_PARAM_get_hostflags(parameters) };
    let mut host = unsafe { X509_VERIFY_PARAM_get0_host(parameters, 0) };
    let mut matched = host.is_null();
    let mut index = 0;
    while !host.is_null() {
        matched |= unsafe { openssl_sys::X509_check_host(certificate.as_ptr(), host, 0, flags, ptr::null_mut()) } == 1;
        index += 1;
        host = unsafe { X509_VERIFY_PARAM_get0_host(parameters, index) };
    }
    if !matched { return Err(invalid("TLS server hostname does not match its certificate")); }
    let address = unsafe { X509_VERIFY_PARAM_get1_ip_asc(parameters) };
    if !address.is_null() {
        let matched = unsafe { openssl_sys::X509_check_ip_asc(certificate.as_ptr(), address, 0) } == 1;
        unsafe { openssl_sys::OPENSSL_free(address.cast()); }
        if !matched { return Err(invalid("TLS server IP address does not match its certificate")); }
    }
    Ok(())
}

unsafe extern "C" {
    fn SSL_CTX_set_cert_verify_callback(context: *mut openssl_sys::SSL_CTX, callback: Option<unsafe extern "C" fn(*mut openssl_sys::X509_STORE_CTX, *mut c_void) -> i32>, opaque: *mut c_void);
    fn X509_STORE_CTX_get0_cert(context: *const openssl_sys::X509_STORE_CTX) -> *mut openssl_sys::X509;
    fn X509_STORE_CTX_get0_untrusted(context: *const openssl_sys::X509_STORE_CTX) -> *mut openssl_sys::stack_st_X509;
    fn X509_STORE_CTX_get1_certs(context: *mut openssl_sys::X509_STORE_CTX, name: *const openssl_sys::X509_NAME) -> *mut openssl_sys::stack_st_X509;
    fn X509_STORE_CTX_get0_param(context: *const openssl_sys::X509_STORE_CTX) -> *mut openssl_sys::X509_VERIFY_PARAM;
    fn X509_STORE_CTX_set0_verified_chain(context: *mut openssl_sys::X509_STORE_CTX, chain: *mut openssl_sys::stack_st_X509);
    fn X509_VERIFY_PARAM_get_hostflags(parameters: *const openssl_sys::X509_VERIFY_PARAM) -> u32;
    fn X509_VERIFY_PARAM_get0_host(parameters: *mut openssl_sys::X509_VERIFY_PARAM, index: i32) -> *mut c_char;
    fn X509_VERIFY_PARAM_get1_ip_asc(parameters: *mut openssl_sys::X509_VERIFY_PARAM) -> *mut c_char;
}
