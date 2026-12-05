use std::{collections::BTreeMap, sync::Arc};
use rtdb_budget::memory::MemoryReservation;
use rtdb_tls::{IssuerNames, KeyStore};
use rtdb_value::error::Result;
use openssl::{asn1::Asn1Time, x509::{X509, store::{X509Store, X509StoreBuilder}}};
use rustls::{ClientConfig, DigitallySignedStruct, SignatureScheme, client::{ClientCertificateRequest, ResolvesClientCert, danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier}}, crypto::{CryptoProvider, WebPkiSupportedAlgorithms}, pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime}, server::ParsedCertificate, sign::CertifiedKey};
use crate::tls::keys::{self, Algorithm, KeyManager, KeyType};
use crate::tls::validation::{self, SimpleTrust};
use rtdb_testkit::kafka_tls as tls_test_support;

pub(super) fn configuration(options: &BTreeMap<&str, &str>, trust: Option<&KeyStore>, identities: Option<&KeyStore>, registry_hostname_policy: bool, charge: Arc<MemoryReservation>) -> Result<ClientConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut versions = rustls::ALL_VERSIONS.to_vec();
    match options.get("protocol").copied().unwrap_or("TLSv1.3") {
        "TLS" | "TLSv1.3" => (), "TLSv1.2" => versions.retain(|version| version.version == rustls::ProtocolVersion::TLSv1_2),
        _ => return Err(error("invalid-plugin-config", "Registry TLS protocol requires TLSv1.2 or TLSv1.3")),
    }
    if let Some(enabled) = options.get("enabled.protocols") {
        let protocols = enabled.split(',').map(str::trim).collect::<Vec<_>>();
        if protocols.iter().any(|protocol| !matches!(*protocol, "TLSv1.2" | "TLSv1.3")) { return Err(error("invalid-plugin-config", "Unsupported registry TLS enabled protocol")); }
        versions.retain(|version| match version.version { rustls::ProtocolVersion::TLSv1_2 => protocols.contains(&"TLSv1.2"), rustls::ProtocolVersion::TLSv1_3 => protocols.contains(&"TLSv1.3"), _ => false });
    }
    let trust_algorithm = validation::Algorithm::parse(options.get("trustmanager.algorithm").copied().filter(|name| !name.is_empty())).map_err(|cause| rtdb_value::error::Anomaly::new_nullable(rtdb_value::error::AnomalyCategory::Incorrect, "xtdb.kafka-connect-source/invalid-plugin-config", cause.message))?;
    let roots = match trust_algorithm {
        validation::Algorithm::Pkix => Trust::Pkix(roots(trust, Arc::clone(&charge))?),
        validation::Algorithm::SunX509 => Trust::SunX509(simple_roots(trust, Arc::clone(&charge))?),
    };
    let verify_names = !options.get("endpoint.identification.algorithm").map_or(registry_hostname_policy, |algorithm| matches!(*algorithm, "" | "none"));
    let verifier = ChainVerifier { roots, algorithms: provider.signature_verification_algorithms, verify_names, _charge: Arc::clone(&charge) };
    let algorithm = Algorithm::parse(options.get("keymanager.algorithm").copied().filter(|name| !name.is_empty())).map_err(|cause| error("invalid-plugin-config", cause))?;
    let resolver = ClientKeys::new(identities, &provider, algorithm, charge)?;
    Ok(ClientConfig::builder_with_provider(provider).with_protocol_versions(&versions).map_err(|cause| error("invalid-plugin-config", cause))?
        .dangerous().with_custom_certificate_verifier(Arc::new(verifier)).with_client_cert_resolver(Arc::new(resolver)))
}
struct PkixRoots { store: X509Store, _charge: Arc<MemoryReservation> }
fn roots(trust: Option<&KeyStore>, charge: Arc<MemoryReservation>) -> Result<PkixRoots> {
    let (anchors, charge) = decoded_roots(trust, charge)?;
    let mut store = X509StoreBuilder::new().map_err(|cause| error("invalid-plugin-config", cause))?;
    for certificate in anchors { store.add_cert(certificate).map_err(|cause| error("invalid-plugin-config", cause))?; }
    Ok(PkixRoots { store: store.build(), _charge: charge })
}
fn simple_roots(trust: Option<&KeyStore>, charge: Arc<MemoryReservation>) -> Result<SimpleTrust> {
    let (anchors, charge) = decoded_roots(trust, charge)?;
    SimpleTrust::new(anchors, charge).map_err(|cause| rtdb_value::error::Anomaly::new_nullable(rtdb_value::error::AnomalyCategory::Incorrect, "xtdb.kafka-connect-source/invalid-plugin-config", cause.message))
}
fn decoded_roots(trust: Option<&KeyStore>, charge: Arc<MemoryReservation>) -> Result<(Vec<X509>, Arc<MemoryReservation>)> {
    let explicit = trust.is_some();
    let defaults = if trust.is_none() { Some(crate::tls::trust::decode(Arc::clone(&charge))?) } else { None };
    let trust = trust.or(defaults.as_ref()).expect("explicit or default trust store");
    let bound = trust.trusted_certificates().iter().try_fold(65_536usize, |bytes, certificate| certificate.len().checked_mul(32).and_then(|length| bytes.checked_add(length)).ok_or_else(|| error("allocation-overflow", "Registry trust anchors exceed allocation range")))?;
    let charge = if explicit { charge.budget().reserve(bound)? } else { charge };
    let anchors = trust.trusted_certificates().iter().map(|certificate| X509::from_der(certificate).map_err(|cause| error("invalid-plugin-config", cause))).collect::<Result<Vec<_>>>()?;
    Ok((anchors, charge))
}
struct ClientIdentity { key: Arc<CertifiedKey>, issuers: IssuerNames, chain: Vec<X509>, kind: KeyType, eligible: bool, usage_eligible: bool, _certificate_charge: Arc<MemoryReservation> }
struct ClientKeys { identities: Vec<ClientIdentity>, manager: KeyManager, _charge: Arc<MemoryReservation> }
impl ClientKeys {
    fn new(store: Option<&KeyStore>, provider: &CryptoProvider, algorithm: Algorithm, charge: Arc<MemoryReservation>) -> Result<Self> {
        let manager = KeyManager::new(algorithm, store.map(KeyStore::identities).unwrap_or(&[]));
        let identities = store.into_iter().flat_map(KeyStore::identities).map(|identity| {
            let certificates = identity.certificates().iter().cloned().map(CertificateDer::from).collect();
            let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(identity.private_key_pkcs8().to_vec()));
            let certificate_bound = identity.certificates().iter().try_fold(65_536usize, |bytes, certificate| certificate.len().checked_mul(32).and_then(|length| bytes.checked_add(length)).ok_or_else(|| error("allocation-overflow", "Registry client certificates exceed allocation range")))?;
            let certificate_charge = charge.budget().reserve(certificate_bound)?;
            let chain = identity.certificates().iter().map(|certificate| X509::from_der(certificate).map_err(|cause| error("invalid-plugin-config", cause))).collect::<Result<Vec<_>>>()?;
            let kind = KeyType::of(&chain[0])?;
            let usage_eligible = algorithm == Algorithm::SunX509 || keys::client_extensions(&chain[0], charge.budget())?;
            let eligible = algorithm == Algorithm::SunX509 || crate::tls::security::java_client_chain_eligible(&chain.iter().map(X509::as_ref).collect::<Vec<_>>(), charge.budget())?;
            Ok(ClientIdentity { key: Arc::new(CertifiedKey::from_der(certificates, key, provider).map_err(|cause| error("invalid-plugin-config", cause))?), issuers: identity.issuer_names(charge.budget())?, chain, kind, eligible, usage_eligible, _certificate_charge: certificate_charge })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Self { identities, manager, _charge: charge })
    }
}
impl std::fmt::Debug for ClientKeys {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.debug_struct("ClientKeys").field("identities", &self.identities.len()).finish() }
}
impl ResolvesClientCert for ClientKeys {
    fn resolve(&self, authorities: &[&[u8]], schemes: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        self.resolve_with_request(authorities, &ClientCertificateRequest { signature_schemes: schemes, certificate_signature_schemes: schemes, certificate_types: None })
    }
    fn resolve_with_request(&self, authorities: &[&[u8]], request: &ClientCertificateRequest<'_>) -> Option<Arc<CertifiedKey>> {
        let schemes = request.signature_schemes;
        let types = crate::tls::request::selection_types(request.certificate_signature_schemes.iter().map(|scheme| u16::from(*scheme)), schemes.iter().map(|scheme| u16::from(*scheme)), request.certificate_types);
        let now = Asn1Time::days_from_now(0).ok()?;
        self.manager.choose(&types, |index, kind| {
            let identity = &self.identities[index];
            identity.eligible && identity.kind == kind && identity.key.key.choose_scheme(schemes).is_some()
                && (!self.manager.constrains_certificates() || identity.chain.iter().all(|certificate| crate::tls::security::permits_client_certificate(certificate, request.certificate_signature_schemes.iter().map(|scheme| u16::from(*scheme)), request.certificate_types.is_none())))
                && (authorities.is_empty() || identity.issuers.as_slice().iter().any(|issuer| authorities.contains(&issuer.as_slice())))
        }, |index| keys::status_with_usage(&self.identities[index].chain[0], &now, self.identities[index].usage_eligible)).map(|index| Arc::clone(&self.identities[index].key))
    }
    fn has_certs(&self) -> bool { !self.identities.is_empty() }
}

#[cfg(test)]
mod client_usage_tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_tls::{StoreFormat, StoreUse};

    #[test]
    fn rustls_reference_adapter_surfaces_new_sun_usage_admission_from_construction() {
        use crate::tls::tests::support::{Credential, jks};
        let issuer = Credential::new("issuer", true, None);
        let identity = Credential::new("client", true, Some(&issuer));
        let bytes = jks(&[("client", &identity)], "12345678", "12345678");
        let memory = MemoryBudget::new(32 << 20);
        let charge = memory.reserve(KeyStore::allocation_bound_with_passwords(bytes.len(), Some("12345678"), None).unwrap()).unwrap();
        let store = KeyStore::decode(&bytes, StoreFormat::Java, StoreUse::Identity, Some("12345678"), None, Arc::clone(&charge)).unwrap();
        assert_eq!(store.identities().len(), 1);
        let certificates = store.identities()[0].certificates();
        let native_bound = certificates.iter().fold(65_536usize, |bytes, certificate| bytes + certificate.len() * 32);
        let encoding_bound = certificates[0].len() + 64;
        let blocker = memory.reserve(memory.limit_bytes() - memory.used_bytes() - native_bound - encoding_bound + 1).unwrap();
        let retained = memory.used_bytes();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let result = ClientKeys::new(Some(&store), &provider, Algorithm::NewSunX509, Arc::clone(&charge));
        assert_eq!(result.unwrap_err().code, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), retained);
        drop(blocker);
        let resolver = ClientKeys::new(Some(&store), &provider, Algorithm::NewSunX509, Arc::clone(&charge)).unwrap();
        assert!(resolver.identities[0].usage_eligible);
        drop(resolver); drop(store); drop(charge);
        assert_eq!(memory.used_bytes(), 0);
    }
}
fn error(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("xtdb.kafka-connect-source/{code}"), message.to_string())
}

enum Trust { Pkix(PkixRoots), SunX509(SimpleTrust) }
struct ChainVerifier { roots: Trust, algorithms: WebPkiSupportedAlgorithms, verify_names: bool, _charge: Arc<MemoryReservation> }
impl std::fmt::Debug for ChainVerifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.debug_struct("ChainVerifier").field("verify_names", &self.verify_names).finish() }
}
impl ServerCertVerifier for ChainVerifier {
    fn verify_server_cert(&self, leaf: &CertificateDer<'_>, intermediates: &[CertificateDer<'_>], server: &ServerName<'_>, _ocsp: &[u8], now: UnixTime) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let bound = std::iter::once(leaf).chain(intermediates).try_fold(65_536usize, |bytes, certificate| certificate.len().checked_mul(32).and_then(|length| bytes.checked_add(length)).ok_or_else(|| certificate_error("Registry peer chain exceeds allocation range")))?;
        let _charge = self._charge.budget().reserve(bound).map_err(certificate_error)?;
        let peer = std::iter::once(leaf).chain(intermediates).map(|certificate| X509::from_der(certificate).map_err(certificate_error)).collect::<std::result::Result<Vec<_>, _>>()?;
        let seconds = i64::try_from(now.as_secs()).map_err(certificate_error)?;
        let now = Asn1Time::from_unix(seconds).map_err(certificate_error)?;
        match &self.roots {
            Trust::Pkix(roots) => {
                let verified = validation::pkix::verify_store(&roots.store, &peer, &now, &self._charge).map_err(certificate_error)?;
                if self.verify_names {
                    let leaf = CertificateDer::from(verified.certificates[0].to_der().map_err(certificate_error)?);
                    rustls::client::verify_server_name(&ParsedCertificate::try_from(&leaf)?, server)?;
                }
            }
            Trust::SunX509(trust) => {
                let verified = trust.verify(&peer, &now, crate::tls::security::verify_server_chain).map_err(certificate_error)?;
                if self.verify_names {
                    let leaf = CertificateDer::from(verified[0].to_der().map_err(certificate_error)?);
                    rustls::client::verify_server_name(&ParsedCertificate::try_from(&leaf)?, server)?;
                }
            }
        }
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, message: &[u8], certificate: &CertificateDer<'_>, signature: &DigitallySignedStruct) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, certificate, signature, &self.algorithms)
    }
    fn verify_tls13_signature(&self, message: &[u8], certificate: &CertificateDer<'_>, signature: &DigitallySignedStruct) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, certificate, signature, &self.algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> { self.algorithms.supported_schemes() }
}
fn certificate_error(cause: impl std::fmt::Display) -> rustls::Error {
    rustls::Error::InvalidCertificate(rustls::CertificateError::Other(rustls::OtherError(Arc::new(error("invalid-plugin-config", cause)))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_tls::{StoreFormat, StoreUse};
    #[test]
    fn registry_default_roots_match_the_pinned_java_store_and_explicit_empty_trust_wins() {
        let memory = MemoryBudget::new(1 << 25);
        let charge = memory.reserve(crate::tls::trust::allocation_bound().unwrap()).unwrap();
        let defaults = roots(None, Arc::clone(&charge)).unwrap();
        assert_eq!(defaults.store.all_certificates().len(), 146);
        let empty = include_bytes!("../../../../tls/tests/fixtures/empty.jks");
        let empty = KeyStore::decode(empty, StoreFormat::Java, StoreUse::Trust, Some("12345678"), None, Arc::clone(&charge)).unwrap();
        assert!(roots(Some(&empty), Arc::clone(&charge)).unwrap().store.all_certificates().is_empty());
        drop(defaults); drop(empty); drop(charge);
        assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn registry_empty_key_algorithm_selects_default_but_preserves_whitespace() {
        for (algorithm, valid) in [("", true), ("SunX509", true), ("newSunX509", true), ("PKIX", true), (" SunX509 ", false), ("\u{a0}SunX509", false)] {
            let memory = MemoryBudget::new(1 << 25);
            let charge = memory.reserve(crate::tls::trust::allocation_bound().unwrap()).unwrap();
            let result = configuration(&BTreeMap::from([("keymanager.algorithm", algorithm)]), None, None, true, charge);
            assert_eq!(result.is_ok(), valid, "{algorithm:?}");
            if let Err(error) = &result { assert_eq!(error.code, "xtdb.kafka-connect-source/invalid-plugin-config"); }
            drop(result);
            assert_eq!(memory.used_bytes(), 0);
        }
    }
    #[test]
    fn client_identity_selection_checks_issuer_hints_and_signature_schemes() {
        let bytes = include_bytes!("../../../../../../src/test/resources/xtdb/pgwire/xtdb.example.com.p12");
        let memory = MemoryBudget::new(1 << 24); let charge = memory.reserve(KeyStore::allocation_bound_with_passwords(bytes.len(),Some("password123"),None).unwrap()).unwrap();
        let store = KeyStore::decode(bytes,StoreFormat::Java,StoreUse::Identity,Some("password123"),None,Arc::clone(&charge)).unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let first = ClientKeys::new(Some(&store),&provider,Algorithm::SunX509,charge).unwrap();
        let issuer = &first.identities[0].issuers.as_slice()[0];
        let first_key = Arc::clone(&first.identities[0].key);
        assert!(Arc::ptr_eq(&first.resolve(&[issuer.as_slice()],&[SignatureScheme::RSA_PSS_SHA256]).unwrap(),&first_key));
        assert!(first.resolve(&[b"issuer-unknown"],&[SignatureScheme::RSA_PSS_SHA256]).is_none());
        assert!(first.resolve(&[],&[SignatureScheme::ECDSA_NISTP256_SHA256]).is_none());
        assert!(first.resolve(&[],&[SignatureScheme::RSA_PSS_SHA256]).is_some());
        drop(first); drop(first_key); drop(store); assert_eq!(memory.used_bytes(),0);
    }
    #[test]
    fn registry_builtin_key_managers_resolve_in_their_java_alias_order() {
        let root = tls_test_support::Credential::new("issuer", false, None);
        let first = tls_test_support::Credential::new("first", false, Some(&root));
        let second = tls_test_support::Credential::new("second", false, Some(&root));
        let bytes = tls_test_support::jks(&[("a", &first), ("b", &second)], "store", "key");
        let memory = MemoryBudget::new(1 << 25);
        let charge = memory.reserve(KeyStore::allocation_bound_with_passwords(bytes.len(), Some("store"), Some("key")).unwrap()).unwrap();
        let store = KeyStore::decode(&bytes, StoreFormat::Java, StoreUse::Identity, Some("store"), Some("key"), Arc::clone(&charge)).unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        for (algorithm, expected) in [(Algorithm::SunX509, &first), (Algorithm::NewSunX509, &second)] {
            let resolver = ClientKeys::new(Some(&store), &provider, algorithm, Arc::clone(&charge)).unwrap();
            let selected = resolver.resolve(&[], &[SignatureScheme::RSA_PSS_SHA256, SignatureScheme::RSA_PKCS1_SHA256]).unwrap();
            assert_eq!(selected.cert[0].as_ref(), expected.certificate.to_der().unwrap());
            drop(selected); drop(resolver);
        }
        drop(store); drop(charge); assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn registry_request_uses_certificate_preferences_types_and_full_chain_signature_constraints() {
        let root = tls_test_support::Credential::new("issuer", false, None);
        let rsa = tls_test_support::Credential::new("rsa client", false, Some(&root));
        let ec = tls_test_support::Credential::new("ec client", true, Some(&root));
        let bytes = tls_test_support::jks(&[("rsa", &rsa), ("ec", &ec)], "store", "key");
        let memory = MemoryBudget::new(1 << 25);
        let charge = memory.reserve(KeyStore::allocation_bound_with_passwords(bytes.len(), Some("store"), Some("key")).unwrap()).unwrap();
        let store = KeyStore::decode(&bytes, StoreFormat::Java, StoreUse::Identity, Some("store"), Some("key"), Arc::clone(&charge)).unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        for algorithm in [Algorithm::SunX509, Algorithm::NewSunX509] {
            let resolver = ClientKeys::new(Some(&store), &provider, algorithm, Arc::clone(&charge)).unwrap();
            let request = ClientCertificateRequest {
                signature_schemes: &[SignatureScheme::RSA_PSS_SHA256, SignatureScheme::ECDSA_NISTP256_SHA256],
                certificate_signature_schemes: &[SignatureScheme::ECDSA_NISTP256_SHA256, SignatureScheme::RSA_PKCS1_SHA256],
                certificate_types: None,
            };
            let selected = resolver.resolve_with_request(&[], &request).unwrap();
            assert_eq!(selected.cert[0].as_ref(), ec.certificate.to_der().unwrap());
            let tls12 = ClientCertificateRequest { certificate_types: Some(&[1]), ..request };
            let selected = resolver.resolve_with_request(&[], &tls12).unwrap();
            assert_eq!(selected.cert[0].as_ref(), rsa.certificate.to_der().unwrap());
            let ec_only = ClientCertificateRequest { certificate_signature_schemes: &[SignatureScheme::ECDSA_NISTP256_SHA256], ..request };
            assert_eq!(resolver.resolve_with_request(&[], &ec_only).is_some(), algorithm == Algorithm::SunX509);
            let no_types = ClientCertificateRequest { certificate_types: Some(&[]), ..request };
            assert!(resolver.resolve_with_request(&[], &no_types).is_none());
        }
        drop(store); drop(charge); assert_eq!(memory.used_bytes(), 0);
    }
    fn certificates() -> (Vec<u8>, Vec<u8>) {
        use openssl::{asn1::Asn1Time, bn::BigNum, ec::{EcGroup, EcKey}, hash::MessageDigest, nid::Nid, pkey::PKey, x509::{X509, X509NameBuilder, extension::{BasicConstraints, KeyUsage, SubjectAlternativeName}}};
        let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
        let key = PKey::from_ec_key(EcKey::generate(&group).unwrap()).unwrap();
        let mut name = X509NameBuilder::new().unwrap(); name.append_entry_by_text("CN","registry.test").unwrap(); let name = name.build();
        let mut issuer = X509NameBuilder::new().unwrap(); issuer.append_entry_by_text("CN", "registry root").unwrap(); let issuer = issuer.build();
        let mut root = X509::builder().unwrap(); root.set_version(2).unwrap();
        root.set_serial_number(&BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap()).unwrap();
        root.set_subject_name(&issuer).unwrap(); root.set_issuer_name(&issuer).unwrap(); root.set_pubkey(&key).unwrap();
        root.set_not_before(&Asn1Time::from_unix(1_600_000_000).unwrap()).unwrap(); root.set_not_after(&Asn1Time::from_unix(1_900_000_000).unwrap()).unwrap();
        root.append_extension(BasicConstraints::new().critical().ca().build().unwrap()).unwrap();
        root.append_extension(KeyUsage::new().key_cert_sign().build().unwrap()).unwrap(); root.sign(&key,MessageDigest::sha256()).unwrap(); let root = root.build();
        let mut leaf = X509::builder().unwrap(); leaf.set_version(2).unwrap();
        leaf.set_serial_number(&BigNum::from_u32(2).unwrap().to_asn1_integer().unwrap()).unwrap();
        leaf.set_subject_name(&name).unwrap(); leaf.set_issuer_name(root.subject_name()).unwrap(); leaf.set_pubkey(&key).unwrap();
        leaf.set_not_before(&Asn1Time::from_unix(1_600_000_000).unwrap()).unwrap(); leaf.set_not_after(&Asn1Time::from_unix(1_900_000_000).unwrap()).unwrap();
        leaf.append_extension(BasicConstraints::new().build().unwrap()).unwrap();
        leaf.append_extension(SubjectAlternativeName::new().dns("registry.test").build(&leaf.x509v3_context(Some(&root),None)).unwrap()).unwrap();
        leaf.sign(&key,MessageDigest::sha256()).unwrap(); (root.to_der().unwrap(),leaf.build().to_der().unwrap())
    }
    #[test]
    fn disabling_hostnames_preserves_chain_and_validity_verification() {
        let (root,leaf) = certificates(); let leaf = CertificateDer::from(leaf); let mut roots = X509StoreBuilder::new().unwrap(); roots.add_cert(X509::from_der(&root).unwrap()).unwrap();
        let memory = MemoryBudget::new(1 << 24); let charge = memory.reserve(1 << 20).unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let mut verifier = ChainVerifier { roots: Trust::Pkix(PkixRoots { store: roots.build(), _charge: Arc::clone(&charge) }), algorithms: provider.signature_verification_algorithms, verify_names:false,_charge:charge };
        let wrong_name = ServerName::try_from("wrong.test").unwrap(); let now = UnixTime::since_unix_epoch(std::time::Duration::from_secs(1_700_000_000));
        assert!(verifier.verify_server_cert(&leaf,&[],&wrong_name,&[],now).is_ok());
        verifier.verify_names = true; assert!(verifier.verify_server_cert(&leaf,&[],&wrong_name,&[],now).is_err());
        assert!(verifier.verify_server_cert(&leaf,&[],&ServerName::try_from("registry.test").unwrap(),&[],now).is_ok());
        verifier.verify_names = false;
        assert!(verifier.verify_server_cert(&leaf,&[],&wrong_name,&[],UnixTime::since_unix_epoch(std::time::Duration::from_secs(1_950_000_000))).is_err());
        verifier.roots = Trust::Pkix(PkixRoots { store: X509StoreBuilder::new().unwrap().build(), _charge: Arc::clone(&verifier._charge) }); assert!(verifier.verify_server_cert(&leaf,&[],&wrong_name,&[],now).is_err());
    }
    #[test]
    fn sunx509_registry_verification_preserves_hostname_validity_and_empty_trust() {
        let (root, leaf) = certificates(); let leaf = CertificateDer::from(leaf);
        let memory = MemoryBudget::new(1 << 24); let charge = memory.reserve(1 << 20).unwrap();
        let anchors = SimpleTrust::new(vec![X509::from_der(&root).unwrap()], Arc::clone(&charge)).unwrap();
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let mut verifier = ChainVerifier { roots: Trust::SunX509(anchors), algorithms: provider.signature_verification_algorithms, verify_names: true, _charge: Arc::clone(&charge) };
        let server = ServerName::try_from("registry.test").unwrap();
        let wrong = ServerName::try_from("wrong.test").unwrap();
        let now = UnixTime::since_unix_epoch(std::time::Duration::from_secs(1_700_000_000));
        assert!(verifier.verify_server_cert(&leaf, &[], &server, &[], now).is_ok());
        assert!(verifier.verify_server_cert(&leaf, &[], &wrong, &[], now).is_err());
        verifier.verify_names = false;
        assert!(verifier.verify_server_cert(&leaf, &[], &wrong, &[], now).is_ok());
        assert!(verifier.verify_server_cert(&leaf, &[], &server, &[], UnixTime::since_unix_epoch(std::time::Duration::from_secs(1_950_000_000))).is_err());
        verifier.roots = Trust::SunX509(SimpleTrust::new(vec![], Arc::clone(&charge)).unwrap());
        assert!(verifier.verify_server_cert(&leaf, &[], &server, &[], now).is_err());
        drop(verifier); drop(charge); assert_eq!(memory.used_bytes(), 0);
    }
}
