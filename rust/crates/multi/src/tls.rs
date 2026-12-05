use std::{fs::File, io::Read, sync::Arc};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_tls::{KeyStore, StoreFormat, StoreUse};
use rtdb_value::error::{Anomaly, Result};
use tokio_rustls::rustls::{self, pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, pem::PemObject}, server::{ClientHello, ResolvesServerCert}, sign::CertifiedKey};
use zeroize::Zeroizing;
use crate::config::KeyStoreSettings;
const MAX_KEYSTORE_BYTES: u64 = 16 * 1024 * 1024;

/// Loads JKS or PKCS12 identities using the store password for private keys too.
/// Returned TLS configuration retains its memory reservation until every listener releases it.
pub fn load(settings: &KeyStoreSettings, memory: &Arc<MemoryBudget>) -> Result<Arc<rustls::ServerConfig>> {
    let file = File::open(&settings.path).map_err(invalid)?;
    let length = file.metadata().map_err(invalid)?.len();
    if length > MAX_KEYSTORE_BYTES { return Err(invalid("TLS keystore exceeds 16 MiB")); }
    let reservation = memory.reserve(KeyStore::allocation_bound_with_passwords(length as usize, Some(settings.password.expose()), None).map_err(invalid)?)?;
    let mut bytes = Zeroizing::new(Vec::with_capacity(length as usize + 1));
    file.take(length + 1).read_to_end(&mut bytes).map_err(invalid)?;
    if bytes.len() as u64 != length { return Err(invalid("TLS keystore changed while loading")); }
    let store = KeyStore::decode(&bytes, StoreFormat::Java, StoreUse::Identity, Some(settings.password.expose()), None, reservation).map_err(invalid)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let keys = store.identities().iter().map(|identity| {
        let certificates = identity.certificates().iter().cloned().map(CertificateDer::from).collect();
        let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(identity.private_key_pkcs8().to_vec()));
        CertifiedKey::from_der(certificates, key, &provider).map(Arc::new).map_err(invalid)
    }).collect::<Result<Vec<_>>>()?;
    let configuration = rustls::ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions().map_err(invalid)?
        .with_no_client_auth().with_cert_resolver(Arc::new(KeyResolver { keys, _reservation: store.reservation() }));
    Ok(Arc::new(configuration))
}
pub fn from_pem_identity(certificate: &[u8], private_key: &[u8]) -> Result<rustls::ServerConfig> {
    pem_server(certificate, private_key, None)
}

pub fn pool_identity(certificate: &[u8], private_key: &[u8]) -> Result<rustls::ServerConfig> {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut tls = pem_server(certificate, private_key, Some(Arc::new(ClientKeyProof(provider.signature_verification_algorithms))))?;
    tls.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    tls.send_tls13_tickets = 0;
    Ok(tls)
}

#[derive(Debug)]
struct ClientKeyProof(rustls::crypto::WebPkiSupportedAlgorithms);

impl rustls::server::danger::ClientCertVerifier for ClientKeyProof {
    fn client_auth_mandatory(&self) -> bool { false }

    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] { &[] }

    fn verify_client_cert(
        &self, _: &CertificateDer<'_>, _: &[CertificateDer<'_>], _: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::server::danger::ClientCertVerified, rustls::Error> {
        // The signed workload grant names the certificate. TLS proves possession of its key.
        Ok(rustls::server::danger::ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signed: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, signed, &self.0)
    }

    fn verify_tls13_signature(
        &self, message: &[u8], cert: &CertificateDer<'_>, signed: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, signed, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> { self.0.supported_schemes() }
}

fn pem_server(
    certificate: &[u8], private_key: &[u8], verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
) -> Result<rustls::ServerConfig> {
    let invalid = |message| Anomaly::incorrect("rtdb.server/invalid-tls-identity", message);
    let chain = CertificateDer::pem_slice_iter(certificate)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|_| invalid("Invalid TLS certificate PEM".to_owned()))?;
    let key = PrivateKeyDer::from_pem_slice(private_key)
        .map_err(|_| invalid("Invalid TLS private key PEM".to_owned()))?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| invalid(error.to_string()))?;
    let builder = if let Some(verifier) = verifier {
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    builder.with_single_cert(chain, key).map_err(|error| invalid(error.to_string()))
}

struct KeyResolver { keys: Vec<Arc<CertifiedKey>>, _reservation: Arc<MemoryReservation> }
impl std::fmt::Debug for KeyResolver {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.debug_struct("KeyResolver").field("identities", &self.keys.len()).finish() }
}
impl ResolvesServerCert for KeyResolver {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.keys.iter().find(|key| key.key.choose_scheme(hello.signature_schemes()).is_some()).cloned()
    }
}

fn invalid(error: impl std::fmt::Display) -> Anomaly { Anomaly::incorrect("rtdb.server/invalid-tls-keystore", error.to_string()) }

/// The TLS identity a private Flight listener serves from `directory`'s `certificate.pem` and `key.pem`.
pub(crate) fn private_flight_tls(directory: &std::path::Path) -> Result<rustls::ServerConfig> {
    let certificate = read_private_input(&directory.join("certificate.pem"), 64 * 1024)?;
    let key = Zeroizing::new(read_private_input(&directory.join("key.pem"), 64 * 1024)?);
    from_pem_identity(&certificate, &key)
}

/// Reads a regular file no group or other user can read, of at most `limit` bytes.
fn read_private_input(path: &std::path::Path, limit: usize) -> Result<Vec<u8>> {
    let name = path.file_name().and_then(|name| name.to_str()).unwrap_or("file");
    let refused = |message: String| Anomaly::incorrect("rtdb.server/private-input", message);
    let metadata = std::fs::symlink_metadata(path).map_err(|error| refused(format!("Read private input {name}: {error}")))?;
    if !metadata.is_file() {
        return Err(refused(format!("Private input {name} must be a regular file")));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o077 != 0 {
            return Err(refused(format!("Private input {name} must not be readable by group or others")));
        }
    }
    let mut bytes = Vec::new();
    File::open(path).map_err(|error| refused(format!("Read private input {name}: {error}")))?
        .take(limit as u64 + 1).read_to_end(&mut bytes).map_err(|error| refused(format!("Read private input {name}: {error}")))?;
    if bytes.len() > limit {
        return Err(refused(format!("Private input {name} exceeds its size limit")));
    }
    Ok(bytes)
}

#[cfg(all(test, feature = "hosted"))]
mod grant_rotation_tests {
    use std::sync::Arc;
    use keyhome::{Key32, MemoryKeyBucket, MemoryKms};
    use rtdb_cell::grant_roots::{GrantRoots, GrantSource};
    use rtdb_unit_store::crypt::due_signing::DueSigningKeys;
    use rtdb_auth::grant_follower::RootFollower;
    use rtdb_store::directory::Pool;
    use rtdb_cell::registers::Registers;
    use rtdb_testkit::memory_store::MemoryStore;
    use {rtdb_value::timestamp::Timestamp, rtdb_identity::capability::{DueSigner, Target}};

    fn pool_tls_key() -> rcgen::KeyPair {
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = rcgen::CertificateParams::new(vec!["pool.example".into()]).unwrap().self_signed(&key).unwrap();
        crate::tls::pool_identity(cert.pem().as_bytes(), key.serialize_pem().as_bytes()).unwrap();
        key
    }

    #[tokio::test]
    async fn rotating_pool_tls_leaves_dedicated_due_tickets_valid_and_refuses_tls_signed_tickets() {
        let primary = Arc::new(MemoryKeyBucket::new("primary"));
        let replica = Arc::new(MemoryKeyBucket::new("replica"));
        let kms = Arc::new(MemoryKms::new(Key32::new([2; 32])));
        let home = || DueSigningKeys::new("domain", "cell", "pool", primary.clone(), replica.clone(), kms.clone()).unwrap();
        let root = home().stage(1).await.unwrap().root();
        let clock = crate::process_runtime::process_clock();
        let store = Arc::new(MemoryStore::default());
        let pool = Pool::new("pool");
        GrantRoots::new(store.clone(), clock).replace_due(&pool, root).await.unwrap();
        let registers = Registers::new(store);
        let node = || RootFollower::new(clock, GrantSource::new(registers.shared().clone(), pool.clone(), home()));
        let (db, cert, now) = ([1; 16], [2; 32], Timestamp(1));
        let target = Target::Database(db, &[0]);
        let old_tls = pool_tls_key().serialize_der();
        let before = node();
        before.for_version(1).await.unwrap();
        let ticket = before.issue_due("cell", "pool", db, cert, now).await.unwrap();

        let new_tls = pool_tls_key().serialize_der();
        assert_ne!(old_tls, new_tls);
        let after = node();
        let current = after.for_version(1).await.unwrap().due_root().unwrap().unwrap();
        assert!(ticket.admit(&current, target, cert, now).is_some());
        assert_eq!(after.issue_due("cell", "pool", db, cert, now).await.unwrap(), ticket);

        let prk = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, b"rtdb/due-ticket-key/v1").extract(&old_tls);
        let mut seed = zeroize::Zeroizing::new([0; 32]);
        prk.expand(&[b"cell/pool"], ring::hkdf::HKDF_SHA256).unwrap().fill(seed.as_mut()).unwrap();
        for version in [0, current.version] {
            let forged = DueSigner::new(version, &seed).issue("cell", "pool", db, cert, now).unwrap();
            assert!(forged.admit(&current, target, cert, now).is_none());
        }
    }
}
