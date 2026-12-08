use std::{fs::File, io::Read, path::Path, sync::Arc};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_tls::validation::optional_client_possession;
use rtdb_value::error::{Anomaly, Result};
use tokio_rustls::rustls::{self, pki_types::{CertificateDer, PrivateKeyDer}, server::{ClientHello, ResolvesServerCert}, sign::CertifiedKey};
use zeroize::Zeroizing;
use crate::config::PemIdentitySettings;
const MAX_CERTIFICATE_BYTES: usize = 1024 * 1024;
const MAX_PRIVATE_KEY_BYTES: usize = 64 * 1024;

/// Loads the pgwire listener's PEM certificate chain and private key; the runtime reads no Java keystore.
/// The key file is private input: a regular file no group or other user can read.
/// Returned TLS configuration retains its memory reservation until every listener releases it.
/// - Errors: `rtdb.server/invalid-tls-identity` for missing or oversized material, or a key that does not match its
///   certificate; `rtdb.server/private-input` for a key file that is not a regular file or that group or others can
///   read; `rtdb.tls/invalid-pem` for material that is not PEM.
pub fn load(settings: &PemIdentitySettings, memory: &Arc<MemoryBudget>) -> Result<Arc<rustls::ServerConfig>> {
    let certificate_bytes = file_length(&settings.certificate, MAX_CERTIFICATE_BYTES)?;
    let key_bytes = file_length(&settings.private_key, MAX_PRIVATE_KEY_BYTES)?;
    // The encoded files, their decoded DER and the provider's key object, held while the listeners run.
    let reservation = memory.reserve(2 * (certificate_bytes + key_bytes) + 65_536)?;
    let certificate = read_bounded(&settings.certificate, certificate_bytes)?;
    let key = Zeroizing::new(read_private_input(&settings.private_key, key_bytes)?);
    let (chain, key) = rtdb_tls::pem::identity(&certificate, &key)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let key = CertifiedKey::from_der(chain, key, &provider).map(Arc::new).map_err(|error| invalid_identity(error.to_string()))?;
    let configuration = rustls::ServerConfig::builder_with_provider(provider).with_safe_default_protocol_versions()
        .map_err(|error| invalid_identity(error.to_string()))?
        .with_no_client_auth().with_cert_resolver(Arc::new(ChargedIdentity { key, _reservation: reservation }));
    Ok(Arc::new(configuration))
}

/// The length of the regular file at `path`, refused above `limit`.
fn file_length(path: &Path, limit: usize) -> Result<usize> {
    let metadata = std::fs::metadata(path).map_err(|error| invalid_identity(format!("Read TLS material {}: {error}", path.display())))?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err(invalid_identity(format!("TLS material {} must be a regular file of at most {limit} bytes", path.display())));
    }
    Ok(metadata.len() as usize)
}

/// Reads at most `limit` bytes of public TLS material, refusing a file that grew past its admitted length.
fn read_bounded(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(limit + 1);
    File::open(path).and_then(|file| file.take(limit as u64 + 1).read_to_end(&mut bytes))
        .map_err(|error| invalid_identity(format!("Read TLS material {}: {error}", path.display())))?;
    if bytes.len() > limit {
        return Err(invalid_identity(format!("TLS material {} changed while loading", path.display())));
    }
    Ok(bytes)
}

pub fn from_pem_identity(certificate: &[u8], private_key: &[u8]) -> Result<rustls::ServerConfig> {
    pem_server(certificate, private_key, None)
}

pub fn pool_identity(certificate: &[u8], private_key: &[u8]) -> Result<rustls::ServerConfig> {
    let (chain, key) = rtdb_tls::pem::identity(certificate, private_key)?;
    pool_identity_of(chain, key)
}

/// [`pool_identity`] over a parsed certificate chain and private key.
pub(crate) fn pool_identity_of(chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>) -> Result<rustls::ServerConfig> {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut tls = server(chain, key, Some(optional_client_possession(&provider)))?;
    tls.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
    tls.send_tls13_tickets = 0;
    Ok(tls)
}

fn pem_server(
    certificate: &[u8], private_key: &[u8], verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
) -> Result<rustls::ServerConfig> {
    let (chain, key) = rtdb_tls::pem::identity(certificate, private_key)?;
    server(chain, key, verifier)
}

fn server(
    chain: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>,
    verifier: Option<Arc<dyn rustls::server::danger::ClientCertVerifier>>,
) -> Result<rustls::ServerConfig> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| invalid_identity(error.to_string()))?;
    let builder = if let Some(verifier) = verifier {
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    builder.with_single_cert(chain, key).map_err(|error| invalid_identity(error.to_string()))
}

fn invalid_identity(message: String) -> Anomaly { Anomaly::incorrect("rtdb.server/invalid-tls-identity", message) }

/// The listener's one identity, holding the memory charge for its material.
struct ChargedIdentity { key: Arc<CertifiedKey>, _reservation: Arc<MemoryReservation> }
impl std::fmt::Debug for ChargedIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.debug_struct("ChargedIdentity").finish_non_exhaustive() }
}
impl ResolvesServerCert for ChargedIdentity {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> { Some(Arc::clone(&self.key)) }
}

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
    use rtdb_cell::grant_roots::{GrantRoots, GrantRotations, GrantSource};
    use rtdb_unit_store::crypt::due_signing::DueSigningKeys;
    use rtdb_trust::trust_roots::follower::TrustRootFollower;
    use rtdb_store::register::Pool;
    use rtdb_cell::registers::Registers;
    use rtdb_store::memory::MemoryStore;
    use {rtdb_value::timestamp::Timestamp, rtdb_trust::capability::{AccessTarget, LabelCoverage, PoolSigner}};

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
        let domain = rtdb_value::names::DomainName::try_from("domain".to_owned()).unwrap();
        let cell = rtdb_value::names::CellName::try_from("cell".to_owned()).unwrap();
        let pool_name = rtdb_value::names::PoolName::try_from("pool".to_owned()).unwrap();
        let home = || DueSigningKeys::new(&domain, &cell, &pool_name, primary.clone(), replica.clone(), kms.clone());
        let effects = rtdb_effects::system::effects();
        let store = Arc::new(MemoryStore::default());
        let pool = Pool::new("pool");
        GrantRoots::new(store.clone()).activate_signer(&pool, 1, &home()).await.unwrap();
        let registers = Registers::new(store);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let _cancel_tasks = cancellation.clone().drop_guard();
        let monotonic = Arc::clone(effects.monotonic());
        let node = || async {
            let follower = TrustRootFollower::new(Arc::clone(&monotonic), GrantSource::new(registers.shared().clone(), pool.clone()), home());
            let monitor = follower.freshness();
            let rotations = GrantRotations::new(registers.shared().clone(), pool.clone());
            drop(tokio::spawn(follower.follow(rotations, cancellation.clone())));
            monitor.for_version(1).await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while monitor.signer().is_none() {
                    tokio::task::yield_now().await;
                }
            }).await.unwrap();
            monitor
        };
        let (db, subject_key, now) = ([1; 16], [2; 32], Timestamp(1));
        let now_wall = rtdb_effects::WallTime::from_micros(now.0);
        let birth_key = vec![0];
        let target = AccessTarget::Database { id: db, birth_key: &birth_key, labels: &LabelCoverage::All };
        let old_tls = pool_tls_key().serialize_der();
        let before = node().await;
        let ticket = before.issue_database_chain(&cell, &pool_name, db, birth_key.clone(), subject_key, now_wall).unwrap();

        let new_tls = pool_tls_key().serialize_der();
        assert_ne!(old_tls, new_tls);
        let after = node().await;
        let current = after.pool_signer_slot().unwrap().unwrap();
        let admitted = after.admit(&ticket, subject_key, now_wall).unwrap();
        assert!(admitted.rights_on(target, now_wall).unwrap().contains(rtdb_trust::rights::Right::Read));
        assert_eq!(after.issue_database_chain(&cell, &pool_name, db, birth_key.clone(), subject_key, now_wall).unwrap(), ticket);

        let prk = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, b"rtdb/due-ticket-key/v1").extract(&old_tls);
        let mut seed = zeroize::Zeroizing::new([0; 32]);
        prk.expand(&[b"cell/pool"], ring::hkdf::HKDF_SHA256).unwrap().fill(seed.as_mut()).unwrap();
        for version in [0, current.version()] {
            if let Ok(forged) = PoolSigner::new(version, &seed).issue(&cell, &pool_name, db, birth_key.clone(), subject_key, now) {
                assert!(after.admit(&forged, subject_key, now_wall).is_err());
            }
        }
    }
}
