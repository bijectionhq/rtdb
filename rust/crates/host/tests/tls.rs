use std::path::{Path, PathBuf};
use rtdb_budget::memory::MemoryBudget;
use rtdb_host::{config::PemIdentitySettings, tls};

fn write(path: &Path, bytes: &[u8], mode: u32) {
    std::fs::write(path, bytes).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }
    #[cfg(not(unix))]
    let _ = mode;
}

fn identity(directory: &Path, certificate: &[u8], key: &[u8], key_mode: u32) -> PemIdentitySettings {
    let (certificate_path, key_path): (PathBuf, PathBuf) = (directory.join("certificate.pem"), directory.join("key.pem"));
    write(&certificate_path, certificate, 0o644);
    write(&key_path, key, key_mode);
    PemIdentitySettings { certificate: certificate_path, private_key: key_path }
}

fn generated() -> (String, String) {
    let key = rcgen::KeyPair::generate().unwrap();
    let certificate = rcgen::CertificateParams::new(vec!["pgwire.example".into()]).unwrap().self_signed(&key).unwrap();
    (certificate.pem(), key.serialize_pem())
}

#[test]
fn a_pem_identity_loads_and_releases_its_charged_configuration() {
    let directory = tempfile::tempdir().unwrap();
    let (certificate, key) = generated();
    let settings = identity(directory.path(), certificate.as_bytes(), key.as_bytes(), 0o600);
    let memory = MemoryBudget::new(16 * 1024 * 1024);
    let configuration = tls::load(&settings, &memory).unwrap();
    assert!(memory.used_bytes() > 0);
    drop(configuration);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn material_that_is_not_pem_is_refused_and_releases_its_reservation() {
    let directory = tempfile::tempdir().unwrap();
    let (certificate, key) = generated();
    let java_keystore = [0xfe, 0xed, 0xfe, 0xed, 0, 0, 0, 2, 0, 0, 0, 0];
    for (certificate, key) in [(&java_keystore[..], key.as_bytes()), (certificate.as_bytes(), &java_keystore[..])] {
        let settings = identity(directory.path(), certificate, key, 0o600);
        let memory = MemoryBudget::new(16 * 1024 * 1024);
        assert_eq!(tls::load(&settings, &memory).unwrap_err().code.name, "rtdb.tls/invalid-pem");
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn a_key_that_does_not_match_its_certificate_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let (certificate, _) = generated();
    let (_, other_key) = generated();
    let settings = identity(directory.path(), certificate.as_bytes(), other_key.as_bytes(), 0o600);
    let memory = MemoryBudget::new(16 * 1024 * 1024);
    assert_eq!(tls::load(&settings, &memory).unwrap_err().code.name, "rtdb.server/invalid-tls-identity");
    assert_eq!(memory.used_bytes(), 0);
}

#[cfg(unix)]
#[test]
fn a_private_key_group_or_others_can_read_is_refused() {
    let directory = tempfile::tempdir().unwrap();
    let (certificate, key) = generated();
    let settings = identity(directory.path(), certificate.as_bytes(), key.as_bytes(), 0o640);
    let memory = MemoryBudget::new(16 * 1024 * 1024);
    assert_eq!(tls::load(&settings, &memory).unwrap_err().code.name, "rtdb.server/private-input");
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn allocation_failure_and_missing_material_release_their_reservations() {
    let directory = tempfile::tempdir().unwrap();
    let (certificate, key) = generated();
    let settings = identity(directory.path(), certificate.as_bytes(), key.as_bytes(), 0o600);
    let memory = MemoryBudget::new(1);
    assert!(tls::load(&settings, &memory).is_err());
    assert_eq!(memory.used_bytes(), 0);
    let missing = PemIdentitySettings { certificate: directory.path().join("absent.pem"), private_key: settings.private_key };
    let memory = MemoryBudget::new(16 * 1024 * 1024);
    assert_eq!(tls::load(&missing, &memory).unwrap_err().code.name, "rtdb.server/invalid-tls-identity");
    assert_eq!(memory.used_bytes(), 0);
}
