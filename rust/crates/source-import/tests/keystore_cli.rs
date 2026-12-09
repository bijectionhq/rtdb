use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use openssl::x509::X509;
use rtdb_source_import::java_keystore::StoreFormat;
use rtdb_source_import::keystore::{export_keystore_identity_pem, export_truststore_pem};
use sha1::{Digest, Sha1};

fn fixture_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_rtdb-source-import"))
}

fn take<'a>(bytes: &mut &'a [u8], count: usize) -> &'a [u8] {
    let (value, rest) = bytes.split_at(count);
    *bytes = rest;
    value
}

fn long<'a>(bytes: &mut &'a [u8]) -> &'a [u8] {
    let count = u32::from_be_bytes(take(bytes, 4).try_into().unwrap()) as usize;
    take(bytes, count)
}

fn short<'a>(bytes: &mut &'a [u8]) -> &'a [u8] {
    let count = u16::from_be_bytes(take(bytes, 2).try_into().unwrap()) as usize;
    take(bytes, count)
}

fn fixture_rsa1024_entry() -> (Vec<u8>, Vec<Vec<u8>>) {
    let mut bytes = include_bytes!("fixtures/rsa1024.jks").as_slice();
    assert_eq!(take(&mut bytes, 8), &[0xfe, 0xed, 0xfe, 0xed, 0, 0, 0, 2]);
    assert_eq!(take(&mut bytes, 4), 1u32.to_be_bytes());
    assert_eq!(take(&mut bytes, 4), 1u32.to_be_bytes());
    short(&mut bytes);
    take(&mut bytes, 8);
    let protected = long(&mut bytes).to_vec();
    let count = u32::from_be_bytes(take(&mut bytes, 4).try_into().unwrap());
    let certificates = (0..count)
        .map(|_| {
            short(&mut bytes);
            long(&mut bytes).to_vec()
        })
        .collect();
    (protected, certificates)
}

fn build_jks(entries: &[Vec<u8>], password: &str) -> Vec<u8> {
    let mut bytes = 0xfeedfeedu32.to_be_bytes().to_vec();
    bytes.extend_from_slice(&2u32.to_be_bytes());
    bytes.extend_from_slice(&u32::try_from(entries.len()).unwrap().to_be_bytes());
    for entry in entries {
        bytes.extend_from_slice(entry);
    }
    let mut hash = Sha1::new();
    for unit in password.encode_utf16() {
        hash.update(unit.to_be_bytes());
    }
    hash.update(b"Mighty Aphrodite");
    hash.update(&bytes);
    bytes.extend_from_slice(&hash.finalize());
    bytes
}

fn jks_key_entry(alias: &[u8], protected: &[u8], certificates: &[Vec<u8>]) -> Vec<u8> {
    let mut bytes = 1u32.to_be_bytes().to_vec();
    bytes.extend_from_slice(&u16::try_from(alias.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(alias);
    bytes.extend_from_slice(&0i64.to_be_bytes());
    bytes.extend_from_slice(&u32::try_from(protected.len()).unwrap().to_be_bytes());
    bytes.extend_from_slice(protected);
    bytes.extend_from_slice(&u32::try_from(certificates.len()).unwrap().to_be_bytes());
    for certificate in certificates {
        bytes.extend_from_slice(&5u16.to_be_bytes());
        bytes.extend_from_slice(b"X.509");
        bytes.extend_from_slice(&u32::try_from(certificate.len()).unwrap().to_be_bytes());
        bytes.extend_from_slice(certificate);
    }
    bytes
}

#[test]
fn exported_jks_and_pkcs12_identities_round_trip_into_rtdb_tls_pem_identity() {
    let cases = [
        (
            include_bytes!("fixtures/xtdb.example.com.p12").as_slice(),
            Some("password123"),
            None,
        ),
        (include_bytes!("fixtures/rsa1024.jks").as_slice(), Some("12345678"), None),
        (
            include_bytes!("fixtures/distinct-passwords.jks").as_slice(),
            Some("store_password"),
            Some("private_password"),
        ),
        (
            include_bytes!("fixtures/non-ascii-password.jks").as_slice(),
            Some("\u{10da}(\u{0ca0}\u{76ca}\u{0ca0}\u{10da})"),
            None,
        ),
    ];

    for (bytes, store_pw, key_pw) in cases {
        let exported =
            export_keystore_identity_pem(bytes, StoreFormat::Java, store_pw, key_pw, None).unwrap();
        let (chain, _key) =
            rtdb_tls::pem::identity(&exported.certificate_chain_pem, &exported.private_key_pem)
                .unwrap();
        assert_eq!(chain.len(), exported.certificate_count);
        assert!(!chain.is_empty());

        let debug_repr = format!("{exported:?}");
        assert!(debug_repr.contains("redacted"));
        assert!(!debug_repr.contains("BEGIN PRIVATE KEY"));
    }
}

#[test]
fn exported_multi_cert_chain_and_alias_selection_preserve_leaf_first_order() {
    let (protected, leaf_chain) = fixture_rsa1024_entry();
    let second_cert = X509::from_pem(include_bytes!("fixtures/xtdb.example.com.crt"))
        .unwrap()
        .to_der()
        .unwrap();
    let two_cert_chain = vec![leaf_chain[0].clone(), second_cert.clone()];
    let store = build_jks(
        &[
            jks_key_entry(b"first", &protected, &leaf_chain),
            jks_key_entry(b"second", &protected, &two_cert_chain),
        ],
        "12345678",
    );

    let exported = export_keystore_identity_pem(
        &store,
        StoreFormat::Java,
        Some("12345678"),
        None,
        Some("second"),
    )
    .unwrap();
    let (chain, _key) =
        rtdb_tls::pem::identity(&exported.certificate_chain_pem, &exported.private_key_pem)
            .unwrap();
    assert_eq!(chain.len(), 2);
    assert_eq!(chain[0].as_ref(), leaf_chain[0].as_slice());
    assert_eq!(chain[1].as_ref(), second_cert.as_slice());

    let missing_alias = export_keystore_identity_pem(
        &store,
        StoreFormat::Java,
        Some("12345678"),
        None,
        Some("nonexistent"),
    )
    .unwrap_err();
    assert_eq!(missing_alias.code.name, "rtdb.source-import/invalid-keystore");
}

#[test]
fn invalid_keystore_format_password_or_empty_store_returns_typed_error_without_echoing_secret() {
    let secret = "never-echo-this-wrong-password-98765";

    let wrong_pw = export_keystore_identity_pem(
        include_bytes!("fixtures/rsa1024.jks"),
        StoreFormat::Java,
        Some(secret),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(wrong_pw.code.name, "rtdb.source-import/invalid-keystore");
    assert!(!wrong_pw.to_string().contains(secret));

    let wrong_key_pw = export_keystore_identity_pem(
        include_bytes!("fixtures/distinct-passwords.jks"),
        StoreFormat::Java,
        Some("store_password"),
        Some(secret),
        None,
    )
    .unwrap_err();
    assert_eq!(wrong_key_pw.code.name, "rtdb.source-import/invalid-keystore");
    assert!(!wrong_key_pw.to_string().contains(secret));

    let bad_format = export_keystore_identity_pem(
        b"not a keystore at all",
        StoreFormat::Java,
        Some("12345678"),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(bad_format.code.name, "rtdb.source-import/invalid-keystore");

    let empty_id = export_keystore_identity_pem(
        include_bytes!("fixtures/empty.jks"),
        StoreFormat::Java,
        Some("12345678"),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(empty_id.code.name, "rtdb.source-import/invalid-keystore");

    let empty_trust = export_truststore_pem(
        include_bytes!("fixtures/empty.jks"),
        StoreFormat::Java,
        Some("12345678"),
    )
    .unwrap_err();
    assert_eq!(empty_trust.code.name, "rtdb.source-import/invalid-keystore");
}

#[test]
fn cli_converts_pkcs12_via_password_env_into_rtdb_tls_pem_with_0600_key_permissions() {
    let dir = tempfile::tempdir().unwrap();
    let cert_out = dir.path().join("server.crt.pem");
    let key_out = dir.path().join("server.key.pem");

    let output = bin()
        .args([
            "keystore",
            "--input",
            fixture_path("xtdb.example.com.p12").to_str().unwrap(),
            "--password-env",
            "TEST_KEYSTORE_PASSWORD",
            "--certificate-out",
            cert_out.to_str().unwrap(),
            "--private-key-out",
            key_out.to_str().unwrap(),
        ])
        .env("TEST_KEYSTORE_PASSWORD", "password123")
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty());
    assert!(output.stderr.is_empty());

    let cert_pem = fs::read(&cert_out).unwrap();
    let key_pem = fs::read(&key_out).unwrap();
    let (chain, _key) = rtdb_tls::pem::identity(&cert_pem, &key_pem).unwrap();
    assert_eq!(chain.len(), 1);

    let expected_cert = X509::from_pem(include_bytes!("fixtures/xtdb.example.com.crt"))
        .unwrap()
        .to_der()
        .unwrap();
    assert_eq!(chain[0].as_ref(), expected_cert.as_slice());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::symlink_metadata(&key_out).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[test]
fn cli_converts_jks_with_distinct_passwords_via_file_and_env_and_tightens_existing_key_mode() {
    let dir = tempfile::tempdir().unwrap();
    let store_pw_file = dir.path().join("store.pass");
    fs::write(&store_pw_file, b"store_password\n").unwrap();

    let cert_out = dir.path().join("cert.pem");
    let key_out = dir.path().join("key.pem");
    fs::write(&key_out, b"stale").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&key_out, fs::Permissions::from_mode(0o644)).unwrap();
    }

    let output = bin()
        .args([
            "keystore",
            "--input",
            fixture_path("distinct-passwords.jks").to_str().unwrap(),
            "--password-file",
            store_pw_file.to_str().unwrap(),
            "--key-password-env",
            "TEST_KEY_PASSWORD",
            "--certificate-out",
            cert_out.to_str().unwrap(),
            "--private-key-out",
            key_out.to_str().unwrap(),
        ])
        .env("TEST_KEY_PASSWORD", "private_password")
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let cert_pem = fs::read(&cert_out).unwrap();
    let key_pem = fs::read(&key_out).unwrap();
    let (chain, _key) = rtdb_tls::pem::identity(&cert_pem, &key_pem).unwrap();
    assert!(!chain.is_empty());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::symlink_metadata(&key_out).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
}

#[test]
fn cli_exports_truststore_pem_without_decrypting_private_keys() {
    let dir = tempfile::tempdir().unwrap();
    let trust_out = dir.path().join("trust.pem");
    let passwordless_out = dir.path().join("trust-no-pw.pem");

    let output = bin()
        .args([
            "keystore",
            "--truststore",
            "--input",
            fixture_path("distinct-passwords.jks").to_str().unwrap(),
            "--password",
            "store_password",
            "--certificate-out",
            trust_out.to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let pem = fs::read(&trust_out).unwrap();
    let certs = X509::stack_from_pem(&pem).unwrap();
    assert!(!certs.is_empty());
    assert!(!String::from_utf8_lossy(&pem).contains("PRIVATE KEY"));

    let passwordless = bin()
        .args([
            "keystore",
            "--truststore",
            "--input",
            fixture_path("rsa1024.jks").to_str().unwrap(),
            "--certificate-out",
            passwordless_out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        passwordless.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&passwordless.stderr)
    );
    assert!(!X509::stack_from_pem(&fs::read(&passwordless_out).unwrap()).unwrap().is_empty());
}

#[test]
fn cli_selects_requested_alias_and_refuses_unknown_alias() {
    let (protected, leaf_chain) = fixture_rsa1024_entry();
    let second_cert = X509::from_pem(include_bytes!("fixtures/xtdb.example.com.crt"))
        .unwrap()
        .to_der()
        .unwrap();
    let two_cert_chain = vec![leaf_chain[0].clone(), second_cert];
    let store = build_jks(
        &[
            jks_key_entry(b"first", &protected, &leaf_chain),
            jks_key_entry(b"second", &protected, &two_cert_chain),
        ],
        "12345678",
    );

    let dir = tempfile::tempdir().unwrap();
    let jks_path = dir.path().join("multi.jks");
    fs::write(&jks_path, &store).unwrap();
    let cert_out = dir.path().join("cert.pem");
    let key_out = dir.path().join("key.pem");

    let ok = bin()
        .args([
            "keystore",
            "--input",
            jks_path.to_str().unwrap(),
            "--password",
            "12345678",
            "--alias",
            "second",
            "--certificate-out",
            cert_out.to_str().unwrap(),
            "--private-key-out",
            key_out.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(ok.status.success(), "stderr: {}", String::from_utf8_lossy(&ok.stderr));
    let (chain, _key) =
        rtdb_tls::pem::identity(&fs::read(&cert_out).unwrap(), &fs::read(&key_out).unwrap())
            .unwrap();
    assert_eq!(chain.len(), 2);

    let missing_cert = dir.path().join("missing-cert.pem");
    let missing_key = dir.path().join("missing-key.pem");
    let missing = bin()
        .args([
            "keystore",
            "--input",
            jks_path.to_str().unwrap(),
            "--password",
            "12345678",
            "--alias",
            "absent",
            "--certificate-out",
            missing_cert.to_str().unwrap(),
            "--private-key-out",
            missing_key.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(missing.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&missing.stderr).starts_with("rtdb.source-import/invalid-keystore:"));
    assert!(!missing_cert.exists());
    assert!(!missing_key.exists());
}

#[test]
fn cli_reports_typed_error_without_echoing_password_or_creating_outputs_on_failure() {
    let dir = tempfile::tempdir().unwrap();
    let cert_out = dir.path().join("cert.pem");
    let key_out = dir.path().join("key.pem");
    let wrong_secret = "super-secret-wrong-pw-42";

    let output = bin()
        .args([
            "keystore",
            "--input",
            fixture_path("rsa1024.jks").to_str().unwrap(),
            "--password",
            wrong_secret,
            "--certificate-out",
            cert_out.to_str().unwrap(),
            "--private-key-out",
            key_out.to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("rtdb.source-import/invalid-keystore:"), "stderr: {stderr}");
    assert!(!stderr.contains(wrong_secret), "password leaked in stderr: {stderr}");
    assert!(!cert_out.exists());
    assert!(!key_out.exists());
}

#[test]
fn cli_exits_2_with_typed_usage_error_on_bad_flags_and_0_on_help() {
    let bad = bin().args(["keystore", "--input", "only.jks"]).output().unwrap();
    assert_eq!(bad.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(stderr.starts_with("rtdb.source-import/usage:"), "stderr: {stderr}");

    let help = bin().args(["keystore", "--help"]).output().unwrap();
    assert_eq!(help.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&help.stdout);
    assert!(stdout.contains("rtdb-source-import keystore"));
}

#[cfg(unix)]
#[test]
fn cli_refuses_to_write_private_key_through_symlink() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("target.txt");
    fs::write(&target, b"do-not-overwrite").unwrap();
    let link = dir.path().join("key-link.pem");
    symlink(&target, &link).unwrap();
    let cert_out = dir.path().join("cert.pem");

    let output = bin()
        .args([
            "keystore",
            "--input",
            fixture_path("rsa1024.jks").to_str().unwrap(),
            "--password",
            "12345678",
            "--certificate-out",
            cert_out.to_str().unwrap(),
            "--private-key-out",
            link.to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.starts_with("rtdb.source-import/io:"), "stderr: {stderr}");
    assert_eq!(fs::read(&target).unwrap(), b"do-not-overwrite");
    assert!(!cert_out.exists());
}
