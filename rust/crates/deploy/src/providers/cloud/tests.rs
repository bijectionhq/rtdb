use super::*;
use rtdb_blob::{EraseOutcome, Versioning};
use rtdb_unit_contract::{FamilySpace, ObjectKey};
use rtdb_effects::system;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn grant(origin: &str, http: rtdb_outbound::AwsHttpClient) -> (tempfile::TempDir, Grant) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    std::fs::write(&path, "fixture").unwrap();
    let client = http.infrastructure_client().for_origin(origin).unwrap();
    (dir, Grant { origin: Url::parse(origin).unwrap(), client, token: ObjectToken::new(path, system::wall()) })
}

const BUCKET: &str = r#"{"name":"bucket","location":"EU","versioning":{"enabled":true},"billing":{"requesterPays":true}}"#;
const FIRST: &str = r#"{"kind":"storage#objects","items":[{"name":"app/db/registers/a","generation":"8","size":"2"}],"nextPageToken":"a+b"}"#;
const SECOND: &str = r#"{"kind":"storage#objects","items":[{"name":"app/db/registers/a","generation":"7","size":"1","timeDeleted":"past"},{"name":"app/db/registers/ab","generation":"6","size":"1"}]}"#;
const EMPTY: &str = r#"{"kind":"storage#objects"}"#;

#[tokio::test]
async fn invalid_prefix_is_refused_before_any_bucket_request() {
    let (_listener, _tls, http, origin) = rtdb_outbound::test_support::memory_origin("storage.example").await;
    let (_dir, grant) = grant(&origin, http);
    assert!(gcs(grant, "owner", "bucket", Some("../escape"), None, io(), &system::effects()).await.is_err());
}

#[tokio::test]
async fn requester_pays_requires_a_billing_project() {
    exchange(&[("GET", "b/bucket", BUCKET)], false, |provider| async move {
        assert!(matches!(provider, Err(Error::ProbeRefused { .. })));
    }).await;
}

#[tokio::test]
async fn a_soft_delete_policy_refuses_the_mount() {
    let replies = [("GET", "b/bucket?", r#"{"name":"bucket","location":"EU","softDeletePolicy":{"retentionDurationSeconds":"604800"}}"#)];
    exchange(&replies, true, |provider| async move {
        let opened = provider.and_then(|p| p.open(&root()));
        assert!(matches!(opened, Err(Error::ProbeRefused { .. })));
    }).await;
}

#[tokio::test]
async fn billed_inventory_preserves_the_mount_and_the_opaque_cursor() {
    let replies = [
        ("GET", "b/bucket?", BUCKET),
        ("GET", "prefix=app%2Fdb%2Fregisters%2F&versions=true", FIRST),
        ("GET", "pageToken=a%2Bb&versions=true", SECOND),
    ];
    exchange(&replies, true, |provider| async move {
        let opened = provider.and_then(|p| p.open(&root())).unwrap();
        let Versioning::Versioned(inventory) = opened.profile.versioning else { panic!() };
        let prefix = ObjectKey::new("registers").unwrap();
        let page = inventory.list_versions(Some(&prefix), None, 2).await.unwrap();
        let entry = page.entries.first().unwrap();
        assert_eq!(entry.key.as_str(), "registers/a");
        assert_eq!(entry.version.key, "app/db/registers/a");
        assert_eq!(entry.version.namespace.bucket, "bucket");
        assert_eq!(entry.version.version, "8");
        assert!(inventory.list_versions(None, page.next.as_ref(), 2).await.is_err());
        let page = inventory.list_versions(Some(&prefix), page.next.as_ref(), 2).await.unwrap();
        assert_eq!(page.entries.first().unwrap().is_latest, Some(false));
        assert!(page.next.is_none());
    }).await;
}

#[tokio::test]
async fn retirement_deletes_only_exact_generations_and_checks_again() {
    for final_page in [EMPTY, FIRST] {
        let mut replies = vec![
            ("GET", "b/bucket?", BUCKET),
            ("GET", "prefix=app%2Fdb%2Fregisters%2Fa&versions=true", FIRST),
            ("GET", "pageToken=a%2Bb&versions=true", SECOND),
            ("DELETE", "registers%2Fa?userProject=payer&generation=7&ifGenerationMatch=7", ""),
            ("DELETE", "registers%2Fa?userProject=payer&generation=8&ifGenerationMatch=8", ""),
            ("GET", "prefix=app%2Fdb%2Fregisters%2Fa&versions=true", final_page),
        ];
        if final_page == FIRST { replies.push(("GET", "pageToken=a%2Bb", EMPTY)); }
        exchange(&replies, true, |provider| async move {
            let retirement = provider.unwrap().retirement(&root()).unwrap();
            let result = retirement.erase(FamilySpace::Register, &ObjectKey::new("a").unwrap()).await;
            if final_page == EMPTY {
                assert_eq!(result.unwrap(), EraseOutcome::Settled);
            } else {
                assert!(matches!(result, Err(Error::Remote { .. })));
            }
        }).await;
    }
}

#[tokio::test]
async fn a_repeated_generation_refuses_the_scan_before_any_delete() {
    let replies = [
        ("GET", "b/bucket?", BUCKET),
        ("GET", "versions=true", FIRST),
        ("GET", "pageToken=a%2Bb", r#"{"kind":"storage#objects","items":[{"name":"app/db/registers/a","generation":"8","size":"2"}]}"#),
    ];
    exchange(&replies, true, |provider| async move {
        let retirement = provider.unwrap().retirement(&root()).unwrap();
        let result = retirement.erase(FamilySpace::Register, &ObjectKey::new("a").unwrap()).await;
        assert!(matches!(result, Err(Error::InvalidInventory { .. })));
    }).await;
}

fn root() -> StorageRoot { StorageRoot::parse("db").unwrap() }
fn io() -> Arc<IoRegion> { IoRegion::new(rtdb_effects::system::monotonic()) }

async fn exchange<F: Future<Output = ()>>(
    replies: &[(&str, &str, &str)],
    billed: bool,
    exercise: impl FnOnce(Result<Arc<Provider>>) -> F,
) {
    let (mut listener, tls, http, origin) = rtdb_outbound::test_support::memory_origin("storage.example").await;
    let (_directory, grant) = grant(&origin, http);
    let server = async {
        let mut stream = listener.accept().await.unwrap().secure_server(&tls, Duration::from_secs(5)).await.unwrap();
        for &(method, expected, body) in replies {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
            let request = String::from_utf8(head).unwrap();
            let line = request.lines().next().unwrap();
            assert!(line.starts_with(method) && line.contains(expected), "{line}");
            assert_eq!(line.matches("userProject=payer").count(), usize::from(billed));
            assert!(request.to_ascii_lowercase().contains("\r\nauthorization: bearer fixture\r\n"));
            let status = if method == "DELETE" { "204 No Content" } else { "200 OK" };
            let reply = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        let probe = async {
            let provider = gcs(grant, "owner", "bucket", Some("app"), billed.then(|| "payer".into()), io(), &system::effects()).await;
            exercise(provider).await
        };
        tokio::join!(server, probe);
    }).await.unwrap();
}

#[tokio::test]
async fn signed_container_probe_separates_versioning_from_legal_holds() {
    for (versioning, held, admitted) in [
        ("x-ms-versioning-enabled: true\r\n", true, false),
        ("x-ms-versioning-enabled: true\r\n", false, true),
        ("", false, false),
    ] {
        let (mut listener, tls, http, origin) = rtdb_outbound::test_support::memory_origin("azure.example").await;
        let server = async {
            let mut stream = listener.accept().await.unwrap().secure_server(&tls, Duration::from_secs(5)).await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
            let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
            assert!(head.starts_with("head /container?restype=container http/1.1\r\n"));
            assert!(head.contains("\r\nauthorization: bearer fixture\r\n"));
            assert!(head.contains("\r\nx-ms-date: "));
            let reply = format!("HTTP/1.1 200 OK\r\n{versioning}x-ms-has-immutability-policy: false\r\nx-ms-has-legal-hold: {held}\r\n\r\n");
            stream.write_all(reply.as_bytes()).await.unwrap();
        };
        let exercise = async {
            let (_directory, grant) = grant(&origin, http);
            let opened = azure(grant, "account", "container", None, io(), &system::effects()).await
                .and_then(|provider| provider.open(&StorageRoot::root()));
            if !admitted {
                assert!(matches!(opened, Err(Error::ProbeRefused { .. })));
            } else {
                assert!(matches!(opened.unwrap().profile.versioning, Versioning::Versioned(_)));
            }
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(server, exercise) }).await.unwrap();
    }
}
