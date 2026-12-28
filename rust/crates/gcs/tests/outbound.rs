use std::{sync::Arc, time::Duration};

use rtdb_blob::{EraseOutcome, Error, FamilySpace, IoRegion, ObjectKey, StorageRoot, Versioning};
use rtdb_gcs::{GcsConfig, credential_port::{GcsCredential, GcsCredentialPort}};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Credentials;

#[async_trait::async_trait]
impl GcsCredentialPort for Credentials {
    async fn credential(&self) -> rtdb_value::error::Result<GcsCredential> {
        Ok(GcsCredential { bearer_token: "fixture".into(), user_project: Some("payer".into()), expires_at: None })
    }
}

const BUCKET: &str = r#"{"name":"bucket","location":"EU","versioning":{"enabled":true},"billing":{"requesterPays":true}}"#;
const FIRST: &str = r#"{"kind":"storage#objects","items":[{"name":"app/db/registers/a","generation":"8","size":"2"}],"nextPageToken":"a+b"}"#;
const SECOND: &str = r#"{"kind":"storage#objects","items":[{"name":"app/db/registers/a","generation":"7","size":"1","timeDeleted":"past"},{"name":"app/db/registers/ab","generation":"6","size":"1"}]}"#;
const EMPTY: &str = r#"{"kind":"storage#objects"}"#;

#[tokio::test]
async fn a_soft_delete_policy_refuses_the_mount() {
    let replies = [("GET", "b/bucket?", r#"{"name":"bucket","location":"EU","softDeletePolicy":{"retentionDurationSeconds":"604800"}}"#)];
    exchange(&replies, |config, http| async move {
        let opened = config.open(http, Arc::new(Credentials), io(), rtdb_effects::system::entropy(), &root()).await;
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
    exchange(&replies, |config, http| async move {
        let opened = config.open(http, Arc::new(Credentials), io(), rtdb_effects::system::entropy(), &root()).await.unwrap();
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
        exchange(&replies, |config, http| async move {
            let retirement = config.open_retirement(http, Arc::new(Credentials), io(), rtdb_effects::system::entropy(), &root()).await.unwrap();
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
    exchange(&replies, |config, http| async move {
        let retirement = config.open_retirement(http, Arc::new(Credentials), io(), rtdb_effects::system::entropy(), &root()).await.unwrap();
        let result = retirement.erase(FamilySpace::Register, &ObjectKey::new("a").unwrap()).await;
        assert!(matches!(result, Err(Error::InvalidInventory { .. })));
    }).await;
}

fn root() -> StorageRoot { StorageRoot::parse("db").unwrap() }
fn io() -> Arc<IoRegion> { IoRegion::new(rtdb_effects::system::monotonic()) }

async fn exchange<F: Future<Output = ()>>(
    replies: &[(&str, &str, &str)],
    exercise: impl FnOnce(GcsConfig, rtdb_outbound::HttpClient<rtdb_outbound::Infrastructure>) -> F,
) {
    let (mut listener, tls, http, origin) = rtdb_outbound::test_support::memory_origin("storage.example").await;
    let mut config = GcsConfig::new("owner", "bucket");
    config.endpoint = Some(origin);
    config.prefix = Some("app".into());
    let server = async {
        let mut stream = listener.accept().await.unwrap().secure_server(&tls, Duration::from_secs(5)).await.unwrap();
        for &(method, expected, body) in replies {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
            let request = String::from_utf8(head).unwrap();
            let line = request.lines().next().unwrap();
            assert!(line.starts_with(method) && line.contains(expected), "{line}");
            assert_eq!(line.matches("userProject=payer").count(), 1);
            assert!(request.to_ascii_lowercase().contains("\r\nauthorization: bearer fixture\r\n"));
            let status = if method == "DELETE" { "204 No Content" } else { "200 OK" };
            let reply = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n{body}", body.len());
            stream.write_all(reply.as_bytes()).await.unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(server, exercise(config, http.infrastructure_client()));
    }).await.unwrap();
}
