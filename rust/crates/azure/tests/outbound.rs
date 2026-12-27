use std::{sync::Arc, time::Duration};

use rtdb_azure::{AzureConfig, AzurePorts, credential_port::{AzureAuth, AzureCredential, AzureCredentialPort}};
use rtdb_blob::{Error, IoRegion, StorageRoot, Versioning};
use rtdb_effects::system;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct Credentials;

#[async_trait::async_trait]
impl AzureCredentialPort for Credentials {
    async fn credential(&self) -> rtdb_value::error::Result<AzureCredential> {
        Ok(AzureCredential { auth: AzureAuth::BearerToken("fixture".into()), expires_at: None })
    }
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
            let mut config = AzureConfig::new("account", "container");
            config.storage_account_endpoint = Some(origin);
            let ports = AzurePorts { wall: system::wall(), entropy: system::entropy() };
            let opened = config.open(http.infrastructure_client(), Arc::new(Credentials),
                IoRegion::new(system::monotonic()), ports, &StorageRoot::root()).await;
            if !admitted {
                assert!(matches!(opened, Err(Error::ProbeRefused { .. })));
            } else {
                assert!(matches!(opened.unwrap().profile.versioning, Versioning::Versioned(_)));
            }
        };
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(server, exercise) }).await.unwrap();
    }
}
