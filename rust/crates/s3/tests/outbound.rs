use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use bytes::Bytes;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rtdb_blob::{CreateOutcome, IoRegion, ObjectKey, ReadContext, StorageRoot};
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::{Acceptance, MemoryNetwork, NetAddress, Network};
use rtdb_outbound::{AwsHttpClient, HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout, TrustAnchors};
use rtdb_s3::{S3Config, credential_port::{S3Credential, S3CredentialPort}};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

struct TestCredentials;

#[async_trait::async_trait]
impl S3CredentialPort for TestCredentials {
    async fn credential(&self) -> rtdb_value::error::Result<S3Credential> {
        Ok(S3Credential {
            access_key_id: "fixture".into(),
            secret_access_key: "test-secret".into(),
            session_token: None,
            expires_at: None,
        })
    }
}

#[tokio::test]
async fn s3_probes_and_streams_signed_registers_over_pinned_memory_network() {
    let host = "s3.example";
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec![host.into()]).unwrap().signed_by(&key, &issuer).unwrap();
    let server = rustls::ServerConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions().unwrap().with_no_client_auth()
        .with_single_cert(vec![leaf.der().clone()], PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der()))).unwrap();
    let acceptance = Acceptance::Tls(Arc::new(server));
    let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
    let mut listener = network.bind(NetAddress::memory("s3.example:443")).await.unwrap();

    let origin = format!("https://{host}");
    let anchors = TrustAnchors::new(vec![ca.der().as_ref().to_vec()]).unwrap();
    let endpoint = InfrastructureEndpoint::new(&origin, Some(anchors)).unwrap();
    let grant = Infrastructure::new(network, vec![endpoint], None).unwrap();
    let http = AwsHttpClient::new(
        HttpClient::new(grant, MemoryBudget::new(1 << 20)),
        NonZeroTimeout::from_secs(5).unwrap(),
        NonZeroUsize::new(1 << 20).unwrap(),
    );

    let serve = async {
        let mut connection = listener.accept().await.unwrap()
            .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
        let versioning = "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>";
        let lock = "<ObjectLockConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>";
        let lifecycle = concat!(
            "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            "<Rule><ID>abort</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>",
            "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>",
            "</AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
        );
        for (request, headers, body) in [
            ("HEAD /test-bucket", "x-amz-bucket-region: us-east-1\r\n", ""),
            ("GET /test-bucket?versioning", "", versioning),
            ("GET /test-bucket?object-lock", "", lock),
            ("GET /test-bucket?lifecycle", "", lifecycle),
            ("PUT /test-bucket/registers/one", "etag: \"fixture\"\r\n", ""),
            ("GET /test-bucket/registers/one", "etag: \"fixture\"\r\n", "rtdb"),
        ] {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(connection.read_u8().await.unwrap()); }
            let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
            let target = head.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
            let (method, path) = target.split_once(' ').unwrap();
            let target = format!("{} {}", method.to_ascii_uppercase(), path.replace("/?", "?"));
            assert!(target.starts_with(request), "{target}");
            assert!(head.contains("\r\nauthorization: aws4-hmac-sha256 credential=fixture/"));
            if request.starts_with("PUT") {
                assert!(head.contains("\r\nif-none-match: *\r\n"));
                assert!(head.contains("\r\ncontent-length: 4\r\n"));
                let mut payload = [0; 4];
                connection.read_exact(&mut payload).await.unwrap();
                assert_eq!(&payload, b"rtdb");
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\n{headers}Content-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                body.len(),
            );
            connection.write_all(response.as_bytes()).await.unwrap();
        }
    };
    let exercise = async {
        let mut config = S3Config::new("test-bucket");
        config.endpoint = Some(origin);
        config.region = Some("us-east-1".into());
        let provider = config.open(http, Arc::new(TestCredentials), IoRegion::new(), &StorageRoot::root()).await.unwrap();
        let key = ObjectKey::new("one").unwrap();
        let CreateOutcome::Created(tag) = provider.registers.create(&key, Bytes::from_static(b"rtdb")).await.unwrap() else {
            panic!("expected a new register");
        };
        let (bytes, read_tag) = provider.registers.get_tagged(&key, &ReadContext::foreground()).await.unwrap().unwrap();
        assert_eq!(tag, read_tag);
        assert_eq!(bytes, "rtdb");
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}
