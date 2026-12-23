use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use bytes::Bytes;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rtdb_blob::{CreateOutcome, DeleteOutcome, Error, Holds, IoRegion, ObjectKey, ReadContext, ReplaceOutcome, StorageRoot, Versioning};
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
    probe_and_exercise_registers(Lifecycle::Complete).await;
}

#[tokio::test]
async fn s3_refuses_a_missing_lifecycle_rule() {
    probe_and_exercise_registers(Lifecycle::Missing).await;
}

#[tokio::test]
async fn s3_refuses_a_partial_lifecycle_response_even_with_the_rule() {
    probe_and_exercise_registers(Lifecycle::Partial).await;
}

enum Lifecycle {
    Complete,
    Missing,
    Partial,
}

async fn probe_and_exercise_registers(reply: Lifecycle) {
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
        let versioning = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        let lock = "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>";
        let lifecycle = concat!(
            "<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            "<Rule><ID>abort</ID><Filter><Prefix></Prefix></Filter><Status>Enabled</Status>",
            "<AbortIncompleteMultipartUpload><DaysAfterInitiation>1</DaysAfterInitiation>",
            "</AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>",
        );
        let (status, lifecycle) = match reply {
            Lifecycle::Complete => ("200 OK", lifecycle),
            Lifecycle::Missing => ("200 OK", "<LifecycleConfiguration/>"),
            Lifecycle::Partial => ("206 Partial Content", lifecycle),
        };
        let mut replies = vec![
            ("HEAD /test-bucket", "200 OK", "x-amz-bucket-region: us-east-1\r\n", "", None),
            ("GET /test-bucket?versioning", "200 OK", "", versioning, None),
            ("GET /test-bucket?object-lock", "200 OK", "", lock, None),
            ("GET /test-bucket?lifecycle", status, "", lifecycle, None),
        ];
        if matches!(reply, Lifecycle::Complete) {
            replies.extend([
                ("PUT /test-bucket/registers/one", "200 OK", "etag: \"fixture\"\r\n", "", Some("if-none-match: *")),
                ("GET /test-bucket/registers/one", "200 OK", "etag: \"fixture\"\r\n", "rtdb", None),
                ("GET /test-bucket/registers/one", "304 Not Modified", "", "", Some("if-none-match: \"fixture\"")),
                ("PUT /test-bucket/registers/one", "412 Precondition Failed", "", "<Error><Code>PreconditionFailed</Code></Error>", Some("if-match: \"fixture\"")),
                ("DELETE /test-bucket/registers/one", "412 Precondition Failed", "", "<Error><Code>PreconditionFailed</Code></Error>", Some("if-match: \"fixture\"")),
                ("GET /test-bucket/registers/one", "200 OK", "etag: \"FiXture\"\r\n", "next", None),
                ("DELETE /test-bucket/registers/one", "404 Not Found", "", "<Error><Code>AccessDenied</Code></Error>", Some("if-match: \"FiXture\"")),
                ("DELETE /test-bucket/registers/one", "404 Not Found", "", "<Error><Code>NoSuchBucket</Code></Error>", Some("if-match: \"FiXture\"")),
                ("GET /test-bucket/registers/one", "404 Not Found", "", "<Error><Code>NoSuchBucket</Code></Error>", None),
                ("PUT /test-bucket/registers/one", "412 Precondition Failed", "", "<Error><Code>ExpiredToken</Code></Error>", Some("if-none-match: *")),
                ("PUT /test-bucket/registers/one", "409 Conflict", "", "<Error><Code>InvalidToken</Code></Error>", Some("if-match: \"FiXture\"")),
                ("DELETE /test-bucket/registers/one", "204 No Content", "", "", Some("if-match: \"FiXture\"")),
                ("DELETE /test-bucket/registers/one", "404 Not Found", "", "<Error><Code>NoSuchKey</Code></Error>", Some("if-match: \"FiXture\"")),
                ("GET /test-bucket?list-type=2", "200 OK", "", concat!(
                    "<ListBucketResult><IsTruncated>false</IsTruncated>",
                    "<NextContinuationToken>more</NextContinuationToken></ListBucketResult>",
                ), None),
                ("GET /test-bucket?list-type=2", "200 OK", "", concat!(
                    "<ListBucketResult><MaxKeys>0</MaxKeys>",
                    "<IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>",
                ), None),
                ("GET /test-bucket?list-type=2", "200 OK", "", concat!(
                    "<ListBucketResult><Name>test-bucket</Name><Prefix>registers/</Prefix>",
                    "<IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>",
                ), None),
                ("GET /test-bucket?list-type=2", "206 Partial Content", "",
                    "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>", None),
                ("GET /test-bucket?list-type=2", "206 Partial Content", "",
                    "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>", None),
                ("GET /test-bucket?versions", "206 Partial Content", "",
                    "<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>", None),
                ("GET /test-bucket/registers/one", "206 Partial Content", "etag: \"fixture\"\r\nContent-Range: bytes 0-1/4\r\nConnection: close\r\n", "rt", None),
                ("GET /test-bucket/immutable/one", "206 Partial Content", "Content-Range: bytes 0-1/4\r\nConnection: close\r\n", "rt", None),
                ("GET /test-bucket/registers/one", "200 OK", "etag: \"fixture\"\r\nConnection: close\r\n", "rt", None),
                ("GET /test-bucket/immutable/one", "200 OK", "Connection: close\r\n", "rt", None),
                ("GET /test-bucket/immutable/one", "206 Partial Content", "Content-Range: bytes 0-1/4\r\n", "rt", Some("range: bytes=0-1")),
                ("GET /test-bucket/immutable/one", "206 Partial Content", "Content-Range: bytes 0-1/4\r\n", "rt", Some("range: bytes=2-3")),
            ]);
        }
        for (request, status, headers, body, condition) in replies {
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(connection.read_u8().await.unwrap()); }
            let original = String::from_utf8(head).unwrap();
            let head = original.to_ascii_lowercase();
            let target = head.lines().next().unwrap().split_whitespace().take(2).collect::<Vec<_>>().join(" ");
            let (method, path) = target.split_once(' ').unwrap();
            let target = format!("{} {}", method.to_ascii_uppercase(), path.replace("/?", "?"));
            assert!(target.starts_with(request), "{target}");
            assert!(head.contains("\r\nauthorization: aws4-hmac-sha256 credential=fixture/"));
            if let Some(condition) = condition {
                let (name, expected) = condition.split_once(": ").unwrap();
                let values = original.lines().filter_map(|line| line.split_once(':'))
                    .filter(|(field, _)| field.eq_ignore_ascii_case(name))
                    .map(|(_, value)| value.trim()).collect::<Vec<_>>();
                assert_eq!(values, [expected], "{name}");
            }
            if method == "put" {
                assert!(head.contains("\r\ncontent-length: 4\r\n"));
                let mut payload = [0; 4];
                connection.read_exact(&mut payload).await.unwrap();
                assert_eq!(&payload, b"rtdb");
            }
            // A whole object that only the end of its connection ends: no header says whether more was to come.
            let names_no_end = status == "200 OK" && headers.contains("Connection: close\r\n");
            let length = if names_no_end { String::new() } else { format!("Content-Length: {}\r\n", body.len()) };
            let response = format!("HTTP/1.1 {status}\r\n{headers}Content-Type: application/xml\r\n{length}\r\n{body}");
            connection.write_all(response.as_bytes()).await.unwrap();
            if headers.contains("Connection: close\r\n") {
                connection.shutdown().await.unwrap();
                connection = listener.accept().await.unwrap()
                    .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
            }
        }
    };
    let exercise = async {
        let mut config = S3Config::new("test-bucket");
        config.endpoint = Some(origin);
        let missing_region = config.open(http.clone(), Arc::new(TestCredentials), IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await;
        assert!(matches!(missing_region, Err(Error::ProbeRefused { .. })));
        config.region = Some("us-east-1".into());
        let opened = config.open(http, Arc::new(TestCredentials), IoRegion::new(rtdb_effects::system::monotonic()), &StorageRoot::root()).await;
        if !matches!(reply, Lifecycle::Complete) {
            assert!(matches!(opened, Err(Error::ProbeRefused { .. })));
            return;
        }
        let provider = opened.unwrap();
        assert!(provider.profile.namespace.as_str().contains("us-east-1:test-bucket"));
        assert!(matches!(provider.profile.versioning, Versioning::Versioned(_)));
        assert!(matches!(provider.profile.holds, Holds::Retention(_)));
        assert_eq!(provider.profile.stage_expiry.max_age, Duration::from_secs(86_400));
        let key = ObjectKey::new("one").unwrap();
        let CreateOutcome::Created(tag) = provider.registers.create(&key, Bytes::from_static(b"rtdb")).await.unwrap() else {
            panic!("expected a new register");
        };
        let (bytes, read_tag) = provider.registers.get_tagged(&key, &ReadContext::foreground()).await.unwrap().unwrap();
        assert_eq!(tag, read_tag);
        assert_eq!(bytes, "rtdb");
        assert_eq!(provider.registers.get_if_changed(&key, &tag, &ReadContext::foreground()).await.unwrap(),
            rtdb_blob::TaggedObject::Unchanged);
        assert_eq!(provider.registers.replace(&key, &tag, Bytes::from_static(b"rtdb")).await.unwrap(), ReplaceOutcome::Conflict);
        assert_eq!(provider.registers.delete_tagged(&key, &tag).await.unwrap(), DeleteOutcome::Conflict);
        let (body, current) = provider.registers.get_tagged(&key, &ReadContext::foreground()).await.unwrap().unwrap();
        assert_eq!(body, "next");
        assert_ne!(tag, current);
        assert!(matches!(provider.registers.delete_tagged(&key, &current).await, Err(Error::PermissionDenied { .. })));
        assert!(matches!(provider.registers.delete_tagged(&key, &current).await, Err(Error::Remote { .. })));
        assert!(matches!(provider.registers.get_tagged(&key, &ReadContext::foreground()).await, Err(Error::Remote { .. })));
        assert!(matches!(provider.registers.create(&key, Bytes::from_static(b"rtdb")).await, Err(Error::PermissionDenied { .. })));
        assert!(matches!(provider.registers.replace(&key, &current, Bytes::from_static(b"rtdb")).await, Err(Error::PermissionDenied { .. })));
        assert_eq!(provider.registers.delete_tagged(&key, &current).await.unwrap(), DeleteOutcome::Deleted);
        assert_eq!(provider.registers.delete_tagged(&key, &current).await.unwrap(), DeleteOutcome::Missing);
        let ctx = ReadContext::foreground();
        assert!(matches!(provider.registers.list_page(None, None, 1, &ctx).await, Err(Error::Remote { .. })));
        assert!(matches!(provider.registers.list_page(None, None, 1, &ctx).await, Err(Error::Remote { .. })));
        let empty = provider.registers.list_page(None, None, 1, &ctx).await.unwrap();
        assert!(empty.entries.is_empty() && empty.next.is_none());
        let children = rtdb_blob::ChildRequest { limit: NonZeroUsize::new(1).unwrap(), cursor: None };
        let flat = provider.registers.list_page(None, None, 1, &ctx).await;
        let direct = provider.registers.list_children(&key, children, &ctx).await;
        let Versioning::Versioned(inventory) = &provider.profile.versioning else { unreachable!() };
        let versions = inventory.list_versions(None, None, 1).await;
        assert!(matches!(flat, Err(Error::Remote { .. })), "{flat:?}");
        assert!(matches!(direct, Err(Error::Remote { .. })), "{direct:?}");
        assert!(matches!(versions, Err(Error::Remote { .. })), "{versions:?}");
        let register = provider.registers.get_tagged(&key, &ctx).await;
        let whole = provider.immutable.read(&key, None, &ctx).await;
        let endless_register = provider.registers.get_tagged(&key, &ctx).await;
        let endless_object = provider.immutable.read(&key, None, &ctx).await;
        assert_eq!(provider.immutable.read(&key, Some(0..2), &ctx).await.unwrap(), "rt");
        let shifted = provider.immutable.read(&key, Some(2..4), &ctx).await;
        assert!(matches!(shifted, Err(Error::Remote { .. })), "{shifted:?}");
        assert!(matches!(register, Err(Error::Remote { .. })), "{register:?}");
        assert!(matches!(whole, Err(Error::Remote { .. })), "{whole:?}");
        assert!(matches!(endless_register, Err(Error::Remote { .. })), "{endless_register:?}");
        assert!(matches!(endless_object, Err(Error::Remote { .. })), "{endless_object:?}");
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}
