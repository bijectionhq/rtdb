use std::time::Duration;

use bytes::Bytes;
use rtdb_blob::{CreateOutcome, DeleteOutcome, Holds, IoRegion, ReadContext, ReplaceOutcome, Versioning};
use rtdb_unit_contract::{Error, ObjectKey, StorageRoot};
use rtdb_s3::{S3Config, open::probe};
use aws_smithy_runtime_api::client::http::SharedHttpClient;
use rtdb_s3::open::S3Transport;
use aws_credential_types::{Credentials, provider::SharedCredentialsProvider};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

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
    let (mut listener, acceptance, http, origin) = rtdb_outbound::test_support::memory_origin("s3.example").await;

    let serve = async {
        let mut connection = listener.accept().await.unwrap()
            .secure_server(&acceptance, Duration::from_secs(5)).await.unwrap();
        let versioning = "<VersioningConfiguration/>";
        let lock = "<Error><Code>ObjectLockConfigurationNotFoundError</Code></Error>";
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
            ("GET /test-bucket?versioning", "200 OK", "", versioning, None),
            ("GET /test-bucket?object-lock", "404 Not Found", "", lock, None),
            ("GET /test-bucket?lifecycle", status, "", lifecycle, None),
        ];
        if matches!(reply, Lifecycle::Complete) {
            replies.extend([
                ("PUT /test-bucket/registers/one", "200 OK", "etag: \"fixture\"\r\n", "", Some("if-none-match: *")),
                ("GET /test-bucket/registers/one", "200 OK", "etag: \"fixture\"\r\n", "rtdb", None),
                ("GET /test-bucket/registers/one", "304 Not Modified", "", "", Some("if-none-match: \"fixture\"")),
                ("PUT /test-bucket/registers/one", "412 Precondition Failed", "", "<Error><Code>PreconditionFailed</Code></Error>", Some("if-match: \"fixture\"")),
                ("GET /test-bucket/registers/one", "304 Not Modified", "", "", Some("if-none-match: \"fixture\"")),
                ("DELETE /test-bucket/registers/one", "412 Precondition Failed", "", "<Error><Code>PreconditionFailed</Code></Error>", Some("if-match: \"fixture\"")),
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
            assert!(head.contains("\r\nx-amz-security-token: session\r\n"));
            if let Some(condition) = condition {
                let (name, expected) = condition.split_once(": ").unwrap();
                let values = original.lines().filter_map(|line| line.split_once(':'))
                    .filter(|(field, _)| field.eq_ignore_ascii_case(name))
                    .map(|(_, value)| value.trim()).collect::<Vec<_>>();
                assert_eq!(values, [expected], "{name}");
            }
            if path.starts_with("/test-bucket/registers/") {
                assert!(head.contains("\r\nx-amz-request-payer: requester\r\n"));
            }
            if method == "put" {
                assert!(head.contains("\r\ncontent-length: 4\r\n"));
                let mut payload = [0; 4];
                connection.read_exact(&mut payload).await.unwrap();
                assert_eq!(&payload, b"rtdb");
            }
            let length = format!("Content-Length: {}\r\n", body.len());
            let response = format!("HTTP/1.1 {status}\r\n{headers}Content-Type: application/xml\r\n{length}\r\n{body}");
            connection.write_all(response.as_bytes()).await.unwrap();
        }
    };
    let exercise = async {
        let mut config = S3Config::new("test-bucket");
        config.endpoint = Some(origin);
        config.requester_pays = true;
        let open = |region: &'static str| {
            let transport = S3Transport {
                http: SharedHttpClient::new(http.clone()),
                credentials: SharedCredentialsProvider::new(
                    Credentials::new("fixture", "test-secret", Some("session".into()), None, "test"),
                ),
            };
            let config = config.clone();
            async move {
                probe(&config, transport, region, IoRegion::new(rtdb_effects::system::monotonic()), rtdb_effects::system::entropy())
                    .await?.open(&StorageRoot::root())
            }
        };
        assert!(matches!(open("").await, Err(Error::ProbeRefused { .. })));
        let opened = open("us-east-1").await;
        if !matches!(reply, Lifecycle::Complete) {
            assert!(matches!(opened, Err(Error::ProbeRefused { .. })));
            return;
        }
        let provider = opened.unwrap();
        assert!(provider.profile.namespace.as_str().contains("us-east-1:test-bucket"));
        assert!(matches!(provider.profile.versioning, Versioning::Unversioned { .. }));
        assert!(matches!(provider.profile.holds, Holds::None { .. }));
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
    };
    tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serve, exercise) }).await.unwrap();
}
