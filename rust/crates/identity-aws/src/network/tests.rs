use std::{collections::BTreeMap, sync::Arc, time::Duration};

use rtdb_outbound::errors::OUTBOUND_EGRESS;
use rtdb_net::{MemoryNetwork, NetAddress, Network};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

const REGION: &str = "eu-north-1";

fn anchors_pem() -> String {
    rcgen::generate_simple_self_signed(vec!["s3.eu-north-1.amazonaws.com".to_owned()]).unwrap().cert.pem()
}

fn settings(values: &[(&str, &str)]) -> Result<AwsSettings> {
    let values = values.iter().map(|(name, value)| ((*name).to_owned(), (*value).to_owned())).collect::<BTreeMap<_, _>>();
    AwsSettings::decode(|name| values.get(name).cloned())
}

fn origins() -> String {
    [
        "https://s3.eu-north-1.amazonaws.com",
        "https://data.s3.eu-north-1.amazonaws.com",
        "https://kms.eu-north-1.amazonaws.com",
        "https://kms.eu-west-1.amazonaws.com",
        "https://sts.eu-north-1.amazonaws.com",
    ].join(" ")
}

fn memory_network() -> Arc<dyn Network> {
    Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()))
}

#[test]
fn decoding_refuses_an_unknown_or_incomplete_credential_selection() {
    for values in [
        vec![(CREDENTIALS, "default-chain")],
        vec![(CREDENTIALS, "process")],
        vec![(CREDENTIALS, "supplied"), ("AWS_ACCESS_KEY_ID", "AKIA")],
        vec![(CREDENTIALS, "ecs")],
        vec![(CREDENTIALS, "ecs"), ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/task"),
            ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1:9911/credentials")],
        vec![(CREDENTIALS, "web-identity"), ("AWS_ROLE_ARN", "arn:aws:iam::111122223333:role/rtdb")],
    ] {
        let error = settings(&values).unwrap_err();
        assert_eq!(error.code, crate::errors::AWS_CREDENTIALS, "{values:?}");
    }
}

#[test]
fn decoded_settings_never_print_supplied_material() {
    let decoded = settings(&[
        (CREDENTIALS, "supplied"), ("AWS_ACCESS_KEY_ID", "AKIAFIXTURE"), ("AWS_SECRET_ACCESS_KEY", "fixture-secret"),
        ("AWS_SESSION_TOKEN", "fixture-token"), ("AWS_REGION", REGION),
    ]).unwrap();
    let printed = format!("{decoded:?}");
    for secret in ["AKIAFIXTURE", "fixture-secret", "fixture-token"] {
        assert!(!printed.contains(secret), "{printed}");
    }
}

#[tokio::test]
async fn binding_refuses_an_absent_selection_before_any_exchange() {
    let pem = anchors_pem();
    let origins = origins();
    let unselected = settings(&[(HTTPS_ORIGINS, &origins), (HTTPS_CA_PEM, &pem), ("AWS_REGION", REGION)]).unwrap();
    let error = Aws::bind(&unselected, memory_network(), MemoryBudget::new(1 << 20)).await.err().unwrap();
    assert_eq!(error.code, crate::errors::AWS_CREDENTIALS);

    let unanchored = settings(&[
        (CREDENTIALS, "supplied"), ("AWS_ACCESS_KEY_ID", "AKIA"), ("AWS_SECRET_ACCESS_KEY", "secret"),
        (HTTPS_ORIGINS, &origins),
    ]).unwrap();
    let error = Aws::bind(&unanchored, memory_network(), MemoryBudget::new(1 << 20)).await.err().unwrap();
    assert_eq!(error.code, OUTBOUND_EGRESS);
}

#[tokio::test]
async fn every_service_scope_admits_only_its_own_regional_origins() {
    let pem = anchors_pem();
    let origins = origins();
    let supplied = settings(&[
        (CREDENTIALS, "supplied"), ("AWS_ACCESS_KEY_ID", "AKIA"), ("AWS_SECRET_ACCESS_KEY", "secret"),
        (HTTPS_ORIGINS, &origins), (HTTPS_CA_PEM, &pem), ("AWS_REGION", REGION),
    ]).unwrap();
    let aws = Aws::bind(&supplied, memory_network(), MemoryBudget::new(1 << 20)).await.unwrap();
    assert_eq!(aws.region().unwrap(), REGION);
    let scope = aws.scope(AwsService::S3 { bucket: "data" }, REGION).unwrap();
    assert_eq!(scope.region(), REGION);
    aws.scope(AwsService::Kms, "eu-west-1").unwrap();
    aws.scope(AwsService::Sts, REGION).unwrap();
    for (service, region) in [
        (AwsService::CloudWatch, REGION),
        (AwsService::AcmPca, REGION),
        (AwsService::Ec2, REGION),
        (AwsService::DynamoDb, REGION),
        (AwsService::Sts, "eu-west-1"),
        (AwsService::S3 { bucket: "data" }, "eu-west-1"),
    ] {
        let error = aws.scope(service, region).unwrap_err();
        assert_eq!(error.code, OUTBOUND_EGRESS, "{service:?} in {region}");
    }
    let services = ["https://s3.eu-north-1.amazonaws.com/", "https://data.s3.eu-north-1.amazonaws.com/"];
    let ceiling = aws.ceiling.origins.iter().filter(|(_, host)| AwsService::S3 { bucket: "data" }.admits(host, REGION))
        .map(|(origin, _)| format!("{origin}/")).collect::<Vec<_>>();
    assert_eq!(ceiling, services);
}

#[tokio::test]
async fn container_credentials_use_only_the_typed_task_metadata_target() {
    let pem = anchors_pem();
    let origins = origins();
    let network = memory_network();
    let mut listener = network.bind(NetAddress::Tcp("169.254.170.2:80".parse().unwrap())).await.unwrap();
    let container = settings(&[
        (CREDENTIALS, "ecs"), ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/task"),
        (HTTPS_ORIGINS, &origins), (HTTPS_CA_PEM, &pem), ("AWS_REGION", REGION),
    ]).unwrap();
    let serve = async {
        for _ in 0..2 {
            let mut stream = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
            assert!(head.starts_with(b"GET /v2/credentials/task HTTP/1.1\r\n"));
            let body = br#"{"AccessKeyId":"ASIATASK","SecretAccessKey":"task-secret","Token":"task-token","Expiration":"2099-01-01T00:00:00Z"}"#;
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
        }
    };
    let bind = async {
        let aws = Aws::bind(&container, Arc::clone(&network), MemoryBudget::new(1 << 20)).await.unwrap();
        let credentials = aws.credentials.provide_credentials().await.unwrap();
        assert_eq!(credentials.access_key_id(), "ASIATASK");
        assert_eq!(credentials.session_token(), Some("task-token"));
        assert!(credentials.expiry().is_some());
    };
    tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(serve, bind) }).await.unwrap();
}

#[test]
fn a_failed_or_partial_metadata_document_is_refused() {
    for body in [
        br#"{"Code":"AssumeRoleUnauthorizedAccess","AccessKeyId":"A","SecretAccessKey":"S","Token":"T","Expiration":"2099-01-01T00:00:00Z"}"#.as_slice(),
        br#"{"AccessKeyId":"","SecretAccessKey":"S","Token":"T","Expiration":"2099-01-01T00:00:00Z"}"#.as_slice(),
        br#"{"AccessKeyId":"A","SecretAccessKey":"S","Token":"T","Expiration":"tomorrow"}"#.as_slice(),
        b"not json".as_slice(),
    ] {
        assert_eq!(metadata_credentials(body, "rtdb-test").unwrap_err().code, crate::errors::AWS_CREDENTIALS);
    }
}
