#![cfg(feature = "adapter")]

use std::{
    env,
    fs::File,
    io::Read,
    net::IpAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use rtdb_conformance::{
    adapter::{Adapter, Metadata, Target, now},
    run, vectors,
};
use tonic::transport::{Channel, ClientTlsConfig};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct FixtureDescriptor {
    source_revision: String,
    endpoint: String,
    database_name: String,
    database_id: uuid::Uuid,
    pool: String,
    #[serde(rename = "feed_key")]
    _feed_key: String,
    credentials_file: PathBuf,
    #[serde(rename = "fault_actuator")]
    _fault_actuator: PathBuf,
    #[serde(rename = "fault_socket")]
    _fault_socket: PathBuf,
}

fn read_document<T: serde::de::DeserializeOwned>(path: &Path) -> T {
    const LIMIT: u64 = 64 << 10;
    let file = File::open(path).expect("open the Atlas fixture document");
    assert!(
        file.metadata()
            .expect("stat the Atlas fixture document")
            .is_file()
    );
    let mut bytes = Vec::new();
    file.take(LIMIT + 1)
        .read_to_end(&mut bytes)
        .expect("read the Atlas fixture document");
    assert!(
        bytes.len() as u64 <= LIMIT,
        "Atlas fixture document exceeds its bound"
    );
    serde_json::from_slice(&bytes).unwrap_or_else(|_| panic!("invalid Atlas fixture document"))
}

#[tokio::test]
#[ignore = "requires the disposable Store fixture owned by Atlas"]
async fn adapter_server() {
    let path = PathBuf::from(env::var_os("ATLAS_RTDB_FIXTURE").expect("Atlas fixture descriptor"));
    let fixture: FixtureDescriptor = read_document(&path);
    let revision = &fixture.source_revision;
    assert!(
        revision.len() == 40
            && revision
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && revision.bytes().any(|byte| byte != b'0'),
        "Atlas must supply a full lowercase Git commit"
    );
    assert!(
        !fixture.database_id.is_nil()
            && !fixture.database_name.is_empty()
            && !fixture.pool.is_empty()
    );
    assert_eq!(
        fixture.credentials_file.file_name(),
        Some(fixture.credentials_file.as_os_str())
    );
    let authorization: String = read_document(&path.with_file_name(&fixture.credentials_file));
    assert!(
        !authorization.is_empty(),
        "Atlas must supply a database credential"
    );
    let mut authorization: tonic::metadata::AsciiMetadataValue = authorization
        .parse()
        .unwrap_or_else(|_| panic!("invalid Atlas database credential"));
    authorization.set_sensitive(true);
    let metadata = Metadata {
        authorization: Some(authorization),
        capability_chain: None,
    };
    let target = Target {
        name: fixture.database_name,
        id: *fixture.database_id.as_bytes(),
        writer_epoch: None,
    };
    let mut channel = Channel::from_shared(fixture.endpoint)
        .expect("Atlas must supply an adapter endpoint")
        .connect_timeout(Duration::from_secs(10));
    match channel.uri().scheme_str() {
        Some("https") => {
            channel = channel
                .tls_config(ClientTlsConfig::new().with_native_roots())
                .unwrap();
        }
        Some("http") => assert!(
            channel.uri().host().is_some_and(|host| {
                host.trim_start_matches('[')
                    .trim_end_matches(']')
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
            }),
            "Atlas HTTP relay must be on loopback"
        ),
        _ => panic!("Atlas adapter endpoint needs an HTTP or HTTPS scheme"),
    }
    let channel = channel.connect().await.unwrap();
    let count = vectors(now()).len();
    for case in 0..count {
        let vector = vectors(now()).into_iter().nth(case).unwrap();
        let runner = &mut Adapter::new(
            channel.clone(),
            target.clone(),
            metadata.clone(),
            vector.features,
        )
        .unwrap();
        tokio::time::timeout(Duration::from_secs(150), async {
            runner.require_revision(revision).await?;
            runner.require_pool(&fixture.pool).await?;
            run(runner, &vector).await
        })
        .await
        .unwrap_or_else(|_| panic!("{} timed out", vector.name))
        .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
    }
    let mut counter = Adapter::new(channel, target, metadata, &[rtdb_typed::owner_counter::FEATURE])
        .expect("Construct the owner counter contract runner");
    tokio::time::timeout(Duration::from_secs(60), counter.owner_counter_contract(&fixture.pool))
        .await.expect("Owner counter contract deadline").expect("Owner counter contract");

}
