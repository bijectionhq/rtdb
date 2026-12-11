#![cfg(feature = "adapter")]

use std::{env, time::Duration};

use rtdb_conformance::{
    adapter::{Adapter, Metadata, Target, now},
    run, vectors,
};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

#[tokio::test]
async fn adapter_server() {
    let revision = env::var("RTDB_CONFORMANCE_REVISION").expect("expected deployed RTDB revision");
    assert!(
        revision.len() == 40
            && revision
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && revision.bytes().any(|byte| byte != b'0'),
        "RTDB_CONFORMANCE_REVISION must be a full lowercase Git commit"
    );
    let endpoint = env::var("RTDB_CONFORMANCE_ENDPOINT")
        .expect("a disposable RTDB adapter endpoint is required");
    let target = Target {
        name: env::var("RTDB_CONFORMANCE_DATABASE").expect("scratch database name"),
        id: *uuid::Uuid::parse_str(
            &env::var("RTDB_CONFORMANCE_DATABASE_ID").expect("scratch database id"),
        )
        .unwrap()
        .as_bytes(),
        writer_epoch: env::var("RTDB_CONFORMANCE_WRITER_EPOCH")
            .ok()
            .filter(|value| !value.is_empty())
            .map(|value| value.parse().unwrap()),
    };
    let optional = |name| env::var(name).ok().filter(|value| !value.is_empty());
    let metadata = Metadata {
        authorization: optional("RTDB_CONFORMANCE_AUTHORIZATION")
            .map(|value| value.parse().unwrap()),
        capability_chain: optional("RTDB_CONFORMANCE_CAPABILITY_CHAIN")
            .map(|value| value.parse().unwrap()),
    };
    let mut channel = Channel::from_shared(endpoint.clone())
        .unwrap()
        .connect_timeout(Duration::from_secs(10));
    if endpoint.starts_with("https://") {
        let mut tls = ClientTlsConfig::new().with_native_roots();
        if let Some(ca) = optional("RTDB_CONFORMANCE_CA") {
            tls = tls.ca_certificate(Certificate::from_pem(ca));
        }
        match (
            optional("RTDB_CONFORMANCE_CLIENT_CERT"),
            optional("RTDB_CONFORMANCE_CLIENT_KEY"),
        ) {
            (Some(cert), Some(key)) => tls = tls.identity(Identity::from_pem(cert, key)),
            (None, None) => {}
            _ => panic!("configure both client certificate and key"),
        }
        channel = channel.tls_config(tls).unwrap();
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
            runner.require_revision(&revision).await?;
            run(runner, &vector).await
        })
        .await
        .unwrap_or_else(|_| panic!("{} timed out", vector.name))
        .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
    }
}
