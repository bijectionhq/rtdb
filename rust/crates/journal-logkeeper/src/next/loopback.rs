use std::{sync::Arc, time::Duration};

use kernel_logkeeper::stream::testing::next::{Cluster, Options};

use super::{
    Epoch, Guard, Journal, JournalClient, JournalError, Lsn, MemberBound, Mode, Reader, Tenure,
    verify_stamps,
};

const WRITER: &str = "urn:logkeeper:client:rtdb-loopback-writer";
const ATTESTER: &str = "urn:logkeeper:client:rtdb-loopback-attester";

#[tokio::test]
async fn kernel_tls_discovers_a_named_deployment_for_client_stamps() {
    let options = Options::new([WRITER]).clients([ATTESTER]).timed().seed(43);
    let mut cluster = Cluster::start(options).await.unwrap();
    let credentials = cluster.credentials(ATTESTER).unwrap();
    let anchor = Arc::new(cluster.anchor().clone());
    let timeout = Duration::from_secs(5);
    let (discovered, named) =
        JournalClient::discover(&cluster.url(), &credentials, anchor.clone(), timeout)
            .await
            .unwrap();
    let configured = JournalClient::connect(&named, &credentials, anchor, timeout).unwrap();
    assert_eq!(discovered.keeper_routes(), configured.keeper_routes());

    let namespace = configured
        .keyed_namespace([8; 32], Lsn(0), cluster.params(), 2_000)
        .await
        .unwrap();
    let genesis = namespace.genesis(b"rtdb-tls-fixture").unwrap();
    let writer_client = JournalClient::connect(
        &named,
        &cluster.credentials(WRITER).unwrap(),
        Arc::new(cluster.anchor().clone()),
        timeout,
    )
    .unwrap();
    let writer = writer_client.writer();
    let successor = writer_client.writer();
    let stream = writer.create(genesis).await.unwrap();
    let epoch = Epoch(1);
    writer.seal(stream, epoch, Guard::None).await.unwrap();
    assert!(matches!(
        successor.seal(stream, epoch, Guard::None).await,
        Err(JournalError::Fenced { current, tenure: Tenure::Writer }) if current == epoch
    ));
    let reader = configured.reader();
    let view = reader.head(stream, Mode::Acknowledged).await.unwrap();
    assert_eq!(
        (view.head, view.epoch, view.mine),
        (Lsn(0), Some(epoch), false)
    );

    let chain = writer.verified_chain(stream).await.unwrap();
    let keepers = configured.keeper_routes();
    let challenge = [43; 32];
    let stamps = [
        configured.stamp(keepers[0], challenge).await.unwrap(),
        configured.stamp(keepers[1], challenge).await.unwrap(),
    ];
    let verified = verify_stamps(&chain, &challenge, &stamps).unwrap();
    assert_eq!(verified.challenge(), &challenge);
    assert_eq!(
        verified.members(),
        &stamps.map(|stamp| MemberBound {
            keeper: stamp.keeper,
            lower_micros: stamp.lower_micros,
            upper_micros: stamp.upper_micros,
        })
    );
    assert!(verify_stamps(&chain, &[42; 32], &stamps).is_err());
    assert!(verify_stamps(&chain, &challenge, &[stamps[0]; 2]).is_err());
    cluster.shutdown().await.unwrap();
}
