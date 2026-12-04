use super::*;
use rtdb_flight_sql::rtdb::store::v1::{KeyRange, PurgeFloorRequest, WriterFence};
use tonic::Code;

const ACTION: &str = "rtdb.store.v1.PurgeFloor";

fn request(database_id: [u8; 16]) -> Bytes {
    PurgeFloorRequest {
        database_id: database_id.to_vec(), since: Some(0), keep_from: Some(0),
        reads: vec![KeyRange { start: vec![1], end: None }],
        writer_fence: Some(WriterFence { epoch: 1, writer: vec![2; 16], generation: 3, claim: vec![4; 16] }),
        retention_micros: Some(0),
    }.encode_to_vec().into()
}

#[tokio::test]
async fn trust_only_flight_cannot_purge_store_history() {
    let running = Running::start(None, FlightConfig::default()).await;
    let mut client = Client::connect(&running.server, Some("xtdb:unverified")).await;
    let refusal = client.action(ACTION, request(running.database_id("xtdb"))).await.unwrap_err();
    assert_eq!(refusal.code(), Code::PermissionDenied);

    let mut handshake = Request::new(futures::stream::iter([arrow_flight::HandshakeRequest::default()]));
    handshake.metadata_mut().insert("authorization", "Basic eHRkYjp1bnZlcmlmaWVk".parse().unwrap());
    handshake.metadata_mut().insert("x-xtdb-database", "xtdb".parse().unwrap());
    handshake.metadata_mut().insert(STORE_RELEASE_HEADER, tonic::metadata::MetadataValue::from_static(::store::CONTRACT_VERSION));
    let refusal = client.client.handshake(handshake).await.err().expect("trust cannot establish a checked session");
    assert_eq!(refusal.code(), Code::Unauthenticated);
    assert!(!refusal.metadata().contains_key("authorization"));
    running.stop().await;
}

#[tokio::test]
async fn a_store_purge_refuses_a_foreign_database_id() {
    let config = FlightConfig { store_only: true, ..Default::default() };
    let running = Running::start(Some("secret"), config).await;
    let mut client = connect_linked_store(&running.server).await;
    let refusal = client.action(ACTION, request([0; 16])).await.unwrap_err();
    assert_eq!(refusal.code(), Code::FailedPrecondition);
    running.stop().await;
}
