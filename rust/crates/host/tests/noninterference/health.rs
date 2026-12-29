use rtdb_budget::memory::MemoryBudget;
use rtdb_database::AttachmentHealth;
use rtdb_host::health::{HealthConfig, HealthDriver};
use std::num::NonZeroUsize;
use rtdb_outbound::{HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout};

use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};

#[tokio::test]
async fn public_probes_are_equal_with_no_default_and_a_failed_private_default() {
    let running = Running::start(Some(PASSWORD), Default::default()).await;
    let network = Arc::new(rtdb_net::TcpNetwork::new(running.node.monotonic()));
    let (listener, driver) = HealthDriver::bind(HealthConfig::default(), network.as_ref(),
        running.node.memory().clone(), running.node.cancellation()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let base = format!("http://{}", listener.address());
    let endpoint = InfrastructureEndpoint::new(&base, None).unwrap();
    let client = HttpClient::new(Infrastructure::new(network, vec![endpoint], None).unwrap(), MemoryBudget::new(1 << 20));
    let healthy = probe(&client, &base).await;

    running.detach(MAIN).await;
    assert!(running.node.catalog().database(MAIN).is_err());
    let absent = probe(&client, &base).await;
    assert_eq!(healthy, absent);
    let operator_absent = operator_observations(&client, &base).await;

    let database = uuid::Uuid::from_u128(481);
    running.cell.create(database).await;
    let writer = running.cell.writer(database, 9).await;
    writer.end_by_panic().await;

    let seat = Seat::new(writer);
    let serving = Arc::new(Attachment::new(
        HostedDatabase::new(Arc::clone(seat.handle()), running.node.memory().clone()),
    ));
    running.node.attach_hosted(MAIN.into(), serving.clone(), AttachmentGeneration { database: database.into(), writer_epoch: 2 },
        running.node.try_reserve_attachment_open().unwrap().unwrap()).await.unwrap();

    assert!(matches!(serving.placed().health().status(), AttachmentHealth::Failed(_)));
    let failed = probe(&client, &base).await;
    assert_eq!(failed, absent);
    assert_eq!(operator_observations(&client, &base).await, operator_absent);
    assert_eq!(failed.iter().map(|(status, _, body)| (status.as_u16(), body.as_str())).collect::<Vec<_>>(),
        [(200, "Started."), (200, "Alive."), (200, "Ready.")]);

    listener.shutdown();
    task.await.unwrap().unwrap();
    running.node.detach_local(MAIN.into()).await.unwrap();
    drop(seat);
    running.stop().await;
}

async fn operator_observations(client: &HttpClient<Infrastructure>, base: &str) -> Vec<(http::StatusCode, String)> {
    let credential = STANDARD.encode(format!("{READER}:{PASSWORD}"));
    let mut replies = Vec::new();
    for (method, path, expected) in [(http::Method::GET, "metrics", http::StatusCode::NOT_FOUND),
        (http::Method::POST, "system/finish-block?db=rtdb", http::StatusCode::NOT_FOUND)] {
        let request = http::Request::builder().method(method).uri(format!("{base}/{path}"))
            .header(http::header::AUTHORIZATION, format!("Basic {credential}"))
            .body(bytes::Bytes::new()).unwrap();
        let reply = client.send(request, NonZeroTimeout::from_secs(5).unwrap(), NonZeroUsize::new(4096).unwrap()).await.unwrap();
        let status = reply.status();
        assert_eq!(status, expected, "{path}");
        replies.push((status, String::from_utf8(reply.into_body().to_vec()).unwrap()));
    }
    replies
}

async fn probe(client: &HttpClient<Infrastructure>, base: &str) -> Vec<(http::StatusCode, http::HeaderMap, String)> {
    let mut replies = Vec::new();
    for path in ["started", "alive", "ready"] {
        let request = http::Request::get(format!("{base}/healthz/{path}")).body(bytes::Bytes::new()).unwrap();
        let reply = client.send(request, NonZeroTimeout::from_secs(5).unwrap(), NonZeroUsize::new(4096).unwrap()).await.unwrap();
        let status = reply.status();
        let mut headers = reply.headers().clone();
        headers.remove(http::header::DATE);
        replies.push((status, headers, String::from_utf8(reply.into_body().to_vec()).unwrap()));
    }
    replies
}

