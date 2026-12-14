use std::{
    num::NonZeroUsize,
    sync::{Arc, atomic::{AtomicUsize, Ordering}},
};

use logkeeper_contract::{BatchSeal, Lsn, Refusal, SegmentReads, WriteError};
use logkeeper_testkit::{FaultLog, LogCall};
use rtdb_budget::memory::MemoryBudget;
use rtdb_database::AttachmentHealth;
use rtdb_host::health::{HealthConfig, HealthDriver};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_outbound::{HttpClient, Infrastructure, InfrastructureEndpoint, NonZeroTimeout};
use rtdb_tx::transact::{Cell, GuardedWrite, Row, RowEffect};
use rtdb_value::id::{EntityId, TableRef};
use rtdb_value::value::Value;

use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};

#[derive(Default)]
struct CountedHealthMetrics(AtomicUsize);

impl CatalogMetrics for CountedHealthMetrics {
    fn metrics(&self) -> rtdb_value::error::Result<CatalogRows<CatalogMetric>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

#[tokio::test]
async fn public_probes_are_equal_with_no_default_and_a_failed_private_default() {
    let running = Running::start(Some(PASSWORD), Default::default()).await;
    let auth = Authenticator::open(auth_config(), running.node.memory().clone(), running.node.monotonic(), None)
        .await.unwrap();
    let network = Arc::new(rtdb_net::TcpNetwork::new(running.node.monotonic()));
    let metrics = Arc::new(CountedHealthMetrics::default());
    let (listener, driver) = HealthDriver::bind(HealthConfig::default(), network.as_ref(),
        running.node.clone(), metrics.clone(), auth, running.node.cancellation()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let base = format!("http://{}", listener.address());
    let endpoint = InfrastructureEndpoint::new(&base, None).unwrap();
    let client = HttpClient::new(Infrastructure::new(network, vec![endpoint], None).unwrap(), MemoryBudget::new(1 << 20));
    let healthy = probe(&client, &base).await;

    running.detach(MAIN).await;
    assert!(running.node.catalog().database(MAIN).is_err());
    let absent = probe(&client, &base).await;
    assert_eq!(healthy, absent);
    assert_eq!(metrics.0.load(Ordering::Relaxed), 0);
    let operator_absent = operator_observations(&client, &base).await;
    assert_eq!(metrics.0.load(Ordering::Relaxed), 1);

    let database = uuid::Uuid::from_u128(481);
    let logs = running.cell.logs();
    running.cell.create(database).await;
    let faults = Arc::new(FaultLog::new(logs.handle(9)));
    let writer = logs.writer_on(database, 9, Arc::clone(&faults)).await.unwrap();
    let write = |key| GuardedWrite {
        key: vec![key; 16],
        require: Vec::new(), window: Default::default(), guards: Vec::new(),
        then: vec![RowEffect::Put {
            table: TableRef::new("public", "private_rows"),
            rows: vec![Row {
                id: EntityId::Integer(1),
                valid: None,
                cells: [("value".to_owned(), Cell::Value(Value::I64(i64::from(key))))].into_iter().collect(),
            }],
            if_absent: false,
        }].into(),
        otherwise: Default::default(), requires: Vec::new(), adapter: None,
        request_digest: None, request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
    };
    writer.transact(write(1)).await.unwrap();
    let segment = logs.head(database).await.unwrap().value.segment().unwrap();
    let held = faults.inner().latest_seal(&segment).await.unwrap().unwrap();
    let sent = BatchSeal { previous_last: Lsn(held.previous_last.0 + 1), ..held };
    faults.inject(LogCall::Append, WriteError::Definite(Refusal::Equivocated {
        held: Some(Box::new(held)),
        sent: Box::new(sent),
    }));
    let error = writer.transact(write(2)).await.unwrap_err();
    assert_eq!(error.code, rtdb_log::errors::WRITER_EQUIVOCATED);
    assert!(writer.take_equivocation().await.unwrap().is_some());

    let seat = Seat::new(writer);
    let serving = Arc::new(Attachment::new(
        HostedDatabase::new(Arc::clone(seat.handle()), running.node.memory().clone()),
    ));
    running.node.attach_hosted(MAIN.into(), serving.clone(), AttachmentAt { database, version: 2, segment: 2 },
        running.node.try_reserve_attachment_open().unwrap().unwrap()).await.unwrap();

    assert!(matches!(serving.placed().health().status(), AttachmentHealth::Failed(_)));
    let failed = probe(&client, &base).await;
    assert_eq!(failed, absent);
    assert_eq!(metrics.0.load(Ordering::Relaxed), 1);
    assert_eq!(operator_observations(&client, &base).await, operator_absent);
    assert_eq!(metrics.0.load(Ordering::Relaxed), 2);
    assert_eq!(failed.iter().map(|(status, _, body)| (status.as_u16(), body.as_str())).collect::<Vec<_>>(),
        [(200, "Started."), (200, "Alive."), (200, "Ready.")]);

    listener.shutdown();
    task.await.unwrap().unwrap();
    running.node.detach_local(MAIN.into()).await.unwrap();
    seat.shutdown().await.unwrap();
    running.stop().await;
}

async fn operator_observations(client: &HttpClient<Infrastructure>, base: &str) -> Vec<(http::StatusCode, String)> {
    let credential = STANDARD.encode(format!("{READER}:{PASSWORD}"));
    let mut replies = Vec::new();
    for (method, path, expected) in [(http::Method::GET, "metrics", http::StatusCode::OK),
        (http::Method::POST, "system/finish-block?db=rtdb", http::StatusCode::NOT_FOUND)] {
        let request = http::Request::builder().method(method).uri(format!("{base}/{path}"))
            .header(http::header::AUTHORIZATION, format!("Basic {credential}"))
            .body(bytes::Bytes::new()).unwrap();
        let reply = client.stream(request, NonZeroTimeout::from_secs(5).unwrap(), NonZeroUsize::new(4096).unwrap()).await.unwrap();
        let status = reply.status();
        assert_eq!(status, expected, "{path}");
        replies.push((status, reply.text().await.unwrap()));
    }
    replies
}

async fn probe(client: &HttpClient<Infrastructure>, base: &str) -> Vec<(http::StatusCode, http::HeaderMap, String)> {
    let mut replies = Vec::new();
    for path in ["started", "alive", "ready"] {
        let request = http::Request::get(format!("{base}/healthz/{path}")).body(bytes::Bytes::new()).unwrap();
        let reply = client.stream(request, NonZeroTimeout::from_secs(5).unwrap(), NonZeroUsize::new(4096).unwrap()).await.unwrap();
        let status = reply.status();
        let mut headers = reply.headers().clone();
        headers.remove(http::header::DATE);
        replies.push((status, headers, reply.text().await.unwrap()));
    }
    replies
}

