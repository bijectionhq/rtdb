//! A Flight `DoGet` carries its caller's W3C trace context explicitly: the `rtdb.query` span its statement opens is a
//! child of the request's `traceparent` (pass G §3.4, no ambient trace slot).

#![recursion_limit = "256"]

use arrow_array::{Int64Array, RecordBatch};
use arrow_flight::{FlightDescriptor, FlightInfo, sql::{CommandStatementQuery, ProstMessageExt}};
use futures::TryStreamExt;
use prost::Message;
use rtdb_budget::memory::MemoryBudget;
use rtdb_flight_sql::FlightTransport;
use rtdb_observe::{SpanContext, format_traceparent, recording::SpanReceiver};
use tonic::{metadata::MetadataMap, transport::Channel};

mod fixtures;

#[allow(dead_code)]
#[path = "flight_support/multi.rs"]
mod support;
use support::{DEFAULT_DATABASE, Running};

#[allow(dead_code)]
#[path = "flight_support/client.rs"]
mod flight_client;
use flight_client::Client;

async fn connect(running: &Running) -> Client {
    let channel = Channel::from_shared(format!("http://{}", running.server.address())).unwrap().connect().await.unwrap();
    let mut client = Client { client: arrow_flight::flight_service_client::FlightServiceClient::new(channel), headers: MetadataMap::new() };
    client.headers.insert("x-xtdb-database", DEFAULT_DATABASE.parse().unwrap());
    let request = client.request(futures::stream::iter(vec![arrow_flight::HandshakeRequest::default()]));
    let response = client.client.handshake(request).await.unwrap();
    if let Some(cookie) = response.metadata().get("set-cookie") { client.headers.insert("cookie", cookie.clone()); }
    if let Some(auth) = response.metadata().get("authorization") { client.headers.insert("authorization", auth.clone()); }
    let _: Vec<_> = response.into_inner().try_collect().await.unwrap();
    client
}

async fn flight_info(client: &mut Client, sql: &str) -> FlightInfo {
    let descriptor = FlightDescriptor::new_cmd(CommandStatementQuery { query: sql.into(), transaction_id: None }.as_any().encode_to_vec());
    let request = client.request(descriptor);
    client.client.get_flight_info(request).await.unwrap().into_inner()
}

async fn do_get(client: &mut Client, info: &FlightInfo, traceparent: Option<SpanContext>) -> Vec<RecordBatch> {
    let mut request = client.request(info.endpoint[0].ticket.clone().unwrap());
    if let Some(parent) = traceparent {
        request.metadata_mut().insert("traceparent", format_traceparent(parent).parse().unwrap());
    }
    let input = client.client.do_get(request).await.unwrap().into_inner();
    arrow_flight::decode::FlightRecordBatchStream::new_from_flight_data(input.map_err(Into::into)).try_collect().await.unwrap()
}

fn integer(batches: &[RecordBatch]) -> i64 {
    batches[0].column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0)
}

/// For each of `texts`, the context and parent of the last completed `rtdb.query` span whose `query.text` it is.
async fn last_query_spans(mut receiver: SpanReceiver, texts: &[&str]) -> Vec<Option<(SpanContext, Option<SpanContext>)>> {
    let mut last = vec![None; texts.len()];
    while let Some(span) = receiver.next().await {
        if span.name != "rtdb.query" { continue; }
        let text = span.attributes().find_map(|(name, value)| (name == "query.text").then(|| value.to_owned()));
        if let Some(index) = texts.iter().position(|sql| Some(*sql) == text.as_deref()) {
            last[index] = Some((span.context, span.parent));
        }
    }
    last
}

#[tokio::test]
async fn a_flight_do_get_opens_its_query_span_under_the_requests_traceparent() {
    let (tracer, receiver) = rtdb_observe::recording::trace_recording(MemoryBudget::new(1 << 20), 64, true, false).unwrap();
    let running = Running::start_with_tracer(None, FlightTransport::default(), &[], Some(tracer.clone())).await;
    let mut client = connect(&running).await;

    let traced_sql = "SELECT 42::BIGINT AS traced";
    let untraced_sql = "SELECT 43::BIGINT AS untraced";
    let parent = SpanContext { trace_id: [0x4b; 16], span_id: [0x7c; 8] };
    let traced = flight_info(&mut client, traced_sql).await;
    assert_eq!(integer(&do_get(&mut client, &traced, Some(parent)).await), 42);
    let untraced = flight_info(&mut client, untraced_sql).await;
    assert_eq!(integer(&do_get(&mut client, &untraced, None).await), 43);

    drop(client);
    running.stop().await;
    tracer.close();
    let spans = last_query_spans(receiver, &[traced_sql, untraced_sql]).await;

    let (context, opened_under) = spans[0].expect("the traced DoGet opens an rtdb.query span");
    assert_eq!(opened_under, Some(parent));
    assert_eq!(context.trace_id, parent.trace_id);
    assert_ne!(context.span_id, parent.span_id);

    let (context, opened_under) = spans[1].expect("the untraced DoGet opens an rtdb.query span");
    assert_eq!(opened_under, None);
    assert_ne!(context.trace_id, parent.trace_id);
}
