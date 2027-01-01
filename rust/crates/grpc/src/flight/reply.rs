//! A Flight answer over uncompressed gRPC. Each IPC body travels in its own HTTP data frame so HTTP/2 keeps its
//! memory reservation until it releases the last slice. A schema has just a header and travels the same way.

use std::{pin::Pin, sync::Arc, task::{Context, Poll, ready}};

use arrow_flight::FlightData;
use bytes::{BufMut, Bytes};
use futures::Stream;
use http::{HeaderMap, HeaderValue, Version, header::CONTENT_TYPE};
use http_body::Frame;
use prost::{Message, encoding::{WireType, encode_key, encode_varint}};
use rtdb_budget::memory::MemoryBudget;
use rtdb_wire::grpc::anomaly;
use tonic::{Response, Status, body::Body};

use super::arrow::{add, retain};

#[path = "reply_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reply_step;
use reply_step::{Tail, TooLarge};

/// The answer owns the choice of budget, including for its gRPC envelopes.
/// A parallel reader may have an isolated allowance unrelated to the listener's.
pub struct FlightAnswer<S> {
    source: S,
    memory: Arc<MemoryBudget>,
}

impl<S> FlightAnswer<S> {
    pub fn new(source: S, memory: Arc<MemoryBudget>) -> Self { Self { source, memory } }
}

impl<S: Stream<Item = Result<FlightData, Status>> + Unpin> Stream for FlightAnswer<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.get_mut().source).poll_next(cx)
    }
}

/// Carries a DoGet response without gathering its Arrow buffers into tonic's contiguous encode buffer.
pub fn flight_response<S>(response: Response<FlightAnswer<S>>, limit: usize) -> http::Response<Body>
where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
{
    let (metadata, FlightAnswer { source, memory }, extensions) = response.into_parts();
    let mut headers = metadata.into_headers();
    // The same reserved metadata as tonic::Response. Only the final trailers can say the stream is whole.
    for key in ["te", "grpc-message", "grpc-message-type", "grpc-status"] {
        headers.remove(key);
    }
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
    let mut response = http::Response::new(Body::new(FlightBody {
        source: Some(source), tail: Bytes::new(), limit, memory,
    }));
    *response.version_mut() = Version::HTTP_2;
    *response.headers_mut() = headers;
    *response.extensions_mut() = extensions;
    response
}

/// The last nonempty bytes field of FlightData follows its key and length verbatim.
/// With both a record header and a body, the small header rides in the prefix.
fn frame(mut data: FlightData, limit: usize, memory: &Arc<MemoryBudget>) -> Result<(Bytes, Bytes), Status> {
    let len = data.encoded_len();
    let length = reply_step::wire_length(len, limit).map_err(|error| match error {
        TooLarge::Limit => Status::out_of_range(format!(
            "Error, encoded message length too large: found {len} bytes, the limit is: {limit} bytes"
        )),
        TooLarge::Wire => Status::resource_exhausted(format!(
            "Cannot return body with more than 4GB of data but got {len} bytes"
        )),
    })?;
    let (tag, tail) = match reply_step::last_field(data.data_body.len(), data.app_metadata.len()) {
        Tail::Body => (1000, std::mem::take(&mut data.data_body)),
        Tail::Metadata => (3, std::mem::take(&mut data.app_metadata)),
        Tail::Header => (2, std::mem::take(&mut data.data_header)),
    };
    let size = reply_step::prefix_size(len, tail.len())
        .ok_or_else(|| Status::invalid_argument("Flight allocation size overflow"))?;
    let charge = memory.reserve(add(size, 128)?).map_err(anomaly)?;
    let mut prefix = Vec::with_capacity(size);
    prefix.put_u8(0);
    prefix.put_u32(length);
    data.encode(&mut prefix).map_err(|error| Status::internal(error.to_string()))?;
    if !tail.is_empty() {
        encode_key(tag, WireType::LengthDelimited, &mut prefix);
        encode_varint(tail.len() as u64, &mut prefix);
    }
    Ok((retain(prefix, charge), tail))
}

struct FlightBody<S> {
    source: Option<S>,
    tail: Bytes,
    limit: usize,
    memory: Arc<MemoryBudget>,
}

impl<S: Stream<Item = Result<FlightData, Status>> + Unpin> http_body::Body for FlightBody<S> {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        if !this.tail.is_empty() {
            return Poll::Ready(Some(Ok(Frame::data(std::mem::take(&mut this.tail)))));
        }
        let Some(source) = this.source.as_mut() else { return Poll::Ready(None) };
        let status = match ready!(Pin::new(source).poll_next(cx)) {
            Some(item) => match item.and_then(|data| frame(data, this.limit, &this.memory)) {
                Ok((prefix, tail)) => {
                    this.tail = tail;
                    return Poll::Ready(Some(Ok(Frame::data(prefix))));
                }
                Err(status) => status,
            },
            None => Status::ok(""),
        };
        this.source = None;
        let mut trailers = HeaderMap::with_capacity(3 + status.metadata().len());
        Poll::Ready(Some(status.add_header(&mut trailers).map(|()| Frame::trailers(trailers))))
    }

    fn is_end_stream(&self) -> bool { self.source.is_none() }
}

#[cfg(test)]
mod tests {
    use std::{future::poll_fn, sync::atomic::{AtomicUsize, Ordering}};
    use arrow_flight::FlightDescriptor;
    use futures::{StreamExt, stream};
    use http_body::Body as _;
    use tonic::{Code, Streaming, codec::Codec};
    use tonic_prost::ProstCodec;

    use super::*;

    async fn next(body: &mut Body) -> Option<Frame<Bytes>> {
        poll_fn(|cx| Pin::new(&mut *body).poll_frame(cx)).await.transpose().unwrap()
    }

    #[test]
    fn prefix_size_rejects_an_impossible_tail_or_overflow() {
        assert_eq!(reply_step::prefix_size(3, 4), None);
        assert_eq!(reply_step::prefix_size(usize::MAX, 4), None);
        assert_eq!(reply_step::prefix_size(usize::MAX, 5), Some(usize::MAX));
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn configured_limit_takes_precedence_over_wire_overflow() {
        let max = u32::MAX as usize;
        assert!(matches!(reply_step::wire_length(max, max), Ok(u32::MAX)));
        assert!(matches!(reply_step::wire_length(max + 1, max), Err(TooLarge::Limit)));
        assert!(matches!(reply_step::wire_length(max + 1, max + 1), Err(TooLarge::Wire)));
    }

    #[test]
    fn split_messages_match_prost_at_length_boundaries_and_keep_the_original_allocation() {
        let memory = MemoryBudget::new(1024);
        for len in [0, 1, 127, 128, 16_383, 16_384, 65_537] {
            let bytes = Bytes::from(vec![37; len]);
            for data in [
                FlightData { data_header: bytes.clone(), ..Default::default() },
                FlightData { app_metadata: bytes.clone(), ..Default::default() },
                FlightData {
                    flight_descriptor: Some(FlightDescriptor::new_cmd("command")),
                    data_header: Bytes::from_static(b"record"),
                    app_metadata: Bytes::from_static(b"meta"),
                    data_body: bytes.clone(),
                },
            ] {
                let mut expected = vec![0];
                expected.put_u32(data.encoded_len() as u32);
                data.encode(&mut expected).unwrap();
                let (prefix, tail) = frame(data, expected.len() - 5, &memory).unwrap();
                assert_eq!([prefix.as_ref(), tail.as_ref()].concat(), expected);
                if len > 0 { assert_eq!(tail.as_ptr(), bytes.as_ptr()); }
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn backpressure_keeps_the_ipc_grant_and_never_pulls_ahead_of_its_body() {
        let memory = MemoryBudget::new(4352);
        let bytes = retain(vec![42; 4096], memory.reserve(4096).unwrap());
        let address = bytes.as_ptr() as usize;
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let data = FlightData { data_body: bytes, ..Default::default() };
        let source = stream::iter([Ok(data), Err(Status::aborted("lost")), Ok(FlightData::default())])
            .inspect(move |_| { count.fetch_add(1, Ordering::Relaxed); });
        let mut body = flight_response(Response::new(FlightAnswer::new(source, memory.clone())), 8192).into_body();
        let prefix = next(&mut body).await.unwrap().into_data().unwrap();
        assert!(memory.used_bytes() > 4096);
        drop(prefix);
        assert_eq!(memory.used_bytes(), 4096);
        let data = next(&mut body).await.unwrap().into_data().unwrap();
        assert_eq!(data.as_ptr() as usize, address);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let trailers = next(&mut body).await.unwrap().into_trailers().unwrap();
        assert_eq!(Status::from_header_map(&trailers).unwrap().code(), Code::Aborted);
        assert!(body.is_end_stream());
        assert!(next(&mut body).await.is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(memory.used_bytes(), 4096);
        drop(data);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn tonic_decodes_schema_empty_and_batch_messages_and_only_the_trailers_close_the_answer() {
        let messages = [
            FlightData { data_header: Bytes::from_static(b"schema"), ..Default::default() },
            FlightData::default(),
            FlightData { data_header: Bytes::from_static(b"record"), data_body: vec![93; 8193].into(), ..Default::default() },
        ];
        let mut answer = Response::new(FlightAnswer::new(stream::iter(messages.clone().map(Ok)), MemoryBudget::new(1024)));
        answer.metadata_mut().insert("set-cookie", "session=one".parse().unwrap());
        answer.metadata_mut().insert("grpc-status", "8".parse().unwrap());
        answer.extensions_mut().insert(12u32);
        let response = flight_response(answer, 9000);
        assert_eq!(response.version(), Version::HTTP_2);
        assert_eq!(response.headers()[CONTENT_TYPE], "application/grpc");
        assert_eq!(response.headers()["set-cookie"], "session=one");
        assert!(!response.headers().contains_key("grpc-status"));
        assert_eq!(response.extensions().get::<u32>(), Some(&12));
        let decoder = ProstCodec::<FlightData, FlightData>::new().decoder();
        let mut stream = Streaming::new_response(decoder, response.into_body(), http::StatusCode::OK, None, Some(9000));
        for data in messages {
            assert_eq!(stream.message().await.unwrap(), Some(data));
        }
        assert!(stream.message().await.unwrap().is_none());
        assert_eq!(stream.trailers().await.unwrap().unwrap().get("grpc-status").unwrap(), "0");
    }

    #[tokio::test]
    async fn a_refusal_sends_no_part_of_the_message() {
        let data = FlightData { data_body: Bytes::from_static(b"row"), ..Default::default() };
        for (limit, capacity) in [(data.encoded_len() - 1, 1024), (data.encoded_len(), 1)] {
            let memory = MemoryBudget::new(capacity);
            let source = stream::iter([Ok(data.clone())]);
            let mut body = flight_response(Response::new(FlightAnswer::new(source, memory.clone())), limit).into_body();
            let trailers = next(&mut body).await.unwrap().into_trailers().unwrap();
            let code = Status::from_header_map(&trailers).unwrap().code();
            if limit < data.encoded_len() { assert_eq!(code, Code::OutOfRange); }
            assert_ne!(code, Code::Ok);
            assert!(next(&mut body).await.is_none());
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_deadline_after_the_prefix_drops_the_unsent_body_and_ends_with_the_typed_error() {
        use std::time::Duration;
        use rtdb_value::ending::{Stop, WriteState};

        let memory = MemoryBudget::new(1024);
        let data = FlightData { data_body: retain(vec![42; 512], memory.reserve(512).unwrap()), ..Default::default() };
        let answer = FlightAnswer::new(stream::iter([Ok(data)]), memory.clone());
        let response = flight_response(Response::new(answer), 1024);
        let clock = rtdb_effects::system::monotonic();
        let deadline = clock.now() + Duration::from_secs(1);
        let expired = || anomaly(crate::status::stopped(Stop::CallDeadline, WriteState::Reads));
        let answer = crate::deadline::within(clock, deadline, expired, async { Ok(response) }).await.unwrap();
        let mut body = Body::new(rtdb_wire::whole_stream::whole_answer(answer).into_body());
        assert!(next(&mut body).await.unwrap().is_data());
        assert_eq!(memory.used_bytes(), 512);
        tokio::time::advance(Duration::from_secs(1)).await;
        let trailers = next(&mut body).await.unwrap().into_trailers().unwrap();
        assert_eq!(trailers["grpc-status"], "4");
        assert!(trailers.contains_key("rtdb-error-bin"));
        assert_eq!(memory.used_bytes(), 0);
        assert!(next(&mut body).await.is_none());
    }
}
