use std::{collections::BTreeMap, sync::Arc};

use arrow_array::RecordBatch;
use arrow_flight::{
    Action, FlightDescriptor, HandshakeRequest, decode::FlightRecordBatchStream,
    flight_service_client::FlightServiceClient, sql::ProstMessageExt,
};
use arrow_ipc::reader::StreamReader;
use arrow_schema::Schema;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures::TryStreamExt;
use prost::Message;
use rtdb_adapter_api::{RtdbClient, v1::tables as data};
use rtdb_index::guard_token::GuardToken;
use rtdb_storage_encoding::read_token::{AnswerReadToken, AnswerRecipeToken, TokenPayload};
use rtdb_read_token::TokenSealer;
use rtdb_adapter_api::v1 as native;
use tonic::{Code, Request, Status, metadata::MetadataMap, transport::Channel};

use crate::{MAIN, PASSWORD, wire};

#[derive(Debug, PartialEq)]
pub struct Refusal {
    code: Code,
    message: String,
    details: Vec<u8>,
    anomaly: Option<bytes::Bytes>,
}

impl Refusal {
    pub fn assert_no_data_visibility(&self) {
        let refusal = data::Refusal::decode(self.details.as_slice()).unwrap();
        assert!(matches!(refusal.reason(), Some(data::Reason::Unsupported(reason))
            if reason.feature == rtdb_trust::principal::ROW_VISIBILITY));
        self.assert_no_data_work();
    }

    pub fn assert_no_data_work(&self) {
        let refusal = data::Refusal::decode(self.details.as_slice()).unwrap();
        assert_eq!(refusal.effect, data::refusal::Effect::NotApplied as i32);
        assert!(refusal.work.is_empty());
    }
}

impl From<Status> for Refusal {
    fn from(status: Status) -> Self {
        if let Some(source) = std::error::Error::source(&status) {
            panic!("expected a server refusal, got a client transport failure: {status:?} ({source:?})");
        }
        let details = rtdb_adapter_services::protocol::decode_status_refusal(&status)
            .map(without_read_timing)
            .map_or_else(|| status.details().to_vec(), |refusal| refusal.encode_to_vec());
        Self {
            code: status.code(),
            message: status.message().to_owned(),
            details,
            anomaly: status.metadata().get_bin("rtdb-error-bin").map(|detail| detail.to_bytes().unwrap()),
        }
    }
}

fn without_read_timing(mut refusal: data::Refusal) -> data::Refusal {
    for work in &mut refusal.work {
        work.serve_ns = 0;
    }
    refusal
}

pub fn authenticated<T>(user: &str, body: T) -> Request<T> {
    let mut request = Request::new(body);
    let credential = STANDARD.encode(format!("{user}:{PASSWORD}"));
    request.metadata_mut().insert("authorization", format!("Basic {credential}").parse().unwrap());
    request
}

#[derive(Debug, PartialEq)]
pub struct PgResult {
    pub description: Vec<(u8, Vec<u8>)>,
    pub frames: Vec<(u8, Vec<u8>)>,
}

pub async fn pg_query<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    client: &mut wire::Client<S>,
    sql: &str,
    ordered: bool,
) -> PgResult {
    client.parse("", sql, &[]).await;
    client.send(b'D', b"S\0").await;
    client.send(b'S', &[]).await;
    let description = client.through(b'Z').await;
    let mut frames = client.query(sql).await;
    if !ordered {
        let mut rows = frames.iter_mut().filter(|(tag, _)| *tag == b'D').collect::<Vec<_>>();
        let mut sorted = rows.iter().map(|(_, body)| body.clone()).collect::<Vec<_>>();
        sorted.sort();
        for (frame, body) in rows.iter_mut().zip(sorted) {
            frame.1 = body;
        }
    }
    PgResult { description, frames }
}

#[derive(Debug)]
pub struct ArrowRows {
    pub schema: Arc<Schema>,
    pub batches: Vec<RecordBatch>,
}

impl ArrowRows {
    pub(super) fn from_ipc(bytes: &[u8]) -> Self {
        let reader = StreamReader::try_new(bytes, None).expect("an Arrow result has an IPC schema");
        let schema = reader.schema();
        let batches = reader.collect::<Result<_, _>>().unwrap();
        Self { schema, batches }
    }

    pub fn len(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }

    pub fn assert_equal(&self, other: &Self, ordered: bool, probe: &str) {
        assert_eq!(self.schema, other.schema, "{probe}: Arrow schema");
        assert_eq!(self.len(), other.len(), "{probe}: row count");
        let rows = |batches: &[RecordBatch]| {
            batches.iter().flat_map(|batch| (0..batch.num_rows()).map(|i| batch.slice(i, 1))).collect::<Vec<_>>()
        };
        let left = rows(&self.batches);
        let mut right = rows(&other.batches);
        if ordered {
            assert_eq!(left, right, "{probe}: rows");
        } else {
            for row in left {
                let index = right
                    .iter()
                    .position(|candidate| candidate == &row)
                    .unwrap_or_else(|| panic!("{probe}: row {row:?} missing in {right:?}"));
                right.swap_remove(index);
            }
        }
    }
}

#[derive(Debug)]
pub struct FlightResult {
    pub rows: ArrowRows,
    pub total_records: i64,
    pub total_bytes: i64,
    pub ordered: bool,
}

pub struct Flight {
    client: FlightServiceClient<Channel>,
    session: MetadataMap,
}

impl Flight {
    pub async fn login(channel: Channel, user: &str) -> Self {
        Self::login_on(channel, user, MAIN).await.unwrap()
    }

    pub async fn login_on(channel: Channel, user: &str, database: &str) -> Result<Self, Refusal> {
        let mut client = FlightServiceClient::new(channel);
        let mut request = authenticated(user, futures::stream::iter([HandshakeRequest::default()]));
        request.metadata_mut().insert("x-rtdb-database", database.parse().unwrap());
        let response = client.handshake(request).await?;
        let mut session = MetadataMap::new();
        if let Some(cookie) = response.metadata().get("set-cookie") {
            session.insert("cookie", cookie.clone());
        }
        session.insert("authorization", response.metadata().get("authorization").unwrap().clone());
        assert!(response.into_inner().message().await?.is_none());
        Ok(Self { client, session })
    }

    fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        *request.metadata_mut() = self.session.clone();
        request
    }

    pub async fn observe<M: ProstMessageExt>(&mut self, command: M) -> Result<FlightResult, Refusal> {
        self.observe_on(command, None).await
    }

    pub async fn observe_on<M: ProstMessageExt>(
        &mut self,
        command: M,
        database: Option<&str>,
    ) -> Result<FlightResult, Refusal> {
        let on_database = |metadata: &mut MetadataMap| {
            if let Some(name) = database {
                metadata.insert("x-rtdb-database", name.parse().unwrap());
            }
        };
        let desc = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
        let mut request = self.request(desc);
        on_database(request.metadata_mut());
        let info = self.client.get_flight_info(request).await?.into_inner();
        let schema = Arc::new(info.clone().try_decode_schema().unwrap());
        let mut batches = Vec::new();
        for endpoint in &info.endpoint {
            let mut request = self.request(endpoint.ticket.clone().unwrap());
            on_database(request.metadata_mut());
            let stream = self.client.do_get(request).await?.into_inner();
            let mut stream = FlightRecordBatchStream::new_from_flight_data(stream.map_err(Into::into));
            while let Some(batch) = stream.try_next().await.map_err(flight_error)? {
                assert_eq!(batch.schema(), schema);
                batches.push(batch);
            }
            assert_eq!(stream.schema().expect("Flight sends a stream schema"), &schema);
        }
        Ok(FlightResult {
            rows: ArrowRows { schema, batches },
            total_records: info.total_records,
            total_bytes: info.total_bytes,
            ordered: info.ordered,
        })
    }

    pub async fn select_catalog(&mut self, name: &str) -> Result<SetOptionsResult, Refusal> {
        let options = SetOptions { values: [("catalog".into(), StringOption { value: name.into() })].into() };
        let request =
            self.request(Action { r#type: "SetSessionOptions".into(), body: options.encode_to_vec().into() });
        let result: Vec<arrow_flight::Result> =
            self.client.do_action(request).await?.into_inner().try_collect().await?;
        let [result] = result.as_slice() else { panic!("expected one SetSessionOptions result") };
        Ok(SetOptionsResult::decode(result.body.as_ref()).unwrap())
    }
}

fn flight_error(error: arrow_flight::error::FlightError) -> Refusal {
    match error {
        arrow_flight::error::FlightError::Tonic(status) => (*status).into(),
        other => panic!("invalid Flight result stream: {other}"),
    }
}

// Flight 58's client bindings omit the Flight.proto session option messages.
#[derive(Clone, PartialEq, Message)]
struct SetOptions {
    #[prost(btree_map = "string, message", tag = "1")]
    values: BTreeMap<String, StringOption>,
}

#[derive(Clone, PartialEq, Message)]
struct StringOption {
    #[prost(string, tag = "1")]
    value: String,
}

#[derive(Clone, PartialEq, Message)]
pub struct SetOptionsResult {
    #[prost(btree_map = "string, message", tag = "1")]
    pub errors: BTreeMap<String, OptionError>,
}

#[derive(Clone, PartialEq, Message)]
pub struct OptionError {
    #[prost(int32, tag = "1")]
    pub value: i32,
}

#[derive(Debug)]
pub struct NativeResult {
    pub rows: ArrowRows,
    pub trailer: native::QueryTrailer,
}

pub async fn native_query(channel: Channel, user: &str, database: &str, sql: &str) -> Result<NativeResult, Refusal> {
    let request = authenticated(
        user,
        rtdb_adapter_api::v1::QueryRequest {
            database: database.into(),
            queries: vec![rtdb_adapter_api::v1::tables::Query::statement(sql)],
            identity: Some(rtdb_adapter_api::v1::query_request::Identity::ByName(Default::default())),
            selector: Some(rtdb_adapter_api::v1::query_request::Selector::Latest(Default::default())),
            require_clear_rank_input: Some(false), verify_ranked_artefacts: Some(false),
            ..Default::default()
        },
    );
    let mut client = RtdbClient::new(channel);
    let mut stream = client.read(request).await?.into_inner();
    let mut ipc = Vec::new();
    let trailer = loop {
        match stream.message().await?.expect("native Query ends with a trailer").outcome.unwrap() {
            rtdb_adapter_api::v1::query_frame::Outcome::ArrowIpc(bytes) => ipc.extend_from_slice(&bytes),
            rtdb_adapter_api::v1::query_frame::Outcome::Trailer(trailer) => break trailer,
            other => panic!("unexpected statement frame {other:?}"),
        }
    };
    assert!(stream.message().await?.is_none());
    Ok(NativeResult { rows: ArrowRows::from_ipc(&ipc), trailer })
}

pub async fn data_read(
    channel: Channel,
    user: &str,
    database: &str,
    id: [u8; 16],
    queries: Vec<data::Query>,
) -> Result<Vec<rtdb_adapter_api::v1::QueryFrame>, Refusal> {
    let request = authenticated(
        user,
        rtdb_adapter_api::v1::QueryRequest {
            database: database.into(),
            identity: Some(rtdb_adapter_api::v1::query_request::Identity::DatabaseId(id.to_vec().into())),
            queries,
            report_work: true,
            // The observed tokens include the recorded answers, which only a transactional read holds.
            request_query_witnesses: true,
            ..Default::default()
        },
    );
    let mut client = RtdbClient::new(channel);
    let mut replies: Vec<rtdb_adapter_api::v1::QueryFrame> = client.read(request).await?.into_inner().try_collect().await?;
    assert!(!replies.is_empty());
    let tokens = TokenSealer::new(id);
    for reply in &mut replies {
        match reply.outcome.as_mut().expect("Data.Read returns a page or typed refusal") {
            rtdb_adapter_api::v1::query_frame::Outcome::Lookup(_) | rtdb_adapter_api::v1::query_frame::Outcome::ArrowIpc(_) | rtdb_adapter_api::v1::query_frame::Outcome::Trailer(_) => panic!("unexpected query frame"),
            rtdb_adapter_api::v1::query_frame::Outcome::Page(page) => {
                for answer in &mut page.answers {
                    if let Some(witness) = &mut answer.witness {
                        witness.token = GuardToken::open(&witness.token).expect("a guard token").to_vec().into();
                        observe_answer_token::<AnswerReadToken>(&tokens, &mut witness.token);
                        observe_answer_token::<AnswerRecipeToken>(&tokens, &mut witness.recipe);
                    }
                }
                for work in &mut page.work {
                    work.serve_ns = 0;
                }
            }
            rtdb_adapter_api::v1::query_frame::Outcome::Refusal(refusal) => {
                *refusal = without_read_timing(std::mem::take(refusal));
            }
        }
    }
    Ok(replies)
}

// Each world has its own token keys. Compare the validated envelope's generation and length.
fn observe_answer_token<P: TokenPayload>(sealer: &TokenSealer, token: &mut bytes::Bytes) {
    if token.is_empty() {
        return;
    }
    let generation = sealer.generation::<P>(token).expect("an answer token for this database and purpose");
    let mut observation = vec![0; token.len()];
    observation[..8].copy_from_slice(&generation.to_be_bytes());
    *token = observation.into();
}
