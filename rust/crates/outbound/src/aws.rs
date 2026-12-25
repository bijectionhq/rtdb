use std::{
    fmt, num::NonZeroUsize, pin::Pin, sync::{Mutex, PoisonError}, task::{Context, Poll}, time::Duration,
};

use aws_credential_types::provider::SharedCredentialsProvider;

use aws_smithy_runtime_api::client::{
    http::{HttpClient as SmithyClient, HttpConnector, HttpConnectorFuture, HttpConnectorSettings, SharedHttpConnector},
    orchestrator::{HttpRequest, HttpResponse},
    result::ConnectorError,
    runtime_components::RuntimeComponents,
};
use aws_smithy_types::body::SdkBody;
use bytes::Bytes;
use futures::{Stream, stream::try_unfold};
use hyper::body::{Body, Frame};
use rtdb_value::error::{Anomaly, Result};

use crate::{HttpClient, HttpStream, Infrastructure, NonZeroTimeout, http_client::Limits};

/// What a service may take to answer a request that carries no body, where the caller's client names no limit. The AWS
/// SDK bounds only the connect, and the bound of the whole exchange is far too long for a peer that never answers.
const ANSWER_LIMIT: Duration = Duration::from_secs(10);
/// The slowest upload that is still waited for. The answer comes after the last byte of the request.
const UPLOAD_BYTES_PER_SECOND: u64 = 1 << 20;

/// The time from the start of an exchange to the head of its response: what the client `named`, else [`ANSWER_LIMIT`]
/// beyond the upload. An upload of unknown length has only `whole`, the bound of the exchange, which nothing exceeds.
fn answer_limit(named: Option<Duration>, upload: Option<u64>, whole: Duration) -> Duration {
    let candidate = match (named, upload) {
        (Some(named), _) => named,
        (None, Some(bytes)) => Duration::from_secs(crate::outbound_step::upload_answer_secs(
            bytes,
            ANSWER_LIMIT.as_secs(),
            UPLOAD_BYTES_PER_SECOND,
        )),
        (None, None) => whole,
    };
    let clamped = crate::outbound_step::clamp_timeout_nanos(candidate.as_nanos(), whole.as_nanos());
    Duration::from_secs((clamped / 1_000_000_000) as u64) + Duration::from_nanos((clamped % 1_000_000_000) as u64)
}

/// Passive Smithy transport sharing the infrastructure client's connection pool.
///
/// Every AWS client of the process sends through it, so an attempt always ends: `timeout` bounds the whole exchange with
/// the body of the response, and [`answer_limit`] bounds the wait for its head. The read timeout that a client names is the
/// second limit, never a limit on the body. An attempt that ends so is a transport error, as a lost reply is: a write may
/// have landed, and its caller treats the outcome as unknown.
#[derive(Clone)]
pub struct AwsHttpClient {
    http: HttpClient<Infrastructure>,
    timeout: NonZeroTimeout,
    maximum_response_bytes: NonZeroUsize,
}

impl AwsHttpClient {
    pub fn new(
        http: HttpClient<Infrastructure>,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Self {
        Self { http, timeout, maximum_response_bytes }
    }

    /// Share the same pinned infrastructure grant with an AWS Query API client.
    pub fn infrastructure_client(&self) -> HttpClient<Infrastructure> { self.http.clone() }

    fn connector(&self, settings: &HttpConnectorSettings) -> AwsConnector {
        AwsConnector {
            client: self.clone(),
            connect_timeout: settings.connect_timeout(),
            read_timeout: settings.read_timeout(),
        }
    }
}

/// One AWS service client's bound use: its origin-scoped transport, signing region and the process's explicit
/// credential provider. `rtdb_identity_aws::network::Aws` issues it at composition; no environment is read here.
#[derive(Clone)]
pub struct AwsScope {
    http: AwsHttpClient,
    region: String,
    credentials: SharedCredentialsProvider,
}

impl AwsScope {
    pub fn new(http: AwsHttpClient, region: String, credentials: SharedCredentialsProvider) -> Self {
        Self { http, region, credentials }
    }

    pub fn http(&self) -> &AwsHttpClient { &self.http }

    pub fn region(&self) -> &str { &self.region }

    pub fn credentials(&self) -> &SharedCredentialsProvider { &self.credentials }
}

impl fmt::Debug for AwsScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsScope").field("region", &self.region).finish_non_exhaustive()
    }
}

impl fmt::Debug for AwsHttpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsHttpClient").finish_non_exhaustive()
    }
}

impl SmithyClient for AwsHttpClient {
    fn http_connector(
        &self,
        settings: &HttpConnectorSettings,
        _: &RuntimeComponents,
    ) -> SharedHttpConnector {
        SharedHttpConnector::new(self.connector(settings))
    }
}

#[derive(Clone)]
struct AwsConnector {
    client: AwsHttpClient,
    connect_timeout: Option<Duration>,
    read_timeout: Option<Duration>,
}

impl fmt::Debug for AwsConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AwsConnector").finish_non_exhaustive()
    }
}

impl HttpConnector for AwsConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let connector = self.clone();
        HttpConnectorFuture::new(async move { connector.exchange(request).await })
    }
}

impl AwsConnector {
    async fn exchange(&self, request: HttpRequest) -> std::result::Result<HttpResponse, ConnectorError> {
        let whole = self.client.timeout;
        let within = |limit: Duration| NonZeroTimeout::new(limit).map_err(user_error);
        let connect = within(self.connect_timeout.map_or(whole.as_duration(), |named| named.min(whole.as_duration())))?;
        let answer = within(answer_limit(self.read_timeout, request.body().content_length(), whole.as_duration()))?;
        let request = request.try_into_http1x().map_err(user_error)?;
        let stream = self.client.http.stream_aws(
            request, connect, Limits { answer, whole }, self.client.maximum_response_bytes,
        )
            .await.map_err(|error| {
                if error.code == crate::errors::OUTBOUND_TRANSPORT {
                    ConnectorError::io(Box::new(error))
                } else {
                    user_error(error)
                }
            })?;
        let status = stream.status();
        let headers = stream.headers().clone();
        let mut response = http::Response::new(response_body(stream));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        response.try_into().map_err(user_error)
    }
}

fn user_error(error: impl Into<aws_smithy_runtime_api::box_error::BoxError>) -> ConnectorError {
    ConnectorError::user(error.into())
}

type FrameStream = Pin<Box<dyn Stream<Item = Result<Frame<Bytes>>> + Send>>;

// Smithy requires Sync. The stream is driven exclusively by the caller's mutable body poll.
struct ResponseBody(Mutex<FrameStream>);

impl Body for ResponseBody {
    type Data = Bytes;
    type Error = Anomaly;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>>>>
    {
        self.get_mut().0.get_mut().unwrap_or_else(PoisonError::into_inner).as_mut().poll_next(cx)
    }
}

fn response_body(stream: HttpStream) -> SdkBody {
    let frames = try_unfold(stream, |mut stream| async move {
        Ok(stream.frame().await?.map(|frame| (frame, stream)))
    });
    SdkBody::from_body_1_x(ResponseBody(Mutex::new(Box::pin(frames))))
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_net::{MemoryNetwork, NetAddress, Network};

    use super::*;
    use crate::MetadataService;

    #[test]
    fn a_service_has_ten_seconds_to_answer_after_the_upload_and_never_more_than_the_exchange() {
        let whole = Duration::from_secs(120);
        assert_eq!(answer_limit(None, Some(0), whole), ANSWER_LIMIT);
        assert_eq!(answer_limit(None, Some(8 << 20), whole), Duration::from_secs(18));
        assert_eq!(answer_limit(None, Some(1 << 30), whole), whole);
        assert_eq!(answer_limit(None, None, whole), whole, "an upload of unknown length");
        assert_eq!(answer_limit(Some(Duration::from_secs(60)), Some(0), whole), Duration::from_secs(60));
        assert_eq!(answer_limit(Some(Duration::from_secs(600)), Some(0), whole), whole);
    }

    #[tokio::test]
    async fn the_smithy_connector_refuses_plaintext_even_beside_a_metadata_grant() {
        let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let _listener = network.bind(NetAddress::Tcp("169.254.170.2:80".parse().unwrap())).await.unwrap();
        let memory = MemoryBudget::new(1024);
        let client = AwsHttpClient::new(
            HttpClient::new(Infrastructure::new(network, vec![], Some(MetadataService::Ecs)).unwrap(), memory.clone()),
            NonZeroTimeout::from_secs(2).unwrap(),
            NonZeroUsize::new(128).unwrap(),
        );
        let connector = client.connector(&HttpConnectorSettings::builder().build());
        let request = |url: &str| HttpRequest::try_from(http::Request::get(url).body(SdkBody::empty()).unwrap()).unwrap();
        for address in [
            "https://service.example/", "http://169.254.169.254/latest/", "http://169.254.170.2:81/",
            "http://169.254.170.2/v2/credentials/task",
        ] {
            let error = tokio::time::timeout(Duration::from_secs(3), connector.call(request(address))).await.unwrap();
            assert!(error.unwrap_err().is_user(), "{address}");
        }
        assert_eq!(memory.used_bytes(), 0);
    }
}
