use std::{
    env, fmt, num::NonZeroUsize, pin::Pin, sync::{Arc, Mutex}, task::{Context, Poll}, time::Duration,
};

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
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::Network;
use rtdb_value::error::{Anomaly, Result};

use crate::{HttpClient, HttpStream, Infrastructure, InfrastructureEndpoint, MetadataService, NonZeroTimeout, TrustAnchors};

/// Passive Smithy transport sharing the infrastructure client's connection pool.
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

    /// Loads the process's explicit AWS origins and trust bundle.
    pub fn from_environment(network: Arc<dyn Network>, memory: Arc<MemoryBudget>) -> Result<Self> {
        let variable = |name| env::var(name).map_err(|error| {
            crate::egress::egress_denied(format!("{name}: {error}"))
        });
        let pem = variable("RTDB_AWS_HTTPS_CA_PEM")?;
        let origins = variable("RTDB_AWS_HTTPS_ORIGINS")?;
        let metadata = match env::var("RTDB_AWS_METADATA").as_deref() {
            Err(env::VarError::NotPresent) => None,
            Ok("ecs") => Some(MetadataService::Ecs),
            Ok("ec2-ipv4") => Some(MetadataService::Ec2Ipv4),
            Ok("ec2-ipv6") => Some(MetadataService::Ec2Ipv6),
            _ => return Err(crate::egress::egress_denied("RTDB_AWS_METADATA must name ecs, ec2-ipv4 or ec2-ipv6")),
        };
        let http = Self::infrastructure(network, memory, &pem, &origins, metadata)?;
        Ok(Self::new(http, NonZeroTimeout::from_secs(120)?, NonZeroUsize::new(1 << 30).unwrap()))
    }

    fn infrastructure(
        network: Arc<dyn Network>, memory: Arc<MemoryBudget>, pem: &str, origins: &str,
        metadata: Option<MetadataService>,
    ) -> Result<HttpClient<Infrastructure>> {
        let anchors = TrustAnchors::from_pem(pem.as_bytes())?;
        let endpoints = origins.split_ascii_whitespace().map(|origin| {
            let uri = origin.parse::<http::Uri>().map_err(|_| crate::egress::egress_denied("Invalid AWS HTTPS origin"))?;
            if uri.scheme() != Some(&http::uri::Scheme::HTTPS) || !matches!(uri.path(), "" | "/")
                || uri.query().is_some() || origin.contains(['@', '#'])
            {
                return Err(crate::egress::egress_denied("AWS HTTPS grants require exact origins without paths or queries"));
            }
            InfrastructureEndpoint::new(origin, Some(anchors.clone()))
        }).collect::<Result<Vec<_>>>()?;
        if endpoints.is_empty() {
            return Err(crate::egress::egress_denied("RTDB_AWS_HTTPS_ORIGINS must name at least one pinned HTTPS origin"));
        }
        Ok(HttpClient::new(Infrastructure::new(network, endpoints, metadata)?, memory))
    }

    fn connector(&self, settings: &HttpConnectorSettings) -> AwsConnector {
        AwsConnector {
            client: self.clone(),
            connect_timeout: settings.connect_timeout(),
            read_timeout: settings.read_timeout(),
        }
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
        let bound = self.client.timeout.as_duration();
        let timeout = |requested: Option<Duration>| {
            NonZeroTimeout::new(requested.unwrap_or(bound).min(bound)).map_err(user_error)
        };
        let request = request.try_into_http1x().map_err(user_error)?;
        let stream = self.client.http.stream_aws(
            request, timeout(self.connect_timeout)?, timeout(self.read_timeout)?, self.client.maximum_response_bytes,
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
        self.get_mut().0.get_mut().expect("body is driven by exclusive access").as_mut().poll_next(cx)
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

    use http_body_util::BodyExt;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_net::{MemoryNetwork, NetAddress, Network};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::MetadataService;

    #[tokio::test]
    async fn aws_streams_through_the_typed_metadata_grant_and_rejects_other_origins() {
        let network = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let mut listener = network.bind(NetAddress::Tcp("169.254.170.2:80".parse().unwrap())).await.unwrap();
        let memory = MemoryBudget::new(1024);
        let client = AwsHttpClient::new(
            HttpClient::new(Infrastructure::new(network, vec![], Some(MetadataService::Ecs)).unwrap(), memory.clone()),
            NonZeroTimeout::from_secs(2).unwrap(),
            NonZeroUsize::new(128).unwrap(),
        );
        let connector = client.connector(&HttpConnectorSettings::builder().build());
        let request = |url: &str| HttpRequest::try_from(http::Request::get(url).body(SdkBody::empty()).unwrap()).unwrap();
        for address in ["https://service.example/", "http://169.254.169.254/latest/", "http://169.254.170.2:81/"] {
            assert!(connector.call(request(address)).await.unwrap_err().is_user());
        }
        let signed = http::Request::get("http://169.254.170.2/v2/credentials/fixture")
            .header(http::header::AUTHORIZATION, "AWS4-HMAC-SHA256 Credential=fixture")
            .body(SdkBody::empty()).unwrap();
        assert!(connector.call(HttpRequest::try_from(signed).unwrap()).await.unwrap_err().is_user());
        let server = async {
            let mut stream = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") { head.push(stream.read_u8().await.unwrap()); }
            assert!(head.starts_with(b"GET /v2/credentials/firmware HTTP/1.1\r\n"));
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc").await.unwrap();
        };
        let exchange = async {
            let response = connector.call(request("http://169.254.170.2/v2/credentials/firmware")).await.unwrap();
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            assert_eq!(bytes, "abc");
        };
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(server, exchange) }).await.unwrap();
        assert_eq!(memory.used_bytes(), 0);
    }
}
