use std::{future::Future, num::NonZeroUsize, sync::Arc};

use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full};
use hyper::body::Body;
use rtdb_budget::memory::MemoryBudget;
use rtdb_net::{NetStream, Network, timeout};
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

use crate::{
    Destination, DestinationScheme, External, Infrastructure, MetadataDestination, NonZeroTimeout, TransportSecurity,
    connection_pool::{Pool, RequestBody}, connector::transport_error, http_stream::HttpStream,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Post,
}

/// Authentication attached to an outbound HTTP request.
#[derive(Clone)]
pub enum HttpAuth {
    None,
    Basic {
        username: String,
        password: Zeroizing<String>,
    },
    Bearer(Zeroizing<String>),
}

impl std::fmt::Debug for HttpAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::None => f.write_str("HttpAuth::None"),
            Self::Basic { username, .. } => f.debug_struct("HttpAuth::Basic").field("username", username).finish(),
            Self::Bearer(_) => f.write_str("HttpAuth::Bearer([redacted])"),
        }
    }
}

#[derive(Clone)]
pub struct HttpRequest {
    pub method: HttpMethod,
    pub destination: Destination,
    pub security: TransportSecurity,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
    pub auth: HttpAuth,
    pub timeout: NonZeroTimeout,
    pub maximum_response_bytes: NonZeroUsize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

impl HttpResponse {
    pub fn json(status: u16, body: &impl serde::Serialize) -> Result<Self> {
        let body = serde_json::to_vec(body).map_err(|error| Anomaly::from_code(
            crate::errors::OUTBOUND_HTTP, format!("Could not encode HTTP response JSON: {error}")))?;
        Ok(Self { status, headers: Vec::new(), body: body.into() })
    }
}

#[async_trait]
pub trait HttpExchange: Send + Sync {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse>;
}

/// Passive HTTP/1.1 client over the unified rustls [`External`] (Pass F §2, §3.4, I10-39).
/// Replaces `reqwest` and OpenSSL `http_client.rs`.
#[derive(Clone)]
pub struct HttpClient<C = External> {
    connector: C,
    memory: Arc<MemoryBudget>,
    pool: Arc<Pool>,
}

impl<C> HttpClient<C> {
    pub fn new(connector: C, memory: Arc<MemoryBudget>) -> Self {
        Self { connector, memory, pool: Arc::new(Pool::default()) }
    }
}

#[async_trait]
impl HttpExchange for HttpClient {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse> {
        match (&request.destination.scheme(), &request.security) {
            (DestinationScheme::Https, TransportSecurity::VerifiedTls { .. })
            | (DestinationScheme::Http, TransportSecurity::Plaintext) => {}
            (DestinationScheme::Https, TransportSecurity::Plaintext) => {
                return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS, "HTTPS destination requires VerifiedTls"));
            }
            (DestinationScheme::Http, TransportSecurity::VerifiedTls { .. }) => {
                return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS, "VerifiedTls requires an HTTPS destination"));
            }
            (DestinationScheme::Tcp, _) => {
                return Err(Anomaly::from_code(crate::errors::OUTBOUND_EGRESS, "HttpClient requires an HTTP or HTTPS destination"));
            }
        }
        let has_secret = !matches!(request.auth, HttpAuth::None) || request.headers.iter().any(|(name, _)| {
            name.eq_ignore_ascii_case("authorization") || name.eq_ignore_ascii_case("proxy-authorization")
        });
        request.security.require_tls_for_password(has_secret)?;

        let method = match request.method {
            HttpMethod::Get => Method::GET,
            HttpMethod::Post => Method::POST,
        };
        let uri = request.destination.path_and_query().unwrap_or("/");
        let mut builder = Request::builder().method(method).uri(uri);

        let mut header_map = HeaderMap::new();
        for (name, val) in &request.headers {
            let hn = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid HTTP header name {name:?}: {e}"))
            })?;
            let hv = HeaderValue::from_str(val).map_err(|e| {
                Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid HTTP header value for {name:?}: {e}"))
            })?;
            header_map.append(hn, hv);
        }
        match &request.auth {
            HttpAuth::None => {}
            HttpAuth::Basic { username, password } => {
                let raw = Zeroizing::new(format!("{username}:{}", password.as_str()));
                let encoded = Zeroizing::new(base64::engine::general_purpose::STANDARD.encode(raw.as_bytes()));
                let hv = HeaderValue::from_str(&format!("Basic {}", encoded.as_str())).map_err(|e| {
                    Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid Basic auth header: {e}"))
                })?;
                header_map.insert(http::header::AUTHORIZATION, hv);
            }
            HttpAuth::Bearer(token) => {
                let hv = HeaderValue::from_str(&format!("Bearer {}", token.as_str())).map_err(|e| {
                    Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid Bearer auth header: {e}"))
                })?;
                header_map.insert(http::header::AUTHORIZATION, hv);
            }
        }
        if let Some(headers) = builder.headers_mut() {
            headers.extend(header_map);
            set_authority(headers, &request.destination)?;
        }
        let req = builder
            .body(box_body(Full::new(request.body)))
            .map_err(|e| Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Failed to build HTTP request: {e}")))?;

        let stream = self.connector.connect(&request.destination, &request.security, request.timeout);
        let response = self.start(&request.destination, &request.security, req,
            self.connector.network(), stream, request.timeout, request.maximum_response_bytes).await?;
        collect(response).await
    }
}

impl HttpClient<Infrastructure> {
    pub fn admit_origin(&self, url: &str) -> Result<()> {
        self.connector.admit_url(url).map(drop)
    }

    pub async fn send(
        &self,
        request: Request<Bytes>,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpResponse> {
        collect(self.stream(request, timeout, maximum_response_bytes).await?).await
    }

    pub async fn stream(
        &self,
        request: Request<Bytes>,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpStream> {
        self.stream_body(request.map(Full::new), timeout, maximum_response_bytes).await
    }

    /// Sends a streaming request and returns after the response head has arrived.
    pub async fn stream_body<B>(
        &self,
        request: Request<B>,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpStream>
    where
        B: Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        self.stream_origin(request, timeout, timeout, maximum_response_bytes).await
    }

    pub(crate) async fn stream_aws<B>(
        &self,
        request: Request<B>,
        connect_timeout: NonZeroTimeout,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpStream>
    where
        B: Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        if request.uri().scheme() == Some(&http::uri::Scheme::HTTPS) {
            return self.stream_origin(request, connect_timeout, timeout, maximum_response_bytes).await;
        }
        let destination = self.connector.aws_metadata(request.uri())?;
        if request.headers().contains_key(http::header::AUTHORIZATION)
            || request.headers().contains_key(http::header::PROXY_AUTHORIZATION)
            || request.headers().contains_key("x-amz-security-token")
        {
            return Err(crate::egress::egress_denied("AWS metadata cannot carry service credentials"));
        }
        let metadata_limit = NonZeroUsize::new(64 * 1024).expect("positive metadata limit");
        self.stream_metadata(&destination, request.map(box_body), connect_timeout, timeout,
            maximum_response_bytes.min(metadata_limit)).await
    }

    async fn stream_origin<B>(
        &self,
        request: Request<B>,
        connect_timeout: NonZeroTimeout,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpStream>
    where
        B: Body<Data = Bytes> + Send + 'static,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let (destination, security) = self.connector.admit_url(&request.uri().to_string())?;
        let connect = self.connector.connect(&destination, security, connect_timeout);
        let (mut parts, body) = request.into_parts();
        let authority = parts.uri.authority().expect("admitted absolute URI");
        let authority = HeaderValue::from_str(authority.as_str())
            .map_err(|_| Anomaly::from_code(crate::errors::OUTBOUND_HTTP, "Invalid HTTP authority"))?;
        parts.headers.insert(http::header::HOST, authority);
        // The URL used for origin admission may normalize paths. SigV4 signs the original target.
        parts.uri = http::Uri::from(parts.uri.path_and_query().cloned()
            .unwrap_or_else(|| http::uri::PathAndQuery::from_static("/")));
        let request = Request::from_parts(parts, box_body(body));
        self.start(&destination, security, request, self.connector.network(), connect, timeout, maximum_response_bytes).await
    }

    pub async fn send_metadata(
        &self,
        destination: &MetadataDestination,
        method: Method,
        headers: HeaderMap,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpResponse> {
        let mut request = Request::new(box_body(Full::new(Bytes::new())));
        *request.method_mut() = method;
        *request.headers_mut() = headers;
        collect(self.stream_metadata(destination, request, timeout, timeout, maximum_response_bytes).await?).await
    }

    async fn stream_metadata(
        &self,
        destination: &MetadataDestination,
        mut request: Request<RequestBody>,
        connect_timeout: NonZeroTimeout,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpStream> {
        let target = self.connector.admit_metadata(destination)?;
        set_authority(request.headers_mut(), target)?;
        *request.uri_mut() = request_uri(target)?;
        let connect = self.connector.connect_metadata(destination, connect_timeout);
        self.start(target, &TransportSecurity::Plaintext, request,
            self.connector.network(), connect, timeout, maximum_response_bytes).await
    }
}

impl<C> HttpClient<C> {
    async fn start(
        &self,
        destination: &Destination,
        security: &TransportSecurity,
        request: Request<RequestBody>,
        network: &dyn Network,
        connect: impl Future<Output = Result<NetStream>> + Send,
        timeout_limit: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpStream> {
        let clock = network.monotonic();
        let within = timeout_limit.as_duration();
        let now = clock.now();
        let deadline = now.saturating_add(within);
        let (lease, response) = timeout(clock.as_ref(), within,
            self.pool.send(destination, security, now, connect, request),
        ).await.ok_or_else(|| transport_error("HTTP exchange timed out"))??;
        HttpStream::new(response, lease, maximum_response_bytes, deadline, clock.clone(), self.memory.clone(), self.pool.clone())
    }
}

async fn collect(stream: HttpStream) -> Result<HttpResponse> {
    let status = stream.status().as_u16();
    let headers = stream.headers().iter()
        .map(|(key, value)| (key.as_str().to_owned(), value.to_str().unwrap_or("").to_owned()))
        .collect();
    let body = stream.bytes().await?;
    Ok(HttpResponse { status, headers, body })
}

fn box_body<B>(body: B) -> RequestBody
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    body.map_err(Into::into).boxed_unsync()
}

fn request_uri(destination: &Destination) -> Result<http::Uri> {
    destination.path_and_query().unwrap_or("/").parse()
        .map_err(|_| Anomaly::from_code(crate::errors::OUTBOUND_HTTP, "Invalid HTTP request path"))
}

fn set_authority(headers: &mut HeaderMap, destination: &Destination) -> Result<()> {
    let authority = HeaderValue::from_str(&destination.http_authority())
        .map_err(|_| Anomaly::from_code(crate::errors::OUTBOUND_HTTP, "Invalid HTTP authority"))?;
    headers.insert(http::header::HOST, authority);
    Ok(())
}

#[cfg(test)]
mod tests {
    use rtdb_effects::system;
    use rtdb_net::{MemoryNetwork, NetAddress, Network};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[tokio::test]
    async fn streams_and_reuses_an_admitted_connection_only_after_the_body_finishes() {
        let network = Arc::new(rtdb_net::TcpNetwork::new(system::monotonic()));
        let mut listener = network.bind(NetAddress::Tcp("127.0.0.1:0".parse().unwrap())).await.unwrap();
        let url = format!("http://{}/", listener.local_addr());
        let endpoint = crate::InfrastructureEndpoint::new(&url, None).unwrap();
        let infrastructure = Infrastructure::new(network, vec![endpoint], None).unwrap();
        let memory = MemoryBudget::new(64);
        let client = HttpClient::new(infrastructure, memory.clone());
        let timeout = NonZeroTimeout::from_secs(2).unwrap();
        let limit = NonZeroUsize::new(16).unwrap();
        let request = |url: &str| Request::get(url).body(Bytes::new()).unwrap();
        let server = async {
            let mut stream = listener.accept().await.unwrap();
            for path in ["/first", "/second"] {
                let mut headers = Vec::new();
                while !headers.ends_with(b"\r\n\r\n") { headers.push(stream.read_u8().await.unwrap()); }
                assert!(headers.starts_with(format!("GET {path} HTTP/1.1\r\n").as_bytes()));
                stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc").await.unwrap();
            }
        };
        let use_client = async {
            let denied = client.stream(request("http://unlisted.example/"), timeout, limit).await;
            assert_eq!(denied.err().unwrap().code, crate::errors::OUTBOUND_EGRESS);
            let mut response = client.stream(request(&format!("{url}first")), timeout, limit).await.unwrap();
            let chunk = response.chunk().await.unwrap().unwrap();
            assert_eq!(&chunk[..], b"abc");
            assert_eq!(memory.used_bytes(), 3);
            assert!(response.chunk().await.unwrap().is_none());
            drop(chunk);
            let response = client.send(request(&format!("{url}second")), timeout, limit).await.unwrap();
            assert_eq!(&response.body[..], b"abc");
            drop(response);
            assert_eq!(memory.used_bytes(), 0);
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async { tokio::join!(server, use_client) })
            .await.unwrap();
    }

    #[tokio::test]
    async fn refuses_oversized_content_length_and_chunked_response_without_retaining_memory() {
        for reply in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nabcde\r\n4\r\nfghi\r\n0\r\n\r\n"[..],
        ] {
            let network = Arc::new(MemoryNetwork::new(system::monotonic()));
            let mut listener = network.bind(NetAddress::memory("localhost:80")).await.unwrap();
            let policy = Arc::new(crate::EgressPolicy::allow_loopback_for_local());
            let destination = policy.admit_url("http://localhost/").unwrap();
            let memory = MemoryBudget::new(8);
            let client = HttpClient::new(External::new(policy, network), memory.clone());
            let server = async {
                let mut stream = listener.accept().await.unwrap();
                let mut headers = Vec::new();
                while !headers.ends_with(b"\r\n\r\n") {
                    headers.push(stream.read_u8().await.unwrap());
                }
                stream.write_all(reply).await.unwrap();
                let _ = stream.read_u8().await;
            };
            let request = HttpRequest {
                method: HttpMethod::Get,
                destination,
                security: TransportSecurity::Plaintext,
                headers: Vec::new(),
                body: Bytes::new(),
                auth: HttpAuth::None,
                timeout: NonZeroTimeout::from_secs(2).unwrap(),
                maximum_response_bytes: NonZeroUsize::new(8).unwrap(),
            };
            let (response, ()) = tokio::join!(client.execute(request), server);
            assert_eq!(response.unwrap_err().code, crate::errors::OUTBOUND_HTTP);
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}
