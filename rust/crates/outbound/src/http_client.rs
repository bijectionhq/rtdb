use std::{future::Future, num::NonZeroUsize, sync::Arc};

use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_net::{NetStream, Network, timeout};
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

use crate::{
    Destination, DestinationScheme, External, Infrastructure, MetadataDestination, NonZeroTimeout, TransportSecurity,
    connector::transport_error,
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
}

impl<C> HttpClient<C> {
    pub fn new(connector: C, memory: Arc<MemoryBudget>) -> Self {
        Self { connector, memory }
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
        let has_secret = !matches!(request.auth, HttpAuth::None);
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
            .body(Full::new(request.body))
            .map_err(|e| Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Failed to build HTTP request: {e}")))?;

        let stream = self.connector.connect(&request.destination, &request.security, request.timeout);
        self.exchange(req, self.connector.network(), stream, request.timeout, request.maximum_response_bytes).await
    }
}

impl HttpClient<Infrastructure> {
    pub async fn send(
        &self,
        request: Request<Bytes>,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpResponse> {
        let (destination, security) = self.connector.admit_url(&request.uri().to_string())?;
        let stream = self.connector.connect(&destination, security, timeout);
        let request = infrastructure_request(request, &destination)?;
        self.exchange(request, self.connector.network(), stream, timeout, maximum_response_bytes).await
    }

    pub async fn send_metadata(
        &self,
        destination: &MetadataDestination,
        method: Method,
        mut headers: HeaderMap,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpResponse> {
        let target = self.connector.admit_metadata(destination)?;
        set_authority(&mut headers, target)?;
        let mut request = Request::new(Full::new(Bytes::new()));
        *request.method_mut() = method;
        *request.headers_mut() = headers;
        *request.uri_mut() = request_uri(target)?;
        let stream = self.connector.connect_metadata(destination, timeout);
        self.exchange(request, self.connector.network(), stream, timeout, maximum_response_bytes).await
    }
}

impl<C> HttpClient<C> {
    async fn exchange(
        &self,
        request: Request<Full<Bytes>>,
        network: &dyn Network,
        connect: impl Future<Output = Result<NetStream>> + Send,
        timeout_limit: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<HttpResponse> {
        let clock = network.monotonic();
        let within = timeout_limit.as_duration();
        timeout(clock.as_ref(), within, async {
            let stream = connect.await?;
            let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await
                .map_err(|error| transport_error(format!("HTTP handshake failed: {error}")))?;
            let exchange = async {
                sender.ready().await.map_err(|error| transport_error(format!("HTTP connection closed: {error}")))?;
                let response = sender.send_request(request).await
                    .map_err(|error| transport_error(format!("HTTP request failed: {error}")))?;
                let status = response.status().as_u16();
                let headers = response.headers().iter()
                    .map(|(key, value)| (key.as_str().to_owned(), value.to_str().unwrap_or("").to_owned()))
                    .collect();
                let mut incoming = response.into_body();
                let limit = maximum_response_bytes.get();
                if hyper::body::Body::size_hint(&incoming).lower() > limit as u64 {
                    return Err(response_too_large());
                }
                let reservation = self.memory.reserve(limit)?;
                let mut bytes = Vec::with_capacity(limit);
                while let Some(frame) = incoming.frame().await {
                    let frame = frame.map_err(|error| transport_error(format!("HTTP response body failed: {error}")))?;
                    if let Ok(chunk) = frame.into_data() {
                        if chunk.len() > limit - bytes.len() {
                            return Err(response_too_large());
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                }
                let body = Bytes::from_owner(CollectedBody { bytes, _reservation: reservation });
                Ok(HttpResponse { status, headers, body })
            };
            tokio::pin!(exchange);
            tokio::select! {
                biased;
                result = &mut exchange => result,
                _ = connection => exchange.await,
            }
        }).await.ok_or_else(|| transport_error("HTTP exchange timed out"))?
    }
}

fn infrastructure_request(request: Request<Bytes>, destination: &Destination) -> Result<Request<Full<Bytes>>> {
    let (mut parts, body) = request.into_parts();
    parts.uri = request_uri(destination)?;
    set_authority(&mut parts.headers, destination)?;
    Ok(Request::from_parts(parts, Full::new(body)))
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

struct CollectedBody {
    bytes: Vec<u8>,
    _reservation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for CollectedBody {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn response_too_large() -> Anomaly {
    Anomaly::from_code(crate::errors::OUTBOUND_HTTP, "Outbound HTTP body exceeds its response byte limit")
}

#[cfg(test)]
mod tests {
    use rtdb_effects::system;
    use rtdb_net::{MemoryNetwork, NetAddress, Network};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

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
