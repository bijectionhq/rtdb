#[path = "http_client_w47_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod http_client_w47_step;

use std::{num::NonZeroUsize, sync::Arc};

use async_trait::async_trait;
use base64::Engine;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full, Limited};
use hyper_util::rt::TokioIo;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_net::Network;
use rtdb_value::error::{Anomaly, Result};
use zeroize::Zeroizing;

use crate::{
    Destination, DestinationScheme, External, Infrastructure, NonZeroTimeout, TransportSecurity,
    connector::{dial_resolved, transport_error},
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

/// RTDB budget and grants over [`External`] or [`Infrastructure`]. It follows no redirect.
#[derive(Clone)]
pub struct HttpClient<C = External> {
    pub(crate) connector: C,
    memory: Arc<MemoryBudget>,
}

impl<C> HttpClient<C> {
    pub fn new(connector: C, memory: Arc<MemoryBudget>) -> Self {
        Self { connector, memory }
    }
}

fn validate_external_security(request: &HttpRequest) -> Result<()> {
    let is_https = request.destination.scheme() == DestinationScheme::Https;
    if !crate::outbound_step::scheme_matches_security(is_https, request.security.is_verified_tls()) {
        let message = if is_https {
            "HTTPS destination requires VerifiedTls"
        } else {
            "VerifiedTls requires an HTTPS destination"
        };
        return Err(Anomaly::from_code(crate::errors::OUTBOUND_TLS, message));
    }
    let has_secret = !matches!(request.auth, HttpAuth::None) || request.headers.iter().any(|(name, _)| {
        name.eq_ignore_ascii_case("authorization") || name.eq_ignore_ascii_case("proxy-authorization")
    });
    request.security.require_tls_for_password(has_secret)
}

fn build_external_headers(headers: &[(String, String)], auth: &HttpAuth, destination: &Destination) -> Result<HeaderMap> {
    let mut header_map = HeaderMap::new();
    for (name, val) in headers {
        let hn = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
            Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid HTTP header name {name:?}: {e}"))
        })?;
        let hv = HeaderValue::from_str(val).map_err(|e| {
            Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid HTTP header value for {name:?}: {e}"))
        })?;
        header_map.append(hn, hv);
    }
    apply_http_auth(&mut header_map, auth)?;
    set_authority(&mut header_map, destination)?;
    Ok(header_map)
}

fn apply_http_auth(header_map: &mut HeaderMap, auth: &HttpAuth) -> Result<()> {
    match auth {
        HttpAuth::None => Ok(()),
        HttpAuth::Basic { username, password } => {
            let raw = Zeroizing::new(format!("{username}:{}", password.as_str()));
            let encoded = Zeroizing::new(base64::engine::general_purpose::STANDARD.encode(raw.as_bytes()));
            let hv = HeaderValue::from_str(&format!("Basic {}", encoded.as_str())).map_err(|e| {
                Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid Basic auth header: {e}"))
            })?;
            header_map.insert(http::header::AUTHORIZATION, hv);
            Ok(())
        }
        HttpAuth::Bearer(token) => {
            let hv = HeaderValue::from_str(&format!("Bearer {}", token.as_str())).map_err(|e| {
                Anomaly::from_code(crate::errors::OUTBOUND_HTTP, format!("Invalid Bearer auth header: {e}"))
            })?;
            header_map.insert(http::header::AUTHORIZATION, hv);
            Ok(())
        }
    }
}

#[async_trait]
impl HttpExchange for HttpClient {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse> {
        validate_external_security(&request)?;
        let method = match request.method {
            HttpMethod::Get => Method::GET,
            HttpMethod::Post => Method::POST,
        };
        let client = pool(self.connector.network(), &request.destination, &request.security, self.connector.policy().clone())?;
        let mut req = Request::builder().method(method).uri(request.destination.uri()?).body(request.body)
            .map_err(|e| Anomaly::from_code(crate::errors::OUTBOUND_HTTP, e.to_string()))?;
        *req.headers_mut() = build_external_headers(&request.headers, &request.auth, &request.destination)?;
        let response = client.send(req, request.timeout.as_duration(), request.maximum_response_bytes.get())
            .await.map_err(crate::errors::outbound)?;
        let response = charge(response, &self.memory)?;
        let status = response.status().as_u16();
        let headers = response.headers().iter()
            .map(|(key, value)| (key.as_str().to_owned(), value.to_str().unwrap_or("").to_owned()))
            .collect();
        Ok(HttpResponse { status, headers, body: response.into_body() })
    }
}

/// Each grant has its own pool. A dial resolves exactly once on the injected
/// network and checks the entire answer before trying the first address.
pub(crate) fn pool(
    network: Arc<dyn Network>, destination: &Destination, security: &TransportSecurity, grant: crate::EgressPolicy,
) -> Result<bijection_outbound::HttpClient> {
    grant.check_destination(destination)?;
    let server_name = match security {
        TransportSecurity::VerifiedTls { server_name, .. } => server_name.as_deref().map(str::as_bytes),
        TransportSecurity::Plaintext => None,
    };
    if !http_client_w47_step::admits_server_name(server_name, destination.host().as_bytes()) {
        return Err(crate::egress::egress_denied("HTTP TLS identity must match the admitted origin"));
    }
    let policy = bijection_outbound::EgressPolicy {
        hosts: vec![bijection_outbound::HostRule::Exact(destination.host().into())],
        ports: vec![destination.port()],
        allow_private: grant.allow_private,
        allow_loopback: grant.allow_loopback,
        allow_http: destination.scheme() == DestinationScheme::Http,
    };
    let origin = destination.clone();
    let clock = network.monotonic().clone();
    bijection_outbound::HttpClient::with_dialer(policy, security.foundation()?, clock, move |within: std::time::Duration| {
        let (network, origin, grant) = (network.clone(), origin.clone(), grant.clone());
        async move {
            let timeout = NonZeroTimeout::new(within).map_err(std::io::Error::other)?;
            dial_resolved(network.as_ref(), &origin, timeout, |address| grant.admit_socket_addr(address))
                .await.map_err(std::io::Error::other)
        }
    }).map_err(crate::errors::outbound)
}

impl HttpClient<Infrastructure> {
    pub fn for_origin(&self, url: &str) -> Result<bijection_outbound::HttpClient> {
        self.connector.admit_url(url).map(|(_, client)| client.clone())
    }

    pub async fn send(
        &self,
        request: Request<Bytes>,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<http::Response<Bytes>> {
        let client = self.for_origin(&request.uri().to_string())?;
        let response = client.send(request, timeout.as_duration(), maximum_response_bytes.get())
            .await.map_err(crate::errors::outbound)?;
        charge(response, &self.memory)
    }

    /// One bounded exchange with the grant's own typed metadata service at the origin-form `path`.
    /// URL admission can never reach a metadata target, so only a grant built with that service sends here.
    pub async fn send_metadata(
        &self,
        path: http::uri::PathAndQuery,
        method: Method,
        headers: HeaderMap,
        timeout: NonZeroTimeout,
        maximum_response_bytes: NonZeroUsize,
    ) -> Result<http::Response<Bytes>> {
        let destination = self.connector.metadata(path)?;
        let target = self.connector.admit_metadata(&destination)?;
        let mut request = Request::new(Full::new(Bytes::new()));
        *request.method_mut() = method;
        *request.uri_mut() = request_uri(target)?;
        *request.headers_mut() = headers;
        set_authority(request.headers_mut(), target)?;
        let clock = self.connector.network().monotonic();
        // Metadata is a fixed, non-poolable socket. It is never a URL grant.
        let exchange = async {
            let stream = self.connector.connect_metadata(&destination, timeout).await?;
            let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await
                .map_err(|_| transport_error("Metadata handshake failed"))?;
            let read = async {
                let (head, body) = sender.send_request(request).await
                    .map_err(|_| transport_error("Metadata request failed"))?.into_parts();
                let bytes = Limited::new(body, maximum_response_bytes.get()).collect().await
                    .map_err(|_| transport_error("Invalid metadata body"))?.to_bytes();
                charge(http::Response::from_parts(head, bytes), &self.memory)
            };
            tokio::pin!(read);
            tokio::select! {
                result = &mut read => result,
                _ = connection => read.await,
            }
        };
        rtdb_net::timeout(clock.as_ref(), timeout.as_duration(), exchange).await
            .ok_or_else(|| transport_error("Metadata exchange timed out"))?
    }
}

/// Keep the grant's memory reservation through the last slice or clone of the body.
fn charge(response: http::Response<Bytes>, memory: &Arc<MemoryBudget>) -> Result<http::Response<Bytes>> {
    let Some(size) = crate::outbound_step::response_body_charge(response.body().len()) else {
        return Ok(response);
    };
    let reservation = memory.reserve(size)?;
    Ok(response.map(|bytes| Bytes::from_owner(Charged { bytes, _reservation: reservation })))
}

struct Charged {
    bytes: Bytes,
    _reservation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for Charged {
    fn as_ref(&self) -> &[u8] { &self.bytes }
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

    #[test]
    fn tls_override_matches_only_the_complete_host_under_ascii_case_folding() {
        use super::http_client_w47_step::admits_server_name;

        let host = b"example.org";
        assert!(admits_server_name(None, host));
        assert!(admits_server_name(Some(b"EXAMPLE.Org"), host));
        assert!(!admits_server_name(Some(b"example.or"), host));
        assert!(!admits_server_name(Some(b"example.org."), host));
        assert!(!admits_server_name(Some(b"example-org"), host));
        for a in 0..=u8::MAX {
            for b in 0..=u8::MAX {
                assert_eq!(admits_server_name(Some(&[a]), &[b]), a.eq_ignore_ascii_case(&b));
            }
        }
    }

    #[test]
    fn a_retained_slice_keeps_the_full_charge_but_allows_empty_responses() {
        let memory = MemoryBudget::new(2);
        let response = charge(http::Response::new(Bytes::from_static(b"ab")), &memory).unwrap();
        let slice = response.into_body().slice(1..);
        assert_eq!(memory.used_bytes(), 2);
        let empty = charge(http::Response::new(Bytes::new()), &memory).unwrap();
        assert!(empty.body().is_empty());
        let one = || http::Response::new(Bytes::from_static(b"x"));
        assert_eq!(charge(one(), &memory).unwrap_err().code, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED);
        assert_eq!(memory.used_bytes(), 2);
        drop(slice);
        assert_eq!(memory.used_bytes(), 0);
        let response = charge(one(), &memory).unwrap();
        assert_eq!(memory.used_bytes(), 1);
        drop(response);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn reuses_the_granted_pool_and_charges_the_last_body_clone() {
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
            let denied = client.send(request("http://unlisted.example/"), timeout, limit).await;
            assert_eq!(denied.err().unwrap().code, crate::errors::OUTBOUND_EGRESS);
            let response = client.send(request(&format!("{url}first")), timeout, limit).await.unwrap();
            let chunk = response.body().clone();
            drop(response);
            assert_eq!(&chunk[..], b"abc");
            assert_eq!(memory.used_bytes(), 3);

            let response = client.send(request(&format!("{url}second")), timeout, limit).await.unwrap();
            assert_eq!(&response.body()[..], b"abc");
            assert_eq!(memory.used_bytes(), 6);
            drop(chunk);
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
                drop(stream);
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
