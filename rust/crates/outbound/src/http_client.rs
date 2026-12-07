use base64::Engine;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use rtdb_value::error::{Anomaly, Result};
use tokio::time::timeout;
use zeroize::Zeroizing;

use crate::{
    Destination, DestinationScheme, NonZeroTimeout, OutboundConnector, TransportSecurity,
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

#[derive(Clone, Debug)]
pub struct HttpRequest {
    pub method: HttpMethod,
    pub destination: Destination,
    pub security: TransportSecurity,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
    pub auth: HttpAuth,
    pub timeout: NonZeroTimeout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Bytes,
}

/// Passive HTTP/1.1 client over the unified rustls [`OutboundConnector`] (Pass F §2, §3.4, I10-39).
/// Replaces `reqwest` and OpenSSL `http_client.rs`.
#[derive(Clone, Debug)]
pub struct HttpClient {
    connector: OutboundConnector,
}

impl HttpClient {
    pub fn new(connector: OutboundConnector) -> Self {
        Self { connector }
    }

    pub fn connector(&self) -> &OutboundConnector {
        &self.connector
    }

    pub async fn execute(&self, request: HttpRequest) -> Result<HttpResponse> {
        match (&request.destination.scheme(), &request.security) {
            (DestinationScheme::Https, TransportSecurity::VerifiedTls { .. })
            | (DestinationScheme::Http, TransportSecurity::Plaintext) => {}
            (DestinationScheme::Https, TransportSecurity::Plaintext) => {
                return Err(Anomaly::incorrect(
                    "rtdb/outbound-tls",
                    "HTTPS destination requires VerifiedTls",
                ));
            }
            (DestinationScheme::Http, TransportSecurity::VerifiedTls { .. }) => {
                return Err(Anomaly::incorrect(
                    "rtdb/outbound-tls",
                    "VerifiedTls requires an HTTPS destination",
                ));
            }
            (DestinationScheme::Tcp, _) => {
                return Err(Anomaly::incorrect(
                    "rtdb/outbound-egress",
                    "HttpClient requires an HTTP or HTTPS destination",
                ));
            }
        }
        let has_secret = !matches!(request.auth, HttpAuth::None);
        request.security.require_tls_for_password(has_secret)?;

        let deadline = request.timeout.as_duration();
        let stream = self
            .connector
            .connect(&request.destination, &request.security, request.timeout)
            .await?;

        let io = TokioIo::new(stream);
        let (mut sender, conn) = timeout(deadline, http1::handshake(io))
            .await
            .map_err(|_| transport_error("HTTP handshake timed out"))?
            .map_err(|e| transport_error(format!("HTTP handshake failed: {e}")))?;

        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        let method = match request.method {
            HttpMethod::Get => Method::GET,
            HttpMethod::Post => Method::POST,
        };
        let uri = request.destination.path_and_query().unwrap_or("/");
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header(http::header::HOST, request.destination.authority());

        let mut header_map = HeaderMap::new();
        for (name, val) in &request.headers {
            let hn = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                Anomaly::incorrect("rtdb/outbound-http", format!("Invalid HTTP header name {name:?}: {e}"))
            })?;
            let hv = HeaderValue::from_str(val).map_err(|e| {
                Anomaly::incorrect("rtdb/outbound-http", format!("Invalid HTTP header value for {name:?}: {e}"))
            })?;
            header_map.append(hn, hv);
        }
        match &request.auth {
            HttpAuth::None => {}
            HttpAuth::Basic { username, password } => {
                let raw = Zeroizing::new(format!("{username}:{}", password.as_str()));
                let encoded = Zeroizing::new(base64::engine::general_purpose::STANDARD.encode(raw.as_bytes()));
                let hv = HeaderValue::from_str(&format!("Basic {}", encoded.as_str())).map_err(|e| {
                    Anomaly::incorrect("rtdb/outbound-http", format!("Invalid Basic auth header: {e}"))
                })?;
                header_map.insert(http::header::AUTHORIZATION, hv);
            }
            HttpAuth::Bearer(token) => {
                let hv = HeaderValue::from_str(&format!("Bearer {}", token.as_str())).map_err(|e| {
                    Anomaly::incorrect("rtdb/outbound-http", format!("Invalid Bearer auth header: {e}"))
                })?;
                header_map.insert(http::header::AUTHORIZATION, hv);
            }
        }
        if let Some(headers) = builder.headers_mut() {
            headers.extend(header_map);
        }
        let req = builder
            .body(Full::new(request.body))
            .map_err(|e| Anomaly::incorrect("rtdb/outbound-http", format!("Failed to build HTTP request: {e}")))?;

        let response = timeout(deadline, sender.send_request(req))
            .await
            .map_err(|_| transport_error("HTTP request timed out"))?
            .map_err(|e| transport_error(format!("HTTP request failed: {e}")))?;

        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap_or("").to_owned()))
            .collect();
        let collected = timeout(deadline, response.into_body().collect())
            .await
            .map_err(|_| transport_error("HTTP response body timed out"))?
            .map_err(|e| transport_error(format!("HTTP response body failed: {e}")))?;
        conn_task.abort();

        Ok(HttpResponse {
            status,
            headers,
            body: collected.to_bytes(),
        })
    }
}
