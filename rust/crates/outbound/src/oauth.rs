//! OAuth 2.0 client-credentials `TokenSource` **Monitor Object** (Pass F §1.7, §2, §3.4, I10-13).
//!
//! Caches a single active bearer token on the injected [`Monotonic`] clock, shared by Kafka broker
//! SASL/OAUTHBEARER and Schema Registry HTTP. Concurrent callers needing a refresh coalesce on one
//! in-flight HTTP request and wait on the monitor until it settles.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_effects::{Monotonic, Tick};
use rtdb_value::error::{Anomaly, Result};
use serde::Deserialize;
use tokio::sync::{Mutex, Notify};
use zeroize::Zeroizing;

use crate::{
    Destination, HttpAuth, HttpExchange, HttpMethod, HttpRequest, NonZeroTimeout, TransportSecurity,
};

/// Configuration for one OAuth 2.0 client-credentials [`TokenSource`].
#[derive(Clone)]
pub struct OAuthClientConfig {
    pub token_endpoint: Destination,
    pub security: TransportSecurity,
    pub client_id: String,
    pub client_secret: Zeroizing<String>,
    pub scope: Option<String>,
    pub timeout: NonZeroTimeout,
    /// Margin subtracted from `expires_in` before triggering a refresh.
    pub refresh_margin: Duration,
}

impl std::fmt::Debug for OAuthClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthClientConfig")
            .field("token_endpoint", &self.token_endpoint)
            .field("client_id", &self.client_id)
            .field("scope", &self.scope)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// Cached OAuth bearer token with expiry on the injected [`Monotonic`] clock.
#[derive(Clone)]
pub struct OAuthToken {
    access_token: Zeroizing<String>,
    expires_at: Tick,
}

impl OAuthToken {
    pub fn access_token(&self) -> &str {
        &self.access_token
    }

    pub const fn expires_at(&self) -> Tick {
        self.expires_at
    }
}

impl std::fmt::Debug for OAuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthToken")
            .field("access_token", &"[redacted]")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[derive(Default)]
struct MonitorState {
    cached: Option<OAuthToken>,
    refreshing: bool,
    last_error: Option<Anomaly>,
}

/// **Monitor Object**: caches an OAuth token on the injected [`Monotonic`] clock; concurrent
/// callers wait on one refresh without issuing duplicate token requests.
pub struct TokenSource {
    config: OAuthClientConfig,
    http: Arc<dyn HttpExchange>,
    clock: Arc<dyn Monotonic>,
    state: Mutex<MonitorState>,
    settled: Notify,
}

impl TokenSource {
    pub fn new(
        config: OAuthClientConfig,
        http: Arc<dyn HttpExchange>,
        clock: Arc<dyn Monotonic>,
    ) -> Result<Self> {
        config.security.require_tls_for_password(true)?;
        if config.client_id.is_empty() || config.client_secret.is_empty() {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_OAUTH, "OAuth client_id and client_secret must be non-empty"));
        }
        Ok(Self {
            config,
            http,
            clock,
            state: Mutex::new(MonitorState::default()),
            settled: Notify::new(),
        })
    }

    /// Returns a fresh cached token or coalesces concurrent callers onto a single refresh.
    pub async fn token(&self) -> Result<OAuthToken> {
        loop {
            let now = self.clock.now();
            let notified = {
                let mut guard = self.state.lock().await;
                if let Some(tok) = &guard.cached
                    && now.saturating_add(self.config.refresh_margin) < tok.expires_at
                {
                    return Ok(tok.clone());
                }
                if guard.refreshing {
                    let notified = self.settled.notified();
                    Some(notified)
                } else {
                    guard.refreshing = true;
                    guard.last_error = None;
                    None
                }
            };

            if let Some(notified) = notified {
                notified.await;
                let guard = self.state.lock().await;
                if let Some(tok) = &guard.cached
                    && self.clock.now().saturating_add(self.config.refresh_margin) < tok.expires_at
                {
                    return Ok(tok.clone());
                }
                if let Some(err) = &guard.last_error {
                    return Err(err.clone());
                }
                continue;
            }

            let fetched = self.fetch_token().await;
            let mut guard = self.state.lock().await;
            guard.refreshing = false;
            match fetched {
                Ok(tok) => {
                    guard.cached = Some(tok.clone());
                    guard.last_error = None;
                    self.settled.notify_waiters();
                    return Ok(tok);
                }
                Err(err) => {
                    guard.last_error = Some(err.clone());
                    self.settled.notify_waiters();
                    return Err(err);
                }
            }
        }
    }

    async fn fetch_token(&self) -> Result<OAuthToken> {
        let mut body = format!(
            "grant_type=client_credentials&client_id={}&client_secret={}",
            url_encode(&self.config.client_id),
            url_encode(&self.config.client_secret)
        );
        if let Some(scope) = &self.config.scope {
            body.push_str("&scope=");
            body.push_str(&url_encode(scope));
        }
        let issued_at = self.clock.now();
        let response = self
            .http
            .execute(HttpRequest {
                method: HttpMethod::Post,
                destination: self.config.token_endpoint.clone(),
                security: self.config.security.clone(),
                headers: vec![(
                    "content-type".into(),
                    "application/x-www-form-urlencoded".into(),
                )],
                body: Bytes::from(body),
                auth: HttpAuth::None,
                timeout: self.config.timeout,
                maximum_response_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
            })
            .await?;

        if response.status == 401 || response.status == 403 {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_OAUTH_UNAUTHORIZED, format!("OAuth token endpoint returned HTTP {}", response.status)));
        }
        if !(200..300).contains(&response.status) {
            return Err(Anomaly::from_code(crate::errors::OAUTH_ENDPOINT, format!("OAuth token endpoint returned HTTP {}", response.status)));
        }

        #[derive(Deserialize)]
        struct TokenReply {
            access_token: String,
            expires_in: Option<u64>,
        }
        let reply: TokenReply = serde_json::from_slice(&response.body).map_err(|e| {
            Anomaly::from_code(crate::errors::OUTBOUND_OAUTH, format!("Malformed OAuth token reply: {e}"))
        })?;
        if reply.access_token.is_empty() {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_OAUTH, "OAuth token reply contained empty access_token"));
        }
        let ttl_secs = reply.expires_in.filter(|&s| s > 0).ok_or_else(|| {
            Anomaly::from_code(crate::errors::OUTBOUND_OAUTH, "OAuth token reply must include a positive expires_in")
        })?;
        Ok(OAuthToken {
            access_token: Zeroizing::new(reply.access_token),
            expires_at: issued_at.saturating_add(Duration::from_secs(ttl_secs)),
        })
    }
}

fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EgressPolicy, HostRule, HttpClient, OutboundConnector};

    #[test]
    fn oauth_token_source_requires_verified_tls_and_non_empty_credentials() {
        let policy = Arc::new(EgressPolicy {
            allowed_hosts: vec![HostRule::Exact("auth.example.com".into())],
            allowed_ports: vec![443, 80],
            allow_loopback: false,
            allow_private: false,
            allow_plaintext: true,
        });
        let dest = policy.admit_url("http://auth.example.com/oauth/token").unwrap();
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(1),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        let network = Arc::new(rtdb_net::MemoryNetwork::new(Arc::clone(det.effects().monotonic())));
        let http = Arc::new(HttpClient::new(OutboundConnector::new(policy, network), rtdb_budget::memory::MemoryBudget::new(1 << 20)));
        let cfg = OAuthClientConfig {
            token_endpoint: dest,
            security: TransportSecurity::Plaintext,
            client_id: "id".into(),
            client_secret: Zeroizing::new("secret".into()),
            scope: None,
            timeout: NonZeroTimeout::from_secs(5).unwrap(),
            refresh_margin: Duration::from_secs(30),
        };
        assert_eq!(
            TokenSource::new(cfg, http, Arc::clone(det.effects().monotonic()))
                .err()
                .unwrap()
                .code.name,
            "rtdb/outbound-tls"
        );
    }
}
