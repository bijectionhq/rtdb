use std::{net::IpAddr, sync::Arc};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response, header};
use http_body_util::Full;
use hyper::body::Incoming;
use rtdb_auth::{Authenticator, Method as AuthMethod, Principal, Right};
use rtdb_grpc::login::{self, Credentials};
use rtdb_observe::{CatalogMetric, CatalogMetrics};
use rtdb_session::{admission::{ServiceAdmission, check_attachment}, node_runtime::Node};
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::text;

/// Passive operator routes served only on a loopback-bound listener.
pub(super) struct AdminRoutes {
    node: Node,
    metrics: Arc<dyn CatalogMetrics>,
    auth: Arc<Authenticator>,
}

enum Operation {
    Scrape,
    FinishBlock,
}

impl AdminRoutes {
    pub(super) fn new(node: Node, metrics: Arc<dyn CatalogMetrics>, auth: Arc<Authenticator>) -> Self {
        Self { node, metrics, auth }
    }

    pub(super) async fn respond(
        &self, request: Request<Incoming>, peer: IpAddr, cancellation: &CancellationToken,
    ) -> Response<Full<Bytes>> {
        let Some(principal) = cancellation.run_until_cancelled(self.authenticate(request.headers(), peer)).await.flatten() else {
            let mut response = text(401, "Authentication required");
            response.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Basic realm=\"RTDB\""));
            return response;
        };
        let (operation, method) = match request.uri().path() {
            "/metrics" => (Operation::Scrape, Method::GET),
            "/system/finish-block" => (Operation::FinishBlock, Method::POST),
            _ => return text(404, "Not found"),
        };
        if *request.method() != method {
            return text(405, "Method not allowed");
        }
        match operation {
            Operation::Scrape => match self.scrape(&principal, cancellation).await {
                Ok(bytes) => {
                    let mut response = Response::new(Full::new(bytes));
                    response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain; version=0.0.4"));
                    response.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                    response
                }
                Err(error) => {
                    tracing::warn!(%error, "Metrics scrape failed");
                    text(500, "Metrics scrape failed")
                }
            },
            Operation::FinishBlock => self.finish_block(&principal, request.uri().query(), cancellation).await,
        }
    }

    async fn authenticate(&self, headers: &HeaderMap, peer: IpAddr) -> Option<Arc<Principal>> {
        if login::capability_chain(headers).ok()?.is_some() {
            return None;
        }
        let credentials = Credentials::parse(headers).ok()?;
        let peer = peer.to_string();
        let outcome = match &credentials {
            Credentials::Basic { user, secret, .. } if self.auth.method_for(Some(user), Some(&peer)) == Some(AuthMethod::Password) => {
                rtdb_auth::MethodOutcome::Proved(self.auth.prove_password(user, secret).await.ok()?)
            }
            Credentials::Client { id, secret, .. } => self.auth.resolve_client_credentials(id, secret, Some(&peer)).await.ok()?,
            _ => return None,
        };
        self.auth.admit_configured(outcome).ok()
    }

    async fn scrape(&self, principal: &Principal, cancellation: &CancellationToken) -> Result<Bytes> {
        let attachments = self.node.catalog().open_database_map();
        let rows = self.metrics.sample().await?;
        principal.revalidate(self.node.now()).await?;
        // A catalog replacement during sampling can change which birth a series name denotes.
        let catalog_is_current = Arc::ptr_eq(&attachments, &self.node.catalog().open_database_map());
        let admission = ServiceAdmission::new(self.node.clone());
        let may_read_node_metrics = principal.authorize_control(self.node.system_database()).is_ok();
        let _visible_memory = self.node.memory().reserve(rows.rows().len().saturating_mul(size_of::<&CatalogMetric>()))?;
        let visible: Vec<_> = rows.rows().iter().filter(|row| {
            let Some(name) = row.database_tag() else {
                return may_read_node_metrics;
            };
            catalog_is_current
                && attachments.get(name).is_some_and(|sampled| admission
                    .resolve_and_check(principal, name, Right::Read, cancellation)
                    .is_ok_and(|database| Arc::ptr_eq(sampled, &database)))
        }).collect();
        crate::prometheus::render(visible.iter().copied(), self.node.memory())
    }

    async fn finish_block(
        &self, principal: &Principal, query: Option<&str>, cancellation: &CancellationToken,
    ) -> Response<Full<Bytes>> {
        let Some(name) = query.and_then(raw_database) else {
            return text(400, "A single db parameter is required");
        };
        if principal.authorize_control(name).is_err() {
            return text(404, "Database not found");
        }
        let Ok(database) = self.node.catalog().database(name) else {
            return text(404, "Database not found");
        };
        if check_attachment(principal, &database, &self.node, cancellation).is_err() {
            return text(404, "Database not found");
        }
        match database.serving().placed().health().finish_block().await {
            Ok(true) => text(200, "Block flushed in 1 of 1 database(s)."),
            Ok(false) => text(200, "Block flushed in 0 of 1 database(s)."),
            Err(error) => {
                tracing::warn!(%error, "Finish block failed");
                text(500, "Finish block failed")
            }
        }
    }
}

fn raw_database(query: &str) -> Option<&str> {
    let mut names = query.split('&').filter_map(|entry| {
        let (key, value) = entry.split_once('=').unwrap_or((entry, ""));
        (key == "db").then_some(value)
    });
    let name = names.next()?;
    (!name.is_empty() && names.next().is_none()).then_some(name)
}
