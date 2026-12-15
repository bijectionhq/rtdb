use std::{net::IpAddr, sync::Arc};

use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, Request, Response, header};
use http_body_util::Full;
use hyper::body::Incoming;
use rtdb_auth::{Authenticator, Method as AuthMethod, Principal};
use rtdb_grpc::login::{self, Credentials};
use rtdb_session::{admission::check_attachment, node_runtime::Node};
use tokio_util::sync::CancellationToken;

use super::text;

/// Passive operator routes served only on a loopback-bound listener.
pub(super) struct AdminRoutes {
    node: Node,
    auth: Arc<Authenticator>,
}

impl AdminRoutes {
    pub(super) fn new(node: Node, auth: Arc<Authenticator>) -> Self {
        Self { node, auth }
    }

    pub(super) async fn respond(
        &self, request: Request<Incoming>, peer: IpAddr, cancellation: &CancellationToken,
    ) -> Response<Full<Bytes>> {
        let Some(principal) = cancellation.run_until_cancelled(self.authenticate(request.headers(), peer)).await.flatten() else {
            let mut response = text(401, "Authentication required");
            response.headers_mut().insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Basic realm=\"RTDB\""));
            return response;
        };
        if request.method() != Method::POST {
            return text(405, "Method not allowed");
        }
        self.finish_block(&principal, request.uri().query(), cancellation).await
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
