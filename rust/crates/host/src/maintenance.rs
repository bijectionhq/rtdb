//! The node checks database authority independently of Control's operator check.
use std::sync::Arc;
use http::HeaderMap;
use rtdb_auth::{Authenticator, Method as AuthMethod, Principal};
use rtdb_grpc::login::{self, Credentials};
use rtdb_session::admission::check_attachment;
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

async fn authenticate(auth: &Authenticator, headers: &HeaderMap, peer: Option<&str>) -> Option<Arc<Principal>> {
    if login::capability_chain(headers).ok()?.is_some() {
        return None;
    }
    let credentials = Credentials::parse(headers).ok()?;
    let outcome = match &credentials {
        Credentials::Basic { user, secret, .. } if auth.method_for(Some(user), peer) == Some(AuthMethod::Password) => {
            rtdb_auth::MethodOutcome::Proved(auth.prove_password(user, secret).await.ok()?)
        }
        Credentials::Client { id, secret, .. } => auth.resolve_client_credentials(id, secret, peer).await.ok()?,
        _ => return None,
    };
    auth.admit_configured(outcome).ok()
}

pub(crate) struct Maintenance {
    pub seats: Arc<rtdb_cell::lifecycle::seats::Seats>,
    pub server: crate::runtime::ServerHandle,
    pub commands: tokio::sync::mpsc::UnboundedSender<crate::driver::Command>,
}

#[async_trait::async_trait]
impl rtdb_adapter_server::admin::maintenance::NodeMaintenance for Maintenance {
    fn request_drain(&self) -> Result<()> {
        self.commands.send(crate::driver::Command::Shutdown)
            .map_err(|_| Anomaly::from_code(crate::errors::NOT_SERVING, "The node has stopped"))
    }

    async fn flush(&self, name: &str, peer: Option<&str>, headers: HeaderMap) -> Result<bool> {
        let denied = || Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "Block flush denied");
        let principal = authenticate(self.server.authenticator(), &headers, peer).await.ok_or_else(denied)?;
        let node = self.server.node();
        principal.revalidate(node.now()).await?;
        principal.authorize_control(name).map_err(|_| denied())?;
        let id = crate::handle::bound(self.seats.registers(), self.seats.pool(), name).await?.ok_or_else(denied)?;
        let catalog = rtdb_cell::databases::catalog_name(id);
        let database = node.catalog().database(&catalog).map_err(|_| denied())?;
        principal.revalidate(node.now()).await?;
        principal.authorize_control(name).map_err(|_| denied())?;
        check_attachment(&principal, &database, node, &CancellationToken::new()).map_err(|_| denied())?;
        database.serving().placed().health().finish_block().await
    }
}
