//! Read-only regional placement lookup over mutually authenticated TLS.

use std::{io, sync::Arc, time::Duration};

use rtdb_server::multi::activation::ActivationAuthority;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};
use tokio_rustls::{TlsAcceptor, rustls::ServerConfig};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const FRAME_BYTES: u64 = 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selector {
    name: String,
    deployment_id: Uuid,
}

#[derive(Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Reply {
    Serving {
        deployment_id: Uuid,
        cell_id: Uuid,
        incarnation_id: Uuid,
        activation_revision: u64,
        serving_epoch: u64,
    },
    Inactive,
    Unavailable,
    Refused,
}

pub async fn serve(
    listener: TcpListener,
    tls: ServerConfig,
    authority: Arc<ActivationAuthority>,
    cancellation: CancellationToken,
) -> Result<()> {
    tracing::info!(address = %listener.local_addr().map_err(network)?, "Serving resolver listening");
    let acceptor = TlsAcceptor::from(Arc::new(tls));
    let capacity = Arc::new(Semaphore::new(128));
    loop {
        let (socket, _) = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            accepted = listener.accept() => accepted.map_err(network)?,
        };
        let Ok(permit) = capacity.clone().try_acquire_owned() else { continue; };
        let (acceptor, authority, cancellation) = (acceptor.clone(), authority.clone(), cancellation.clone());
        tokio::spawn(async move {
            let _permit = permit;
            let request = tokio::time::timeout(REQUEST_TIMEOUT, exchange(socket, acceptor, &authority));
            let _ = cancellation.run_until_cancelled(request).await;
        });
    }
}

async fn exchange(socket: TcpStream, acceptor: TlsAcceptor, authority: &ActivationAuthority) -> io::Result<()> {
    let mut socket = acceptor.accept(socket).await?;
    let mut frame = String::new();
    BufReader::new((&mut socket).take(FRAME_BYTES)).read_line(&mut frame).await?;
    if !frame.ends_with('\n') { return Ok(()); }
    let reply = match serde_json::from_str::<Selector>(&frame) {
        Ok(selector) if !selector.deployment_id.is_nil() => resolve(authority, selector).await,
        _ => Reply::Refused,
    };
    let mut encoded = serde_json::to_vec(&reply).map_err(io::Error::other)?;
    encoded.push(b'\n');
    socket.write_all(&encoded).await?;
    socket.shutdown().await
}

async fn resolve(authority: &ActivationAuthority, selector: Selector) -> Reply {
    match authority.resolve_hosted_binding(&selector.name, selector.deployment_id).await {
        Ok(Some(binding)) => Reply::Serving {
            deployment_id: selector.deployment_id,
            cell_id: binding.cell,
            incarnation_id: binding.binding.incarnation,
            activation_revision: binding.binding.revision,
            serving_epoch: binding.serving_epoch,
        },
        Ok(None) => Reply::Inactive,
        Err(error) if matches!(error.category, AnomalyCategory::Incorrect) => Reply::Refused,
        Err(error) => {
            tracing::debug!(code = %error.code, "The serving binding could not be verified");
            Reply::Unavailable
        }
    }
}

fn network(error: io::Error) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/serving-resolver", error.to_string())
}
