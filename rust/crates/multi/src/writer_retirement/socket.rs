use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use bytes::Bytes;
use http::{Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use tokio::{
    net::{UnixListener, UnixStream},
    task::JoinSet,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use super::authority::Authority;

const PREFIX: &str = "/v1/writer-owner/";
const MAX_BODY: usize = 1 << 20;
const MAX_CONNECTIONS: usize = 16;
const INPUT_TIMEOUT: Duration = Duration::from_secs(10);

pub(super) async fn serve(
    path: &Path,
    authority: Arc<Authority>,
    cancellation: CancellationToken,
) -> Result<()> {
    let socket = PrivateSocket::bind(path)?;
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = connections.join_next(), if !connections.is_empty() => (),
            entry = socket.listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (stream, _) = entry.map_err(io)?;
                if !stream.peer_cred().is_ok_and(|peer| peer.uid() == socket.uid) {
                    continue;
                }
                let authority = Arc::clone(&authority);
                connections.spawn(async move {
                    let connection = http1::Builder::new()
                        .keep_alive(false)
                        .timer(TokioTimer::new())
                        .header_read_timeout(INPUT_TIMEOUT)
                        .serve_connection(TokioIo::new(stream), service_fn(move |request| {
                            let authority = Arc::clone(&authority);
                            async move {
                                let response = request_response(request, &authority).await;
                                Ok::<_, std::convert::Infallible>(response)
                            }
                        }));
                    let _ = connection.await;
                });
            }
        }
    }
}

async fn request_response(
    request: Request<Incoming>,
    authority: &Authority,
) -> Response<Full<Bytes>> {
    if request.method() != Method::POST {
        return reply(StatusCode::METHOD_NOT_ALLOWED, Bytes::new());
    }
    if request
        .headers()
        .get(header::CONTENT_TYPE)
        .is_none_or(|value| value != "application/json")
    {
        return reply(StatusCode::UNSUPPORTED_MEDIA_TYPE, Bytes::new());
    }
    let (parts, body) = request.into_parts();
    let Some(method) = parts
        .uri
        .path()
        .strip_prefix(PREFIX)
        .filter(|_| parts.uri.query().is_none())
    else {
        return reply(StatusCode::NOT_FOUND, Bytes::new());
    };
    let body = match timeout(INPUT_TIMEOUT, Limited::new(body, MAX_BODY).collect()).await {
        Ok(Ok(body)) => body,
        Ok(Err(_)) => return reply(StatusCode::PAYLOAD_TOO_LARGE, Bytes::new()),
        Err(_) => return reply(StatusCode::REQUEST_TIMEOUT, Bytes::new()),
    };
    match authority.dispatch(method, &body.to_bytes()).await {
        Ok(value) => match serde_json::to_vec(&value) {
            Ok(encoded) if encoded.len() <= MAX_BODY => reply(StatusCode::OK, Bytes::from(encoded)),
            _ => reply(StatusCode::INTERNAL_SERVER_ERROR, Bytes::new()),
        },
        Err(error) => {
            tracing::debug!(method, error = %error.code, "writer authority refused");
            let status = match error.category {
                AnomalyCategory::Incorrect => StatusCode::BAD_REQUEST,
                AnomalyCategory::Conflict => StatusCode::CONFLICT,
                AnomalyCategory::Forbidden => StatusCode::FORBIDDEN,
                AnomalyCategory::NotFound => StatusCode::NOT_FOUND,
                AnomalyCategory::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            reply(status, Bytes::new())
        }
    }
}

fn reply(status: StatusCode, body: Bytes) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    response
}

struct PrivateSocket {
    listener: UnixListener,
    path: PathBuf,
    uid: u32,
    _lock: File,
}

impl PrivateSocket {
    fn bind(path: &Path) -> Result<Self> {
        let parent = path
            .parent()
            .filter(|_| path.is_absolute())
            .ok_or_else(configuration)?;
        let (local, _peer) = UnixStream::pair().map_err(io)?;
        let uid = local.peer_cred().map_err(io)?.uid();
        let directory = fs::symlink_metadata(parent).map_err(io)?;
        if !directory.is_dir() || directory.uid() != uid || directory.mode() & 0o077 != 0 {
            return Err(configuration());
        }
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&lock_path)
            .map_err(io)?;
        let metadata = fs::symlink_metadata(&lock_path).map_err(io)?;
        if !metadata.is_file() || metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
            return Err(configuration());
        }
        lock.try_lock().map_err(|error| {
            Anomaly::new(
                AnomalyCategory::Unavailable,
                "rtdb.multi/writer-owner-lock",
                error.to_string(),
            )
        })?;
        match fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.file_type().is_socket()
                    && metadata.uid() == uid
                    && metadata.mode() & 0o077 == 0 =>
            {
                fs::remove_file(path).map_err(io)?;
            }
            Ok(_) => return Err(configuration()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(io(error)),
        }
        let socket = Self {
            listener: UnixListener::bind(path).map_err(io)?,
            path: path.to_owned(),
            uid,
            _lock: lock,
        };
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).map_err(io)?;
        Ok(socket)
    }
}

impl Drop for PrivateSocket {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn io(error: std::io::Error) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.multi/writer-owner-socket",
        error.to_string(),
    )
}

fn configuration() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.multi/writer-owner-socket",
        "Writer authority requires an absolute Unix socket in its owner's private directory",
    )
}
