//! Passive PostgreSQL wire client speaking the simple query protocol to the RTDB binary under test.
//!
//! The acceptance suite drives RTDB black-box, so it carries its own client: every observation keeps the column type
//! OIDs the server described, which the SLT comparator needs to render values the way the RTDB-owned expectations
//! state them.

use std::{fmt, sync::Arc, time::Duration};

use rtdb_net::NetStream;
use rustls::{ClientConfig, RootCertStore, pki_types::{CertificateDer, ServerName}};

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::clients::ServiceEndpoints;

/// PostgreSQL protocol version 3.0.
const PROTOCOL_VERSION: i32 = 196_608;

/// The largest backend message the client accepts.
const MAX_MESSAGE_BYTES: usize = 256 << 20;

/// PostgreSQL type OID of `boolean`.
pub const BOOL_OID: u32 = 16;

/// One result column the server described: its name and type OID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
}

/// One result set of a simple query: its columns and its rows in text format, `None` for SQL `NULL`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResultSet {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Option<String>>>,
}

/// Why a simple query produced no observation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryError {
    /// The server answered with an `ErrorResponse`; the session remains usable.
    Server { sqlstate: String, message: String },
    /// The connection failed or the server broke the protocol; the session is unusable.
    Connection(String),
}

impl fmt::Display for QueryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Server { sqlstate, message } => write!(f, "{sqlstate}: {message}"),
            Self::Connection(reason) => write!(f, "connection failed: {reason}"),
        }
    }
}

impl std::error::Error for QueryError {}

/// Passive: one pgwire session and its authenticated transport.
pub struct PgSession {
    stream: BufReader<NetStream>,
}

impl PgSession {
    /// Connects to `endpoints`' pgwire listener and completes startup as `endpoints.username` on
    /// `endpoints.database`.
    pub async fn connect(endpoints: &ServiceEndpoints) -> Result<Self, QueryError> {
        let address = (endpoints.pgwire.host.as_str(), endpoints.pgwire.port);
        let stream = TcpStream::connect(address)
            .await
            .map_err(|error| connection(format!("connect {}:{}: {error}", endpoints.pgwire.host, endpoints.pgwire.port)))?;
        stream.set_nodelay(true).map_err(|error| connection(error.to_string()))?;
        let peer = stream.peer_addr().map_err(|error| connection(error.to_string()))?;
        let stream = NetStream::plain(stream, peer.into(), rtdb_effects::system::monotonic());
        let (stream, password) = if let Some(tls) = &endpoints.pgwire_tls {
            let mut roots = RootCertStore::empty();
            roots.add(CertificateDer::from(tls.certificate.clone())).map_err(|error| connection(error.to_string()))?;
            let mut config = ClientConfig::builder_with_provider(Arc::new(rustls::crypto::aws_lc_rs::default_provider()))
                .with_safe_default_protocol_versions().map_err(|error| connection(error.to_string()))?
                .with_root_certificates(roots).with_no_client_auth();
            let name = if let Some(name) = &tls.server_name {
                config.alpn_protocols = vec![b"postgresql".to_vec()];
                ServerName::try_from(name.clone()).map_err(|error| connection(error.to_string()))?
            } else {
                ServerName::from(peer.ip())
            };
            let stream = stream.secure_client(name, Arc::new(config), Duration::from_secs(5)).await
                .map_err(|error| connection(error.to_string()))?;
            (stream, Some(tls.password.as_str()))
        } else {
            (stream, None)
        };
        let mut session = Self { stream: BufReader::new(stream) };
        session.startup(&endpoints.username, &endpoints.database, password).await?;
        Ok(session)
    }

    async fn startup(&mut self, user: &str, database: &str, mut password: Option<&str>) -> Result<(), QueryError> {
        let mut body = PROTOCOL_VERSION.to_be_bytes().to_vec();
        for (key, value) in [("user", user), ("database", database), ("client_encoding", "UTF8")] {
            push_cstring(&mut body, key);
            push_cstring(&mut body, value);
        }
        body.push(0);
        let mut message = frame_length(body.len())?.to_vec();
        message.extend_from_slice(&body);
        self.write(&message).await?;

        loop {
            let (tag, payload) = self.read_message().await?;
            match tag {
                b'R' => match Payload::new(&payload).i32()? {
                    0 => {}
                    3 => {
                        let password = password.take()
                            .ok_or_else(|| connection("the server requested a password without a TLS fixture credential".to_owned()))?;
                        let mut message = vec![b'p'];
                        message.extend_from_slice(&frame_length(password.len() + 1)?);
                        push_cstring(&mut message, password);
                        self.write(&message).await?;
                    }
                    method => return Err(connection(format!("the server requested authentication method {method}"))),
                },
                b'E' => return Err(connection(format!("startup refused: {}", server_error(&payload)?))),
                b'Z' => return Ok(()),
                b'S' | b'K' | b'N' => {}
                other => return Err(unexpected(other, "startup")),
            }
        }
    }

    /// Runs `sql` as one simple query and returns every result set it produced, or the server's error.
    pub async fn simple_query(&mut self, sql: &str) -> Result<Vec<ResultSet>, QueryError> {
        let mut body = Vec::with_capacity(sql.len() + 1);
        push_cstring(&mut body, sql);
        let mut message = vec![b'Q'];
        message.extend_from_slice(&frame_length(body.len())?);
        message.extend_from_slice(&body);
        self.write(&message).await?;

        let mut results = Vec::new();
        let mut current: Option<ResultSet> = None;
        let mut failure = None;
        loop {
            let (tag, payload) = self.read_message().await?;
            match tag {
                b'T' => current = Some(ResultSet { columns: row_description(&payload)?, rows: Vec::new() }),
                b'D' => {
                    let set = current.get_or_insert_with(ResultSet::default);
                    set.rows.push(data_row(&payload)?);
                }
                b'C' | b'I' => results.push(current.take().unwrap_or_default()),
                b'E' => {
                    current = None;
                    failure = Some(server_error(&payload)?);
                }
                b'Z' => break,
                b'N' | b'S' | b'A' => {}
                other => return Err(unexpected(other, "a simple query")),
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(results),
        }
    }

    /// Sends `Terminate` and closes the connection.
    pub async fn close(mut self) {
        let _ = self.write(&[b'X', 0, 0, 0, 4]).await;
        let _ = self.stream.get_mut().shutdown().await;
    }

    async fn write(&mut self, bytes: &[u8]) -> Result<(), QueryError> {
        let stream = self.stream.get_mut();
        stream.write_all(bytes).await.map_err(|error| connection(error.to_string()))?;
        stream.flush().await.map_err(|error| connection(error.to_string()))
    }

    async fn read_message(&mut self) -> Result<(u8, Vec<u8>), QueryError> {
        let tag = self.stream.read_u8().await.map_err(|error| connection(error.to_string()))?;
        let length = self.stream.read_i32().await.map_err(|error| connection(error.to_string()))?;
        let length = usize::try_from(length)
            .ok()
            .and_then(|length| length.checked_sub(4))
            .filter(|length| *length <= MAX_MESSAGE_BYTES)
            .ok_or_else(|| connection(format!("invalid message length {length} for message '{}'", tag as char)))?;
        let mut payload = vec![0; length];
        self.stream.read_exact(&mut payload).await.map_err(|error| connection(error.to_string()))?;
        Ok((tag, payload))
    }
}

fn row_description(payload: &[u8]) -> Result<Vec<Column>, QueryError> {
    let mut reader = Payload::new(payload);
    let count = reader.i16()?;
    let mut columns = Vec::with_capacity(usize::try_from(count).unwrap_or_default());
    for _ in 0..count {
        let name = reader.cstring()?;
        let _table = reader.i32()?;
        let _attribute = reader.i16()?;
        let type_oid = reader.u32()?;
        let _size = reader.i16()?;
        let _modifier = reader.i32()?;
        let _format = reader.i16()?;
        columns.push(Column { name, type_oid });
    }
    Ok(columns)
}

fn data_row(payload: &[u8]) -> Result<Vec<Option<String>>, QueryError> {
    let mut reader = Payload::new(payload);
    let count = reader.i16()?;
    let mut values = Vec::with_capacity(usize::try_from(count).unwrap_or_default());
    for _ in 0..count {
        let length = reader.i32()?;
        values.push(match usize::try_from(length) {
            Ok(length) => Some(String::from_utf8_lossy(reader.bytes(length)?).into_owned()),
            Err(_) => None,
        });
    }
    Ok(values)
}

fn server_error(payload: &[u8]) -> Result<QueryError, QueryError> {
    let mut reader = Payload::new(payload);
    let mut sqlstate = String::new();
    let mut message = String::new();
    loop {
        let field = reader.u8()?;
        if field == 0 {
            break;
        }
        let value = reader.cstring()?;
        match field {
            b'C' => sqlstate = value,
            b'M' => message = value,
            _ => {}
        }
    }
    Ok(QueryError::Server { sqlstate, message })
}

/// A cursor over one backend message's payload.
struct Payload<'a> {
    bytes: &'a [u8],
}

impl<'a> Payload<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    fn bytes(&mut self, length: usize) -> Result<&'a [u8], QueryError> {
        if self.bytes.len() < length {
            return Err(connection("truncated backend message".to_owned()));
        }
        let (head, tail) = self.bytes.split_at(length);
        self.bytes = tail;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8, QueryError> {
        Ok(self.bytes(1)?[0])
    }

    fn i16(&mut self) -> Result<i16, QueryError> {
        Ok(i16::from_be_bytes(self.bytes(2)?.try_into().expect("two bytes")))
    }

    fn i32(&mut self) -> Result<i32, QueryError> {
        Ok(i32::from_be_bytes(self.bytes(4)?.try_into().expect("four bytes")))
    }

    fn u32(&mut self) -> Result<u32, QueryError> {
        Ok(u32::from_be_bytes(self.bytes(4)?.try_into().expect("four bytes")))
    }

    fn cstring(&mut self) -> Result<String, QueryError> {
        let end = self
            .bytes
            .iter()
            .position(|byte| *byte == 0)
            .ok_or_else(|| connection("unterminated string in backend message".to_owned()))?;
        let value = String::from_utf8_lossy(&self.bytes[..end]).into_owned();
        self.bytes = &self.bytes[end + 1..];
        Ok(value)
    }
}

fn push_cstring(buffer: &mut Vec<u8>, value: &str) {
    buffer.extend_from_slice(value.as_bytes());
    buffer.push(0);
}

fn frame_length(body: usize) -> Result<[u8; 4], QueryError> {
    i32::try_from(body + 4)
        .map(i32::to_be_bytes)
        .map_err(|_| connection(format!("a {body}-byte message exceeds the protocol's frame")))
}

fn connection(reason: String) -> QueryError {
    QueryError::Connection(reason)
}

fn unexpected(tag: u8, during: &str) -> QueryError {
    connection(format!("unexpected backend message '{}' during {during}", tag as char))
}
