//! Async PostgreSQL v3.0 wire protocol client over `rtdb-outbound` (verified rustls TLS or
//! explicit plaintext — NO `SslMode::Prefer`, NO `webpki_roots`, every socket admitted through
//! `EgressPolicy` with `NonZeroTimeout`).

use bytes::{Buf, BufMut, BytesMut};
use fallible_iterator::FallibleIterator;
use postgres_protocol::message::{backend, frontend};
use rtdb_outbound::{NonZeroTimeout, OutboundConnector, OutboundStream, TransportSecurity};
use rtdb_source::{PgCredential, PgErrorInput};
use rtdb_source_state::RtdbCheck;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};

/// Parsed PostgreSQL wire error carrying the exact 5-byte SQLSTATE (or transport/check) for
/// `pg_outage` and `classify_pg`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgWireError {
    pub input: PgErrorInput,
    pub detail: String,
}

impl PgWireError {
    pub fn transport(detail: impl Into<String>) -> Self {
        Self {
            input: PgErrorInput::Transport,
            detail: detail.into(),
        }
    }

    pub fn sqlstate(code: &str, detail: impl Into<String>) -> Self {
        let input = PgErrorInput::sqlstate(code).unwrap_or(PgErrorInput::Check(RtdbCheck::InvalidWireFrame));
        Self {
            input,
            detail: detail.into(),
        }
    }

    pub fn check(check: RtdbCheck, detail: impl Into<String>) -> Self {
        Self {
            input: PgErrorInput::Check(check),
            detail: detail.into(),
        }
    }
}

/// One simple-query result row of optional UTF-8/byte cells.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimpleRow {
    pub cells: Vec<Option<Vec<u8>>>,
}

/// Async PostgreSQL v3.0 connection over `rtdb-outbound`.
pub struct PgConnection {
    stream: OutboundStream,
    buf: BytesMut,
    io_timeout: NonZeroTimeout,
}

impl PgConnection {
    /// Connects to PostgreSQL enforcing `EgressPolicy`, `TransportSecurity` (no `Prefer`!),
    /// `NonZeroTimeout`, and SCRAM-SHA-256 / TLS-protected cleartext authentication.
    pub async fn connect(
        credential: &PgCredential,
        connector: &OutboundConnector,
        replication: bool,
    ) -> Result<Self, PgWireError> {
        let plaintext = !credential.transport.is_verified_tls();
        let destination = connector
            .policy()
            .admit_tcp(&credential.host, credential.port, plaintext)
            .map_err(|e| PgWireError::check(RtdbCheck::EgressDenied, e.to_string()))?;

        let tcp = connector
            .connect_tcp(&destination, credential.connect_timeout)
            .await
            .map_err(|e| PgWireError::transport(e.to_string()))?;

        let stream = match &credential.transport {
            TransportSecurity::Plaintext => OutboundStream::Plain(tcp),
            TransportSecurity::VerifiedTls { .. } => {
                // PostgreSQL SSLRequest: length 8, code 80877103.
                let mut tcp = tcp;
                let mut ssl_req = BytesMut::with_capacity(8);
                frontend::ssl_request(&mut ssl_req);
                timeout(credential.connect_timeout.as_duration(), tcp.write_all(&ssl_req))
                    .await
                    .map_err(|_| PgWireError::transport("Timed out writing Postgres SSLRequest"))?
                    .map_err(|e| PgWireError::transport(format!("Failed writing Postgres SSLRequest: {e}")))?;
                let mut reply = [0u8; 1];
                timeout(credential.connect_timeout.as_duration(), tcp.read_exact(&mut reply))
                    .await
                    .map_err(|_| PgWireError::transport("Timed out waiting for Postgres SSL reply"))?
                    .map_err(|e| PgWireError::transport(format!("Failed reading Postgres SSL reply: {e}")))?;
                if reply[0] != b'S' {
                    // Never downgrade to plaintext (no Prefer)!
                    return Err(PgWireError::check(
                        RtdbCheck::TlsRequiredForPassword,
                        "PostgreSQL server refused TLS negotiation",
                    ));
                }
                connector
                    .upgrade_tls(tcp, &destination, &credential.transport, credential.connect_timeout)
                    .await
                    .map_err(|e| PgWireError::transport(e.to_string()))?
            }
        };

        let mut conn = Self {
            stream,
            buf: BytesMut::with_capacity(8192),
            io_timeout: credential.statement_timeout,
        };
        conn.startup(credential, replication).await?;
        Ok(conn)
    }

    async fn startup(&mut self, credential: &PgCredential, replication: bool) -> Result<(), PgWireError> {
        let mut params: Vec<(&str, &str)> = vec![
            ("user", &credential.user),
            ("database", &credential.database),
            ("client_encoding", "UTF8"),
            ("DateStyle", "ISO, MDY"),
            ("IntervalStyle", "iso_8601"),
            ("TimeZone", "UTC"),
        ];
        if replication {
            params.push(("replication", "database"));
        }
        let mut msg = BytesMut::new();
        frontend::startup_message(params, &mut msg)
            .map_err(|e| PgWireError::check(RtdbCheck::InvalidSettings, e.to_string()))?;
        self.write_all(&msg).await?;

        let mut scram_client: Option<postgres_protocol::authentication::sasl::ScramSha256> = None;
        loop {
            match self.read_message().await? {
                backend::Message::AuthenticationOk => {}
                backend::Message::AuthenticationCleartextPassword => {
                    if !credential.transport.is_verified_tls() {
                        return Err(PgWireError::check(
                            RtdbCheck::TlsRequiredForPassword,
                            "Cleartext password authentication requires VerifiedTls",
                        ));
                    }
                    let pw = credential.password.as_ref().ok_or_else(|| {
                        PgWireError::sqlstate("28P01", "Server requested password but none configured")
                    })?;
                    let mut out = BytesMut::new();
                    frontend::password_message(pw.as_bytes(), &mut out)
                        .map_err(|e| PgWireError::check(RtdbCheck::InvalidCredential, e.to_string()))?;
                    self.write_all(&out).await?;
                }
                backend::Message::AuthenticationSasl(body) => {
                    let mut mechanisms = body.mechanisms();
                    let mut supports_scram = false;
                    while let Ok(Some(mech)) = mechanisms.next() {
                        if mech == "SCRAM-SHA-256" {
                            supports_scram = true;
                        }
                    }
                    if !supports_scram {
                        return Err(PgWireError::sqlstate(
                            "28000",
                            "PostgreSQL server does not advertise SCRAM-SHA-256",
                        ));
                    }
                    let pw = credential.password.as_ref().ok_or_else(|| {
                        PgWireError::sqlstate("28P01", "Server requested SCRAM password but none configured")
                    })?;
                    let scram = postgres_protocol::authentication::sasl::ScramSha256::new(
                        pw.as_bytes(),
                        postgres_protocol::authentication::sasl::ChannelBinding::unsupported(),
                    );
                    let mut out = BytesMut::new();
                    frontend::sasl_initial_response("SCRAM-SHA-256", scram.message(), &mut out)
                        .map_err(|e| PgWireError::check(RtdbCheck::InvalidWireFrame, e.to_string()))?;
                    scram_client = Some(scram);
                    self.write_all(&out).await?;
                }
                backend::Message::AuthenticationSaslContinue(body) => {
                    let scram = scram_client.as_mut().ok_or_else(|| {
                        PgWireError::check(RtdbCheck::InvalidWireFrame, "Unexpected SASL continue")
                    })?;
                    scram.update(body.data()).map_err(|e| {
                        PgWireError::sqlstate("28P01", format!("SCRAM-SHA-256 challenge failed: {e}"))
                    })?;
                    let mut out = BytesMut::new();
                    frontend::sasl_response(scram.message(), &mut out)
                        .map_err(|e| PgWireError::check(RtdbCheck::InvalidWireFrame, e.to_string()))?;
                    self.write_all(&out).await?;
                }
                backend::Message::AuthenticationSaslFinal(body) => {
                    let scram = scram_client.as_mut().ok_or_else(|| {
                        PgWireError::check(RtdbCheck::InvalidWireFrame, "Unexpected SASL final")
                    })?;
                    scram.finish(body.data()).map_err(|e| {
                        PgWireError::sqlstate("28P01", format!("SCRAM-SHA-256 verification failed: {e}"))
                    })?;
                }
                backend::Message::ReadyForQuery(_) => return Ok(()),
                backend::Message::ErrorResponse(err) => return Err(extract_error_response(err)),
                backend::Message::ParameterStatus(_)
                | backend::Message::BackendKeyData(_)
                | backend::Message::NoticeResponse(_) => {}
                _ => {
                    return Err(PgWireError::check(
                        RtdbCheck::InvalidWireFrame,
                        "Unexpected backend message during PostgreSQL startup",
                    ));
                }
            }
        }
    }

    /// Executes a simple query and collects all result rows until `ReadyForQuery`.
    pub async fn simple_query(&mut self, sql: &str) -> Result<Vec<SimpleRow>, PgWireError> {
        let mut msg = BytesMut::new();
        frontend::query(sql, &mut msg)
            .map_err(|e| PgWireError::check(RtdbCheck::InvalidWireFrame, e.to_string()))?;
        self.write_all(&msg).await?;
        let mut rows = Vec::new();
        let mut first_error: Option<PgWireError> = None;
        loop {
            match self.read_message().await? {
                backend::Message::DataRow(body) => {
                    let mut cells = Vec::new();
                    let mut ranges = body.ranges();
                    let raw = body.buffer();
                    while let Ok(Some(range)) = ranges.next() {
                        cells.push(range.map(|r| raw[r].to_vec()));
                    }
                    rows.push(SimpleRow { cells });
                }
                backend::Message::ErrorResponse(err) => {
                    if first_error.is_none() {
                        first_error = Some(extract_error_response(err));
                    }
                }
                backend::Message::ReadyForQuery(_) => {
                    return match first_error {
                        Some(err) => Err(err),
                        None => Ok(rows),
                    };
                }
                backend::Message::RowDescription(_)
                | backend::Message::CommandComplete(_)
                | backend::Message::EmptyQueryResponse
                | backend::Message::NoticeResponse(_) => {}
                _ => {}
            }
        }
    }

    /// Initiates `CopyBoth` streaming (e.g. `START_REPLICATION SLOT ...`).
    pub async fn start_copy_both(&mut self, command: &str) -> Result<(), PgWireError> {
        const COPY_BOTH_RESPONSE_TAG: u8 = b'W';
        let mut msg = BytesMut::new();
        frontend::query(command, &mut msg)
            .map_err(|e| PgWireError::check(RtdbCheck::InvalidWireFrame, e.to_string()))?;
        self.write_all(&msg).await?;
        loop {
            while self.buf.len() < 5 {
                self.read_more().await?;
            }
            if self.buf[0] == COPY_BOTH_RESPONSE_TAG {
                let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]) as usize;
                if len < 4 {
                    return Err(PgWireError::check(
                        RtdbCheck::InvalidWireFrame,
                        "CopyBothResponse frame length below 4",
                    ));
                }
                let total = 1 + len;
                while self.buf.len() < total {
                    self.read_more().await?;
                }
                self.buf.advance(total);
                return Ok(());
            }
            match self.read_message().await? {
                backend::Message::ErrorResponse(err) => return Err(extract_error_response(err)),
                backend::Message::NoticeResponse(_) => {}
                _ => {
                    return Err(PgWireError::check(
                        RtdbCheck::InvalidWireFrame,
                        "Expected CopyBothResponse from START_REPLICATION",
                    ));
                }
            }
        }
    }

    /// Reads the next raw `CopyData` payload from an active `CopyBoth` replication stream.
    pub async fn next_copy_data(&mut self) -> Result<Option<Vec<u8>>, PgWireError> {
        loop {
            match self.read_message().await? {
                backend::Message::CopyData(body) => return Ok(Some(body.into_bytes().to_vec())),
                backend::Message::CopyDone => return Ok(None),
                backend::Message::ErrorResponse(err) => return Err(extract_error_response(err)),
                backend::Message::NoticeResponse(_) => {}
                _ => {}
            }
        }
    }

    /// Sends a PostgreSQL `StandbyStatusUpdate` (`'r'`) confirming exact `lsn` (no `± 1`).
    pub async fn send_standby_status_update(
        &mut self,
        lsn: u64,
        pg_epoch_micros: i64,
        reply_requested: bool,
    ) -> Result<(), PgWireError> {
        let mut payload = BytesMut::with_capacity(34);
        payload.put_u8(b'r');
        payload.put_u64(lsn);
        payload.put_u64(lsn);
        payload.put_u64(lsn);
        payload.put_i64(pg_epoch_micros);
        payload.put_u8(u8::from(reply_requested));

        let mut frame = BytesMut::with_capacity(5 + payload.len());
        frame.put_u8(b'd');
        frame.put_i32((4 + payload.len()) as i32);
        frame.extend_from_slice(&payload);
        self.write_all(&frame).await
    }

    pub async fn close(mut self) {
        let mut out = BytesMut::with_capacity(5);
        frontend::terminate(&mut out);
        let _ = self.stream.write_all(&out).await;
        let _ = self.stream.shutdown().await;
    }

    async fn write_all(&mut self, bytes: &[u8]) -> Result<(), PgWireError> {
        timeout(self.io_timeout.as_duration(), self.stream.write_all(bytes))
            .await
            .map_err(|_| PgWireError::transport("Timed out writing to PostgreSQL"))?
            .map_err(|e| PgWireError::transport(format!("PostgreSQL write failed: {e}")))?;
        timeout(self.io_timeout.as_duration(), self.stream.flush())
            .await
            .map_err(|_| PgWireError::transport("Timed out flushing PostgreSQL stream"))?
            .map_err(|e| PgWireError::transport(format!("PostgreSQL flush failed: {e}")))?;
        Ok(())
    }

    async fn read_more(&mut self) -> Result<(), PgWireError> {
        let read = timeout(self.io_timeout.as_duration(), self.stream.read_buf(&mut self.buf))
            .await
            .map_err(|_| PgWireError::transport("Timed out reading from PostgreSQL"))?
            .map_err(|e| PgWireError::transport(format!("PostgreSQL read failed: {e}")))?;
        if read == 0 {
            return Err(PgWireError::transport("PostgreSQL connection closed unexpectedly"));
        }
        Ok(())
    }

    async fn read_message(&mut self) -> Result<backend::Message, PgWireError> {
        loop {
            if let Some(msg) = backend::Message::parse(&mut self.buf)
                .map_err(|e| PgWireError::check(RtdbCheck::InvalidWireFrame, e.to_string()))?
            {
                return Ok(msg);
            }
            self.read_more().await?;
        }
    }
}

fn extract_error_response(body: backend::ErrorResponseBody) -> PgWireError {
    let mut code = String::new();
    let mut message = String::new();
    let mut fields = body.fields();
    while let Ok(Some(field)) = fields.next() {
        match field.type_() {
            b'C' => code = field.value().to_owned(),
            b'M' => message = field.value().to_owned(),
            _ => {}
        }
    }
    PgWireError::sqlstate(&code, message)
}

/// Parses a PostgreSQL textual LSN `"X/Y"` into `u64`.
pub fn parse_lsn(text: &str) -> Option<u64> {
    let (hi, lo) = text.trim().split_once('/')?;
    let hi = u32::from_str_radix(hi, 16).ok()?;
    let lo = u32::from_str_radix(lo, 16).ok()?;
    Some((u64::from(hi) << 32) | u64::from(lo))
}

/// Formats a `u64` LSN as PostgreSQL textual `"X/Y"`.
pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xffff_ffff)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lsn_parse_and_format_round_trip() {
        let lsn = 0x0000_0001_0203_0405u64;
        assert_eq!(format_lsn(lsn), "1/2030405");
        assert_eq!(parse_lsn("1/2030405"), Some(lsn));
        assert_eq!(parse_lsn("0/0"), Some(0));
        assert_eq!(parse_lsn("invalid"), None);
    }
}
