use rtdb_value::error::public;
use std::collections::BTreeMap;
use std::{io, ops::Range, pin::Pin, sync::{Arc, Mutex, MutexGuard, PoisonError}, task::{Context, Poll}, time::Duration};
use bijection_effects::{Monotonic, Tick};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use crate::codec::Format;
use rtdb_storage_encoding::pg_type::PgType;
use rtdb_storage_encoding::byte_reader::{self, Misread};
use rtdb_storage_encoding::stated::Stated;
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result, RouteRefusal, UnavailableKind};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use crate::error::{Failure, Step, cancelled, delivery, network, protocol};

/// Runs `send` until `token` is cancelled; a cancelled send is a delivery failure, since it can leave a partial frame
/// or bytes pending in the transport.
pub(crate) async fn while_sending<T>(
    token: &tokio_util::sync::CancellationToken, send: impl std::future::Future<Output = Step<T>>,
) -> Step<T> {
    if token.is_cancelled() { return Err(cancelled().into()); }
    token.run_until_cancelled(send).await.unwrap_or_else(|| Err(delivery("Result delivery was interrupted")))
}

/// How long a client may leave the socket unread.
pub(crate) const UNREAD: Duration = Duration::from_secs(30);
/// The same once a read that the session holds must go: the statement under way cannot end while it waits for the client,
/// and the time that the read had (`HeldJudgement::UNJUDGED`) leaves none for that wait.
pub(crate) const UNREAD_AFTER_REFUSAL: Duration = Duration::from_millis(250);

/// Since when the client of a connection has taken nothing of what the server offers it.
pub(crate) struct Unread { since: Mutex<Option<Tick>>, monotonic: Arc<dyn Monotonic> }
impl Unread {
    pub fn new(monotonic: Arc<dyn Monotonic>) -> Arc<Self> { Arc::new(Self { since: Mutex::new(None), monotonic }) }
    fn since(&self) -> MutexGuard<'_, Option<Tick>> { self.since.lock().unwrap_or_else(PoisonError::into_inner) }
    /// Returns once the client has taken nothing for `allowed`.
    pub async fn outlasts(&self, allowed: Duration) {
        loop {
            let now = self.monotonic.now();
            let since = *self.since();
            let end = since.unwrap_or(now).saturating_add(allowed);
            if since.is_some() && end <= now { return; }
            self.monotonic.sleep_until(end).await;
        }
    }
    fn answered<T>(&self, polled: Poll<T>) -> Poll<T> {
        let mut since = self.since();
        if polled.is_ready() { *since = None; } else { since.get_or_insert_with(|| self.monotonic.now()); }
        polled
    }
}

/// The write half of a connection, whose [`Unread`] follows what the client takes.
pub(crate) struct Offered<W> { output: W, unread: Arc<Unread> }
impl<W> Offered<W> { pub fn new(output: W, unread: Arc<Unread>) -> Self { Self { output, unread } } }
impl<W: AsyncWrite + Unpin> AsyncWrite for Offered<W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.output).poll_write(cx, bytes);
        self.unread.answered(polled)
    }
    fn is_write_vectored(&self) -> bool { self.output.is_write_vectored() }
    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[io::IoSlice<'_>]) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.output).poll_write_vectored(cx, bytes);
        self.unread.answered(polled)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.output).poll_flush(cx);
        self.unread.answered(polled)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.output).poll_shutdown(cx)
    }
}

pub(crate) const STARTUP_LIMIT: usize = 10_000;
/// ErrorResponse field carrying the code of a Busy, stopping or placement refusal in every detail format.
pub const ANOMALY_CODE_FIELD: u8 = b'y';
/// ErrorResponse fields of a `Moved` refusal, in every detail format: the pool that holds the database now and RTDB's
/// route generation for that placement (decimal). A client re-pins to the pool's host name and reconnects.
pub const MOVED_POOL_FIELD: u8 = b'j';
pub const MOVED_ROUTE_GENERATION_FIELD: u8 = b'k';

pub(crate) struct Frame { pub tag: u8, pub body: Vec<u8>, pub charge: Arc<MemoryReservation> }
pub(crate) struct Reader<R> { input: R, memory: Arc<MemoryBudget> }
impl<R: AsyncRead + Unpin> Reader<R> {
    pub fn new(input: R, memory: Arc<MemoryBudget>) -> Self { Self { input, memory } }
    pub async fn read(&mut self, limit: usize) -> Result<Option<Frame>> {
        let mut tag = [0u8; 1]; if self.input.read(&mut tag).await.map_err(network)? == 0 { return Ok(None); }
        self.body(tag[0], limit).await.map(Some)
    }
    pub async fn startup(&mut self, extra: usize) -> Result<Frame> { self.body(0, STARTUP_LIMIT + extra).await }
    async fn body(&mut self, tag: u8, limit: usize) -> Result<Frame> {
        if rtdb_buggify::buggify!("pgwire.wire.yield_before_read", 100_000) {
            rtdb_effects::yield_now().await;
        }
        let length = self.input.read_i32().await.map_err(network)?;
        let length = usize::try_from(length).ok().and_then(|n| n.checked_sub(4)).filter(|n| *n <= limit).ok_or_else(|| protocol("Invalid message length"))?;
        // The frame charges its body; a decoder charges whatever it builds from it. The charge follows the bytes that
        // arrived, at most doubling them: a length alone, up to a gigabyte, takes nothing from the other sessions.
        let mut arriving = Stated::new(length as u64).arriving(limit).map_err(|_| protocol("Invalid message length"))?;
        let mut charge = self.memory.reserve(0)?;
        let mut body = Vec::new();
        while let Some(Range { start: held, end: next }) = arriving.step() {
            {
                // Growing can hold the old allocation beside the new one while it copies.
                let _moved = self.memory.reserve(held)?;
                Arc::get_mut(&mut charge).ok_or_else(|| protocol("A message's charge is shared"))?.cover(next)?;
                body.reserve_exact(next - held);
                body.resize(next, 0);
            }
            self.input.read_exact(body.split_at_mut(held).1).await.map_err(network)?;
        }
        Ok(Frame { tag, body, charge })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Column { pub name: String, pub ty: PgType, pub format: Format }

fn frame_header(tag: u8, body_len: usize) -> Result<[u8; 5]> {
    let length = body_len.checked_add(4).and_then(|n| i32::try_from(n).ok())
        .ok_or_else(|| protocol("Output message too large"))?;
    let [a, b, c, d] = length.to_be_bytes();
    Ok([tag, a, b, c, d])
}

/// Completion tags, session parameters and short descriptions fit inline.
/// A longer description owns one allocation including its header.
enum ControlFrame {
    Inline { bytes: [u8; 64], used: usize },
    Large(Vec<u8>),
}

impl ControlFrame {
    fn new(total: usize) -> Result<Self> {
        if total <= 64 { return Ok(Self::Inline { bytes: [0; 64], used: 0 }); }
        let mut bytes = Vec::new();
        bytes.try_reserve_exact(total)
            .map_err(|why| Anomaly::from_code(rtdb_value::errors::ALLOCATION_FAILED, why.to_string()))?;
        Ok(Self::Large(bytes))
    }

    fn put(&mut self, data: &[u8]) -> Result<()> {
        let short = || protocol("Output message exceeds its reserved length");
        match self {
            Self::Inline { bytes, used } => {
                let room = bytes.get_mut(*used..).and_then(|rest| rest.get_mut(..data.len())).ok_or_else(short)?;
                room.copy_from_slice(data);
                *used += data.len();
            }
            Self::Large(bytes) => {
                if data.len() > bytes.capacity() - bytes.len() { return Err(short()); }
                bytes.extend_from_slice(data);
            }
        }
        Ok(())
    }

    fn cstring(&mut self, text: &str) -> Result<()> {
        if text.contains('\0') { return Err(protocol("PostgreSQL string contains a zero byte")); }
        self.put(text.as_bytes())?;
        self.put(&[0])
    }

    fn count(&mut self, value: usize) -> Result<()> {
        self.put(&u16::try_from(value).map_err(|_| protocol("PostgreSQL list exceeds u16"))?.to_be_bytes())
    }

    fn complete(&self, total: usize) -> Result<&[u8]> {
        match self {
            Self::Inline { bytes, used } if *used == total => Ok(bytes.split_at(*used).0),
            Self::Large(bytes) if bytes.len() == total => Ok(bytes),
            _ => Err(protocol("Output message differs from its declared length")),
        }
    }
}

impl std::fmt::Write for ControlFrame {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        self.put(text.as_bytes()).map_err(|_| std::fmt::Error)
    }
}

pub(crate) struct Writer<W> {
    output: W,
    memory: Arc<MemoryBudget>,
}
impl<W: AsyncWrite + Unpin> Writer<W> {
    pub fn new(output: W, memory: Arc<MemoryBudget>) -> Self {
        Self {
            output,
            memory,
        }
    }
    pub async fn raw(&mut self, bytes: &[u8]) -> Step<()> { self.output.write_all(bytes).await.map_err(delivery)?; self.flush().await }
    pub async fn flush(&mut self) -> Step<()> {
        self.output.flush().await.map_err(delivery)
    }
    /// Fixed replies range from an empty acknowledgement to the eight-byte COPY terminator.
    pub async fn send<const N: usize>(&mut self, tag: u8, body: &[u8; N]) -> Step<()> {
        const { assert!(N <= 8); }
        let mut frame = [0; 13];
        let (prefix, payload) = frame.split_at_mut(5);
        prefix.copy_from_slice(&frame_header(tag, N)?);
        payload.split_at_mut(N).0.copy_from_slice(body);
        self.finish_frame(frame.split_at(5 + N).0).await
    }
    /// Offers a complete frame to the transport.
    pub async fn finish_frame(&mut self, bytes: &[u8]) -> Step<()> {
        self.output.write_all(bytes).await.map_err(delivery)?;
        if rtdb_buggify::buggify!("pgwire.wire.flush_after_frame", 120_000) {
            self.flush().await?;
        }
        Ok(())
    }
    pub async fn copy_data_parts<'a>(&mut self, body_len: usize, parts: impl Iterator<Item = &'a [u8]> + Send) -> Step<()> {
        self.output.write_all(&frame_header(b'd', body_len)?).await.map_err(delivery)?;
        for part in parts {
            self.output.write_all(part).await.map_err(delivery)?;
        }
        Ok(())
    }
    pub async fn empty(&mut self, tag: u8) -> Step<()> { self.send(tag, &[]).await }
    pub async fn string(&mut self, tag: u8, text: &str) -> Step<()> { self.record(tag, text.len() + 1, |frame| frame.cstring(text)).await }
    /// Writes the `CommandComplete` that `string(b'C', &format!("{command} {rows}"))` would.
    pub async fn command_rows(&mut self, command: &str, rows: u64) -> Step<()> {
        let digits = rows.checked_ilog10().map_or(1, |digits| digits as usize + 1);
        self.record(b'C', command.len() + digits + 2, |frame| {
            if command.contains('\0') { return Err(protocol("PostgreSQL string contains a zero byte")); }
            use std::fmt::Write as _;
            frame.put(command.as_bytes())?;
            write!(frame, " {rows}\0").map_err(|_| protocol("Command tag is too large"))
        }).await
    }
    pub async fn auth(&mut self, method: i32) -> Step<()> { self.send(b'R', &method.to_be_bytes()).await?; self.flush().await }
    pub async fn parameter(&mut self, key: &str, value: &str) -> Step<()> {
        self.record(b'S', key.len() + value.len() + 2, |frame| { frame.cstring(key)?; frame.cstring(value) }).await?;
        self.flush().await
    }
    pub async fn ready(&mut self, status: u8) -> Step<()> { self.send(b'Z', &[status]).await?; self.flush().await }
    pub async fn backend_key(&mut self, process: i32, secret: i32) -> Step<()> {
        self.record(b'K', 8, |frame| { frame.put(&process.to_be_bytes())?; frame.put(&secret.to_be_bytes()) }).await
    }
    pub async fn parameters(&mut self, oids: &[i32]) -> Step<()> {
        self.record(b't', 2 + oids.len() * 4, |frame| {
            frame.count(oids.len())?;
            for oid in oids { frame.put(&(if *oid == 0 { 25 } else { *oid }).to_be_bytes())?; }
            Ok(())
        }).await
    }
    pub async fn columns(&mut self, columns: &[Column], fallback: PgType) -> Step<()> {
        let bound = columns.iter().try_fold(2usize, |n, column| n.checked_add(column.name.len() + 19).ok_or_else(|| protocol("Column description too large")))?;
        self.record(b'T', bound, |frame| {
            frame.count(columns.len())?;
            for column in columns {
                let ty = if column.ty == PgType::Default { fallback } else { column.ty };
                let descriptor = ty.descriptor();
                frame.cstring(&column.name)?;
                frame.put(&[0; 6])?;
                frame.put(&descriptor.oid.to_be_bytes())?;
                frame.put(&descriptor.length.to_be_bytes())?;
                frame.put(&(-1i32).to_be_bytes())?;
                frame.put(&column.format.code().to_be_bytes())?;
            }
            Ok(())
        }).await
    }
    pub async fn error(&mut self, error: &Anomaly, fallback: PgType, fatal: bool) -> Step<()> {
        let retained = error.message.as_ref().map_or(0, String::len).checked_add(error.diagnostic_code().len()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(|| protocol("Error detail too large"))?;
        let retained = error.context.iter().try_fold(retained, |bytes, (key, value)| bytes.checked_add(key.len()).and_then(|n| n.checked_add(json_bytes(value).ok()?)).ok_or_else(|| protocol("Error detail too large")))?;
        let _scratch = self.memory.reserve(retained.checked_mul(32).and_then(|n| n.checked_add(8192)).ok_or_else(|| protocol("Error detail too large"))?)?;
        let detail = crate::codec::encode_error(error, fallback).ok().and_then(|bytes| String::from_utf8(bytes).ok());
        let hint = error.retry_after().map(|delay| format!("retry after {} ms", delay.as_millis()));
        let severity = if fatal { "FATAL" } else { "ERROR" };
        let generation = error.moved_to().map(|(_, generation)| generation.to_string());
        let mut fields = vec![(b'S', severity), (b'V', severity), (b'C', crate::error::frame_state(error)), (b'M', error.message.as_deref().unwrap_or(""))];
        if let Some(detail) = &detail { fields.push((b'D', detail)); }
        if let Some(hint) = &hint { fields.push((b'H', hint)); }
        if let Some(code) = error.busy_code() {
            fields.push((ANOMALY_CODE_FIELD, code));
        }
        if matches!(error.kind, Kind::Route(RouteRefusal::NotHere { .. }) | Kind::Unavailable(UnavailableKind::Stopping)) {
            fields.push((ANOMALY_CODE_FIELD, error.kind.name()));
        }
        if let (Some((pool, _)), Some(generation)) = (error.moved_to(), &generation) {
            fields.push((ANOMALY_CODE_FIELD, error.kind.name()));
            fields.push((MOVED_POOL_FIELD, pool));
            fields.push((MOVED_ROUTE_GENERATION_FIELD, generation));
        }
        if error.has_detail(public::PREPARED_QUERY_OUT_OF_DATE) { fields.push((b'R', "RevalidateCachedQuery")); }
        self.fields(b'E', &fields).await
    }
    pub async fn notice(&mut self, message: &str) -> Step<()> { self.fields(b'N', &[(b'S', "NOTICE"), (b'V', "NOTICE"), (b'C', "00000"), (b'M', message)]).await }
    pub async fn planning_warning(&mut self, message: &str) -> Step<()> { self.fields(b'N', &[(b'S', "WARNING"), (b'V', "WARNING"), (b'C', "01000"), (b'M', message)]).await }
    async fn fields(&mut self, tag: u8, fields: &[(u8, &str)]) -> Step<()> {
        let bound = fields.iter().try_fold(1usize, |n, (_, text)| n.checked_add(text.len() + 2).ok_or_else(|| protocol("Error fields too large")))?;
        self.record(tag, bound, |frame| {
            for (tag, value) in fields { frame.put(&[*tag])?; frame.cstring(value)?; }
            frame.put(&[0])
        }).await?;
        self.flush().await
    }
    async fn record(&mut self, tag: u8, length: usize, fill: impl FnOnce(&mut ControlFrame) -> Result<()>) -> Step<()> {
        let header = frame_header(tag, length)?;
        let _charge = self.memory.reserve(length + 256)?;
        let total = length + header.len();
        let mut frame = ControlFrame::new(total)?;
        frame.put(&header)?;
        fill(&mut frame)?;
        self.finish_frame(frame.complete(total)?).await
    }
    #[cfg(test)] pub fn into_inner(self) -> W { self.output }
}

fn json_bytes(value: &serde_json::Value) -> Result<usize> { match value { serde_json::Value::String(value) => Ok(value.capacity() + 64), serde_json::Value::Array(values) => values.iter().try_fold(values.capacity() * 64, |bytes, value| bytes.checked_add(json_bytes(value)?).ok_or_else(|| protocol("Error detail too large"))), serde_json::Value::Object(values) => values.iter().try_fold(256, |bytes: usize, (key, value)| bytes.checked_add(key.capacity()).and_then(|n| n.checked_add(json_bytes(value).ok()?)).and_then(|n| n.checked_add(256)).ok_or_else(|| protocol("Error detail too large"))), _ => Ok(64) } }

fn misread(why: Misread) -> Anomaly {
    protocol(match why {
        Misread::Truncated | Misread::Limit => "Truncated client message",
        Misread::Trailing => "Trailing bytes in client message",
    })
}

/// The fields of a client message, read one after another.
pub(crate) struct Input<'a>(byte_reader::Reader<'a>);
impl<'a> Input<'a> {
    pub fn new(bytes: &'a [u8]) -> Self { Self(byte_reader::Reader::new(bytes)) }
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> { self.0.take(n).map_err(misread) }
    pub fn byte(&mut self) -> Result<u8> { self.0.u8().map_err(misread) }
    pub fn short(&mut self) -> Result<u16> { self.0.u16_be().map_err(misread) }
    pub fn integer(&mut self) -> Result<i32> { self.0.u32_be().map(|bits| bits as i32).map_err(misread) }
    pub fn string(&mut self) -> Result<&'a str> { let length = self.remaining().iter().position(|byte| *byte == 0).ok_or_else(|| protocol("Unterminated client string"))?; let value = self.take(length)?; self.byte()?; std::str::from_utf8(value).map_err(|_| protocol("Client string is not UTF-8")) }
    pub fn end(self) -> Result<()> { self.0.finish().map_err(misread) }
    pub fn remaining(&self) -> &'a [u8] { self.0.left() }
    pub fn startup(&mut self) -> Result<BTreeMap<String, String>> { let mut params = BTreeMap::new(); while self.0.peek() != Some(0) { let key = self.string()?.to_owned(); let value = self.string()?.to_owned(); params.insert(key, value); } self.byte()?; Ok(params) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_frames_keep_the_header_inline_up_to_the_last_available_byte() {
        let mut inline = ControlFrame::new(64).unwrap();
        assert!(matches!(inline, ControlFrame::Inline { .. }));
        inline.put(&[1; 64]).unwrap();
        assert!(inline.put(&[2]).is_err());
        assert_eq!(inline.complete(64).unwrap(), &[1; 64]);
        let mut large = ControlFrame::new(65).unwrap();
        let ControlFrame::Large(bytes) = &large else { panic!("large description") };
        let allocation = bytes.as_ptr();
        large.put(&[3; 65]).unwrap();
        assert_eq!(large.complete(65).unwrap().as_ptr(), allocation);
        assert_eq!(frame_header(b'T', i32::MAX as usize - 4).unwrap(), [b'T', 0x7f, 0xff, 0xff, 0xff]);
        assert!(frame_header(b'T', i32::MAX as usize - 3).is_err());
        assert!(frame_header(b'T', usize::MAX).is_err());
    }

    #[tokio::test]
    async fn malformed_or_unfunded_control_replies_never_offer_a_header() {
        let memory = MemoryBudget::new(320);
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        assert!(writer.record(b't', 2, |frame| frame.put(&[1])).await.is_err());
        assert!(writer.record(b't', 2, |frame| frame.put(&[1, 2, 3])).await.is_err());
        assert!(writer.parameter("name", "a\0b").await.is_err());
        assert!(writer.record(b'T', 64, |frame| frame.put(&[1; 63])).await.is_err());
        assert!(writer.parameters(&[1; 16]).await.is_err());
        assert!(writer.into_inner().is_empty());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn cancellation_during_result_delivery_closes_the_connection() {
        let token = tokio_util::sync::CancellationToken::new();
        let failure = while_sending(&token, async {
            token.cancel();
            std::future::pending::<Step<()>>().await
        }).await.unwrap_err();
        assert!(matches!(failure, Failure::Delivery(_)), "{failure:?}");
        let failure = while_sending::<()>(&token, async { panic!("already cancelled") }).await.unwrap_err();
        let Failure::Refused(error) = failure else { panic!("a query cancelled before delivery is refused: {failure:?}") };
        assert_eq!(error.kind, cancelled().kind);
    }

    #[test]
    fn a_client_is_given_up_once_it_has_taken_nothing_for_the_whole_time_and_not_while_it_reads_slowly() {
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async {
            let (mut client, server) = tokio::io::duplex(64);
            let unread = Unread::new(Arc::clone(&monotonic));
            let mut output = Offered::new(server, Arc::clone(&unread));
            let start = monotonic.now();
            let sending = async { output.write_all(&[0; 256]).await.unwrap(); };
            let reading = async {
                let mut taken = [0; 64];
                for _ in 0..2 {
                    monotonic.sleep_until(monotonic.now().saturating_add(UNREAD - Duration::from_secs(1))).await;
                    client.read_exact(&mut taken).await.unwrap();
                }
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = sending => panic!("the client left the last bytes"),
                () = reading => unreachable!(),
                () = unread.outlasts(UNREAD) => {}
            }
            let since = start.saturating_add((UNREAD - Duration::from_secs(1)) * 2).saturating_add(UNREAD);
            assert!(monotonic.now() >= since && monotonic.now() < since.saturating_add(Duration::from_secs(1)));
        });
    }

    #[tokio::test]
    async fn a_message_is_charged_for_what_arrived_and_not_for_what_it_declares() {
        use rtdb_storage_encoding::stated::FIRST_ROOM;
        let memory = MemoryBudget::new(4 << 20);
        let length = 3 * FIRST_ROOM + 17;
        let body: Vec<u8> = (0..length).map(|at| at as u8).collect();
        let mut whole = vec![b'd'];
        whole.extend_from_slice(&i32::try_from(length + 4).unwrap().to_be_bytes());
        whole.extend_from_slice(&body);
        let frame = Reader::new(whole.as_slice(), Arc::clone(&memory)).read(length).await.unwrap().unwrap();
        assert_eq!((frame.tag, frame.body, frame.charge.bytes()), (b'd', body, length));
        drop(frame.charge);

        // A gigabyte is declared, past the whole budget, and nothing follows.
        let mut declared = vec![b'd'];
        declared.extend_from_slice(&0x3fff_ffffi32.to_be_bytes());
        let (mut client, server) = tokio::io::duplex(64);
        client.write_all(&declared).await.unwrap();
        let mut reader = Reader::new(server, Arc::clone(&memory));
        let mut read = Box::pin(reader.read(0x3fff_ffff));
        assert!(tokio::time::timeout(std::time::Duration::from_millis(50), &mut read).await.is_err());
        assert_eq!(memory.used_bytes(), FIRST_ROOM);
        drop(client);
        assert!(read.await.is_err());
        drop(reader);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn nullable_error_primary_text_and_structured_details_preserve_their_policies() {
        for message in [None, Some(String::new()), Some("detail".into())] {
            let error = Anomaly { message: message.clone(), ..Anomaly::from_code(rtdb_value::error::Code::new("test/error", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "") };
            for fallback in [PgType::Json, PgType::JsonLd, PgType::Transit] {
                let memory = MemoryBudget::new(1 << 20);
                let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
                writer.error(&error, fallback, false).await.unwrap();
                let bytes = writer.into_inner();
                assert_eq!(bytes[0], b'E');
                assert_eq!(i32::from_be_bytes(bytes[1..5].try_into().unwrap()) as usize, bytes.len() - 1);
                let mut input = Input::new(&bytes[5..]);
                let mut fields = BTreeMap::new();
                loop { let tag = input.byte().unwrap(); if tag == 0 { break; } fields.insert(tag, input.string().unwrap()); }
                input.end().unwrap();
                assert_eq!(fields[&b'M'], message.as_deref().unwrap_or(""));
                assert!(!fields.contains_key(&ANOMALY_CODE_FIELD));
                let detail = crate::codec::encode_error(&error, fallback).ok();
                assert_eq!(fields.get(&b'D').map(|value| value.as_bytes()), detail.as_deref());
                assert_eq!(error.message, message);
                assert_eq!(memory.used_bytes(), 0);
            }
        }
    }

    #[tokio::test]
    async fn busy_error_fields_carry_the_producer_code_and_kind_sqlstate() {
        use rtdb_value::error::{BusyKind, Code};

        for (leaf, producer_code, state) in [
            (Kind::Busy(BusyKind::Busy).code(), "rtdb.shard/merge-folding", "55000"),
            (Kind::Busy(BusyKind::Busy).code(), "rtdb.shard/floor-untaken", "55000"),
            (Kind::Busy(BusyKind::ResourceExhausted).code(), "rtdb/memory-budget-exceeded", "53000"),
            (public::STAGING_EXHAUSTED.code(), "rtdb/staging-exhausted", "53000"),
            (public::BASIS_AHEAD.code(), "rtdb/basis-ahead", "55000"),
            (public::ERASURE_PENDING.code(), "rtdb/erasure-pending", "40001"),
            (public::ERASURE_BEHIND.code(), "rtdb/erasure-behind", "53000"),
            (public::ERASE_STAGING_HELD.code(), "rtdb.erasure/erase-staging-held", "55000"),
            (public::FLUSH_PRESSURE.code(), "rtdb/flush-pressure", "53000"),
            (public::LOG_FULL.code(), "rtdb/log-full", "53000"),
            (public::NEED_READS.code(), "rtdb/need-reads", "40001"),
            (public::UNCERTIFIED_COVERAGE.code(), "rtdb/uncertified-coverage", "55000"),
            (public::PARK_UNSETTLED.code(), "rtdb/park-unsettled", "55000"),
            (public::SPAN_BUSY.code(), "rtdb/span-busy", "55P03"),
            (public::NO_BIRTH_POOL.code(), "rtdb.multi/no-birth-pool", "55000"),
        ] {
            let error = Anomaly::from_code(Code { name: producer_code, ..leaf }, "busy");
            for format in [PgType::Json, PgType::JsonLd, PgType::Transit] {
                let mut writer = Writer::new(Vec::new(), MemoryBudget::new(1 << 20));
                writer.error(&error, format, false).await.unwrap();
                let bytes = writer.into_inner();
                let fields = bytes[5..].split(|byte| *byte == 0);
                assert!(fields.clone().any(|field| field.strip_prefix(b"C") == Some(state.as_bytes())), "{producer_code}");
                assert!(fields.clone().any(|field| {
                    field.strip_prefix(&[ANOMALY_CODE_FIELD]) == Some(producer_code.as_bytes())
                }), "{producer_code}");
            }
        }
    }

    #[tokio::test]
    async fn an_out_of_date_prepared_query_is_marked_for_revalidation_by_its_kind() {
        let fields = |error: Anomaly| async move {
            let mut writer = Writer::new(Vec::new(), MemoryBudget::new(1 << 20));
            writer.error(&error, PgType::Json, false).await.unwrap();
            let bytes = writer.into_inner();
            bytes[5..].split(|byte| *byte == 0).map(<[u8]>::to_vec).collect::<Vec<_>>()
        };
        let revalidate = b"RRevalidateCachedQuery".to_vec();
        let stale = Anomaly::from_code(crate::signature::PREPARED_QUERY_OUT_OF_DATE, "schema changed");
        assert!(fields(stale).await.contains(&revalidate));
        let same_code_other_kind = Anomaly::from_code(rtdb_value::error::Code::new(crate::signature::PREPARED_QUERY_OUT_OF_DATE.name, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "not stale");
        assert!(!fields(same_code_other_kind).await.contains(&revalidate), "the code text selects nothing");
    }

    #[tokio::test]
    async fn placement_error_fields_carry_the_kinds_name_independent_of_the_detail_format() {
        let field = |error: &Anomaly, fallback| {
            let error = error.clone();
            async move {
                let mut writer = Writer::new(Vec::new(), MemoryBudget::new(1 << 20));
                writer.error(&error, fallback, false).await.unwrap();
                let bytes = writer.into_inner();
                bytes[5..].split(|byte| *byte == 0).find_map(|field| field.strip_prefix(&[ANOMALY_CODE_FIELD]).map(<[u8]>::to_vec))
            }
        };
        for (code, kind, wire) in [
            (rtdb_value::error::NOT_HELD, Kind::Route(RouteRefusal::NotHere { redirect: None }), rtdb_value::error::NOT_HELD),
            ("rtdb.storage/closed", Kind::Unavailable(UnavailableKind::Stopping), "rtdb.error/unavailable-stopping"),
        ] {
            let error = Anomaly::from_code(rtdb_value::error::Code::new(code, kind.clone()), "writer stopped");
            for fallback in [PgType::Json, PgType::JsonLd, PgType::Transit] {
                assert_eq!(field(&error, fallback).await.as_deref(), Some(wire.as_bytes()), "{kind:?}");
            }
            let same_text = Anomaly::from_code(rtdb_value::error::Code::new(code, Kind::Unavailable(UnavailableKind::Unavailable)), "");
            assert_eq!(field(&same_text, PgType::Json).await, None, "the code text selects nothing");
        }
    }

    #[tokio::test]
    async fn a_moved_refusal_names_its_pool_and_route_generation_in_typed_fields() {
        let mut writer = Writer::new(Vec::new(), MemoryBudget::new(1 << 20));
        writer.error(&Anomaly::moved("pool-b", 9), PgType::Transit, true).await.unwrap();
        let bytes = writer.into_inner();
        let fields: Vec<Vec<u8>> = bytes[5..].split(|byte| *byte == 0).map(<[u8]>::to_vec).collect();
        assert!(fields.contains(&b"C08004".to_vec()));
        assert!(fields.contains(&[&[ANOMALY_CODE_FIELD][..], rtdb_value::error::MOVED.as_bytes()].concat()));
        assert!(fields.contains(&[&[MOVED_POOL_FIELD][..], b"pool-b"].concat()));
        assert!(fields.contains(&[&[MOVED_ROUTE_GENERATION_FIELD][..], b"9"].concat()));
    }

    #[tokio::test]
    async fn declared_length_is_rejected_before_payload_reservation() {
        let memory = MemoryBudget::new(1 << 20);
        for length in [-1i32, 0, 3, 10_005] {
            let bytes = length.to_be_bytes();
            let mut reader = Reader::new(bytes.as_slice(), Arc::clone(&memory));
            assert!(reader.startup(0).await.is_err()); assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn frame_ownership_keeps_reservation_until_last_retained_owner_drops() {
        let memory = MemoryBudget::new(1 << 20); let bytes = b"Q\0\0\0\x06x\0";
        let mut reader = Reader::new(bytes.as_slice(), Arc::clone(&memory));
        let frame = reader.read(100).await.unwrap().unwrap(); assert_eq!(frame.body, b"x\0");
        assert_eq!((frame.charge.bytes(), memory.used_bytes()), (frame.body.len(), frame.body.len()), "a frame charges its body, not a multiple of it");
        let owner = Arc::clone(&frame.charge); drop(frame); assert_eq!(memory.used_bytes(), 2);
        drop(owner); assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn row_count_command_tags_match_their_formatted_text() {
        let memory = MemoryBudget::new(1 << 20);
        for (command, rows) in [("SELECT", 0u64), ("SELECT", 1), ("SELECT", 9), ("SELECT", 10), ("WITH", 12_345), ("", 99), ("SELECT", u64::MAX)] {
            let mut actual = Writer::new(Vec::new(), Arc::clone(&memory));
            actual.command_rows(command, rows).await.unwrap();
            let mut expected = Writer::new(Vec::new(), Arc::clone(&memory));
            expected.string(b'C', &format!("{command} {rows}")).await.unwrap();
            assert_eq!(actual.into_inner(), expected.into_inner());
        }
        let mut writer = Writer::new(Vec::new(), Arc::clone(&memory));
        assert!(writer.command_rows("SEL\0ECT", 1).await.is_err());
        assert!(writer.into_inner().is_empty());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn malformed_cstrings_and_payload_tails_are_protocol_errors() {
        assert!(Input::new(b"unterminated").string().is_err());
        assert!(Input::new(b"\xff\0").string().is_err());
        assert!(Input::new(b"\0").end().is_err());
        assert!(Input::new(&[]).integer().is_err());
        assert!(Input::new(b"name\0value\0").startup().is_err());
    }
}
