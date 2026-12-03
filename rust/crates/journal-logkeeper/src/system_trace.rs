//! Invocation and reply recording for the composed RTDB and Logkeeper replay.

use std::{collections::BTreeMap, future::Future, io, sync::Mutex, time::Duration};

use bytes::Bytes;
pub use journal_contract::spec::{Limits, Session};
use journal_contract::{
    conformance::next::history::{Call, Op, export_jsonl},
    spec::{Mut, Obs, Value},
};
use serde::{Deserialize, Serialize};
use serde_json::{
    Value as Json, json,
    value::{RawValue, to_raw_value},
};

use journal_contract::next::{
    Epoch, Genesis, Journal, Lsn, Mode, NodeId, Page, Placement, Reader, Result, StreamId, Tenure,
    View,
};

mod legacy;
mod whole_cell;
pub use legacy::{LegacyInvocation, LegacyOperation, LegacyValue};
pub use whole_cell::{DurableRecordCopies, NoReplyReason, PendingInvocation};

const SCOPED_TRACE_VERSION: u8 = 3;
const LEGACY_WHOLE_CELL_VERSION: u8 = 2;

/// The ordered observations of one whole-cell seed.
pub struct WholeCellTrace {
    trace: Trace,
}

/// A keeper stream's purpose in the simulated deployment.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamRole {
    Journal,
    Root,
    Activation,
    Application,
}

/// A keeper's stable fixture label and failure zone.
#[derive(Serialize)]
pub struct StreamMember {
    pub keeper: u64,
    pub zone: String,
}

/// A reply that an RTDB transition consumed.
#[derive(Clone, Copy, Serialize)]
pub struct ReplyId(usize);

/// The transition that emitted a group of RTDB effects.
pub struct RtdbRow(usize);

impl RtdbRow {
    /// Refer to a zero-based effect on this row.
    pub fn request(&self, effect: usize) -> RequestId {
        RequestId(self.0, effect)
    }
}

/// A row referenced by another observation in the same seed.
#[derive(Clone, Copy, Serialize)]
pub struct RowSequence(usize);

impl From<ReplyId> for RowSequence {
    fn from(reply: ReplyId) -> Self {
        Self(reply.0)
    }
}

impl From<&RtdbRow> for RowSequence {
    fn from(row: &RtdbRow) -> Self {
        Self(row.0)
    }
}

/// The RTDB effect that initiated a journal call.
#[derive(Clone, Copy, Serialize)]
pub struct RequestId(usize, usize);

/// Byte limits used by the keeper deployment that produced a stream's rows.
#[derive(Clone, Copy, Serialize)]
pub struct StreamLimits {
    #[serde(rename = "max_record")]
    pub max_record_bytes: usize,
    #[serde(rename = "max_batch_bytes")]
    pub max_append_bytes: usize,
    #[serde(rename = "quota")]
    pub quota_bytes: u64,
}

/// A journal result paired with the sequence number of its trace row.
pub struct Recorded<T> {
    pub reply: ReplyId,
    pub result: Result<T>,
}

/// The ordered observations of one deterministic seed.
pub struct Trace {
    seed: u64,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    rows: Vec<Event>,
    calls: Vec<PendingCall>,
}

struct PendingCall {
    stream: StreamId,
    invocation: usize,
    request: Option<RequestId>,
    identity: Option<String>,
    body: CallBody,
}

enum CallBody {
    Next {
        session: Session,
        tenure: Tenure,
        op: Op,
        outcome: Option<CallOutcome<Result<Value>>>,
    },
    Legacy {
        proposal: u128,
        op: LegacyOperation,
        outcome: Option<CallOutcome<legacy_contract::Result<LegacyValue>>>,
    },
}

enum CallOutcome<T> {
    Returned { seq: usize, result: T },
    NoReply { seq: usize, reason: NoReplyReason },
}

enum Event {
    Stream {
        stream: StreamId,
        role: StreamRole,
        database: Option<u64>,
        limits: StreamLimits,
        members: Vec<StreamMember>,
        whole_cell: Option<WholeCellStream>,
    },
    Call(usize),
    Reply(usize),
    Rtdb {
        node: u64,
        database: Option<u64>,
        event: Box<RawValue>,
        effects: Box<RawValue>,
        cause: Vec<ReplyId>,
    },
    Copies {
        stream: StreamId,
        reply: ReplyId,
        records: Vec<DurableRecordCopies>,
    },
    Observation(BTreeMap<String, Box<RawValue>>),
}

struct WholeCellStream {
    version: u8,
    fields: Json,
}

impl Trace {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            state: Mutex::default(),
        }
    }

    /// Declare a stream's role and configured limits before its first operation.
    pub fn declare_stream(
        &self,
        stream: StreamId,
        role: StreamRole,
        database: Option<u64>,
        limits: Limits,
        members: Vec<StreamMember>,
    ) {
        self.state.lock().unwrap().rows.push(Event::Stream {
            stream,
            role,
            database,
            limits: StreamLimits {
                max_record_bytes: limits.max_record_bytes,
                max_append_bytes: limits.max_append_bytes,
                quota_bytes: limits.quota_bytes,
            },
            members,
            whole_cell: None,
        });
    }

    fn record(&self, event: Event) -> RowSequence {
        let mut state = self.state.lock().unwrap();
        state.rows.push(event);
        RowSequence(state.rows.len())
    }

    /// Trace one session. A proposal label identifies this handle throughout the seed.
    pub fn session<'a, T: ?Sized>(
        &'a self,
        journal: &'a T,
        session: Session,
        tenure: Tenure,
    ) -> Traced<'a, T> {
        Traced {
            trace: self,
            journal,
            session,
            tenure,
            identity: None,
        }
    }

    /// Record the actual input and emitted effects of an RTDB transition.
    /// Supply reply IDs in the order the event consumes them.
    pub fn rtdb(
        &self,
        node: u64,
        database: Option<u64>,
        event: &impl Serialize,
        effects: &impl Serialize,
        cause: &[ReplyId],
    ) -> io::Result<RtdbRow> {
        let event = to_raw_value(event)?;
        let effects = to_raw_value(effects)?;
        let mut state = self.state.lock().unwrap();
        let seq = state.rows.len() + 1;
        state.rows.push(Event::Rtdb {
            node,
            database,
            event,
            effects,
            cause: cause.to_vec(),
        });
        Ok(RtdbRow(seq))
    }

    /// Write a complete seed with scoped sessions and virtual log positions.
    /// A dropped journal future leaves an open call and prevents a finish row.
    pub fn write(self, output: impl io::Write) -> io::Result<()> {
        self.write_version(SCOPED_TRACE_VERSION, output)
    }

    fn write_version(self, version: u8, mut output: impl io::Write) -> io::Result<()> {
        let State { rows, calls } = self.state.into_inner().unwrap();
        let histories = calls
            .into_iter()
            .map(PendingCall::encode)
            .collect::<io::Result<Vec<_>>>()?;
        writeln!(
            output,
            "{{\"kind\":\"start\",\"version\":{version},\"seed\":{}}}",
            self.seed
        )?;
        let finish = rows.len() + 1;
        for (index, row) in rows.into_iter().enumerate() {
            let seq = index + 1;
            match row {
                Event::Stream {
                    stream,
                    role,
                    database,
                    limits,
                    members,
                    whole_cell,
                } => write_row(
                    &mut output,
                    seq,
                    Row::Stream {
                        stream: stream.0,
                        role,
                        database,
                        limits,
                        members: &members,
                        whole_cell: whole_cell.as_ref().map(|stream| &stream.fields),
                    },
                )?,
                Event::Call(call) => {
                    let EncodedHistory {
                        stream,
                        request,
                        identity,
                        encoded: EncodedCall { session, op, .. },
                        ..
                    } = &histories[call];
                    write_row(
                        &mut output,
                        seq,
                        Row::Call {
                            stream: stream.0,
                            session,
                            request: *request,
                            op,
                            whole_cell: identity.as_deref().map(WireIdentity::legacy),
                        },
                    )?;
                }
                Event::Reply(call) => {
                    let EncodedHistory {
                        invocation,
                        encoded: EncodedCall { result, .. },
                        ..
                    } = &histories[call];
                    write_row(
                        &mut output,
                        seq,
                        Row::Reply {
                            call: *invocation,
                            result,
                        },
                    )?;
                }
                Event::Rtdb {
                    node,
                    database,
                    event,
                    effects,
                    cause,
                } => write_row(
                    &mut output,
                    seq,
                    Row::Rtdb {
                        node,
                        database,
                        event: &event,
                        effects: &effects,
                        cause: &cause,
                    },
                )?,
                Event::Copies {
                    stream,
                    reply,
                    records,
                } => write_row(
                    &mut output,
                    seq,
                    Row::Copies {
                        stream: stream.0,
                        reply,
                        records: &records,
                    },
                )?,
                Event::Observation(fields) => write_row(&mut output, seq, fields)?,
            }
        }
        write_row(&mut output, finish, Row::Finish)?;
        output.flush()
    }
}

/// A journal handle and its trace identity for one seed.
pub struct Traced<'a, T: ?Sized> {
    trace: &'a Trace,
    journal: &'a T,
    session: Session,
    tenure: Tenure,
    identity: Option<&'a str>,
}

impl<T: ?Sized> Traced<'_, T> {
    async fn track<R: Clone, F: Future<Output = Result<R>>>(
        &self,
        stream: StreamId,
        op: impl Into<Op>,
        request: Option<RequestId>,
        operation: impl FnOnce() -> F,
        value: impl FnOnce(R) -> Value,
    ) -> Recorded<R> {
        let index = {
            let mut state = self.trace.state.lock().unwrap();
            let invocation = state.rows.len() + 1;
            let index = state.calls.len();
            state.calls.push(PendingCall {
                stream,
                invocation,
                request,
                identity: self.identity.map(str::to_owned),
                body: CallBody::Next {
                    session: self.session.clone(),
                    tenure: self.tenure,
                    op: op.into(),
                    outcome: None,
                },
            });
            state.rows.push(Event::Call(index));
            index
        };
        let result = operation().await;
        let mut state = self.trace.state.lock().unwrap();
        let response = state.rows.len() + 1;
        let CallBody::Next { outcome, .. } = &mut state.calls[index].body else {
            unreachable!("Next invocation has Next journal data");
        };
        assert!(
            outcome.is_none(),
            "journal returned after its caller supplied a no-reply observation"
        );
        *outcome = Some(CallOutcome::Returned {
            seq: response,
            result: result.clone().map(value),
        });
        state.rows.push(Event::Reply(index));
        Recorded {
            reply: ReplyId(response),
            result,
        }
    }
}

impl<T: Reader + ?Sized> Traced<'_, T> {
    pub async fn head(
        &self,
        stream: StreamId,
        mode: Mode,
        request: Option<RequestId>,
    ) -> Recorded<View> {
        self.track(
            stream,
            Obs::Head(mode),
            request,
            || self.journal.head(stream, mode),
            Value::View,
        )
        .await
    }

    pub async fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> Recorded<Page> {
        self.track(
            stream,
            Obs::Read(from, max),
            None,
            || self.journal.read(stream, from, max, wait),
            Value::Page,
        )
        .await
    }
}

impl<T: Journal + ?Sized> Traced<'_, T> {
    pub async fn create(&self, genesis: Genesis) -> Recorded<StreamId> {
        let stream = genesis.stream_id();
        self.track(
            stream,
            Mut::Create(genesis.clone()),
            None,
            || self.journal.create(genesis),
            Value::Stream,
        )
        .await
    }

    pub async fn claim(
        &self,
        stream: StreamId,
        epoch: Epoch,
        kind: Tenure,
        request: Option<RequestId>,
    ) -> Recorded<Lsn> {
        self.track(
            stream,
            Mut::Claim(epoch, kind),
            request,
            || self.journal.claim(stream, epoch, kind),
            Value::Position,
        )
        .await
    }

    pub async fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
        request: Option<RequestId>,
    ) -> Recorded<Lsn> {
        self.track(
            stream,
            Mut::Append(epoch, at, records.clone()),
            request,
            || self.journal.append(stream, epoch, at, records),
            Value::Position,
        )
        .await
    }

    pub async fn release(
        &self,
        stream: StreamId,
        epoch: Epoch,
        to: Option<NodeId>,
        request: Option<RequestId>,
    ) -> Recorded<()> {
        self.track(
            stream,
            Mut::Release(epoch, to),
            request,
            || self.journal.release(stream, epoch, to),
            |()| Value::Unit,
        )
        .await
    }

    pub async fn extend(&self, stream: StreamId, epoch: Epoch, to: Placement) -> Recorded<Lsn> {
        self.track(
            stream,
            Mut::Extend(epoch, to.clone()),
            None,
            || self.journal.extend(stream, epoch, to),
            Value::Position,
        )
        .await
    }

    pub async fn trim(&self, stream: StreamId, epoch: Epoch, through: Lsn) -> Recorded<()> {
        self.track(
            stream,
            Mut::Trim(epoch, through),
            None,
            || self.journal.trim(stream, epoch, through),
            |()| Value::Unit,
        )
        .await
    }

    pub async fn end(
        &self,
        stream: StreamId,
        epoch: Epoch,
        size: Lsn,
        dispose: bool,
        request: Option<RequestId>,
    ) -> Recorded<()> {
        self.track(
            stream,
            Mut::End(epoch, size, dispose),
            request,
            || self.journal.end(stream, epoch, size, dispose),
            |()| Value::Unit,
        )
        .await
    }
}

#[derive(Deserialize)]
struct EncodedCall {
    session: Box<RawValue>,
    op: Box<RawValue>,
    result: Box<RawValue>,
}

struct EncodedHistory {
    stream: StreamId,
    invocation: usize,
    request: Option<RequestId>,
    identity: Option<String>,
    encoded: EncodedCall,
}

impl PendingCall {
    fn encode(self) -> io::Result<EncodedHistory> {
        let encoded = match self.body {
            CallBody::Next {
                session,
                tenure,
                op,
                outcome,
            } => encode_next(self.stream, self.invocation, session, tenure, op, outcome)?,
            CallBody::Legacy {
                proposal,
                op,
                outcome,
            } => legacy::encode_legacy(proposal, op, outcome)?,
        };
        Ok(EncodedHistory {
            stream: self.stream,
            invocation: self.invocation,
            request: self.request,
            identity: self.identity,
            encoded,
        })
    }
}

fn encode_next(
    stream: StreamId,
    invocation: usize,
    session: Session,
    tenure: Tenure,
    op: Op,
    outcome: Option<CallOutcome<Result<Value>>>,
) -> io::Result<EncodedCall> {
    #[derive(Deserialize)]
    struct History {
        calls: [EncodedCall; 1],
    }
    let outcome = outcome.ok_or_else(|| io::Error::other("a journal call has no reply"))?;
    let (response, result, resolution) = match outcome {
        CallOutcome::Returned { seq, result } => (seq, result, None),
        CallOutcome::NoReply { seq, reason } => {
            // The contract exporter requires a result to encode the operation.
            (
                seq,
                Err(journal_contract::next::JournalError::Unavailable),
                Some(reason),
            )
        }
    };
    let call = Call {
        session,
        tenure,
        op,
        invocation,
        response,
        result,
    };
    let encoded = export_jsonl(stream, &[call], true);
    let History {
        calls: [mut encoded],
    } = serde_json::from_str(&encoded)?;
    if let Some(reason) = resolution {
        encoded.result = encode_no_reply(reason)?;
    }
    Ok(encoded)
}

#[derive(Serialize)]
struct WireIdentity<'a> {
    identity: &'a str,
    principal: Option<&'a str>,
}

impl<'a> WireIdentity<'a> {
    fn legacy(identity: &'a str) -> Self {
        Self {
            identity,
            principal: None,
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Row<'a> {
    Stream {
        stream: u128,
        role: StreamRole,
        database: Option<u64>,
        limits: StreamLimits,
        members: &'a [StreamMember],
        #[serde(flatten, skip_serializing_if = "Option::is_none")]
        whole_cell: Option<&'a Json>,
    },
    Call {
        stream: u128,
        session: &'a RawValue,
        request: Option<RequestId>,
        op: &'a RawValue,
        #[serde(flatten, skip_serializing_if = "Option::is_none")]
        whole_cell: Option<WireIdentity<'a>>,
    },
    Reply {
        call: usize,
        result: &'a RawValue,
    },
    Rtdb {
        node: u64,
        database: Option<u64>,
        event: &'a RawValue,
        effects: &'a RawValue,
        cause: &'a [ReplyId],
    },
    Copies {
        stream: u128,
        reply: ReplyId,
        records: &'a [DurableRecordCopies],
    },
    Finish,
}

fn write_row(output: &mut impl io::Write, seq: usize, row: impl Serialize) -> io::Result<()> {
    #[derive(Serialize)]
    struct Sequenced<T> {
        seq: usize,
        #[serde(flatten)]
        row: T,
    }

    serde_json::to_writer(&mut *output, &Sequenced { seq, row })?;
    writeln!(output)
}

fn encode_no_reply(reason: NoReplyReason) -> io::Result<Box<RawValue>> {
    Ok(to_raw_value(&json!({"kind":"no_reply", "reason":reason}))?)
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod scenario;
#[cfg(test)]
mod tests;
