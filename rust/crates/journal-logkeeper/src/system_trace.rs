//! Record the journal boundary of a deterministic whole-cell simulation.

use std::{collections::BTreeMap, io, sync::Mutex};

use serde::Serialize;
use serde_json::{
    Value as Json, json,
    value::{RawValue, to_raw_value},
};

mod legacy;
pub use legacy::{LegacyInvocation, LegacyOperation, LegacyValue};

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

/// A durable media observation for one acknowledged append position.
#[derive(Serialize)]
pub struct DurableRecordCopies {
    pub position: u64,
    pub members: Vec<StreamMember>,
}

/// A scheduler observation that the caller stopped waiting.
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NoReplyReason {
    Cancelled,
    ProcessLost,
}

/// An invocation still awaiting a reply or scheduler resolution.
pub struct PendingInvocation {
    pub call: RowSequence,
    pub stream: u128,
    pub proposal: u128,
}

/// The ordered observations of one deterministic seed.
pub struct WholeCellTrace {
    seed: u64,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    rows: Vec<Event>,
    calls: Vec<PendingCall>,
}

struct PendingCall {
    stream: u128,
    invocation: usize,
    request: Option<RequestId>,
    identity: String,
    proposal: u128,
    op: LegacyOperation,
    outcome: Option<CallOutcome<journal_contract::Result<LegacyValue>>>,
}

enum CallOutcome<T> {
    Returned { seq: usize, result: T },
    NoReply { reason: NoReplyReason },
}

enum Event {
    Stream {
        stream: u128,
        role: StreamRole,
        database: Option<u64>,
        limits: StreamLimits,
        members: Vec<StreamMember>,
        whole_cell: Json,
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
        stream: u128,
        reply: ReplyId,
        records: Vec<DurableRecordCopies>,
    },
    Observation(BTreeMap<String, Box<RawValue>>),
}

impl WholeCellTrace {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            state: Mutex::default(),
        }
    }

    /// Find outstanding calls after the scheduler has stopped a caller.
    pub fn pending_invocations(&self, proposal: u128) -> Vec<PendingInvocation> {
        let state = self.state.lock().unwrap();
        state
            .calls
            .iter()
            .filter_map(|call| {
                let pending = call.proposal == proposal && call.outcome.is_none();
                pending.then_some(PendingInvocation {
                    call: RowSequence(call.invocation),
                    stream: call.stream,
                    proposal,
                })
            })
            .collect()
    }

    /// Record the scheduler's resolution of a call whose caller stopped waiting.
    pub fn no_reply(&self, call: RowSequence, reason: NoReplyReason) -> io::Result<RowSequence> {
        let mut state = self.state.lock().unwrap();
        let seq = state.rows.len() + 1;
        let Some(Event::Call(index)) = state.rows.get(call.0 - 1) else {
            return Err(invalid("no-reply resolution requires an invocation"));
        };
        let index = *index;
        let outcome = &mut state.calls[index].outcome;
        if outcome.is_some() {
            return Err(invalid("the invocation already has an outcome"));
        }
        *outcome = Some(CallOutcome::NoReply { reason });
        state.rows.push(Event::Reply(index));
        Ok(RowSequence(seq))
    }

    fn keeper_copies(
        &self,
        stream: u128,
        reply: ReplyId,
        records: Vec<DurableRecordCopies>,
    ) -> io::Result<RowSequence> {
        let mut state = self.state.lock().unwrap();
        let Some(Event::Reply(index)) = state.rows.last() else {
            return Err(invalid("copy evidence must follow its append reply"));
        };
        let call = &state.calls[*index];
        let Some((response, at, size)) = call.successful_append() else {
            return Err(invalid("copy evidence requires a successful append reply"));
        };
        if response != reply.0 || call.stream != stream {
            return Err(invalid("copy evidence identifies another append reply"));
        }
        let positions = records.iter().map(|record| record.position);
        if size < at || !Iterator::eq(at..=size, positions) {
            return Err(invalid(
                "copy evidence does not cover the acknowledged positions",
            ));
        }
        state.rows.push(Event::Copies {
            stream,
            reply,
            records,
        });
        Ok(RowSequence(state.rows.len()))
    }

    /// Record an RTDB transition and the ordered journal replies it consumed.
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

    /// Record a cell-owned observation on the same sequence as the journal calls.
    /// Supply the format's tagged object with its observed fields and causal row references.
    pub fn observe(&self, row: &impl Serialize) -> io::Result<RowSequence> {
        let encoded = to_raw_value(row)?;
        let fields: BTreeMap<String, Box<RawValue>> = serde_json::from_str(encoded.get())?;
        let kind: String = serde_json::from_str(
            fields
                .get("kind")
                .ok_or_else(|| invalid("an observation needs a kind"))?
                .get(),
        )?;
        if fields.contains_key("seq")
            || !matches!(
                kind.as_str(),
                "phase"
                    | "fault"
                    | "object"
                    | "route"
                    | "key"
                    | "clock"
                    | "request"
                    | "answer"
                    | "resource"
                    | "canary"
                    | "preamble"
            )
        {
            return Err(invalid(
                "an observation cannot set a boundary row or sequence",
            ));
        }
        Ok(self.record(Event::Observation(fields)))
    }

    fn record(&self, event: Event) -> RowSequence {
        let mut state = self.state.lock().unwrap();
        state.rows.push(event);
        RowSequence(state.rows.len())
    }

    /// Write a complete seed in the whole-cell trace format.
    /// A pending invocation needs a native reply or a scheduler resolution before writing.
    pub fn write(self, mut output: impl io::Write) -> io::Result<()> {
        let State { rows, calls } = self.state.into_inner().unwrap();
        let histories = calls
            .into_iter()
            .map(PendingCall::encode)
            .collect::<io::Result<Vec<_>>>()?;
        writeln!(
            output,
            "{{\"kind\":\"start\",\"version\":2,\"seed\":{}}}",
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
                        stream,
                        role,
                        database,
                        limits,
                        members: &members,
                        whole_cell: &whole_cell,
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
                            stream: *stream,
                            session,
                            request: *request,
                            op,
                            identity,
                            principal: None,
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
                        stream,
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

struct EncodedCall {
    session: Box<RawValue>,
    op: Box<RawValue>,
    result: Box<RawValue>,
}

struct EncodedHistory {
    stream: u128,
    invocation: usize,
    request: Option<RequestId>,
    identity: String,
    encoded: EncodedCall,
}

impl PendingCall {
    fn encode(self) -> io::Result<EncodedHistory> {
        let encoded = legacy::encode_legacy(self.proposal, self.op, self.outcome)?;
        Ok(EncodedHistory {
            stream: self.stream,
            invocation: self.invocation,
            request: self.request,
            identity: self.identity,
            encoded,
        })
    }

    fn successful_append(&self) -> Option<(usize, u64, u64)> {
        let LegacyOperation::Append { at, .. } = &self.op else {
            return None;
        };
        let Some(CallOutcome::Returned {
            seq,
            result: Ok(LegacyValue::Position { lsn }),
        }) = &self.outcome
        else {
            return None;
        };
        Some((*seq, at.0, lsn.0))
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
        #[serde(flatten)]
        whole_cell: &'a Json,
    },
    Call {
        stream: u128,
        session: &'a RawValue,
        request: Option<RequestId>,
        op: &'a RawValue,
        identity: &'a str,
        principal: Option<&'a str>,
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
mod tests;
