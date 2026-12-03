use std::{
    collections::{BTreeMap, BTreeSet},
    io,
};

use journal_history::kernel;
use serde::Serialize;
use serde_json::{
    json,
    value::{RawValue, to_raw_value},
};

use super::{
    CallBody, CallOutcome, Event, LEGACY_WHOLE_CELL_VERSION, LegacyOperation, LegacyValue, Mut, Op,
    ReplyId, RowSequence, RtdbRow, SCOPED_TRACE_VERSION, Session, StreamId, StreamLimits,
    StreamMember, StreamRole, Tenure, Trace, Traced, Value, WholeCellStream, WholeCellTrace,
    invalid,
};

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

impl WholeCellTrace {
    pub fn new(seed: u64) -> Self {
        Self {
            trace: Trace::new(seed),
        }
    }

    /// Declare a keeper stream from its first segment's genesis.
    /// Supply the fixture's keeper labels in genesis order.
    pub fn declare_keeper_stream(
        &self,
        genesis: &kernel::Genesis,
        role: StreamRole,
        database: Option<u64>,
        members: Vec<StreamMember>,
    ) -> io::Result<RowSequence> {
        if genesis.prev.is_some() || genesis.base.0 != 0 {
            return Err(invalid(
                "a keeper stream declaration needs the first segment genesis",
            ));
        }
        let stream = genesis.log_id();
        let mut labels = BTreeSet::new();
        if genesis.members.len() != members.len()
            || genesis
                .members
                .iter()
                .zip(&members)
                .any(|((_, zone), member)| *zone != member.zone || !labels.insert(member.keeper))
        {
            return Err(invalid("fixture members differ from the keeper genesis"));
        }
        let params = genesis.params;
        let whole_cell = WholeCellStream {
            version: SCOPED_TRACE_VERSION,
            fields: json!({
                "n": params.n,
                "segment": { "base": 0, "prev": null },
                "backend": { "kind": "keepers" },
                "authorization": "scope",
                "writer": genesis.writer_scope,
                "reader": genesis.reader_scope,
                "contract": "next",
            }),
        };
        Ok(self.trace.record(Event::Stream {
            stream,
            role,
            database,
            limits: StreamLimits {
                max_record_bytes: params.max_record_bytes as usize,
                max_append_bytes: params.max_batch_bytes as usize,
                quota_bytes: params.quota_bytes,
            },
            members,
            whole_cell: Some(whole_cell),
        }))
    }

    /// Trace a session with the process identity observed at the journal boundary.
    pub fn session<'a, T: ?Sized>(
        &'a self,
        journal: &'a T,
        identity: &'a str,
        session: Session,
        tenure: Tenure,
    ) -> Traced<'a, T> {
        Traced {
            identity: Some(identity),
            ..self.trace.session(journal, session, tenure)
        }
    }

    /// Find outstanding calls after the scheduler has stopped a caller.
    pub fn pending_invocations(&self, proposal: u128) -> Vec<PendingInvocation> {
        let state = self.trace.state.lock().unwrap();
        state
            .calls
            .iter()
            .filter_map(|call| {
                let pending = match &call.body {
                    CallBody::Next {
                        session, outcome, ..
                    } => session.proposal == proposal && outcome.is_none(),
                    CallBody::Legacy {
                        proposal: candidate,
                        outcome,
                        ..
                    } => *candidate == proposal && outcome.is_none(),
                };
                pending.then_some(PendingInvocation {
                    call: RowSequence(call.invocation),
                    stream: call.stream.0,
                    proposal,
                })
            })
            .collect()
    }

    /// Record the scheduler's observation after it drops the caller's future.
    /// The journal operation may already have taken effect.
    pub fn no_reply(&self, call: RowSequence, reason: NoReplyReason) -> io::Result<RowSequence> {
        let mut state = self.trace.state.lock().unwrap();
        let seq = state.rows.len() + 1;
        let Some(Event::Call(index)) = state.rows.get(call.0 - 1) else {
            return Err(invalid("no-reply resolution requires an invocation"));
        };
        let index = *index;
        match &mut state.calls[index].body {
            CallBody::Next { outcome, .. } if outcome.is_none() => {
                *outcome = Some(CallOutcome::NoReply { seq, reason });
            }
            CallBody::Legacy { outcome, .. } if outcome.is_none() => {
                *outcome = Some(CallOutcome::NoReply { seq, reason });
            }
            _ => return Err(invalid("the invocation already has an outcome")),
        }
        state.rows.push(Event::Reply(index));
        Ok(RowSequence(seq))
    }

    /// Record the actual durable-media snapshot immediately after a successful keeper append.
    /// Supply one entry per acknowledged position. A missing copy is represented by an empty member list.
    pub fn keeper_copies(
        &self,
        stream: StreamId,
        reply: ReplyId,
        records: Vec<DurableRecordCopies>,
    ) -> io::Result<RowSequence> {
        let mut state = self.trace.state.lock().unwrap();
        let Some(Event::Reply(index)) = state.rows.last() else {
            return Err(invalid("copy evidence must follow its append reply"));
        };
        let call = &state.calls[*index];
        let Some((response, at, size)) = successful_append(&call.body) else {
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
        self.trace.rtdb(node, database, event, effects, cause)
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
        Ok(self.trace.record(Event::Observation(fields)))
    }

    /// Write legacy-only seeds as v2 and seeds with scoped journal observations as v3.
    pub fn write(self, output: impl io::Write) -> io::Result<()> {
        let version = {
            let state = self.trace.state.lock().unwrap();
            let scoped = state
                .calls
                .iter()
                .any(|call| matches!(&call.body, CallBody::Next { .. }))
                || state.rows.iter().any(|row| {
                    matches!(
                        row,
                        Event::Stream {
                            whole_cell: Some(WholeCellStream {
                                version: SCOPED_TRACE_VERSION,
                                ..
                            }),
                            ..
                        }
                    )
                });
            if scoped {
                SCOPED_TRACE_VERSION
            } else {
                LEGACY_WHOLE_CELL_VERSION
            }
        };
        self.trace.write_version(version, output)
    }
}

fn successful_append(body: &CallBody) -> Option<(usize, u64, u64)> {
    match body {
        CallBody::Next {
            op: Op::Mutation(Mut::Append(_, at, _)),
            outcome:
                Some(CallOutcome::Returned {
                    seq,
                    result: Ok(Value::Position(size)),
                }),
            ..
        } => Some((*seq, at.0, size.0)),
        CallBody::Legacy {
            op: LegacyOperation::Append { at, .. },
            outcome:
                Some(CallOutcome::Returned {
                    seq,
                    result: Ok(LegacyValue::Position { lsn }),
                }),
            ..
        } => Some((*seq, at.0, lsn.0)),
        _ => None,
    }
}
