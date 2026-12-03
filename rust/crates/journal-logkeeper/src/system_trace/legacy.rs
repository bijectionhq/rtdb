use std::{collections::BTreeSet, io};

use bytes::Bytes;
use legacy_contract as legacy;
use serde::Serialize;
use serde_json::{json, value::to_raw_value};

use super::{
    CallBody, CallOutcome, DurableRecordCopies, EncodedCall, Event, LEGACY_WHOLE_CELL_VERSION,
    PendingCall, ReplyId, RequestId, RowSequence, StreamId, StreamLimits, StreamMember, StreamRole,
    Trace, WholeCellStream, WholeCellTrace, encode_no_reply, invalid,
};

/// A v2 observation of the legacy journal interface.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LegacyOperation {
    Create {
        stream: legacy::StreamId,
    },
    Seal {
        epoch: legacy::Epoch,
    },
    Append {
        epoch: legacy::Epoch,
        at: legacy::Lsn,
        records: Vec<Bytes>,
    },
    Head,
    Read {
        from: legacy::Lsn,
        max: usize,
    },
    Trim {
        epoch: legacy::Epoch,
        through: legacy::Lsn,
    },
    Delete,
}

/// A successful legacy return in its native shape.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum LegacyValue {
    Unit,
    Stream {
        stream: legacy::StreamId,
    },
    Position {
        lsn: legacy::Lsn,
    },
    Page {
        head: legacy::Lsn,
        floor: legacy::Lsn,
        records: Vec<(legacy::Lsn, Bytes)>,
    },
}

impl From<legacy::Page> for LegacyValue {
    fn from(page: legacy::Page) -> Self {
        Self::Page {
            head: page.head,
            floor: page.floor,
            records: page.records,
        }
    }
}

/// The legacy call already recorded on this seed's tape.
pub struct LegacyInvocation<'a> {
    trace: &'a Trace,
    index: usize,
    sequence: RowSequence,
}

impl LegacyInvocation<'_> {
    /// The invocation's row identity for scheduler and port observations.
    pub fn sequence(&self) -> RowSequence {
        self.sequence
    }

    /// Record the returned result and obtain its sequence for RTDB callbacks.
    pub fn returned(self, result: legacy::Result<LegacyValue>) -> io::Result<ReplyId> {
        let mut state = self.trace.state.lock().unwrap();
        let seq = state.rows.len() + 1;
        let CallBody::Legacy { outcome, .. } = &mut state.calls[self.index].body else {
            unreachable!("legacy invocation has legacy journal data");
        };
        if outcome.is_some() {
            return Err(invalid("the invocation already has an outcome"));
        }
        *outcome = Some(CallOutcome::Returned { seq, result });
        state.rows.push(Event::Reply(self.index));
        Ok(ReplyId(seq))
    }
}

impl WholeCellTrace {
    /// Declare a phase-1a stream. Supply the deployment limits and the labels
    /// and zones of the fixture keepers in the genesis ensemble's order.
    pub fn declare_legacy_keeper_stream(
        &self,
        genesis: &legacy::Genesis,
        role: StreamRole,
        database: Option<u64>,
        limits: StreamLimits,
        members: Vec<(legacy_history::KeeperId, StreamMember)>,
    ) -> io::Result<RowSequence> {
        let stream = StreamId(genesis.stream_id().0);
        let genesis = legacy_history::StreamGenesis::parse(genesis).map_err(io::Error::other)?;
        let mut labels = BTreeSet::new();
        if genesis.ensemble.len() != members.len()
            || genesis
                .ensemble
                .iter()
                .zip(&members)
                .any(|(actual, (id, member))| actual.keeper != *id || !labels.insert(member.keeper))
        {
            return Err(invalid("fixture members differ from the legacy genesis"));
        }
        let whole_cell = WholeCellStream {
            version: LEGACY_WHOLE_CELL_VERSION,
            fields: json!({
                "n": genesis.ensemble.len(),
                "segment": { "base": 0, "prev": null },
                "backend": { "kind": "keepers" },
                "authorization": "legacy_identity",
                "writer": null,
                "reader": null,
                "contract": "legacy",
            }),
        };
        Ok(self.trace.record(Event::Stream {
            stream,
            role,
            database,
            limits,
            members: members.into_iter().map(|(_, label)| label).collect(),
            whole_cell: Some(whole_cell),
        }))
    }

    /// Record a legacy invocation before dispatching it to the scheduled journal.
    pub fn legacy_call(
        &self,
        stream: legacy::StreamId,
        identity: &str,
        proposal: u128,
        op: LegacyOperation,
        request: Option<RequestId>,
    ) -> LegacyInvocation<'_> {
        let mut state = self.trace.state.lock().unwrap();
        let invocation = state.rows.len() + 1;
        let index = state.calls.len();
        state.calls.push(PendingCall {
            stream: StreamId(stream.0),
            invocation,
            request,
            identity: Some(identity.to_owned()),
            body: CallBody::Legacy {
                proposal,
                op,
                outcome: None,
            },
        });
        state.rows.push(Event::Call(index));
        LegacyInvocation {
            trace: &self.trace,
            index,
            sequence: RowSequence(invocation),
        }
    }

    /// Record the durable-media snapshot immediately after its successful append reply.
    /// Supply one entry per acknowledged position, with an empty member list for an absent copy.
    pub fn legacy_keeper_copies(
        &self,
        stream: legacy::StreamId,
        reply: ReplyId,
        records: Vec<DurableRecordCopies>,
    ) -> io::Result<RowSequence> {
        self.keeper_copies(StreamId(stream.0), reply, records)
    }
}

pub(super) fn encode_legacy(
    proposal: u128,
    op: LegacyOperation,
    outcome: Option<CallOutcome<legacy::Result<LegacyValue>>>,
) -> io::Result<EncodedCall> {
    #[derive(Serialize)]
    struct LegacySession {
        proposal: u128,
        tenure: &'static str,
        authorized: Option<bool>,
    }
    let session = to_raw_value(&LegacySession {
        proposal,
        tenure: "writer",
        authorized: None,
    })?;
    let op = if matches!(op, LegacyOperation::Head) {
        to_raw_value(&json!({"kind":"head", "mode":"linearizable"}))?
    } else {
        to_raw_value(&op)?
    };
    let result = match outcome.ok_or_else(|| invalid("a legacy journal call has no observation"))? {
        CallOutcome::Returned {
            result: Ok(result), ..
        } => to_raw_value(&result)?,
        CallOutcome::Returned {
            result: Err(error), ..
        } => to_raw_value(&legacy_error(error))?,
        CallOutcome::NoReply { reason, .. } => encode_no_reply(reason)?,
    };
    Ok(EncodedCall {
        session,
        op,
        result,
    })
}

fn legacy_error(error: legacy::JournalError) -> serde_json::Value {
    use legacy::JournalError::*;
    match error {
        Fenced { current } => json!({"kind":"fenced", "current":current.0}),
        Conflict { head } => json!({"kind":"conflict", "head":head.0}),
        Trimmed { floor } => json!({"kind":"trimmed", "floor":floor.0}),
        TooLarge { max } => json!({"kind":"too_large", "max":max}),
        Full { floor } => json!({"kind":"full", "floor":floor.0}),
        Deleted => json!({"kind":"deleted"}),
        NotFound => json!({"kind":"not_found"}),
        Unavailable => json!({"kind":"unavailable"}),
        Corrupted => json!({"kind":"corrupted"}),
    }
}
