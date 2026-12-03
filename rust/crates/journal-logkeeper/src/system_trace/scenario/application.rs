use std::{io, sync::Arc, time::Duration};

use bytes::{BufMut, Bytes, BytesMut};
use rtdb_fold::{
    Delivery, Folded, Machine, Stepped,
    digest::{chain_link, stored_frame_digest},
};
use rtdb_tenure::{
    port::{AppendError, Epoch as RtdbEpoch, Head, Plan, Pos, TenureKind},
    session::{self, Effect, Event, Group, Phase, Session},
};
use rtdb_types::{
    Timestamp,
    kernel::{Batch, Entry, Framed, Header, Incarnation, StoredEntry},
};
use serde_json::{Value as Json, json};

use crate::{
    Epoch, Genesis, HeadLin, Journal, JournalError, Lsn, Mode, Reader, Record, StreamId, Tenure,
    confirm_serving,
    system_trace::{
        Limits, Recorded, ReplyId, RtdbRow, Session as ContractSession, StreamMember, StreamRole,
        Trace, Traced,
    },
    testing::{Call, Fault, FaultJournal},
};

const NODE: u64 = 0;
const DATABASE: u64 = 0;
const TRACE_FRAME_BYTES: usize = 48;

pub(super) async fn run(
    trace: &Trace,
    journal: Arc<dyn Journal>,
    session: ContractSession,
    genesis: Genesis,
    members: Vec<StreamMember>,
    seed: u64,
) -> io::Result<()> {
    let stream = genesis.stream_id();
    let spec = genesis.spec();
    let journal = FaultJournal::new(journal);
    let writer = trace.session(&journal, session, Tenure::Writer);
    trace.declare_stream(
        stream,
        StreamRole::Application,
        Some(DATABASE),
        Limits {
            max_record_bytes: spec.max_record_bytes as usize,
            max_append_bytes: spec.max_batch_bytes as usize,
            quota_bytes: spec.quota_bytes,
        },
        members,
    );
    let created = writer
        .create(genesis)
        .await
        .result
        .map_err(io::Error::other)?;
    assert_eq!(created, stream);
    trace.rtdb(NODE, None, &json!({"kind":"restart"}), &json!([]), &[])?;

    let state = Session::follower(RtdbEpoch(0), Pos(0), None);
    let (state, row, effects) = transition(
        trace,
        state,
        Event::Plan(Plan::Claim),
        json!({"kind":"claim"}),
        &[],
    )?;
    let [Effect::Claim { epoch }] = effects.as_slice() else {
        return Err(invalid("no initial claim"));
    };
    let epoch = *epoch;
    let claim = writer
        .claim(stream, Epoch(epoch.0), Tenure::Writer, Some(row.request(0)))
        .await;
    let cover = claim.result.map_err(io::Error::other)?;
    let head = writer.head(stream, Mode::Linearizable, None).await;
    let view = head.result.map_err(io::Error::other)?;
    confirm_serving(Epoch(epoch.0), cover, HeadLin::from(view)).map_err(io::Error::other)?;
    let (state, _, effects) = transition(
        trace,
        state,
        Event::Claimed {
            epoch,
            cover: Pos(cover.0),
        },
        json!({"kind":"claimed"}),
        &[claim.reply, head.reply],
    )?;
    assert_eq!(effects, [Effect::LedgerInstall { epoch }]);

    let incarnation = Incarnation(stored_frame_digest(&stream.0.to_be_bytes()));
    let mut ledger = Ledger {
        revision: 0,
        state: rtdb_reclaim::State::new(incarnation),
    };
    let expected_revision = ledger.revision;
    let installed = ledger.compare_and_install(expected_revision, epoch)?;
    let (state, _, effects) = transition(
        trace,
        state,
        Event::LedgerInstalled { epoch: installed },
        json!({"kind":"ledger_installed", "epoch":installed.0, "expected_revision":expected_revision, "revision":ledger.revision}),
        &[],
    )?;
    assert!(matches!(
        effects.as_slice(),
        [Effect::Serve { cover: Pos(0), .. }]
    ));

    let fold = Folded::start(incarnation, Prefix::default());
    let basis = state.applied();
    let last = Pos(basis.0 + seed / 3 % 3 + 1);
    let payloads = encode_group(&fold, basis, last, seed);
    let mut bytes = BytesMut::new();
    for payload in &payloads {
        bytes.extend_from_slice(payload);
    }
    let digest = stored_frame_digest(&bytes);
    let group = Group::new(basis, last, digest).ok_or_else(|| invalid("empty submission"))?;
    let raw: Vec<&[u8]> = payloads.iter().map(Bytes::as_ref).collect();
    let (state, row, effects) = transition(
        trace,
        state,
        Event::Submitted(group),
        json!({"kind":"submit", "basis":basis.0, "records":raw, "digest":digest}),
        &[],
    )?;
    let [
        Effect::Append {
            epoch,
            at,
            group: issued,
        },
    ] = effects.as_slice()
    else {
        return Err(invalid("no append from the installed writer"));
    };
    assert_eq!(*issued, group);
    let epoch = *epoch;
    let at = *at;
    let fault = match seed % 3 {
        0 => Some(Fault::DropReply),
        1 => Some(Fault::Unavailable),
        _ => None,
    };
    if let Some(fault) = fault {
        journal.inject(Call::Append, fault);
    }
    let append = writer
        .append(
            stream,
            Epoch(epoch.0),
            Lsn(at.0),
            payloads.iter().cloned().map(Record::plain).collect(),
            Some(row.request(0)),
        )
        .await;
    match seed % 3 {
        0 | 1 => assert_eq!(append.result, Err(JournalError::Unavailable)),
        _ => assert_eq!(append.result, Ok(Lsn(last.0))),
    }
    let (state, row, effects) = append_reply(trace, state, epoch, at, group, append)?;
    let (state, fold, replies) = match effects.as_slice() {
        [] => {
            let (fold, replies) = replay(&writer, stream, fold, &payloads).await?;
            (state, fold, replies)
        }
        [
            Effect::Confirm {
                epoch: same_epoch,
                group: pending,
            },
        ] if *same_epoch == epoch && *pending == group => {
            confirm(
                trace, &writer, stream, state, fold, group, &payloads, epoch, row,
            )
            .await?
        }
        _ => return Err(invalid("unexpected append reply transition")),
    };
    assert_eq!(
        journal.calls(Call::Append),
        if seed % 3 == 1 { 2 } else { 1 }
    );
    let through = Pos(fold.cursor().cut());
    assert_eq!(through, last);
    let stamp = fold.machine().stamp;
    let (state, _, effects) = transition(
        trace,
        state,
        Event::Applied { through, stamp },
        json!({"kind":"applied", "through":through.0}),
        &replies,
    )?;
    assert_eq!(effects, [Effect::Ack { group }]);

    let (state, row, effects) = transition(
        trace,
        state,
        Event::Plan(Plan::Release {
            to: None,
            retire: true,
        }),
        json!({"kind":"release", "to":null, "retire":true}),
        &[],
    )?;
    assert_eq!(effects, [Effect::Demote, Effect::End { epoch, at: last }]);
    assert_eq!(state.installed_writer(), None);
    let response = writer
        .end(
            stream,
            Epoch(epoch.0),
            Lsn(last.0),
            false,
            Some(row.request(1)),
        )
        .await;
    response.result.map_err(io::Error::other)?;
    let head = writer.head(stream, Mode::Linearizable, None).await;
    let ended = head.result.map_err(io::Error::other)?;
    assert!(ended.ended);
    assert_eq!(ended.head, Lsn(last.0));
    let (state, _, effects) = transition(
        trace,
        state,
        Event::Ended { epoch, at: last },
        json!({"kind":"ended"}),
        &[response.reply, head.reply],
    )?;
    assert!(effects.is_empty());
    assert_eq!(state.phase(), Phase::Ended);
    Ok(())
}

fn append_reply(
    trace: &Trace,
    state: Session<u64>,
    epoch: RtdbEpoch,
    at: Pos,
    group: Group,
    append: Recorded<Lsn>,
) -> io::Result<(Session<u64>, RtdbRow, Vec<Effect<u64>>)> {
    let digest = group.digest();
    let completion = match append.result {
        Ok(size) if Pos(size.0) == group.last() => Event::Committed {
            epoch,
            at,
            last: Pos(size.0),
            digest,
        },
        Ok(_) => return Err(invalid("append acknowledged a different submission extent")),
        Err(JournalError::Unavailable) => Event::AppendFailed {
            epoch,
            at,
            digest,
            error: AppendError::Unavailable,
        },
        Err(error) => return Err(io::Error::other(error)),
    };
    transition(
        trace,
        state,
        completion,
        json!({"kind":"append_reply"}),
        &[append.reply],
    )
}

async fn confirm(
    trace: &Trace,
    writer: &Traced<'_, impl Journal>,
    stream: StreamId,
    state: Session<u64>,
    fold: Folded<Prefix>,
    group: Group,
    records: &[Bytes],
    epoch: RtdbEpoch,
    origin: RtdbRow,
) -> io::Result<(Session<u64>, Folded<Prefix>, Vec<ReplyId>)> {
    let response = writer
        .head(stream, Mode::Linearizable, Some(origin.request(0)))
        .await;
    let view = HeadLin::from(response.result.map_err(io::Error::other)?);
    let position = Pos(view.head.0);
    if !view.holds(Epoch(epoch.0)) || position < group.basis() || position > group.last() {
        return Err(invalid("uncertain append lacks an owned committed view"));
    }
    let count = usize::try_from(position.0 - group.basis().0).map_err(io::Error::other)?;
    let (prefix, remaining) = records.split_at(count);
    let (fold, mut replies) = replay(writer, stream, fold, prefix).await?;
    let causes: Vec<_> = std::iter::once(response.reply)
        .chain(replies.iter().copied())
        .collect();
    let matched = Pos(fold.cursor().cut());
    let (state, row, effects) = transition(
        trace,
        state,
        Event::Confirmed {
            epoch,
            head: Head {
                head: position,
                epoch,
                tenure: Some(TenureKind::Writer),
                mine: true,
                ended: false,
            },
            digest: group.digest(),
            matched_through: Some(matched),
        },
        json!({"kind":"confirmed"}),
        &causes,
    )?;
    match effects.as_slice() {
        [] if remaining.is_empty() => Ok((state, fold, replies)),
        [
            Effect::Resend {
                epoch: same_epoch,
                at,
                group: same_group,
            },
        ] if *same_epoch == epoch && *same_group == group && at.0 == matched.0 + 1 => {
            let appended = writer
                .append(
                    stream,
                    Epoch(epoch.0),
                    Lsn(at.0),
                    remaining.iter().cloned().map(Record::plain).collect(),
                    Some(row.request(0)),
                )
                .await;
            let (state, _, effects) = append_reply(trace, state, epoch, *at, group, appended)?;
            assert!(effects.is_empty());
            let (fold, suffix) = replay(writer, stream, fold, remaining).await?;
            replies.extend(suffix);
            Ok((state, fold, replies))
        }
        _ => Err(invalid("confirmation produced an unexpected retry")),
    }
}

fn transition(
    trace: &Trace,
    state: Session<u64>,
    event: Event<u64>,
    wire: Json,
    cause: &[ReplyId],
) -> io::Result<(Session<u64>, RtdbRow, Vec<Effect<u64>>)> {
    let (state, effects) = session::step(state, event);
    let emitted = effects.iter().map(effect).collect::<io::Result<Vec<_>>>()?;
    let row = trace.rtdb(NODE, Some(DATABASE), &wire, &emitted, cause)?;
    Ok((state, row, effects))
}

fn effect(effect: &Effect<u64>) -> io::Result<Json> {
    Ok(match effect {
        Effect::Claim { epoch } => json!({"kind":"claim", "epoch":epoch.0}),
        Effect::LedgerInstall { epoch } => json!({"kind":"ledger_install", "epoch":epoch.0}),
        Effect::Serve { cover, .. } => json!({"kind":"serve", "cover":cover.0}),
        Effect::ReadThrough { through } => json!({"kind":"read_through", "through":through.0}),
        Effect::Append { epoch, at, .. } => json!({"kind":"append", "epoch":epoch.0, "at":at.0}),
        Effect::Resend { epoch, at, .. } => json!({"kind":"resend", "epoch":epoch.0, "at":at.0}),
        Effect::Confirm { epoch, .. } => json!({"kind":"confirm", "epoch":epoch.0}),
        Effect::Ack { group } => json!({"kind":"ack", "through":group.last().0}),
        Effect::Demote => json!({"kind":"demote"}),
        Effect::End { epoch, at } => json!({"kind":"end", "epoch":epoch.0, "at":at.0}),
        effect => return Err(invalid(format!("unmodeled system trace effect {effect:?}"))),
    })
}

struct Ledger {
    revision: u64,
    state: rtdb_reclaim::State,
}

impl Ledger {
    fn compare_and_install(&mut self, expected: u64, epoch: RtdbEpoch) -> io::Result<RtdbEpoch> {
        if self.revision != expected {
            return Err(invalid("ledger revision changed before install"));
        }
        let state = rtdb_reclaim::install(&self.state, epoch.0)
            .map_err(|error| io::Error::other(format!("ledger install refused: {error:?}")))?;
        let installed = state
            .epoch()
            .ok_or_else(|| invalid("ledger install omitted the epoch"))?;
        let revision = expected
            .checked_add(1)
            .ok_or_else(|| invalid("ledger revision exhausted"))?;
        *self = Self { revision, state };
        Ok(RtdbEpoch(installed))
    }
}

#[derive(Debug, Default)]
struct Prefix {
    stamp: Option<Timestamp>,
}

impl Machine for Prefix {
    type Value = ();
    type Prepared = Timestamp;
    type Retry = ();
    type Invalid = ();

    fn prepare(&self, batch: &Batch<()>) -> Result<Timestamp, ()> {
        Ok(batch.t_c())
    }

    fn apply(mut self, _: Pos, stamp: Timestamp) -> Result<Self, ()> {
        if self.stamp.is_some_and(|previous| stamp <= previous) {
            return Err(());
        }
        self.stamp = Some(stamp);
        Ok(self)
    }
}

async fn replay(
    journal: &Traced<'_, impl Reader>,
    stream: StreamId,
    mut fold: Folded<Prefix>,
    payloads: &[Bytes],
) -> io::Result<(Folded<Prefix>, Vec<ReplyId>)> {
    let mut remaining = payloads;
    let mut replies = Vec::new();
    while !remaining.is_empty() {
        let from = Lsn(fold.cursor().cut() + 1);
        let read = journal
            .read(stream, from, remaining.len(), Duration::from_secs(2))
            .await;
        let page = read.result.map_err(io::Error::other)?;
        if page.records.is_empty() || page.records.len() > remaining.len() {
            return Err(invalid("read-back did not cover the committed batch"));
        }
        for ((pos, raw), original) in page.records.iter().zip(remaining) {
            if raw != original {
                return Err(invalid("read-back bytes differ from the committed batch"));
            }
            let frame = decode(Pos(pos.0), raw)?;
            let (next, outcome) = rtdb_fold::step(fold, &Delivery::Admitted(frame))
                .map_err(|_| invalid("committed batch was refused by the RTDB fold"))?;
            assert!(matches!(outcome, Stepped::AppliedBatch));
            fold = next;
        }
        remaining = &remaining[page.records.len()..];
        replies.push(read.reply);
    }
    Ok((fold, replies))
}

fn encode_group(fold: &Folded<Prefix>, basis: Pos, last: Pos, seed: u64) -> Vec<Bytes> {
    let cursor = fold.cursor();
    let mut previous = cursor.chain();
    (basis.0 + 1..=last.0)
        .map(|at| {
            let stamp = Timestamp(((seed & 0x7fff_ffff) << 3) as i64 + at as i64);
            let header = Header {
                prev: previous,
                replay_from: cursor.replay_from().map(Pos),
            };
            let bytes = encode(header, stamp);
            previous = chain_link(previous, stored_frame_digest(&bytes));
            bytes
        })
        .collect()
}

fn encode(header: Header, stamp: Timestamp) -> Bytes {
    let mut bytes = BytesMut::with_capacity(TRACE_FRAME_BYTES);
    bytes.put_slice(&header.prev);
    bytes.put_u64(header.replay_from.map_or(0, |pos| pos.0));
    bytes.put_i64(stamp.0);
    bytes.freeze()
}

fn decode(at: Pos, bytes: &[u8]) -> io::Result<Framed<()>> {
    let raw: &[u8; TRACE_FRAME_BYTES] = bytes
        .try_into()
        .map_err(|_| invalid("bad trace batch length"))?;
    let previous = raw[..32].try_into().unwrap();
    let replay = u64::from_be_bytes(raw[32..40].try_into().unwrap());
    let time = i64::from_be_bytes(raw[40..].try_into().unwrap());
    Ok(Framed {
        at,
        header: Header {
            prev: previous,
            replay_from: (replay != 0).then_some(Pos(replay)),
        },
        stored: StoredEntry {
            entry: Entry::Batch(Batch {
                t: Timestamp(time),
                ops: vec![],
                key: None,
                intake: None,
            }),
            digest: stored_frame_digest(bytes),
        },
    })
}

fn invalid(message: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}
