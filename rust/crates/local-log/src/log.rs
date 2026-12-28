//! The decision log of one database, over a segment writer that this opening holds.
//!
//! Every opening seals a segment of its own, so the end of all earlier ones is fixed before the first decision is read. The
//! first record of a segment is an opening frame, which names the tip that the segment goes on from. Every other record is one
//! whole decision with its kind and its place in the signed header.
//!
//! A checkpoint ends the segment, and the next one names it as the place where recovery starts. What is below is then erased:
//! the keys of the segments first, their records next, and the call returns once the keeper has signed that they are gone.
use std::{io, sync::Arc, time::Duration};

use bijection_effects::Entropy;
use {logkeeper_proto::{
    AppendExpectation, AppendSettlement, Birth, Head, HeadReads as _, Heads as _, NamedCheckpoint, Next, Predecessor,
    Cause as LogRefusal, SealEnvelope, SegmentReads as _, SegmentRef, WriteFailure, Writer,
}, logkeeper_contract::{Checkpoint, HeadVersion, LogId, LogRef, Lsn, MAX_APPEND_BYTES, MAX_APPEND_RECORDS, Record, SegmentId, root_digest}, logkeeper_primitives::Key32};
use logkeeper_local::{InstallationId, LocalLog};
use rtdb_log::{AppendBatch, AppendOutcome, NotSubmitted, PendingCommit, RtdbLog, StorageRefusal, WriterPort};
use rtdb_frame_evidence::{certificate::SealedFrame, decision_log::{Claim, Decision, DecisionLog, Refusal, Replay, ReplayLog, ReplayedLog, Settled, Tip}, frame_header::{DecisionKind, FrameOpening, LocalPlace}};
use zeroize::Zeroizing;

use crate::{
    client::{Client, Opening},
    images::{Basis, Images, Proven, Retirement, Root},
    record::{self, Frame, OVERHEAD},
    site::{Session, Site},
};

mod log_w33_step;
mod log_w41_step;
use log_w33_step::{self as step, Admission, Barrier, Delivery, Failure, Reach, Said, Unsent};
use log_w41_step::{has_moved, is_whole};

/// From here on a checkpoint is due. A settlement walks back over at most 64 segments.
const MANY_SEGMENTS: usize = 32;
const MANY_RECORDS: u64 = 1 << 14;
const MANY_BYTES: u64 = 64 << 20;
/// How often one append waits for room, and one seal for the silence of the last writer.
const ATTEMPTS: usize = 64;
/// A keeper that says nothing for this long leaves the outcome unknown. The caller has a thread that waits.
const ANSWER: Duration = Duration::from_secs(10);
const PAGE: usize = 1024;

fn invalid(message: &'static str) -> io::Error { io::Error::new(io::ErrorKind::InvalidData, message) }

fn before(at: Lsn) -> io::Result<Lsn> {
    step::position_before(at.0).map(Lsn).ok_or_else(|| invalid("no position before the first"))
}

fn after(at: Lsn, count: usize) -> io::Result<Lsn> {
    step::position_after(at.0, count).map(Lsn).ok_or_else(|| invalid("the log is full"))
}

/// An ended segment with records, up to the first position of the next one.
struct Span {
    segment: SegmentRef,
    next: Lsn,
}

/// The newest frame that shows a version was committed. It is always in the writer's segment, which starts with one.
struct Shown {
    at: Lsn,
    tip: Tip,
    opening: FrameOpening,
}

struct Waiting {
    kind: DecisionKind,
    tip: Tip,
    body: Vec<u8>,
}

/// The segment that this opening writes.
struct Tenure {
    writer: Box<dyn Writer>,
    /// The position of the next record.
    next: Lsn,
    shown: Shown,
}

/// The typed decisions of one database.
pub struct EmbeddedLog {
    /// Gone once an outcome is unknown, or the log refused an append.
    tenure: Option<Tenure>,
    unsettled: Option<Box<Claim>>,
    client: Client,
    log_ref: LogRef,
    entropy: Arc<dyn Entropy>,
    images: Images,
    root: Root,
    root_tip: Tip,
    /// The plain text of the whole database.
    image: Zeroizing<Vec<u8>>,
    /// Behind the root, oldest first.
    spans: Vec<Span>,
    tip: Tip,
    waiting: Vec<Waiting>,
    waiting_bytes: usize,
    /// What this opening appended since the root.
    appended: u64,
    /// Last, so that no other opening starts before this one let go of everything.
    session: Session,
}

/// What an opening finds behind the head.
struct Found {
    version: HeadVersion,
    /// Newest first, down to the segment after the root.
    segments: Vec<SegmentRef>,
    /// What the oldest of them starts from.
    root: Basis,
}

pub struct Opened {
    pub log: EmbeddedLog,
    pub client: Client,
}

/// The selected root and the head that selected it. Keep the exclusive
/// image turn through replay, publication and any interrupted retirement.
pub struct Prepared {
    log: EmbeddedLog,
    found: Found,
    site: Site,
}

/// The successor is still empty. Drop its writer before closing the client
/// if the database rejects the recovered projection.
pub struct Replayed {
    writer: Box<dyn Writer>,
    log: EmbeddedLog,
    basis: Basis,
    /// The segment that ended at the root.
    covered: Option<SegmentId>,
    site: Site,
}

/// Creates the log over `image` at `tip`.
pub fn create(
    site: Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: rtdb_effects::Effects, tip: Tip, image: &[u8],
) -> io::Result<Opened> {
    let client = connect(&site, id, key, installation, effects.clone(), Opening::Create)?;
    let images = Images::new(site.files.clone(), client.clone(), id, effects.entropy().clone());
    let digest = root_digest(&images.write_birth(tip, image)?.bytes);
    let born = client.run(move |log| async move {
        let log_ref = log_ref(&log, id);
        log.birth(&log_ref, Birth::empty(digest)).await
    })?.map_err(io::Error::other)?;
    let found = Found { version: born.version, segments: Vec::new(), root: Basis::Birth(digest) };
    let prepared = Prepared::new(client.clone(), images, id, effects.entropy().clone(), site, found)?;
    if prepared.log.root_tip != tip { return Err(invalid("the new log is not empty")); }
    let (log, site) = prepared.replay(&mut |_| Err(invalid("the new log is not empty")))?.finish()?;
    site.created()?;
    Ok(Opened { log, client })
}

/// Finds the root and the segments of an existing log. Nothing is fenced before [`ReplayLog::replay`].
pub fn open(
    site: Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: rtdb_effects::Effects,
) -> io::Result<Prepared> {
    let client = connect(&site, id, key, installation, effects.clone(), Opening::Existing)?;
    let images = Images::new(site.files.clone(), client.clone(), id, effects.entropy().clone());
    let log_ref = log_ref(&client.log, id);
    let found = client.run(move |log| async move { survey(&log, &log_ref).await })??;
    Prepared::new(client, images, id, effects.entropy().clone(), site, found)
}

fn connect(
    site: &Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: rtdb_effects::Effects, opening: Opening,
) -> io::Result<Client> {
    Client::open(&site.medium, Key32::new(*key), installation, effects, opening)
}

fn log_ref(log: &LocalLog, id: [u8; 16]) -> LogRef { log.log_ref_of(LogId(u128::from_be_bytes(id))) }

fn gap() -> io::Error { invalid("the log has a gap below its oldest segment") }

/// The root that `segment` starts from, or `None` where it goes on from the segment before it.
fn root_below(segment: &SegmentRef) -> io::Result<Option<Basis>> {
    match &segment.genesis.predecessor {
        Predecessor::Empty { opaque_root_digest } => Ok(Some(Basis::Birth(*opaque_root_digest))),
        Predecessor::Segment { checkpoint: Some(checkpoint), end, .. } if step::covers_end(checkpoint.through.0, end.0) => {
            Ok(Some(Basis::Checkpoint(checkpoint.clone())))
        }
        Predecessor::Segment { checkpoint: None, .. } => Ok(None),
        _ => Err(invalid("the log rests on a root of another kind")),
    }
}

/// The segment that `segment` goes on from.
fn before_segment(segment: &SegmentRef) -> Option<SegmentId> {
    match &segment.genesis.predecessor {
        Predecessor::Segment { id, .. } => Some(*id),
        Predecessor::Empty { .. } | Predecessor::Checkpoint(_) => None,
    }
}

async fn survey(log: &LocalLog, log_ref: &LogRef) -> io::Result<Found> {
    let head = log.head(log_ref).await.map_err(io::Error::other)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "the log has no such database"))?;
    let version = head.version;
    let mut segments = Vec::new();
    // Creation publishes only after installing the first writer. Only
    // that creator may seal from the version returned by birth.
    let mut segment = head.value.segment().ok_or_else(|| invalid("a published log must be open"))?;
    loop {
        let root = root_below(&segment)?;
        let below = if root.is_none() { log.predecessor(&segment).await.map_err(io::Error::other)? } else { None };
        segments.push(segment);
        if let Some(root) = root { return Ok(Found { version, segments, root }); }
        segment = below.ok_or_else(gap)?;
    }
}

/// Fences the last writer and starts a segment.
async fn take_over(log: &LocalLog, log_ref: &LogRef, version: HeadVersion, effects: &dyn bijection_effects::Monotonic)
    -> io::Result<Box<dyn Writer>>
{
    let envelope = SealEnvelope::new(log_ref, version, Next::Open { checkpoint: None, last_allowed: None });
    for attempt in 0..ATTEMPTS {
        match log.seal(envelope.clone()).await {
            Ok(sealed) => return sealed.into_parts().1.ok_or_else(|| invalid("the seal gave no writer")),
            Err(WriteFailure::Definite(LogRefusal::NotSilent { remaining_ms })) => {
                if !step::another_seal(attempt, ATTEMPTS) { break; }
                effects.sleep(logkeeper_proto::fence_retry_after(remaining_ms)).await;
            }
            Err(error) => return Err(io::Error::other(error)),
        }
    }
    Err(io::Error::new(io::ErrorKind::TimedOut, "the last writer was never silent"))
}

/// Why the root was not replaced, or the key.
pub enum Unfinished {
    /// Nothing changed.
    Refused(io::Error),
    /// The writer stopped. The next opening tells which one is in force.
    Unknown(io::Error),
}

impl From<Unfinished> for io::Error {
    fn from(unfinished: Unfinished) -> Self {
        match unfinished { Unfinished::Refused(error) | Unfinished::Unknown(error) => error }
    }
}

/// A root that is durable beside the current one, and that no segment names yet.
struct Staged {
    root: Root,
    proven: Proven,
    /// Keeps every takeover and every reply out.
    retirement: Retirement,
}

enum Sent {
    Held,
    Refused(Refusal),
    Unknown,
}

fn local_port<'a>(log: &'a LocalLog, writer: &'a dyn Writer) -> Result<WriterPort<'a>, StorageRefusal> {
    if log.log_ref_of(writer.segment().log_ref().log) != *writer.segment().log_ref() {
        return Err(StorageRefusal::WrongStream);
    }
    WriterPort::local(writer, log.verifier(), log, log, |segment, at, record| {
        Frame::read(segment, at, record).ok().map(|frame| frame.opening)
    })
}

fn said(error: NotSubmitted) -> Said {
    match error {
        NotSubmitted::Refused(StorageRefusal::Busy) => Said::Busy,
        NotSubmitted::Refused(StorageRefusal::Superseded(_)) => Said::Fenced,
        NotSubmitted::Refused(_) | NotSubmitted::NeedsRoll(_) => Said::Refused,
    }
}

/// Only a refusal before submission can send the same batch back to the writer.
async fn offer(port: &WriterPort<'_>, batch: &AppendBatch) -> Result<PendingCommit, Refusal> {
    let mut attempts = 0;
    loop {
        let error = match port.submit(batch) {
            Ok(pending) => return Ok(pending),
            Err(error) => error,
        };
        match step::unsent(said(error), attempts, ATTEMPTS) {
            Unsent::Wait => {
                attempts += 1;
                port.ready().await;
            }
            Unsent::Superseded => return Err(Refusal::Superseded),
            Unsent::NotSent => return Err(Refusal::NotSent),
        }
    }
}

fn failed(said: Said) -> Sent {
    match step::failure(said) {
        Failure::Superseded => Sent::Refused(Refusal::Superseded),
        Failure::Excluded => Sent::Refused(Refusal::Excluded),
        Failure::Unknown => Sent::Unknown,
    }
}

async fn send(log: &LocalLog, writer: &dyn Writer, expected: &AppendExpectation, records: Vec<Record>) -> Sent {
    let Ok(port) = local_port(log, writer) else { return Sent::Refused(Refusal::NotSent) };
    let Ok(batch) = port.local_batch(expected, records) else { return Sent::Refused(Refusal::NotSent) };
    let pending = match offer(&port, &batch).await {
        Ok(pending) => pending,
        Err(refusal) => return Sent::Refused(refusal),
    };
    let answer = bijection_effects::within(log.log().monotonic().as_ref(), ANSWER, pending.resolve()).await;
    let said = match answer {
        Some(AppendOutcome::Committed(_)) => return Sent::Held,
        Some(AppendOutcome::Refused(StorageRefusal::Superseded(_))) => Said::Fenced,
        Some(AppendOutcome::Refused(_) | AppendOutcome::NeedsRoll(_)) => Said::Refused,
        Some(AppendOutcome::Unknown(..)) | None => Said::Unknown,
    };
    failed(said)
}

fn read_one(client: &Client, segment: &SegmentRef, at: Lsn) -> io::Result<Frame> {
    let wanted = segment.clone();
    let page = client.run(move |log| async move { log.read(&wanted, at, 1).await })?.map_err(io::Error::other)?;
    page.opening().advance(segment.id, at, &page).map_err(io::Error::other)?;
    match page.records.first() {
        Some((found, record)) if *found == at => Frame::read(segment.id, at, record),
        _ => Err(invalid("the log does not hold a committed record")),
    }
}

/// The segments of `found` that hold records, oldest first, up to `base`. They have to begin right behind the root.
fn spans_below(base: Lsn, segments: Vec<SegmentRef>, root: Option<&Checkpoint>) -> io::Result<Vec<Span>> {
    let (mut spans, mut next) = (Vec::new(), base);
    for segment in segments {
        let start = segment.genesis.base;
        match step::reach(start.0, next.0) {
            Reach::Holds => spans.push(Span { segment, next }),
            Reach::Empty => {}
            Reach::Disorder => return Err(invalid("the segments of the log are out of order")),
        }
        next = start;
    }
    spans.reverse();
    let first = step::first_uncovered(root.map(|checkpoint| checkpoint.through.0)).ok_or_else(|| invalid("the log is full"))?;
    if next.0 != first { return Err(invalid("the log does not start at its root")); }
    Ok(spans)
}

/// The replay of a segment has to come to the decision that its extent tells of.
fn require_whole(tip: Tip, expected: u64) -> io::Result<()> {
    if is_whole(tip.sequence, expected) { Ok(()) } else { Err(invalid("incomplete segment replay")) }
}

/// The opening of a segment has to name the tip that the replay came to.
fn goes_on(opening: &Frame, tip: Tip) -> io::Result<()> {
    if opening.opens()? == tip { Ok(()) } else { Err(invalid("the segment goes on from another tip")) }
}

fn hand_on(frame: &Frame, tip: &mut Tip, each: &mut Replay<'_>) -> io::Result<()> {
    let decision = frame.follows(*tip)?;
    *tip = decision.next();
    each(decision)
}

impl Prepared {
    fn new(
        client: Client, images: Images, id: [u8; 16], entropy: Arc<dyn Entropy>, site: Site,
        found: Found,
    ) -> io::Result<Self> {
        let log_ref = log_ref(&client.log, id);
        let (root, root_tip, image) = images.read(&found.root)?;
        let log = EmbeddedLog {
            tenure: None, unsettled: None, client, log_ref, entropy, images, root, root_tip, image,
            spans: Vec::new(), tip: root_tip, waiting: Vec::new(), waiting_bytes: 0, appended: 0, session: site.session.clone(),
        };
        Ok(Self { log, found, site })
    }

    pub fn client(&self) -> &Client { &self.log.client }
}

impl ReplayLog for Prepared {
    type Replayed = Replayed;

    fn root(&self) -> (Tip, &[u8]) { self.log.root() }

    fn replay(self, each: &mut Replay<'_>) -> io::Result<Replayed> {
        let Self { mut log, found, site } = self;
        let (wanted, monotonic, version) = (log.log_ref.clone(), log.client.monotonic(), found.version);
        let writer = log.client.run(move |log| async move {
            take_over(&log, &wanted, version, monotonic.as_ref()).await
        })??;
        let base = writer.segment().genesis.base;
        let covered = found.segments.last().and_then(before_segment);
        log.spans = spans_below(base, found.segments, found.root.checkpoint())?;
        log.tip = log.replay_spans(each)?;
        Ok(Replayed { writer, log, basis: found.root, covered, site })
    }
}

impl Replayed {
    pub fn finish(self) -> io::Result<(EmbeddedLog, Site)> {
        let Self { writer, mut log, basis, covered, site } = self;
        let base = writer.segment().genesis.base;
        log.tenure = Some(log.begin(writer, base)?);
        log.resume_retirement(basis, covered, &site)?;
        Ok((log, site))
    }
}

impl ReplayedLog for Replayed {
    fn tip(&self) -> Tip { self.log.tip }

    fn activate(self) -> io::Result<Box<dyn DecisionLog>> { Ok(Box::new(self.finish()?.0)) }
}

impl EmbeddedLog {
    fn replay_spans(&self, each: &mut Replay<'_>) -> io::Result<Tip> {
        let mut tip = self.root_tip;
        for span in &self.spans { self.deliver(&span.segment, span.next, &mut tip, each)?; }
        Ok(tip)
    }

    /// Ends an erasure, or a checkpoint that never became the root, that was interrupted.
    fn resume_retirement(&self, root: Basis, covered: Option<SegmentId>, site: &Site) -> io::Result<()> {
        let retirement = self.images.retirement(&self.root, &site.image_turn)?;
        // Also where no file is left: an image can have a key without having been stored.
        retirement.drop_keys()?;
        if !retirement.pending() { return Ok(()); }
        if let Basis::Checkpoint(checkpoint) = root {
            self.retire(self.images.prove(*checkpoint, self.root_tip)?, covered.into_iter().collect())?;
        }
        retirement.finish()
    }

    /// Writes the opening frame of a new segment, whose first position has to be `at`.
    fn begin(&self, writer: Box<dyn Writer>, at: Lsn) -> io::Result<Tenure> {
        let segment = writer.segment();
        if segment.genesis.base != at { return Err(invalid("the new segment starts elsewhere")); }
        let (record, opening) = record::compose(
            segment.id, at, self.tip, LocalPlace::Opening, &record::opening_body(self.tip), self.entropy.as_ref(),
        )?;
        let records = vec![record];
        let expected = AppendExpectation::for_records(segment.id, at, &records)
            .ok_or_else(|| invalid("the segment has no room"))?;
        let (writer, sent) = self.client.run(move |log| async move {
            let sent = send(&log, writer.as_ref(), &expected, records).await;
            (writer, sent)
        })?;
        match sent {
            Sent::Held => Ok(Tenure { writer, next: after(at, 1)?, shown: Shown { at, tip: self.tip, opening } }),
            Sent::Refused(refusal) => Err(io::Error::other(refusal)),
            // It decides nothing. The next opening finds it, or finds an empty segment.
            Sent::Unknown => Err(io::Error::other("the first frame of the segment has an unknown outcome")),
        }
    }

    /// Ends the writer's segment and starts the next one.
    fn roll(&mut self, tenure: Tenure, checkpoint: Option<&Proven>) -> io::Result<Tenure> {
        let Tenure { writer, next, .. } = tenure;
        let segment = writer.segment().clone();
        let checkpoint = checkpoint.map(|proven| proven.checkpoint().clone());
        let writer = self.client.run(move |_| async move { writer.reseal(checkpoint).await.map_err(|failed| failed.error) })?
            .map_err(io::Error::other)?;
        self.spans.push(Span { segment, next });
        self.begin(writer, next)
    }

    /// Erases every segment that `proven` covers: their keys, then their records. Returns once the keeper signed that
    /// `held` are gone and the directory has another key.
    ///
    /// A segment that was prepared and never installed has no records. The keeper cannot sign it away for a day, so it stays
    /// owed and the next retirement asks again.
    fn retire(&self, proven: Proven, held: Vec<SegmentId>) -> io::Result<()> {
        let checkpoint = proven.checkpoint().clone();
        self.client.run(move |log| async move {
            let covered = NamedCheckpoint::confirm(checkpoint, &log, &log, log.verifier().as_ref()).await
                .map_err(io::Error::other)?;
            let trimmed = log.retire_segments_before(&covered).await.map_err(io::Error::other)?;
            if held.iter().any(|segment| trimmed.retirement.owes(*segment)) {
                return Err(io::Error::other("the keeper has not signed that a covered segment is gone"));
            }
            Ok(())
        })?
    }

    fn stopped() -> io::Error { io::Error::other("this opening of the log stopped, open it again") }

    /// The records of `waiting` behind the last one of `tenure`, with the opening of the last of them.
    fn compose_all(&self, tenure: &mut Tenure, waiting: &[Waiting]) -> io::Result<(Vec<Record>, Option<FrameOpening>)> {
        let (segment, at) = (tenure.writer.segment().id, tenure.next);
        let mut records = Vec::with_capacity(waiting.len());
        let mut last = None;
        for (offset, Waiting { kind, tip: next, body }) in waiting.iter().enumerate() {
            let place = after(at, offset)?;
            let (record, opening) =
                record::compose(segment, place, *next, LocalPlace::Decision(*kind), body, self.entropy.as_ref())?;
            if *kind == DecisionKind::Submit { tenure.shown = Shown { at: place, tip: *next, opening: opening.clone() }; }
            records.push(record);
            last = Some(opening);
        }
        Ok((records, last))
    }

    /// Puts the waiting decisions behind the last one, in one append.
    fn write(&mut self, waiting: Vec<Waiting>) -> io::Result<Settled> {
        let not_sent = Settled::Refused(Refusal::NotSent);
        let Some(mut tenure) = self.tenure.take() else { return Ok(not_sent) };
        if tenure.writer.needs_reseal() { tenure = self.roll(tenure, None)?; }
        let (records, last) = self.compose_all(&mut tenure, &waiting)?;
        let Some(last) = last else { return Ok(not_sent) };
        let claim = Claim::for_append(tenure.writer.segment().clone(), tenure.next, self.tip, &records, &last)
            .ok_or_else(|| invalid("invalid append claim"))?;
        if waiting.last().map(|record| record.tip) != Some(claim.tip()) { return Err(invalid("wrong append tip")); }
        self.settle_append(tenure, claim, records)
    }

    /// Sends the one append that `claim` names. The writer stays only where the log holds it.
    fn settle_append(&mut self, tenure: Tenure, claim: Claim, records: Vec<Record>) -> io::Result<Settled> {
        let Tenure { writer, next: at, shown } = tenure;
        let next = after(at, records.len())?;
        let bytes: usize = records.iter().map(|record| record.bytes.len()).sum();
        let expected = claim.expectation().clone();
        let sent = self.client.run(move |log| async move {
            let sent = send(&log, writer.as_ref(), &expected, records).await;
            (writer, sent)
        });
        match sent {
            Ok((writer, Sent::Held)) => {
                self.tenure = Some(Tenure { writer, next, shown });
                self.tip = claim.tip();
                self.appended = step::grown(self.appended, bytes);
                Ok(Settled::Held(self.tip))
            }
            Ok((_, Sent::Refused(refusal))) => Ok(Settled::Refused(refusal)),
            // A call that ended without an answer may have sent the append.
            Ok((_, Sent::Unknown)) | Err(_) => {
                let claim = Box::new(claim);
                self.unsettled = Some(claim.clone());
                Ok(Settled::Unknown(claim))
            }
        }
    }

    fn deliver(&self, segment: &SegmentRef, next: Lsn, tip: &mut Tip, each: &mut Replay<'_>) -> io::Result<()> {
        let mut at = segment.genesis.base;
        let expected = step::tail_sequence(tip.sequence, at.0, before(next)?.0).ok_or_else(|| invalid("invalid segment extent"))?;
        let mut tail = None;
        while at < next {
            let (wanted, from) = (segment.clone(), at);
            let page = self.client.run(move |log| async move { log.read(&wanted, from, PAGE).await })?.map_err(io::Error::other)?;
            let stood = tail.get_or_insert_with(|| page.opening());
            stood.advance(segment.id, from, &page).map_err(io::Error::other)?;
            for (found, record) in &page.records {
                match step::delivery(at.0, next.0, found.0, segment.genesis.base.0) {
                    Delivery::Behind => break,
                    Delivery::Gap => return Err(invalid("the log skipped a record")),
                    Delivery::Opening => goes_on(&Frame::read(segment.id, at, record)?, *tip)?,
                    Delivery::Decision => hand_on(&Frame::read(segment.id, at, record)?, tip, each)?,
                }
                at = after(at, 1)?;
            }
            if !has_moved(from.0, at.0) { return Err(invalid("the log does not hold a committed record")); }
        }
        require_whole(*tip, expected)
    }

    /// The caller already excludes takeover, either for a reply or for a checkpoint.
    fn require_current(&self) -> io::Result<()> {
        let tenure = self.tenure.as_ref().ok_or_else(Self::stopped)?;
        let log_ref = self.log_ref.clone();
        let head = self.client.run(move |log| async move { log.head(&log_ref).await })?.map_err(io::Error::other)?;
        match head.map(|head| head.value) {
            Some(Head::Open { segment, .. }) if segment == tenure.writer.segment().id => Ok(()),
            _ => Err(io::Error::other(Refusal::Superseded)),
        }
    }

    /// Makes `image` the root at the current tip, and erases everything that it replaces.
    pub fn replace_root(&mut self, image: &[u8]) -> Result<(), Unfinished> {
        let staged = self.stage_root(image).map_err(Unfinished::Refused)?;
        let tenure = self.tenure.take().ok_or_else(|| Unfinished::Refused(Self::stopped()))?;
        self.install_root(tenure, staged, image).map_err(Unfinished::Unknown)
    }

    /// A failure leaves the writer as it was. What it wrote goes with the next retirement.
    fn stage_root(&self, image: &[u8]) -> io::Result<Staged> {
        if !self.waiting.is_empty() { return Err(invalid("a checkpoint between a decision and its barrier")); }
        // A successor may already own the head if the session lock was lost.
        // Recheck under the same exclusion used by creation and takeover.
        let turn = self.images.lock()?;
        self.require_current()?;
        let tenure = self.tenure.as_ref().ok_or_else(Self::stopped)?;
        let through = before(tenure.next)?;
        let root = self.images.write(&self.root, self.tip, image)?;
        let retirement = self.images.retirement(&root, &turn)?;
        let checkpoint = tenure.writer.checkpoint(through, root_digest(&root.bytes)).map_err(io::Error::other)?;
        let proven = self.images.prove(checkpoint, self.tip)?;
        Ok(Staged { root, proven, retirement })
    }

    fn install_root(&mut self, tenure: Tenure, staged: Staged, image: &[u8]) -> io::Result<()> {
        let Staged { root, proven, retirement } = staged;
        // The new segment names the new root from here on.
        let tenure = self.roll(tenure, Some(&proven))?;
        let covered = std::mem::take(&mut self.spans).into_iter().map(|span| span.segment.id).collect();
        self.root = root;
        self.root_tip = self.tip;
        self.image = Zeroizing::new(image.to_vec());
        self.appended = 0;
        // The retirement ends with another directory key, so it comes after the last change of the image keys.
        retirement.drop_keys()?;
        self.retire(proven, covered)?;
        retirement.finish()?;
        self.tenure = Some(tenure);
        Ok(())
    }

    /// Replaces the key that opens the directory. After a failure either key may open it, so the writer stops.
    pub fn rekey(&mut self, key: [u8; 32]) -> Result<(), Unfinished> {
        let _turn = self.images.lock().map_err(Unfinished::Refused)?;
        self.require_current().map_err(Unfinished::Refused)?;
        let replaced = self.client.run(move |log| async move { log.rekey(Key32::new(key)).await })
            .and_then(|replaced| replaced.map_err(io::Error::other));
        if let Err(error) = replaced {
            self.tenure = None;
            return Err(Unfinished::Unknown(error));
        }
        Ok(())
    }
}

impl DecisionLog for EmbeddedLog {
    fn incarnation(&self) -> [u8; 16] { self.root.incarnation }

    fn answer_guard(&self) -> io::Result<Arc<dyn Send + Sync>> {
        // Lock before reading the head. Even if the session file is replaced,
        // a successor must wait for the last outstanding reply to leave.
        let delivery = self.images.guard()?;
        self.require_current()?;
        Ok(Arc::new((self.session.clone(), delivery)))
    }

    fn root(&self) -> (Tip, &[u8]) { (self.root_tip, &self.image) }

    fn tip(&self) -> Tip { self.tip }

    fn append_limit(&self) -> usize { MAX_APPEND_BYTES - OVERHEAD }

    fn append(&mut self, decision: Decision<'_>) -> Result<(), Refusal> {
        let prior = self.waiting.last().map_or(self.tip, |last| last.tip);
        let bytes = step::buffered(self.waiting_bytes, decision.body().len(), OVERHEAD);
        let full = self.waiting.len() == MAX_APPEND_RECORDS;
        match step::admission(self.tenure.is_some(), decision.prior() == prior, full, bytes, MAX_APPEND_BYTES) {
            Admission::NotSent => return Err(Refusal::NotSent),
            Admission::OutOfOrder => return Err(Refusal::OutOfOrder),
            Admission::TooLarge => return Err(Refusal::TooLarge { limit: self.append_limit() }),
            Admission::Fits => {}
        }
        self.waiting_bytes = bytes;
        self.waiting.push(Waiting { kind: decision.kind(), tip: decision.next(), body: decision.body().to_vec() });
        Ok(())
    }

    fn barrier(&mut self) -> Settled {
        if let Some(claim) = &self.unsettled { return Settled::Unknown(claim.clone()); }
        let waiting = std::mem::take(&mut self.waiting);
        self.waiting_bytes = 0;
        match step::barrier(waiting.is_empty(), self.tenure.is_some()) {
            Barrier::Held => Settled::Held(self.tip),
            Barrier::NotSent => Settled::Refused(Refusal::NotSent),
            // An error is from before the append was sent. The writer is gone then.
            Barrier::Write => self.write(waiting).unwrap_or(Settled::Refused(Refusal::NotSent)),
        }
    }

    fn unsettled(&self) -> Option<&Claim> { self.unsettled.as_deref() }

    fn settle(&self, claim: &Claim) -> io::Result<Settled> {
        if claim.origin().log_ref() != &self.log_ref { return Err(io::ErrorKind::InvalidInput.into()); }
        let (origin, expectation) = (claim.origin().clone(), claim.expectation().clone());
        let settled = self.client.run(move |log| async move {
            expectation.settle(&log, &log, &origin, log.verifier().as_ref()).await
        })?;
        Ok(match settled.map_err(io::Error::other)? {
            AppendSettlement::Admitted(batch) => {
                let origin = claim.origin();
                let opening = read_one(&self.client, origin, origin.genesis.base)?.opens()?;
                let tip = claim.admitted_tip(&batch, opening).ok_or_else(|| invalid("claim differs from admitted decisions"))?;
                Settled::Held(tip)
            }
            AppendSettlement::Excluded { .. } => Settled::Refused(Refusal::Excluded),
            AppendSettlement::Undecided => Settled::Unknown(Box::new(claim.clone())),
            AppendSettlement::Lost(loss) => Settled::DeclaredLoss(loss.into()),
        })
    }

    fn replay(&self, each: &mut Replay<'_>) -> io::Result<()> {
        let tenure = self.tenure.as_ref().ok_or_else(Self::stopped)?;
        let mut tip = self.replay_spans(each)?;
        self.deliver(tenure.writer.segment(), tenure.next, &mut tip, each)?;
        if tip == self.tip { Ok(()) } else { Err(invalid("the log ends at another tip")) }
    }

    fn checkpoint(&mut self, image: &[u8]) -> io::Result<()> { Ok(self.replace_root(image)?) }

    fn witness(&self) -> io::Result<(Tip, SealedFrame)> {
        let Tenure { writer, shown, .. } = self.tenure.as_ref().ok_or_else(Self::stopped)?;
        let segment = writer.segment();
        let (wanted, at) = (segment.clone(), shown.at);
        let batch = self.client.run(move |log| async move { log.plain_batch(&wanted, at).await })?.map_err(io::Error::other)?;
        let path = batch.path(at).ok_or_else(|| invalid("the batch does not hold its record"))?;
        let frame = SealedFrame { genesis: segment.genesis.clone(), seal: batch.seal(), opening: shown.opening.clone(), path };
        Ok((shown.tip, frame))
    }

    fn compaction_due(&self) -> bool {
        let past_root = self.tip.sequence.saturating_sub(self.root_tip.sequence);
        step::compacts(self.spans.len(), MANY_SEGMENTS, self.appended, MANY_BYTES, past_root, MANY_RECORDS)
    }
}

impl Drop for EmbeddedLog {
    fn drop(&mut self) {
        self.tenure = None;
        self.client.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{own_installation, site};
    use rtdb_storage_encoding::coord::Version;

    const ID: [u8; 16] = [8; 16];
    const KEY: [u8; 32] = [5; 32];

    #[test]
    fn only_a_busy_unsubmitted_batch_waits_for_room() {
        let busy = || said(NotSubmitted::Refused(StorageRefusal::Busy));
        assert!(matches!(step::unsent(busy(), ATTEMPTS - 1, ATTEMPTS), Unsent::Wait));
        assert!(matches!(step::unsent(busy(), ATTEMPTS, ATTEMPTS), Unsent::NotSent));
        let roll = said(NotSubmitted::NeedsRoll(rtdb_log::RollReason::Expired));
        assert!(matches!(step::unsent(roll, 0, ATTEMPTS), Unsent::NotSent));
        assert!(matches!(failed(Said::Refused), Sent::Refused(Refusal::Excluded)));
        assert!(matches!(failed(Said::Unknown), Sent::Unknown));
    }

    #[test]
    fn the_last_seal_attempt_never_sleeps() {
        assert!(step::another_seal(ATTEMPTS - 2, ATTEMPTS));
        assert!(!step::another_seal(ATTEMPTS - 1, ATTEMPTS));
        assert!(!step::another_seal(usize::MAX, usize::MAX));
    }

    fn new_log(path: &std::path::Path) -> io::Result<EmbeddedLog> {
        Ok(create(site::create(path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects(),
            Tip::birth(Version(0)), b"birth")?.log)
    }

    fn reopen(path: &std::path::Path) -> io::Result<EmbeddedLog> {
        let prepared = open(site::open(path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?;
        Ok(prepared.replay(&mut |_| Ok(()))?.finish()?.0)
    }

    #[test]
    fn committed_openings_are_bound_to_the_cursor_and_installation() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let mut log = new_log(&parent.path().join("db"))?;
        let decision = Decision::new(log.tip(), DecisionKind::Submit, Version(1), b"submit").unwrap();
        log.append(decision).unwrap();
        assert!(matches!(log.barrier(), Settled::Held(_)));
        let Tenure { writer, .. } = log.tenure.take().unwrap();
        let proof = log.client.run(move |local| async move {
            let port = local_port(&local, writer.as_ref()).unwrap();
            let start = port.start();
            let opening = port.pull(start).await.unwrap();
            assert!(opening.cut.is_at(ID, 0));
            let item = port.pull(opening.next).await.unwrap();
            assert!(item.cut.is_at(ID, 1));
            assert!(matches!(port.verify(start, item.proof.clone()), Err(StorageRefusal::WrongStream)));
            let mut altered = item.proof.bytes().to_vec();
            *altered.last_mut().unwrap() ^= 1;
            assert!(port.verify(opening.next, rtdb_log::CommitProof::from_bytes(altered.into())).is_err());
            item.proof
        })?;
        drop(log);
        let mut other = new_log(&parent.path().join("other"))?;
        let Tenure { writer, .. } = other.tenure.take().unwrap();
        let port = local_port(&other.client.log, writer.as_ref()).unwrap();
        assert!(matches!(port.verify(port.start(), proof), Err(StorageRefusal::WrongStream)));
        Ok(())
    }

    #[test]
    fn a_host_that_rejects_the_image_does_not_fence_the_head() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let log = new_log(&path)?;
        let segment = log.tenure.as_ref().unwrap().writer.segment().id;
        drop(log);
        drop(open(site::open(&path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?);
        let prepared = open(site::open(&path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?;
        assert_eq!(prepared.found.segments.first().unwrap().id, segment);
        Ok(())
    }

    #[test]
    fn a_host_that_rejects_a_decision_leaves_an_empty_successor_and_all_images() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        drop(new_log(&path)?);
        let mut log = reopen(&path)?;
        let decision = Decision::new(log.tip(), DecisionKind::Submit, Version(1), b"invalid typed frame").unwrap();
        log.append(decision).unwrap();
        assert!(matches!(log.barrier(), Settled::Held(_)));
        let prior = log.tenure.as_ref().unwrap();
        let (segment, next) = (prior.writer.segment().id, prior.next);
        log.images.write(&log.root, log.tip(), b"abandoned")?;
        drop(log);
        let rejecting = open(site::open(&path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?;
        assert!(rejecting.replay(&mut |_| Err(io::ErrorKind::InvalidData.into())).is_err());
        let prepared = open(site::open(&path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?;
        assert_eq!(prepared.site.files.names()?.len(), 4);
        let successor = prepared.found.segments.first().unwrap();
        assert_ne!(successor.id, segment);
        assert_eq!(successor.genesis.base, next);
        let mut delivered = 0;
        let replayed = prepared.replay(&mut |_| { delivered += 1; Ok(()) })?;
        assert_eq!(delivered, 1);
        assert_eq!(replayed.writer.segment().genesis.base, next);
        assert_eq!(replayed.site.files.names()?.len(), 4);
        let (log, site) = replayed.finish()?;
        assert_eq!(site.files.names()?.len(), 2);
        assert_eq!(log.tenure.as_ref().unwrap().next, after(next, 1)?);
        Ok(())
    }

    #[test]
    fn a_published_site_with_an_empty_log_stays_empty() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        drop(new_log(&path)?);
        std::fs::rename(path.join("log"), parent.path().join("original"))?;
        std::fs::create_dir(path.join("log"))?;
        assert!(reopen(&path).is_err());
        assert_eq!(std::fs::read_dir(path.join("log"))?.count(), 0);
        Ok(())
    }

    #[test]
    fn another_store_cannot_supply_the_birth_of_an_open_log() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let first = parent.path().join("first");
        let other = parent.path().join("other");
        let incarnation = new_log(&first)?.root.incarnation;
        let foreign = new_log(&other)?.root.incarnation;
        assert_ne!(incarnation, foreign);
        std::fs::rename(first.join("images"), parent.path().join("original"))?;
        std::fs::rename(other.join("images"), first.join("images"))?;
        assert!(reopen(&first).is_err());
        std::fs::rename(first.join("images"), other.join("images"))?;
        std::fs::rename(parent.path().join("original"), first.join("images"))?;
        assert_eq!(reopen(&first)?.root.incarnation, incarnation);
        Ok(())
    }

    #[test]
    fn a_birth_root_that_replaced_the_first_one_opens_nothing() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let log = new_log(&path)?;
        log.images.write_birth(log.tip(), b"forged")?;
        drop(log);
        assert_eq!(reopen(&path).err().unwrap().kind(), io::ErrorKind::InvalidData);
        Ok(())
    }

    #[test]
    fn a_log_opens_from_its_birth_root_until_the_first_checkpoint_names_another() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        drop(new_log(&path)?);
        for _ in 0..2 { assert_eq!(reopen(&path)?.root().1, b"birth"); }
        reopen(&path)?.checkpoint(b"held")?;
        for _ in 0..2 { assert_eq!(reopen(&path)?.root().1, b"held"); }
        Ok(())
    }

    #[test]
    fn a_checkpoint_and_an_opening_leave_no_key_of_another_image() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut log = new_log(&path)?;
        let birth = std::fs::read(path.join("images/birth.image"))?;
        log.checkpoint(b"held")?;
        assert!(!log.images.holds_key(&birth)?);
        let abandoned = log.images.write(&log.root, log.tip(), b"abandoned")?;
        assert!(log.images.holds_key(&abandoned.bytes)?);
        for name in log.images.unkept(&log.root)? { std::fs::remove_file(path.join("images").join(name))?; }
        drop(log);
        let log = reopen(&path)?;
        assert_eq!(log.root().1, b"held");
        assert!(!log.images.holds_key(&abandoned.bytes)?);
        Ok(())
    }

    #[cfg(feature = "sim")]
    #[test]
    fn a_simulated_log_reply_excludes_direct_checkpoint_until_delivery() -> io::Result<()> {
        let simulation = crate::Simulation::over(std::sync::Arc::new(crate::FaultDisk::new(1, crate::DiskFaults::NONE)));
        let mut log = create(simulation.create()?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects(),
            Tip::birth(Version(0)), b"birth")?.log;
        let (first, second) = (log.answer_guard()?, log.answer_guard()?);
        drop(first);
        assert_eq!(log.checkpoint(b"blocked").unwrap_err().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(log.root().1, b"birth");
        drop(second);
        log.checkpoint(b"held")?;
        drop(log);
        let prepared = open(simulation.open()?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?;
        let log = prepared.replay(&mut |_| Ok(()))?.finish()?.0;
        assert_eq!(log.root().1, b"held");
        Ok(())
    }

    #[test]
    fn a_log_reply_excludes_direct_checkpoint_until_delivery() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut log = new_log(&path)?;
        let answer = log.answer_guard()?;
        std::fs::remove_file(path.join("session.lock"))?;
        assert_eq!(log.checkpoint(b"blocked").unwrap_err().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(log.root().1, b"birth");
        drop(answer);
        log.checkpoint(b"held")?;
        drop(log);
        assert_eq!(reopen(&path)?.root().1, b"held");
        Ok(())
    }

    #[test]
    fn stale_checkpoint_cannot_stage_or_retire_successor_images() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut first = new_log(&path)?;
        first.checkpoint(b"first")?;
        std::fs::remove_file(path.join("session.lock"))?;
        let mut second = reopen(&path)?;
        second.checkpoint(b"second")?;
        assert!(first.checkpoint(b"stale").is_err());
        let turn = second.images.lock()?;
        assert!(!second.images.retirement(&second.root, &turn)?.pending());
        drop((turn, first, second));
        assert_eq!(reopen(&path)?.root().1, b"second");
        Ok(())
    }

    #[test]
    fn settlement_checks_the_admitted_packet_and_the_segment_opening() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut log = new_log(&path)?;
        let Tenure { writer, next: at, .. } = log.tenure.take().unwrap();
        let origin = writer.segment().clone();
        let prior = log.tip();
        let first = prior.after(DecisionKind::Submit, Version(1)).unwrap();
        let last = first.after(DecisionKind::Answers, Version(1)).unwrap();
        let (a, wrong) = record::compose(origin.id, at, first, LocalPlace::Decision(DecisionKind::Submit),
            b"submit", log.entropy.as_ref())?;
        let (b, opening) = record::compose(origin.id, after(at, 1)?, last, LocalPlace::Decision(DecisionKind::Answers),
            b"answers", log.entropy.as_ref())?;
        let records = vec![a, b];
        assert!(Claim::for_append(origin.clone(), at, prior, &records, &wrong).is_none());
        let other = Tip { sequence: 10, ..prior };
        let miscounted = Claim::for_append(origin.clone(), at, other, &records, &opening).unwrap();
        let claim = Claim::for_append(origin, at, prior, &records, &opening).unwrap();
        let expected = claim.expectation().clone();
        let sent = log.client.run(move |client| async move {
            send(&client, writer.as_ref(), &expected, records).await
        })?;
        assert!(matches!(sent, Sent::Held));
        drop(log);
        let reopened = reopen(&path)?;
        assert!(matches!(reopened.settle(&claim)?, Settled::Held(tip) if tip == last));
        assert_eq!(reopened.settle(&miscounted).unwrap_err().kind(), io::ErrorKind::InvalidData);
        Ok(())
    }
}
