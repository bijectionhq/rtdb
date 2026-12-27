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
use logkeeper::NodePorts;
use logkeeper_contract::{
    AppendExpectation, AppendSettlement, Birth, Checkpoint, DbId, DbRef, Head, HeadReads as _, HeadVersion, Heads as _, Lsn,
    MAX_APPEND_BYTES, MAX_APPEND_RECORDS, NamedCheckpoint, Next, Predecessor, Record, Refusal as LogRefusal, RootBasis,
    SealEnvelope, SegmentReads as _, SegmentRef, WriteError, Writer, root_digest,
};
use logkeeper_local::{InstallationId, LocalLog};
use rtdb_history::{
    certificate::SealedFrame,
    decision_log::{Claim, Decision, DecisionLog, Refusal, Replay, Settled, Tip},
    frame_header::{DecisionKind, FrameOpening, LocalPlace},
};

use crate::{
    client::Client,
    images::{Images, Root, Roots, derived},
    record::{self, Frame, OVERHEAD},
    site::{Session, Site},
};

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

fn before(at: Lsn) -> io::Result<Lsn> { at.0.checked_sub(1).map(Lsn).ok_or_else(|| invalid("no position before the first")) }

fn after(at: Lsn, count: usize) -> io::Result<Lsn> {
    u64::try_from(count).ok().and_then(|count| at.0.checked_add(count)).map(Lsn).ok_or_else(|| invalid("the log is full"))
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

pub(crate) struct EmbeddedLog {
    /// Gone once an outcome is unknown, or the log refused an append.
    tenure: Option<Tenure>,
    unsettled: Option<Box<Claim>>,
    client: Client,
    db: DbRef,
    entropy: Arc<dyn Entropy>,
    images: Images,
    roots: Arc<Roots>,
    root: Root,
    root_tip: Tip,
    image: Vec<u8>,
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
    /// The checkpoint that the oldest of them starts from. `None` for the image that the log was created over.
    root: Option<Checkpoint>,
}

pub(crate) struct Opened {
    pub(crate) log: EmbeddedLog,
    pub(crate) client: Client,
}

/// Creates the log over `image` at `tip`.
pub(crate) fn create(
    site: Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: NodePorts, tip: Tip, image: &[u8],
) -> io::Result<Opened> {
    let images = Images::new(site.files.clone(), key, id, effects.entropy.clone());
    let root = images.write_birth(tip, image)?;
    let roots = Arc::new(Roots::default());
    let client = connect(&site, id, key, installation, effects.clone(), roots.clone())?;
    let bytes = root.bytes.clone();
    client.run(move |log| async move {
        let db = db_ref(&log, id);
        // Another attempt can have come this far.
        if log.head(&db).await?.is_none() {
            log.birth(&db, Birth::empty(db.db, bytes)).await.map_err(refusal)?;
        }
        Ok::<_, LogRefusal>(())
    })?.map_err(io::Error::other)?;
    let opened = EmbeddedLog::start(client, images, roots, id, effects.entropy, &site)?;
    if opened.log.tip != tip { return Err(invalid("the new log is not empty")); }
    site.created()?;
    Ok(opened)
}

pub(crate) fn open(
    site: Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: NodePorts,
) -> io::Result<Opened> {
    let images = Images::new(site.files.clone(), key, id, effects.entropy.clone());
    let roots = Arc::new(Roots::default());
    let client = connect(&site, id, key, installation, effects.clone(), roots.clone())?;
    EmbeddedLog::start(client, images, roots, id, effects.entropy, &site)
}

fn connect(
    site: &Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: NodePorts, roots: Arc<Roots>,
) -> io::Result<Client> {
    Client::open(&site.medium, derived(b"rtdb/embedded/log-key/v1\0", key, &id), installation, roots, effects)
}

fn db_ref(log: &LocalLog, id: [u8; 16]) -> DbRef { log.db_ref(DbId(u128::from_be_bytes(id))) }

/// The refusal in a write that is asked again after an unknown outcome.
fn refusal(error: WriteError) -> LogRefusal {
    match error {
        WriteError::Definite(refusal) => refusal,
        WriteError::Unknown(_) => LogRefusal::Unreachable,
    }
}

async fn survey(log: &LocalLog, db: &DbRef) -> io::Result<Found> {
    let head = log.head(db).await.map_err(io::Error::other)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "the log has no such database"))?;
    let version = head.version;
    let mut segments = Vec::new();
    let mut current = match &head.value {
        Head::Hot { .. } => head.value.segment(),
        Head::Cold(image) if matches!(image.basis, RootBasis::Empty) => return Ok(Found { version, segments, root: None }),
        _ => return Err(invalid("the log is parked or ended")),
    };
    while let Some(segment) = current.take() {
        let root = match &segment.genesis.predecessor {
            Predecessor::Empty => Some(None),
            Predecessor::Segment { checkpoint: Some(checkpoint), end, .. } if checkpoint.through == *end => {
                Some(Some(Checkpoint::clone(checkpoint)))
            }
            Predecessor::Segment { checkpoint: None, .. } => None,
            _ => return Err(invalid("the log rests on a root of another kind")),
        };
        if root.is_none() { current = log.predecessor(&segment).await.map_err(io::Error::other)?; }
        segments.push(segment);
        if let Some(root) = root { return Ok(Found { version, segments, root }); }
    }
    Err(invalid("the log has a gap below its oldest segment"))
}

/// Fences the last writer and starts a segment.
async fn take_over(log: &LocalLog, db: &DbRef, version: HeadVersion, effects: &dyn bijection_effects::Monotonic)
    -> io::Result<Box<dyn Writer>>
{
    let envelope = SealEnvelope::new(db, version, Next::Hot { checkpoint: None, last_allowed: None });
    for _ in 0..ATTEMPTS {
        match log.seal(envelope.clone()).await {
            Ok(sealed) => return sealed.into_parts().1.ok_or_else(|| invalid("the seal gave no writer")),
            Err(WriteError::Definite(LogRefusal::NotSilent { remaining_ms })) => {
                effects.sleep(Duration::from_millis(remaining_ms.saturating_add(1))).await;
            }
            Err(error) => return Err(io::Error::other(error)),
        }
    }
    Err(io::Error::new(io::ErrorKind::TimedOut, "the last writer was never silent"))
}

enum Sent {
    Held,
    Refused(Refusal),
    Unknown,
}

async fn send(log: &LocalLog, writer: &dyn Writer, expected: &AppendExpectation, at: Lsn, records: Vec<Record>) -> Sent {
    let segment = writer.segment().clone();
    let mut attempts = 0;
    let pending = loop {
        match writer.send(at, records.clone()) {
            Ok(pending) => break pending,
            Err(WriteError::Definite(LogRefusal::Busy)) if attempts < ATTEMPTS => {
                attempts += 1;
                writer.ready().await;
            }
            Err(WriteError::Definite(LogRefusal::Fenced)) => return Sent::Refused(Refusal::Superseded),
            Err(_) => return Sent::Refused(Refusal::NotSent),
        }
    };
    let answer = tokio::time::timeout(ANSWER, pending.resolve_verified(&segment, expected, log.verifier().as_ref())).await;
    match answer {
        Ok(Ok(_)) => Sent::Held,
        Err(_) => Sent::Unknown,
        Ok(Err(error)) => match error.outcome() {
            WriteError::Definite(LogRefusal::Fenced) => Sent::Refused(Refusal::Superseded),
            WriteError::Definite(_) => Sent::Refused(Refusal::Excluded),
            WriteError::Unknown(_) => Sent::Unknown,
        },
    }
}

fn read_one(client: &Client, segment: &SegmentRef, at: Lsn) -> io::Result<Frame> {
    let wanted = segment.clone();
    let page = client.run(move |log| async move { log.read(&wanted, at, 1).await })?.map_err(io::Error::other)?;
    match page.records.first() {
        Some((found, record)) if *found == at => Frame::read(segment.id, at, record),
        _ => Err(invalid("the log does not hold a committed record")),
    }
}

/// The tip behind the last record of `span`.
fn tip_of(client: &Client, span: &Span) -> io::Result<Tip> {
    let base = span.segment.genesis.base;
    let last = before(span.next)?;
    let opens = read_one(client, &span.segment, base)?.opens()?;
    if last == base { return Ok(opens); }
    let frame = read_one(client, &span.segment, last)?;
    let behind = last.0.checked_sub(base.0).and_then(|count| opens.sequence.checked_add(count));
    Ok(Tip { sequence: behind.ok_or_else(|| invalid("the log is full"))?, version: frame.version, ordinal: frame.ordinal })
}

impl EmbeddedLog {
    fn start(
        client: Client, images: Images, roots: Arc<Roots>, id: [u8; 16], entropy: Arc<dyn Entropy>, site: &Site,
    ) -> io::Result<Opened> {
        let db = db_ref(&client.log, id);
        let (wanted, monotonic) = (db.clone(), client.monotonic());
        let (found, writer) = client.run(move |log| async move {
            let found = survey(&log, &wanted).await?;
            let writer = take_over(&log, &wanted, found.version, monotonic.as_ref()).await?;
            Ok::<_, io::Error>((found, writer))
        })??;
        let base = writer.segment().genesis.base;
        let mut spans = Vec::new();
        let mut next = base;
        for segment in found.segments {
            let start = segment.genesis.base;
            if start > next { return Err(invalid("the segments of the log are out of order")); }
            if start < next { spans.push(Span { segment, next }); }
            next = start;
        }
        spans.reverse();
        let covered = found.root.as_ref().map_or(Lsn(0), |checkpoint| checkpoint.through);
        if next != after(covered, 1)? { return Err(invalid("the log does not start at its root")); }

        let (root, root_tip, image) = images.read(found.root.as_ref())?;
        if let Some(checkpoint) = &found.root { roots.hold(&root, checkpoint); }
        let tip = spans.last().map_or(Ok(root_tip), |span| tip_of(&client, span))?;
        let mut log = Self {
            tenure: None, unsettled: None, client: client.clone(), db, entropy, images, roots, root, root_tip, image, spans, tip,
            waiting: Vec::new(), waiting_bytes: 0, appended: 0, session: site.session.clone(),
        };
        log.tenure = Some(log.begin(writer, base)?);
        // An erasure, or a checkpoint that never became the root, was interrupted.
        let retirement = log.images.retirement(&log.root, &site.image_turn)?;
        if retirement.pending() {
            if let Some(checkpoint) = found.root { log.retire(checkpoint)?; }
            retirement.finish()?;
        }
        Ok(Opened { log, client })
    }

    /// Writes the opening frame of a new segment, whose first position has to be `at`.
    fn begin(&self, writer: Box<dyn Writer>, at: Lsn) -> io::Result<Tenure> {
        let segment = writer.segment();
        if segment.genesis.base != at { return Err(invalid("the new segment starts elsewhere")); }
        let (record, opening) = record::compose(
            segment.id, at, self.tip, LocalPlace::Opening, &record::opening_body(self.tip), self.entropy.as_ref(),
        )?;
        let records = vec![record];
        let expected = AppendExpectation::for_records(segment.id, at, &records, None)
            .ok_or_else(|| invalid("the segment has no room"))?;
        let (writer, sent) = self.client.run(move |log| async move {
            let sent = send(&log, writer.as_ref(), &expected, at, records).await;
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
    fn roll(&mut self, tenure: Tenure, checkpoint: Option<Checkpoint>) -> io::Result<Tenure> {
        let Tenure { writer, next, .. } = tenure;
        let segment = writer.segment().clone();
        let writer = self.client.run(move |_| async move { writer.reseal(checkpoint).await.map_err(|failed| failed.error) })?
            .map_err(io::Error::other)?;
        self.spans.push(Span { segment, next });
        self.begin(writer, next)
    }

    /// Erases every segment that `checkpoint` covers: their keys, then their records. Returns once the keeper signed that they
    /// are gone and the directory has another key.
    fn retire(&self, checkpoint: Checkpoint) -> io::Result<()> {
        let roots = self.roots.clone();
        self.client.run(move |log| async move {
            let covered = NamedCheckpoint::confirm(checkpoint, &log, &log, log.verifier().as_ref(), roots.as_ref()).await
                .map_err(io::Error::other)?;
            log.retire_segments_before(&covered).await.map_err(io::Error::other)
        })?.map(drop)
    }

    fn stopped() -> io::Error { io::Error::other("this opening of the log stopped, open it again") }

    /// Puts the waiting decisions behind the last one, in one append.
    fn write(&mut self, waiting: Vec<Waiting>) -> io::Result<Settled> {
        let not_sent = Settled::Refused(Refusal::NotSent);
        let Some(mut tenure) = self.tenure.take() else { return Ok(not_sent) };
        if tenure.writer.needs_reseal() { tenure = self.roll(tenure, None)?; }
        let at = tenure.next;
        let origin = tenure.writer.segment().clone();
        let mut records = Vec::with_capacity(waiting.len());
        let mut last = None;
        for (offset, Waiting { kind, tip: next, body }) in waiting.iter().enumerate() {
            let place = after(at, offset)?;
            let (record, opening) =
                record::compose(origin.id, place, *next, LocalPlace::Decision(*kind), body, self.entropy.as_ref())?;
            if *kind == DecisionKind::Submit { tenure.shown = Shown { at: place, tip: *next, opening: opening.clone() }; }
            records.push(record);
            last = Some(opening);
        }
        let Some(last) = last else { return Ok(not_sent) };
        let claim = Claim::for_append(origin, at, self.tip, &records, &last)
            .ok_or_else(|| invalid("invalid append claim"))?;
        let tip = claim.tip();
        if waiting.last().map(|record| record.tip) != Some(tip) { return Err(invalid("wrong append tip")); }
        let next = after(at, records.len())?;
        let bytes: usize = records.iter().map(|record| record.bytes.len()).sum();
        let expected = claim.expectation().clone();
        let Tenure { writer, shown, .. } = tenure;
        let sent = self.client.run(move |log| async move {
            let sent = send(&log, writer.as_ref(), &expected, at, records).await;
            (writer, sent)
        });
        match sent {
            Ok((writer, Sent::Held)) => {
                self.tenure = Some(Tenure { writer, next, shown });
                self.tip = tip;
                self.appended = self.appended.saturating_add(bytes as u64);
                Ok(Settled::Held(tip))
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
        while at < next {
            let (wanted, from) = (segment.clone(), at);
            let page = self.client.run(move |log| async move { log.read(&wanted, from, PAGE).await })?.map_err(io::Error::other)?;
            for (found, record) in &page.records {
                if at == next { break; }
                if *found != at { return Err(invalid("the log skipped a record")); }
                let frame = Frame::read(segment.id, at, record)?;
                if at == segment.genesis.base {
                    if frame.opens()? != *tip { return Err(invalid("the segment goes on from another tip")); }
                } else {
                    let decision = frame.follows(*tip)?;
                    *tip = decision.next();
                    each(decision)?;
                }
                at = after(at, 1)?;
            }
            if at == from { return Err(invalid("the log does not hold a committed record")); }
        }
        Ok(())
    }

    /// The caller already excludes takeover, either for a reply or for a checkpoint.
    fn require_current(&self) -> io::Result<()> {
        let tenure = self.tenure.as_ref().ok_or_else(Self::stopped)?;
        let db = self.db.clone();
        let head = self.client.run(move |log| async move { log.head(&db).await })?.map_err(io::Error::other)?;
        match head.map(|head| head.value) {
            Some(Head::Hot { segment, .. }) if segment == tenure.writer.segment().id => Ok(()),
            _ => Err(io::Error::other(Refusal::Superseded)),
        }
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
        if self.tenure.is_none() { return Err(Refusal::NotSent); }
        if decision.prior() != self.waiting.last().map_or(self.tip, |last| last.tip) { return Err(Refusal::OutOfOrder); }
        let bytes = self.waiting_bytes.saturating_add(decision.body().len()).saturating_add(OVERHEAD);
        if self.waiting.len() == MAX_APPEND_RECORDS || bytes > MAX_APPEND_BYTES {
            return Err(Refusal::TooLarge { limit: self.append_limit() });
        }
        self.waiting_bytes = bytes;
        self.waiting.push(Waiting { kind: decision.kind(), tip: decision.next(), body: decision.body().to_vec() });
        Ok(())
    }

    fn barrier(&mut self) -> Settled {
        if let Some(claim) = &self.unsettled { return Settled::Unknown(claim.clone()); }
        let waiting = std::mem::take(&mut self.waiting);
        self.waiting_bytes = 0;
        if waiting.is_empty() {
            return if self.tenure.is_some() { Settled::Held(self.tip) } else { Settled::Refused(Refusal::NotSent) };
        }
        // An error is from before the append was sent. The writer is gone then.
        self.write(waiting).unwrap_or(Settled::Refused(Refusal::NotSent))
    }

    fn unsettled(&self) -> Option<&Claim> { self.unsettled.as_deref() }

    fn settle(&self, claim: &Claim) -> io::Result<Settled> {
        if claim.origin().db() != &self.db { return Err(io::ErrorKind::InvalidInput.into()); }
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
        let mut tip = self.root_tip;
        for span in &self.spans { self.deliver(&span.segment, span.next, &mut tip, each)?; }
        self.deliver(tenure.writer.segment(), tenure.next, &mut tip, each)?;
        if tip == self.tip { Ok(()) } else { Err(invalid("the log ends at another tip")) }
    }

    fn checkpoint(&mut self, image: &[u8]) -> io::Result<()> {
        if !self.waiting.is_empty() { return Err(invalid("a checkpoint between a decision and its barrier")); }
        // A successor may already own the head if the session lock was lost.
        // Recheck under the same exclusion used by creation and takeover.
        let turn = self.images.lock()?;
        self.require_current()?;
        let tenure = self.tenure.take().ok_or_else(Self::stopped)?;
        let through = before(tenure.next)?;
        let root = self.images.write(&self.root, self.tip, image)?;
        let retirement = self.images.retirement(&root, &turn)?;
        // The records do not mask one another, so no masking position is claimed.
        let checkpoint = tenure.writer.checkpoint(through, root_digest(&root.bytes), Lsn(0)).map_err(io::Error::other)?;
        // Expose the new root to `RootFetch` before `reseal` asks the log to confirm it.
        self.roots.stage(&root, &checkpoint);
        let tenure = self.roll(tenure, Some(checkpoint.clone()))?;
        // The head names the new root from here on.
        self.roots.hold(&root, &checkpoint);
        self.root = root;
        self.root_tip = self.tip;
        self.image = image.to_vec();
        self.spans.clear();
        self.appended = 0;
        self.retire(checkpoint)?;
        retirement.finish()?;
        self.tenure = Some(tenure);
        Ok(())
    }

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
        self.spans.len() + 1 >= MANY_SEGMENTS || self.appended >= MANY_BYTES
            || self.tip.sequence.saturating_sub(self.root_tip.sequence) >= MANY_RECORDS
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
    use rtdb_value::coord::Version;

    const ID: [u8; 16] = [8; 16];
    const KEY: [u8; 32] = [5; 32];

    fn new_log(path: &std::path::Path) -> io::Result<EmbeddedLog> {
        Ok(create(site::create(path)?, ID, &KEY, own_installation(&ID)?, NodePorts::host(),
            Tip::birth(Version(0)), b"birth")?.log)
    }

    fn reopen(path: &std::path::Path) -> io::Result<EmbeddedLog> {
        Ok(open(site::open(path)?, ID, &KEY, own_installation(&ID)?, NodePorts::host())?.log)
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
            send(&client, writer.as_ref(), &expected, at, records).await
        })?;
        assert!(matches!(sent, Sent::Held));
        drop(log);
        let reopened = reopen(&path)?;
        assert!(matches!(reopened.settle(&claim)?, Settled::Held(tip) if tip == last));
        assert_eq!(reopened.settle(&miscounted).unwrap_err().kind(), io::ErrorKind::InvalidData);
        Ok(())
    }
}
