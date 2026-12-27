//! Standalone materialized checkpoints. The authenticated digest covers the header
//! and all records. The payload itself is plaintext and needs storage protection.
//! A checkpoint holds the state of its first cut whole, and each later cut as an edit of the one before it ([`cut`]).

use super::{*, ended_rows::{Cuts, EndedRows, first_told}};
use rtdb_domain::retry_identity::RetryIdentity;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_w32_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_w43_step;

use snapshot_step::Closing;

const MAGIC: &[u8; 8] = b"RTDBTMEM";
const FORMAT: u16 = 24;
const FULL_MAGIC: &[u8; 8] = b"RTDBTFUL";
const FULL_FORMAT: u16 = 25;

struct SnapshotDigest;

impl TokenPayload for SnapshotDigest {
    const PURPOSE: &'static str = "rtdb.typed-memory/snapshot/v1";
    const MAX_BYTES: usize = 32;
    fn invalid() -> Anomaly { invalid() }
}

struct FullSnapshotDigest;

impl TokenPayload for FullSnapshotDigest {
    const PURPOSE: &'static str = "rtdb.typed-memory/full-snapshot/v1";
    const MAX_BYTES: usize = 32;
    fn invalid() -> Anomaly { invalid() }
}

pub(super) fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid materialized memory snapshot")
}

/// The refusal of bytes that this engine names as its own but wrote in another version. No part of them is read.
pub(super) fn other_format(found: impl std::fmt::Display, reads: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_typed_model::errors::EMBEDDED_FORMAT, format!("This engine reads {reads} and not {found}"))
}

fn require_format(body: &[u8], magic: &[u8; 8], format: u16) -> Result<()> {
    let found = body.strip_prefix(magic.as_slice()).and_then(|rest| rest.first_chunk::<2>()).ok_or_else(invalid)?;
    let found = u16::from_le_bytes(*found);
    if snapshot_step::format_read(found, format) { return Ok(()); }
    Err(other_format(format_args!("snapshot format {found}"), format_args!("snapshot format {format}")))
}

macro_rules! snapshot_write {
    ($out:expr, $record:expr) => {
        bincode::serialize_into(&mut *$out, &$record).map_err(|_| $crate::memory::snapshot::invalid())?
    };
}

macro_rules! snapshot_read {
    ($input:expr) => {{
        use bincode::Options as _;
        bincode::DefaultOptions::new().with_fixint_encoding().with_limit($input.len() as u64)
            .deserialize_from(&mut *$input).map_err(|_| $crate::memory::snapshot::invalid())?
    }};
}

// They follow the macros that they use.
mod cut;
mod materialized;
pub(super) use cut::encode_cut;

type StoredRestore = (Version, Version, Option<Timestamp>, Option<Timestamp>);

fn store_restore(link: RestoreLink) -> StoredRestore {
    (link.cap, link.marker, link.cap_time, link.marker_commit)
}

fn load_restore((cap, marker, cap_time, marker_commit): StoredRestore) -> RestoreLink {
    RestoreLink { cap, marker, cap_time, marker_commit }
}

/// The cuts, limits and restores that a snapshot opens with.
struct Opening {
    birth: BirthLine,
    floor: u64,
    head: u64,
    window: Option<(std::time::Duration, std::time::Duration)>,
    limits: Option<reservation::Limits>,
    restores: Vec<RestoreLink>,
    inherited_restores: Option<Shared<Vec<RestoreLink>>>,
    masked: BTreeSet<uuid::Uuid>,
}

/// The family that a snapshot carries, and the units that its entries may not name.
struct Lineage {
    writers: Option<family::WriterImage>,
    row_iids: Arc<RowIidKey>,
    family: Arc<Mutex<purge::Family>>,
    member: Arc<purge::MemberHistory>,
    closed: BTreeSet<KeyId>,
}

type Receipts = imbl::OrdMap<RetryIdentity, MemoryReceipt>;

/// A frozen cut. Capturing and cloning share immutable roots. Encode off the writer's task.
#[derive(Clone)]
pub struct MaterializedSnapshot {
    writers: Option<family::WriterImage>,
    id: [u8; 16],
    key: [u8; 32],
    head: u64,
    birth: BirthLine,
    pins: retention::FrozenPins,
    window: Option<(std::time::Duration, std::time::Duration)>,
    history: imbl::OrdMap<u64, Arc<Entry>>,
    globals: Shared<BTreeMap<Vec<u8>, BTreeSet<Version>>>,
    receipts: Receipts,
    book: Shared<reservation::Book>,
    limits: Option<reservation::Limits>,
    restores: Shared<Vec<RestoreLink>>,
    inherited_restores: Option<Shared<Vec<RestoreLink>>>,
    family: purge::Family,
    masked: Shared<BTreeSet<uuid::Uuid>>,
    answers: HeldAnswers,
}

/// A size belongs to the immutable entry and the one that it is an edit of, never to its position alone.
/// Weak identity also invalidates a hit when Arc::make_mut edits a cut
/// during collection, purge or a stationary deadline firing.
#[derive(Default)]
pub(crate) struct FullSnapshotSize {
    entries: BTreeMap<u64, (CutIdentity, usize)>,
}

/// The cut that an entry is written over, and the entry.
type CutIdentity = (Option<std::sync::Weak<Entry>>, std::sync::Weak<Entry>);

fn same_cut(left: &CutIdentity, right: &CutIdentity) -> bool {
    let prior = left.0.as_ref().zip(right.0.as_ref()).map(|(a, b)| a.ptr_eq(b));
    snapshot_w43_step::reusable(left.1.ptr_eq(&right.1), left.0.is_none(), right.0.is_none(), prior)
}

struct Remaining(Option<usize>);

impl Remaining {
    fn charge(&mut self, length: usize) -> Result<()> {
        self.0 = snapshot_w32_step::charged(self.0, length);
        self.0.map(drop).ok_or_else(invalid)
    }
}

impl std::io::Write for Remaining {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.charge(bytes.len()).map_err(|_| std::io::ErrorKind::FileTooLarge)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

impl FullSnapshotSize {
    /// Count through the production codecs, stopping as soon as the
    /// checkpoint cannot fit. Never allocate or authenticate a second image.
    pub(crate) fn admit(&mut self, db: &MemoryDatabase, limit: usize) -> std::io::Result<()> {
        let mut out = Remaining(Some(limit));
        let result = self.count(db, &mut out);
        if out.0.is_none() { return Err(std::io::ErrorKind::FileTooLarge.into()); }
        result.map_err(std::io::Error::other)
    }

    fn count(&mut self, db: &MemoryDatabase, out: &mut Remaining) -> Result<()> {
        out.charge(FULL_MAGIC.len() + FULL_FORMAT.to_le_bytes().len() + db.id.len() + FullSnapshotDigest::MAX_SEALED_BYTES)?;
        snapshot_write!(out, db.publication.writer_image());
        let family = db.detached_ledger()?;
        db.encode_member_controls(&family, out, true)?;
        self.entries.retain(|at, _| db.history.contains_key(at));
        let mut prior: Option<&Arc<Entry>> = None;
        for at in db.birth.positions(db.retention.floor, db.head) {
            let entry = db.history.get(&at).ok_or_else(invalid)?;
            let identity = (prior.map(Arc::downgrade), Arc::downgrade(entry));
            let held = self.entries.get(&at).map(|(old, length)| (same_cut(old, &identity), *length));
            if let Some(length) = snapshot_w32_step::known_size(held) {
                out.charge(length)?;
            } else {
                let before = out.0.ok_or_else(invalid)?;
                encode_cut(prior.map(|prior| &**prior), entry, out)?;
                self.entries.insert(at, (identity, snapshot_w32_step::spent(before, out.0).ok_or_else(invalid)?));
            }
            prior = Some(entry);
        }
        Ok(())
    }
}

impl MemoryDatabase {
    /// Clone this database at its current head in constant time using copy-on-write
    /// structural sharing, preserving all retained unpinned history with zero serialization
    /// and completely detached mutable and erasure state.
    pub fn fork_snapshot(&self) -> Self {
        let member = self.member.as_ref().map(|member| member.snapshot_clone());
        let lease = member.as_ref().map(Arc::downgrade);
        let family = self.erasures.lock().expect("memory erase ledger")
            .detach_snapshot(DatabaseId(self.id), lease);
        self.copy_for_family(member, Arc::new(Mutex::new(family)))
    }

    pub(super) fn copy_for_family(
        &self, member: Option<Arc<purge::MemberHistory>>, erasures: Arc<Mutex<purge::Family>>,
    ) -> Self {
        let answers = self.answers.lock().expect("memory answer holds").clone();
        Self {
            publication: self.publication.detached(),
            id: self.id,
            key: self.key,
            row_iids: Arc::clone(&self.row_iids),
            head: self.head,
            birth: self.birth,
            retention: self.retention.detach_snapshot(),
            binding_proposal_window: self.binding_proposal_window,
            state: Arc::clone(&self.state),
            history: self.history.clone(),
            keyed_history: self.keyed_history.clone(),
            named_global_history: self.named_global_history.clone(),
            receipts: self.receipts.clone(),
            reservations: self.reservations.clone(),
            reservation_limits: self.reservation_limits,
            restores: self.restores.clone(),
            inherited_restores: self.inherited_restores.clone(),
            erasures,
            masked_armings: self.masked_armings.clone(),
            answers: Mutex::new(answers),
            member,
            #[cfg(any(test, feature = "test-support"))]
            fault_hook: self.fault_hook.clone(),
        }
    }

    /// Freeze all checkpoint roots in constant time, including the erase ledger.
    pub fn capture_snapshot(&self) -> MaterializedSnapshot {
        MaterializedSnapshot {
            writers: self.publication.writer_image(),
            id: self.id, key: self.key, head: self.head, birth: self.birth, pins: self.retention.freeze(),
            window: self.binding_proposal_window, history: self.history.clone(),
            globals: self.named_global_history.clone(), receipts: self.receipts.clone(),
            book: self.reservations.clone(), limits: self.reservation_limits, restores: self.restores.clone(),
            inherited_restores: self.inherited_restores.clone(),
            family: self.erasures.lock().expect("memory erase ledger").clone(),
            masked: self.masked_armings.clone(), answers: self.answers.lock().expect("memory answer holds").clone(),
        }
    }

    /// Checkpoint an independent database, collecting unpinned cuts as for reclaim(head).
    pub fn export_snapshot_bytes(&self) -> Result<Vec<u8>> { self.capture_snapshot().to_bytes() }

    /// Export a lossless full-history snapshot preserving `retention.floor`, all retained
    /// cuts from the retained birth through the local log, raw `EventList`s, sections, pins, receipts,
    /// reservations, answers, and detached erasure lineage with full parity to [`Self::fork_snapshot`].
    pub fn export_full_snapshot_bytes(&self) -> Result<Vec<u8>> {
        self.require_live()?;
        let derived = RowIidKey::derive(&self.key).map_err(|_| invalid())?;
        if !self.row_iids.same_key(&derived) {
            return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A forked database with a distinct token key cannot export a standalone full snapshot",
            ));
        }
        let mut bytes = FULL_MAGIC.to_vec();
        bytes.extend_from_slice(&FULL_FORMAT.to_le_bytes());
        bytes.extend_from_slice(&self.id);
        snapshot_write!(&mut bytes, self.publication.writer_image());
        self.encode_full(&mut bytes)?;
        let tag = TokenSealer::new(self.id)
            .seal::<FullSnapshotDigest>(FULL_FORMAT.into(), &self.key, &Sha256::digest(&bytes))?;
        bytes.extend_from_slice(&tag.into_bytes());
        Ok(bytes)
    }

    /// Authenticate and reopen a checkpoint with the database's original token key. A checkpoint of another format is refused
    /// as `EMBEDDED_FORMAT` and stays as it is: the engine that wrote it still opens it.
    pub fn from_snapshot_bytes(key: [u8; 32], bytes: &[u8]) -> Result<Self> {
        let end = bytes.len().checked_sub(SnapshotDigest::MAX_SEALED_BYTES).ok_or_else(invalid)?;
        let (body, tag) = bytes.split_at(end);
        require_format(body, MAGIC, FORMAT)?;
        let id = body.get(10..26).ok_or_else(invalid)?.try_into().map_err(|_| invalid())?;
        let expected = TokenSealer::new(id).open::<SnapshotDigest>(FORMAT.into(), &key, tag)?;
        if expected.as_slice() != &Sha256::digest(body)[..] { return Err(invalid()); }
        Self::decode_body(id, key, &mut &body[26..])
    }

    /// Authenticate and reopen a lossless full-history snapshot with the database's original token key.
    pub fn from_full_snapshot_bytes(key: [u8; 32], bytes: &[u8]) -> Result<Self> {
        let end = bytes.len().checked_sub(FullSnapshotDigest::MAX_SEALED_BYTES).ok_or_else(invalid)?;
        let (body, tag) = bytes.split_at(end);
        require_format(body, FULL_MAGIC, FULL_FORMAT)?;
        let id = body.get(10..26).ok_or_else(invalid)?.try_into().map_err(|_| invalid())?;
        let expected = TokenSealer::new(id).open::<FullSnapshotDigest>(FULL_FORMAT.into(), &key, tag)?;
        if expected.as_slice() != &Sha256::digest(body)[..] { return Err(invalid()); }
        Self::decode_full_body(id, key, &mut &body[26..])
    }

    fn detached_ledger(&self) -> Result<purge::Family> {
        let guard = self.erasures.lock().expect("memory erase ledger");
        if !guard.has_member(DatabaseId(self.id)) { return Err(invalid()); }
        Ok(guard.detach_snapshot(DatabaseId(self.id), None))
    }

    fn encode_full(&self, out: &mut Vec<u8>) -> Result<()> {
        self.encode_member(&self.detached_ledger()?, out, true)
    }

    /// A cohort encodes the ledger once. A standalone image carries its own detached ledger.
    pub(super) fn encode_member(&self, family: &purge::Family, out: &mut Vec<u8>, write_ledger: bool) -> Result<()> {
        self.encode_member_controls(family, out, write_ledger)?;
        let mut prior: Option<&Entry> = None;
        for at in self.birth.positions(self.retention.floor, self.head) {
            let entry = self.history.get(&at).ok_or_else(invalid)?;
            encode_cut(prior, entry, out)?;
            prior = Some(entry);
        }
        Ok(())
    }

    pub(super) fn encode_member_controls(&self, family: &purge::Family, out: &mut impl std::io::Write, write_ledger: bool) -> Result<()> {
        if !write_ledger { snapshot_write!(out, self.publication.writer_image().ok_or_else(invalid)?); }
        let answers = self.answers.lock().expect("memory answer holds").clone();
        let floor = self.retention.floor;
        snapshot_write!(out, (
            self.birth.stored(),
            floor,
            self.head,
            self.binding_proposal_window,
            self.reservation_limits,
            self.restores.iter().copied().map(store_restore).collect::<Vec<_>>(),
            self.inherited_restores.as_ref().map(|links| links.iter().copied().map(store_restore).collect::<Vec<_>>()),
            &*self.masked_armings,
        ));
        self.retention.freeze().encode(out)?;
        if write_ledger { family.encode_full_snapshot(DatabaseId(self.id), out)?; }
        encode_receipts(DatabaseId(self.id), family, &self.receipts, out)?;
        encode_book(&self.reservations, out)?;
        snapshot_write!(out, &*self.named_global_history);
        let held_answers: Vec<_> = answers.iter()
            .map(|(handle, held)| (handle.position, &held.body, &held.erasure))
            .collect();
        snapshot_write!(out, held_answers);
        Ok(())
    }

    fn decode_full_body(id: [u8; 16], key: [u8; 32], input: &mut &[u8]) -> Result<Self> {
        let writers = snapshot_read!(input);
        let opening = decode_opening(input)?;
        let retention = retention::Retention::decode_snapshot(input, opening.birth, opening.floor, opening.head)?;
        let (family, member) = purge::Family::decode_full_snapshot(DatabaseId(id), opening.head, input)?;
        let closed = family.settled_closed_units(DatabaseId(id));
        let row_iids = Arc::new(RowIidKey::derive(&key).map_err(|_| invalid())?);
        Self::decode_cuts(id, key, input, opening, retention, Lineage { writers, row_iids, family: Arc::new(Mutex::new(family)), member, closed })
    }

    pub(super) fn decode_member(
        id: [u8; 16], key: [u8; 32], input: &mut &[u8], row_iids: Arc<RowIidKey>,
        family: Arc<Mutex<purge::Family>>, member: Arc<purge::MemberHistory>,
    ) -> Result<Self> {
        let writers = Some(snapshot_read!(input));
        let opening = decode_opening(input)?;
        let retention = retention::Retention::decode_snapshot(input, opening.birth, opening.floor, opening.head)?;
        let closed = family.lock().expect("new memory erase ledger").settled_closed_units(DatabaseId(id));
        Self::decode_cuts(id, key, input, opening, retention, Lineage {
            writers, row_iids, family, member, closed,
        })
    }

    fn decode_body(id: [u8; 16], key: [u8; 32], input: &mut &[u8]) -> Result<Self> {
        let writers = snapshot_read!(input);
        let opening = decode_opening(input)?;
        let retention = retention::Retention::decode_snapshot(input, opening.birth, opening.floor, opening.head)?;
        let (family, member) = purge::Family::decode_snapshot(DatabaseId(id), opening.head, input)?;
        let closed = family.closed_units(DatabaseId(id));
        let row_iids = Arc::new(RowIidKey::derive(&key).map_err(|_| invalid())?);
        Self::decode_cuts(id, key, input, opening, retention, Lineage { writers, row_iids, family: Arc::new(Mutex::new(family)), member, closed })
    }

    /// Both forms of a snapshot go on alike once their family is read.
    fn decode_cuts(
        id: [u8; 16], key: [u8; 32], input: &mut &[u8], opening: Opening, retention: retention::Retention, lineage: Lineage,
    ) -> Result<Self> {
        let receipts = decode_receipts(input, id, opening.head, &lineage.family.lock().expect("new memory erase ledger"))?;
        let book = decode_book(input)?;
        let globals = decode_globals(input, &opening)?;
        let answers = decode_answers(input, opening.floor, opening.head)?;
        let (history, keyed_history) = decode_history(input, &opening, &lineage, &lineage.row_iids)?;
        let Opening { birth, head, window, limits, restores, inherited_restores, masked, .. } = opening;
        admit_evidence(birth, &answers, &receipts, &globals)?;
        let agrees = |at: Version, recorded: Option<Timestamp>| snapshot_step::time_agrees(
            history.get(&at.0).map(|entry| entry.state.time.map(|time| time.0)), recorded.map(|time| time.0),
        );
        let clocks_agree = restores.iter().all(|link| agrees(link.cap, link.cap_time) && agrees(link.marker, link.marker_commit));
        let entry = snapshot_step::complete_cuts(history.get(&head), clocks_agree, input.len()).ok_or_else(invalid)?;
        let state = Arc::clone(&entry.state);
        lineage.validate_keys(id, head, &history)?;
        let database = Self {
            publication: family::Publication::from_image(lineage.writers),
            id, key, row_iids: lineage.row_iids, birth, head, retention, binding_proposal_window: window,
            state, history, keyed_history, named_global_history: Shared(Arc::new(globals)), receipts,
            reservations: Shared(Arc::new(book)), reservation_limits: limits, restores: Shared(Arc::new(restores)), inherited_restores,
            erasures: lineage.family, masked_armings: Shared(Arc::new(masked)),
            answers: Mutex::new(Shared(Arc::new(answers))), member: Some(lineage.member),
            #[cfg(any(test, feature = "test-support"))]
            fault_hook: None,
        };
        if !database.receipts.values().all(|receipt| database.receipt_agrees(receipt)) { return Err(invalid()); }
        Ok(database)
    }
}

impl Lineage {
    fn validate_keys(&self, id: [u8; 16], head: u64, history: &Cuts) -> Result<()> {
        let family = self.family.lock().expect("new memory erase ledger");
        let closing = family.terminal(DatabaseId(id)).map(|cut| Closing {
            same_database: cut.basis.database_id() == id,
            position: cut.basis.position(),
            recorded: cut.system_time.0,
            kept: history.get(&cut.basis.position()).map(|entry| entry.state.time.map(|time| time.0)),
        });
        let target_present = family.key_targets().get(&id).map(|at| history.contains_key(&at.0));
        if !snapshot_step::admitted_keys(head, closing, target_present) { return Err(invalid()); }
        Ok(())
    }
}

fn decode_opening(input: &mut &[u8]) -> Result<Opening> {
    let ((cut, root, reported), floor, head, window, limits, restores, inherited_restores, masked):
        ((u64, u64, Option<Version>), u64, u64, _, _, Vec<StoredRestore>, Option<Vec<StoredRestore>>, _) = snapshot_read!(input);
    let birth = BirthLine { cut, root, reported };
    let restores = restores.into_iter().map(load_restore).collect::<Vec<_>>();
    let inherited_restores = inherited_restores.map(|stored| Shared(Arc::new(stored.into_iter().map(load_restore).collect::<Vec<_>>())));
    let inherited = inherited_restores.as_ref().map_or(&[][..], |links| links.as_slice());
    let inherited_spans = inherited.iter().map(|link| (link.cap.0, link.marker.0)).collect::<Vec<_>>();
    admit_inherited(&inherited_spans, birth)?;
    let spans = restores.iter().map(|link| (link.cap.0, link.marker.0)).collect::<Vec<_>>();
    let clocks_valid = restores.iter().chain(inherited.iter()).all(|link| link.checked_time(None).is_some());
    let chain = inherited.iter().chain(restores.iter());
    let linked = chain.clone().zip(chain.skip(1)).all(|(&prior, &next)| next.follows(Some(prior), Some(prior.marker.0)));
    if !snapshot_step::opening_admitted(cut, root, floor, head, &spans, inherited.last().map(|link| link.marker.0), clocks_valid, linked) {
        return Err(invalid());
    }
    Ok(Opening { birth, floor, head, window, limits, restores, inherited_restores, masked })
}

/// The inherited restores of a snapshot end at the root of its parent, and its birth rests on them.
fn admit_inherited(spans: &[(u64, u64)], birth: BirthLine) -> Result<()> {
    if !snapshot_step::restores_sound(spans, 0, birth.root)
        || !snapshot_w29_step::report_known(spans, birth.reported.map(|marker| marker.0), birth.cut)
        || !snapshot_w29_step::cut_stands(spans, birth.cut)
    { return Err(invalid()); }
    Ok(())
}

/// No answer, receipt or global names a version that the line of `birth` passed over.
fn admit_evidence(
    birth: BirthLine, answers: &BTreeMap<AnswerHandle, Arc<HeldAnswer>>, receipts: &Receipts,
    globals: &BTreeMap<Vec<u8>, BTreeSet<Version>>,
) -> Result<()> {
    if !snapshot_w29_step::evidence_on_line(
        answers.keys().any(|handle| birth.excludes(handle.position)),
        receipts.values().any(|receipt| birth.excludes(receipt.position().0)),
        globals.values().flatten().any(|at| birth.excludes(at.0)),
    ) { return Err(invalid()); }
    Ok(())
}

fn decode_globals(input: &mut &[u8], opening: &Opening) -> Result<BTreeMap<Vec<u8>, BTreeSet<Version>>> {
    let globals: BTreeMap<Vec<u8>, BTreeSet<Version>> = snapshot_read!(input);
    if globals.values().flatten().any(|v| !snapshot_step::cut_retained(v.0, opening.floor, opening.head)) { return Err(invalid()); }
    Ok(globals)
}

fn decode_answers(input: &mut &[u8], floor: u64, head: u64) -> Result<BTreeMap<AnswerHandle, Arc<HeldAnswer>>> {
    let mut answers = BTreeMap::new();
    let count: usize = snapshot_read!(input);
    for _ in 0..count {
        let (position, body, erasure): (u64, Vec<u8>, AnswerErasure) = snapshot_read!(input);
        let handle = AnswerHandle::from_body(position, &body);
        if !snapshot_step::cut_retained(position, floor, head)
            || answers.insert(handle, Arc::new(HeldAnswer { body, erasure })).is_some() {
            return Err(invalid());
        }
    }
    Ok(answers)
}

struct AnswerJournalDigest;

impl TokenPayload for AnswerJournalDigest {
    const PURPOSE: &'static str = "rtdb.typed-memory/answer-journal/v1";
    const MAX_BYTES: usize = 32;
    fn invalid() -> Anomaly { invalid() }
}

impl MemoryDatabase {
    /// One canonical record for the staged page, including its fused inputs.
    pub(super) fn encode_answer_batch(&self, pending: Vec<(AnswerHandle, HeldAnswer)>) -> Result<Option<Vec<u8>>> {
        if !snapshot_w29_step::page_recorded(pending.len()) { return Ok(None); }
        let sealer = TokenSealer::new(self.id);
        let mut unique = BTreeMap::new();
        for (handle, held) in pending { unique.entry(handle).or_insert(held); }
        let mut body = Vec::new();
        snapshot_write!(&mut body, unique.len());
        for (handle, held) in unique {
            snapshot_write!(&mut body, (handle.position, &held.body, &held.erasure));
        }
        let tag = sealer.seal::<AnswerJournalDigest>(self.head, &self.key, &Sha256::digest(&body))?;
        body.extend_from_slice(&tag.into_bytes());
        Ok(Some(body))
    }

    /// Replay at the issuing head, before later guarded decisions. Authenticate
    /// the complete set and check retention and erasure before installing any.
    pub(crate) fn restore_journal_answers(&mut self, bytes: &[u8]) -> Result<()> {
        self.require_live()?;
        let end = bytes.len().checked_sub(AnswerJournalDigest::MAX_SEALED_BYTES).ok_or_else(invalid)?;
        let (body, tag) = bytes.split_at(end);
        let expected = TokenSealer::new(self.id).open::<AnswerJournalDigest>(self.head, &self.key, tag)?;
        if expected.as_slice() != &Sha256::digest(body)[..] { return Err(invalid()); }
        let mut input = body;
        let incoming = decode_answers(&mut input, self.retention.floor, self.head)?;
        let outside = incoming.keys().any(|handle| self.birth.excludes(handle.position));
        if !snapshot_w29_step::journal_admitted(input.len(), incoming.len(), outside) {
            return Err(invalid());
        }
        let family = self.erasures.lock().expect("memory erase ledger");
        let closed = family.closed_units(DatabaseId(self.id));
        for held in incoming.values() {
            held.erasure.check(|unit| closed.contains(unit), |_, _| false)?;
        }
        self.answers.get_mut().expect("memory answer holds").extend(incoming);
        Ok(())
    }
}

/// Every retained cut in its order, each over the one before it. The member's history learns of each one.
fn decode_history(input: &mut &[u8], opening: &Opening, lineage: &Lineage, row_iids: &RowIidKey) -> Result<(Cuts, KeyedHistory)> {
    let mut previous_time = None;
    let mut history = imbl::OrdMap::new();
    let mut prior: Option<Arc<Entry>> = None;
    let mut keyed_history = KeyedHistory::default();
    let epoch = lineage.family.lock().expect("new memory erase ledger").erase_epoch();
    for at in opening.birth.positions(opening.floor, opening.head) {
        let entry = Arc::new(cut::decode_cut(input, at, prior.as_deref(), &lineage.closed, epoch)?);
        let time = entry.state.time.map(|time| time.0);
        if snapshot_step::time_regresses(previous_time, time) { return Err(invalid()); }
        previous_time = time;
        keyed_history.record(at, &entry.feed, row_iids);
        lineage.member.remember(at, &entry);
        history.insert(at, Arc::clone(&entry));
        prior = Some(entry);
    }
    for at in EndedRows::at_floor(&history).drop_from(&mut history) { lineage.member.remember(at, &history[&at]); }
    Ok((history, keyed_history))
}

impl MaterializedSnapshot {
    /// Encode a standalone checkpoint. Linked families require coordinated recovery.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&FORMAT.to_le_bytes());
        bytes.extend_from_slice(&self.id);
        snapshot_write!(&mut bytes, self.writers);
        self.encode(&mut bytes)?;
        let tag = TokenSealer::new(self.id).seal::<SnapshotDigest>(FORMAT.into(), &self.key, &Sha256::digest(&bytes))?;
        bytes.extend_from_slice(&tag.into_bytes());
        Ok(bytes)
    }

    /// The cuts from `floor` on and the erase ledger, as a reclaim to `floor` leaves them.
    fn reclaimed(&self, floor: u64, head: &State) -> (Cuts, purge::Family) {
        let own = DatabaseId(self.id);
        let (mut cuts, mut family, mut ended) = (self.history.clone(), self.family.clone(), EndedRows::default());
        for at in self.history.range(..floor).map(|(&at, _)| at) {
            ended.note(&cuts.remove(&at).expect("a collected cut exists"));
        }
        if family.names_keys_at(own, Version(floor)) && self.pins.tells_no_more(floor) { ended.end_floor_commit(&mut cuts); }
        ended.drop_from(&mut cuts);
        family.release_keys(own, first_told(&cuts), head.time.max(self.pins.witnessed_lower()));
        (cuts, family)
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        let head = self.history.get(&self.head).ok_or_else(invalid)?;
        let floor = self.pins.floor(self.head);
        let (cuts, family) = self.reclaimed(floor, &head.state);
        snapshot_write!(out, (
            self.birth.stored(), floor, self.head, self.window, self.limits,
            self.restores.iter().copied().map(store_restore).collect::<Vec<_>>(),
            self.inherited_restores.as_ref().map(|links| links.iter().copied().map(store_restore).collect::<Vec<_>>()), &*self.masked,
        ));
        self.pins.encode(out)?;
        family.encode_snapshot(DatabaseId(self.id), out)?;
        encode_receipts(DatabaseId(self.id), &family, &self.receipts, out)?;
        encode_book(&self.book, out)?;
        let globals: BTreeMap<_, _> = self.globals.iter().filter_map(|(name, versions)| {
            let retained: Vec<_> = versions.range(Version(floor)..).collect();
            (!retained.is_empty()).then_some((name, retained))
        }).collect();
        snapshot_write!(out, globals);
        let answers: Vec<_> = self.answers.iter().filter(|(handle, _)| snapshot_w29_step::position_kept(handle.position, floor))
            .map(|(handle, held)| (handle.position, &held.body, &held.erasure)).collect();
        snapshot_write!(out, answers);
        let mut prior: Option<materialized::Kept> = None;
        for at in self.birth.positions(floor, self.head) {
            let kept = materialized::Kept::of(prior.as_ref(), cuts.get(&at).ok_or_else(invalid)?);
            encode_cut(prior.as_ref().map(|prior| &prior.entry), &kept.entry, out)?;
            prior = Some(kept);
        }
        Ok(())
    }
}

fn encode_receipts(id: DatabaseId, family: &purge::Family, receipts: &Receipts, out: &mut impl std::io::Write) -> Result<()> {
    let closed = family.closed_units(id);
    snapshot_write!(out, receipts.len());
    for (key, receipt) in receipts {
        snapshot_write!(out, (key.as_bytes(), receipt.position()));
        match receipt {
            MemoryReceipt::Redacted { .. } => snapshot_write!(out, false),
            MemoryReceipt::Comparable { commitment, fingerprint, recorded, units, folded, since } => {
                if snapshot_step::receipt_redacted(units.is_disjoint(&closed), family.reached_since(id, folded, *since)) {
                    snapshot_write!(out, false);
                    continue;
                }
                let bytes = recorded.checkpoint_bytes().map_err(|_| invalid())?;
                snapshot_write!(out, (true, commitment, fingerprint, bytes, units, &folded.tables, folded.any, since));
            }
        }
    }
    Ok(())
}

fn encode_book(book: &reservation::Book, out: &mut impl std::io::Write) -> Result<()> {
    snapshot_write!(out, (book.sequence(), book.restore_fence(), book.succession(), book.len()));
    for (&sequence, turn) in book.live() {
        let footprint = reservation::Footprint::encode_all(&turn.footprint).map_err(|_| invalid())?;
        snapshot_write!(out, (sequence, turn.principal, turn.lapse, footprint));
    }
    Ok(())
}

fn decode_receipts(input: &mut &[u8], id: [u8; 16], head: u64, family: &purge::Family) -> Result<Receipts> {
    let count: usize = snapshot_read!(input);
    let mut receipts = Receipts::new();
    let mut positions = BTreeSet::new();
    for _ in 0..count {
        let (key, receipt) = decode_receipt(input, DatabaseId(id), head, family)?;
        if !positions.insert(receipt.position()) || receipts.insert(key, receipt).is_some() { return Err(invalid()); }
    }
    Ok(receipts)
}

fn decode_receipt(input: &mut &[u8], id: DatabaseId, head: u64, family: &purge::Family) -> Result<(RetryIdentity, MemoryReceipt)> {
    let (key, position, comparable): (Vec<u8>, Version, bool) = snapshot_read!(input);
    if !snapshot_step::position_decided(position.0, head) { return Err(invalid()); }
    let key = RetryIdentity::decode_ledger_bytes(&key)?;
    if !comparable { return Ok((key, MemoryReceipt::Redacted { position })); }
    let (commitment, fingerprint, bytes, units, tables, any, since): (_, _, Vec<u8>, _, _, _, usize) = snapshot_read!(input);
    let recorded = Recorded::from_checkpoint_bytes(&bytes).map_err(|_| invalid())?;
    let (Recorded::Applied { head, .. } | Recorded::Refused { head, .. }) = &recorded;
    if !snapshot_step::receipt_rooted(head.cut.through == position, family.inherits_decision(id, &head.cut), since, family.erase_epoch()) {
        return Err(invalid());
    }
    Ok((key, MemoryReceipt::Comparable { commitment, fingerprint, recorded, units, folded: Folded { tables, any }, since }))
}

fn decode_book(input: &mut &[u8]) -> Result<reservation::Book> {
    let (sequence, fence, succession, count): (u64, _, _, usize) = snapshot_read!(input);
    let mut book = reservation::Book::default();
    if let Some(fence) = fence { let _ = book.fence(fence); }
    if let Some(succession) = succession { book.succeed(succession); }
    for _ in 0..count { decode_turn(input, &mut book, sequence)?; }
    book.resume_above(sequence);
    Ok(book)
}

fn decode_turn(input: &mut &[u8], book: &mut reservation::Book, sequence: u64) -> Result<()> {
    let (turn, principal, lapse, bytes): (u64, _, _, Vec<u8>) = snapshot_read!(input);
    if !snapshot_step::turn_restorable(turn, sequence, book.get(turn).is_some()) { return Err(invalid()); }
    let footprint = reservation::Footprint::decode_all(&bytes).map_err(|_| invalid())?;
    if !book.restore(turn, reservation::Reservation { principal, lapse, footprint }) { return Err(invalid()); }
    Ok(())
}
