//! Standalone materialized checkpoints. The authenticated digest covers the header
//! and all records. The payload itself is plaintext and needs storage protection.

use super::{*, ended_rows::{Cuts, EndedRows, first_told}};
use rtdb_index::section::{SignedEntry, WideSummary};
use rtdb_typed::{checkpoint::Catalog, generation_floor::GenerationFloor, instant::Sample};
use rtdb_value::{domain::DomainName, epochs::{DomainEpoch, StructuralEpochs}, retry_identity::RetryIdentity};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod snapshot_w32_step;

use snapshot_step::Closing;

const MAGIC: &[u8; 8] = b"RTDBTMEM";
const FORMAT: u16 = 21;
const FULL_MAGIC: &[u8; 8] = b"RTDBTFUL";
const FULL_FORMAT: u16 = 22;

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

#[derive(Clone, Copy, PartialEq, Eq)]
enum SnapshotMode {
    Materialized,
    Full,
}

pub(super) fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid materialized memory snapshot")
}

/// The refusal of bytes that this engine names as its own but wrote in another version. No part of them is read.
pub(super) fn other_format(found: impl std::fmt::Display, reads: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_typed::errors::EMBEDDED_FORMAT, format!("This engine reads {reads} and not {found}"))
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
    mode: SnapshotMode,
}

/// The defining version, visibility, generation, dropped sketches and row count of a table.
type TableHead = (Version, Option<ScopeTagColumn>, u64, bool, usize);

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

/// A size belongs to the immutable entry, never to its position alone.
/// Weak identity also invalidates a hit when Arc::make_mut edits a cut
/// during collection, purge or a stationary deadline firing.
#[derive(Default)]
pub(crate) struct FullSnapshotSize {
    entries: BTreeMap<u64, (std::sync::Weak<Entry>, usize)>,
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
        for at in db.birth.positions(db.retention.floor, db.head) {
            let entry = db.history.get(&at).ok_or_else(invalid)?;
            let identity = Arc::downgrade(entry);
            let held = self.entries.get(&at).map(|(old, length)| (old.ptr_eq(&identity), *length));
            if let Some(length) = snapshot_w32_step::known_size(held) {
                out.charge(length)?;
            } else {
                let before = out.0.ok_or_else(invalid)?;
                encode_full_entry(entry, out)?;
                self.entries.insert(at, (identity, snapshot_w32_step::spent(before, out.0).ok_or_else(invalid)?));
            }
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
        for at in self.birth.positions(self.retention.floor, self.head) {
            encode_full_entry(self.history.get(&at).ok_or_else(invalid)?, out)?;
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
        Self::decode_cuts(id, key, input, opening, retention, Lineage { writers, row_iids, family: Arc::new(Mutex::new(family)), member, closed, mode: SnapshotMode::Full })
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
            writers, row_iids, family, member, closed, mode: SnapshotMode::Full,
        })
    }

    fn decode_body(id: [u8; 16], key: [u8; 32], input: &mut &[u8]) -> Result<Self> {
        let writers = snapshot_read!(input);
        let opening = decode_opening(input)?;
        let retention = retention::Retention::decode_snapshot(input, opening.birth, opening.floor, opening.head)?;
        let (family, member) = purge::Family::decode_snapshot(DatabaseId(id), opening.head, input)?;
        let closed = family.closed_units(DatabaseId(id));
        let row_iids = Arc::new(RowIidKey::derive(&key).map_err(|_| invalid())?);
        Self::decode_cuts(id, key, input, opening, retention, Lineage { writers, row_iids, family: Arc::new(Mutex::new(family)), member, closed, mode: SnapshotMode::Materialized })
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

/// Every retained cut in its order. The member's history learns of each one.
fn decode_history(input: &mut &[u8], opening: &Opening, lineage: &Lineage, row_iids: &RowIidKey) -> Result<(Cuts, KeyedHistory)> {
    let mut previous_time = None;
    let mut history = imbl::OrdMap::new();
    let mut keyed_history = KeyedHistory::default();
    let epoch = lineage.family.lock().expect("new memory erase ledger").erase_epoch();
    for at in opening.birth.positions(opening.floor, opening.head) {
        let entry = decode_entry_with_mode(input, at, &lineage.closed, epoch, lineage.mode)?;
        let time = entry.state.time.map(|time| time.0);
        if snapshot_step::time_regresses(previous_time, time) { return Err(invalid()); }
        previous_time = time;
        keyed_history.record(at, &entry.feed, row_iids);
        lineage.member.remember(at, &entry);
        history.insert(at, Arc::new(entry));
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
        if family.names_keys_at(own, Version(floor)) && self.pins.tells_no_more(floor, head) { ended.end_floor_commit(&mut cuts); }
        ended.drop_from(&mut cuts);
        family.release_keys(own, first_told(&cuts), head.time.max(self.pins.witnessed_lower()));
        (cuts, family)
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        let head = self.history.get(&self.head).ok_or_else(invalid)?;
        let floor = self.pins.floor(self.head, &head.state);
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
        for at in self.birth.positions(floor, self.head) {
            encode_entry(cuts.get(&at).ok_or_else(invalid)?, out)?;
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

pub(super) fn encode_full_entry(entry: &Entry, out: &mut impl std::io::Write) -> Result<()> {
    encode_entry_with_mode(entry, out, SnapshotMode::Full)
}

fn encode_entry(entry: &Entry, out: &mut Vec<u8>) -> Result<()> {
    encode_entry_with_mode(entry, out, SnapshotMode::Materialized)
}

fn encode_entry_with_mode(entry: &Entry, out: &mut impl std::io::Write, mode: SnapshotMode) -> Result<()> {
    let state = &entry.state;
    encode_state(state, out)?;
    encode_epochs(&state.epochs, out)?;
    encode_carries(&state.carries, out)?;
    snapshot_write!(out, state.instant_series.len());
    for (key, series) in &state.instant_series {
        snapshot_write!(out, (key, series.values().collect::<Vec<_>>()));
    }
    let mut retained = BTreeSet::new();
    for table in state.tables.values() { encode_table(table, out, mode, &mut retained)?; }
    encode_sections(state, out, mode, &retained)?;
    encode_changes(entry, out)
}

fn encode_state(state: &State, out: &mut impl std::io::Write) -> Result<()> {
    let catalog = Catalog {
        definitions: state.tables.values().map(|table| table.def.clone()).collect(),
        enrollments: state.wakeups.enrollments().cloned().collect(),
        progress: state.wakeup_progress.iter().map(|(key, value)| (key.clone(), value.clone())).collect(),
    };
    let dropped: Vec<_> = state.dropped.iter().map(|(table, info)| (table, &info.visibility, info.placed, info.rewind_exempt, info.at)).collect();
    snapshot_write!(out, (catalog.encode().map_err(|_| invalid())?, state.ancestry.0, state.time, state.incarnation, state.custody_edep,
        state.generation_floors.entries(), &state.named_globals, state.wakeup_lane_origin, &*state.deadlines, &state.expiries,
        dropped));
    Ok(())
}

fn encode_epochs(epochs: &StructuralEpochs, out: &mut impl std::io::Write) -> Result<()> {
    let domains: Vec<_> = epochs.domains().map(|(name, epoch)| (name, match epoch {
        DomainEpoch::Whole(value) => std::slice::from_ref(value),
        DomainEpoch::Partitioned(values) => values.as_slice(),
    })).collect();
    snapshot_write!(out, (epochs.catalog, epochs.erasure, domains));
    Ok(())
}

fn encode_carries(carries: &CarryBook, out: &mut impl std::io::Write) -> Result<()> {
    snapshot_write!(out, (&carries.kept_counts, &carries.settled, carries.reflected_erases, carries.grouped.len()));
    for (key, summary) in &carries.grouped {
        let sums: Vec<_> = summary.sums.iter().map(|sum| sum.to_le_bytes()).collect();
        snapshot_write!(out, (key, summary.rows, summary.length, sums));
    }
    Ok(())
}

/// Adds the versions that a materialized table keeps to `retained`. A full one keeps all, so nothing asks which.
fn encode_table(table: &Table, out: &mut impl std::io::Write, mode: SnapshotMode, retained: &mut BTreeSet<VersionId>) -> Result<()> {
    match mode {
        SnapshotMode::Materialized => {
            snapshot_write!(out, (table.defined_at, &table.visibility, table.generation, table.stats.sketches_dropped, table.rows.len()));
        }
        SnapshotMode::Full => {
            snapshot_write!(out, (table.defined_at, &table.visibility, table.generation, table.rows.len()));
        }
    }
    for (key, events) in &table.rows { encode_row(key, events, out, mode, retained)?; }
    if mode == SnapshotMode::Full {
        table.stats.encode_full_snapshot(out)?;
    }
    Ok(())
}

fn encode_row(key: &[u8], events: &EventList, out: &mut impl std::io::Write, mode: SnapshotMode, retained: &mut BTreeSet<VersionId>) -> Result<()> {
    match mode {
        SnapshotMode::Materialized => {
            let kept = materialized_events(events);
            snapshot_write!(out, (key, events.purged, kept.len()));
            for event in kept {
                retained.insert(event.version);
                encode_event(event, out)?;
            }
        }
        SnapshotMode::Full => {
            snapshot_write!(out, (key, events.purged, events.len()));
            for event in events {
                encode_event(event, out)?;
            }
        }
    }
    Ok(())
}

/// Preserve signed postings (including partial valid-time retractions) for each retained version.
fn encode_sections(state: &State, out: &mut impl std::io::Write, mode: SnapshotMode, retained: &BTreeSet<VersionId>) -> Result<()> {
    snapshot_write!(out, state.sections.len());
    for (key, section) in &state.sections {
        let entries: Vec<_> = section.entries()
            .filter(|e| snapshot_step::posting_kept(mode == SnapshotMode::Full, retained.contains(&e.version))).collect();
        snapshot_write!(out, (key, entries));
    }
    Ok(())
}

fn encode_changes(entry: &Entry, out: &mut impl std::io::Write) -> Result<()> {
    snapshot_write!(out, (&entry.delta, &entry.expiry_transfers, &entry.changes, &entry.erased.by_table,
        &entry.erased.labels, entry.erased.inherited, &entry.erased.series, entry.feed.len()));
    for event in entry.feed.iter() {
        snapshot_write!(out, (event.series_ordinal, &event.change, &event.removal.units, event.removal.masked,
            event.removal.masks_image, event.removal.masked_put, &event.visibility, &event.column_coordinates));
    }
    Ok(())
}

fn encode_event(event: &Event, out: &mut impl std::io::Write) -> Result<()> {
    snapshot_write!(out, (event.version, event.owner, event.valid));
    match &event.operation {
        EventOperation::Put(row) => snapshot_write!(out, (0u8, row)),
        EventOperation::Delete(units) => snapshot_write!(out, (1u8, units)),
        EventOperation::Erased => snapshot_write!(out, 2u8),
    }
    Ok(())
}

/// Keep every winning slice, including tombstones. Place census also observes the first
/// and last assertion for each independently erasable set of postings at a row.
fn materialized_events(events: &EventList) -> Vec<&Event> {
    let mut keep: BTreeSet<_> = visible_slices_of(events).map(|(_, event)| event.version).collect();
    let mut extents = BTreeMap::new();
    let mut deletes = BTreeSet::new();
    for event in events {
        if let Some(row) = event.row() {
            let extent = extents.entry((&row.units, row.valid.from)).or_insert((event.version, event.version));
            extent.1 = event.version;
        } else if let EventOperation::Delete(units) = &event.operation {
            if !units.is_empty() && deletes.insert(units) { keep.insert(event.version); }
        }
    }
    for (first, last) in extents.into_values() { keep.extend([first, last]); }
    events.iter().filter(|event| keep.contains(&event.version)).collect()
}

fn decode_entry_with_mode(
    input: &mut &[u8], at: u64, closed: &BTreeSet<KeyId>, epoch: usize, mode: SnapshotMode,
) -> Result<Entry> {
    let (mut state, definitions) = decode_state(input, at)?;
    state.epochs = Arc::new(decode_epochs(input)?);
    state.carries = Arc::new(decode_carries(input, epoch)?);
    decode_instant_series(input, &mut state, at, closed)?;
    for def in definitions { decode_defined(input, &mut state, def, at, closed, mode)?; }
    for builtin in std::iter::once(retention_hold_definition()).chain(rtdb_typed::bound::ledger_tables()) {
        if !state.tables.contains_key(&builtin.table) { return Err(invalid()); }
    }
    if state.named_globals.values().any(|version| !snapshot_step::known_at(version.0, at)) { return Err(invalid()); }
    decode_sections(input, &mut state)?;
    decode_changes(input, state)
}

/// The state that a cut opens with, and the definitions whose tables follow it.
fn decode_state(input: &mut &[u8], at: u64) -> Result<(State, Vec<Defined>)> {
    let (catalog, ancestry, time, incarnation, custody_edep, floors, named_globals, wakeup_lane_origin, deadlines, expiries, dropped):
        (Vec<u8>, Digest, Option<Timestamp>, _, _, BTreeMap<[u8; 32], GenerationFloor>, _, _, BTreeMap<RowAddress, Slots>, _, Vec<(TableName, Option<ScopeTagColumn>, bool, bool, Version)>) =
        snapshot_read!(input);
    if !dropped.iter().all(|(_, _, _, _, dropped_at)| snapshot_step::known_at(dropped_at.0, at)) { return Err(invalid()); }
    let dropped: imbl::OrdMap<TableName, Dropped> = dropped
        .into_iter()
        .map(|(table, visibility, placed, rewind_exempt, at)| (table, Dropped { visibility, placed, rewind_exempt, at }))
        .collect();
    if !snapshot_step::timed_soundly(time.is_some(), at) { return Err(invalid()); }
    let catalog = Catalog::decode(&catalog).map_err(|_| invalid())?;
    let mut state = State {
        ancestry: ancestry::Ancestry(ancestry), time, incarnation, custody_edep, named_globals, wakeup_lane_origin, expiries, dropped,
        wakeups: Arc::new(WakeupRegistry::from_enrollments(catalog.enrollments)?),
        wakeup_progress: catalog.progress.into_iter().collect(), ..State::default()
    };
    raise_addresses(&mut state, floors, deadlines);
    Ok((state, catalog.definitions))
}

fn raise_addresses(state: &mut State, floors: BTreeMap<[u8; 32], GenerationFloor>, deadlines: BTreeMap<RowAddress, Slots>) {
    for (protection, floor) in floors { state.generation_floors.raise(protection, floor); }
    for (address, slots) in deadlines { state.deadlines.replace(address, slots); }
    for (expires, table, key) in &state.expiries {
        state.expiries_by_table.entry(table.clone()).or_default().insert((*expires, key.clone()));
    }
}

fn decode_epochs(input: &mut &[u8]) -> Result<StructuralEpochs> {
    let (catalog_epoch, erasure, domains): (u64, u64, Vec<(DomainName, Vec<u64>)>) = snapshot_read!(input);
    let mut epochs = BTreeMap::new();
    for (name, values) in domains {
        let epoch = match values.as_slice() {
            [whole] => DomainEpoch::Whole(*whole),
            _ => DomainEpoch::Partitioned(values.into_boxed_slice().try_into().map_err(|_| invalid())?),
        };
        if epochs.insert(name, epoch).is_some() { return Err(invalid()); }
    }
    Ok(StructuralEpochs::new(catalog_epoch, erasure, epochs))
}

fn decode_carries(input: &mut &[u8], epoch: usize) -> Result<CarryBook> {
    let (kept_counts, settled, reflected_erases, count): (_, _, usize, usize) = snapshot_read!(input);
    if !snapshot_step::erases_reflected(reflected_erases, epoch) { return Err(invalid()); }
    let mut carries = CarryBook { kept_counts, settled, reflected_erases, grouped: BTreeMap::new() };
    for _ in 0..count {
        let (key, rows, length, sums) = snapshot_read!(input);
        if carries.grouped.insert(key, WideSummary::from_le_sums(rows, length, sums)).is_some() { return Err(invalid()); }
    }
    Ok(carries)
}

fn decode_instant_series(input: &mut &[u8], state: &mut State, at: u64, closed: &BTreeSet<KeyId>) -> Result<()> {
    let count: usize = snapshot_read!(input);
    for _ in 0..count {
        let (key, samples): (_, Vec<(Version, Sample)>) = snapshot_read!(input);
        let mut rows = read::series::Timeline::new();
        for (version, sample) in samples {
            if !snapshot_step::sample_stands(version.0, at, sample.is_erased(|unit| closed.contains(unit))) { return Err(invalid()); }
            if rows.insert(sample.at_micros, (version, sample)).is_some() { return Err(invalid()); }
        }
        // An earlier build kept the address of a series that had lost every sample.
        if rows.is_empty() { continue; }
        let series = read::series::IndexedTimeline::from_timeline(rows);
        if state.instant_series.insert(key, Arc::new(series)).is_some() { return Err(invalid()); }
    }
    Ok(())
}

fn decode_defined(
    input: &mut &[u8], state: &mut State, def: Defined, at: u64, closed: &BTreeSet<KeyId>, mode: SnapshotMode,
) -> Result<()> {
    let name = def.def.table.clone();
    def.def.validate().map_err(|_| invalid())?;
    if !snapshot_step::table_unnamed(state.tables.contains_key(&name), state.dropped.contains_key(&name)) { return Err(invalid()); }
    if let Some(domain) = &def.def.domain
        && state.epochs.domain(&domain.name).is_none_or(|epoch| epoch.shape() != domain.shape()) {
        return Err(invalid());
    }
    state.insert_table(name, decode_table_with_mode(input, def, at, closed, mode)?);
    Ok(())
}

fn decode_sections(input: &mut &[u8], state: &mut State) -> Result<()> {
    let count: usize = snapshot_read!(input);
    for _ in 0..count {
        let (key, entries): (SectionKey, Vec<SignedEntry>) = snapshot_read!(input);
        let mut section = HeadSection::default();
        section.apply(&entries);
        if !snapshot_w29_step::section_whole(section.len(), entries.len()) || state.sections.insert(key, section).is_some() {
            return Err(invalid());
        }
    }
    Ok(())
}

fn decode_changes(input: &mut &[u8], state: State) -> Result<Entry> {
    let (delta, expiry_transfers, changes, by_table, labels, inherited, series, count): (_, _, _, _, _, _, _, usize) = snapshot_read!(input);
    let mut feed = Vec::new();
    for _ in 0..count {
        let (series_ordinal, change, units, masked, masks_image, masked_put, visibility, column_coordinates) = snapshot_read!(input);
        feed.push(StoredChange { series_ordinal, change, removal: Removal { units, masked, masks_image, masked_put }, visibility, column_coordinates });
    }
    Ok(Entry { state: Arc::new(state), delta, expiry_transfers, changes,
        erased: ErasedAddresses { by_table, labels, inherited, series }, feed: Arc::new(feed) })
}

fn decode_table_with_mode(
    input: &mut &[u8], def: Defined, cut: u64, closed: &BTreeSet<KeyId>, mode: SnapshotMode,
) -> Result<Table> {
    let (defined_at, visibility, generation, dropped, count) = decode_table_head(input, mode)?;
    if !snapshot_step::known_at(defined_at.0, cut) { return Err(invalid()); }
    let mut table = Table::new(def, defined_at, visibility, generation);
    for _ in 0..count { decode_row(input, &mut table, cut, closed)?; }
    match mode {
        SnapshotMode::Materialized => {
            if dropped { table.stats.mark_erased(); } else { table.stats = stats::TableStats::rebuild(&table, closed); }
        }
        SnapshotMode::Full => {
            table.stats = stats::TableStats::decode_full_snapshot(input, &table)?;
        }
    }
    Ok(table)
}

/// A full snapshot carries the statistics themselves, so its head does not say whether their sketches were dropped.
fn decode_table_head(input: &mut &[u8], mode: SnapshotMode) -> Result<TableHead> {
    if mode == SnapshotMode::Materialized { return Ok(snapshot_read!(input)); }
    let (defined_at, visibility, generation, count): (Version, Option<ScopeTagColumn>, u64, usize) = snapshot_read!(input);
    Ok((defined_at, visibility, generation, false, count))
}

fn decode_row(input: &mut &[u8], table: &mut Table, cut: u64, closed: &BTreeSet<KeyId>) -> Result<()> {
    let (key, purged, len): (Vec<u8>, bool, usize) = snapshot_read!(input);
    let (place, _) = rtdb_value::place::split_key(&key).ok_or_else(invalid)?;
    if !snapshot_step::row_new(len, table.rows.contains_key(&key)) { return Err(invalid()); }
    table.place_directory.entry(rtdb_typed::seek::places_key(place)).or_insert_with(|| place.to_vec());
    let mut events = EventList { purged, ..EventList::default() };
    for index in 0..len {
        let (version, owner, valid, tag): (VersionId, _, ValidTime, u8) = snapshot_read!(input);
        let at = version.version;
        if !snapshot_step::event_placed(at, cut, events.last().map(|last| last.at)) || !snapshot_step::holds_somewhere(valid.from, valid.to)
            || table.version_keys.insert(version, (key.clone(), index)).is_some() { return Err(invalid()); }
        let event = Event { version, at, owner, valid, operation: decode_operation(input, tag, purged, &key, valid)? };
        if event.erased(closed) { return Err(invalid()); }
        table.unit_keys.extend(event.posted().map(|digest| rtdb_typed::seek::posted_key(&digest, &key)));
        events.push(event);
    }
    table.rows.insert(key, events);
    Ok(())
}

fn decode_operation(input: &mut &[u8], tag: u8, purged: bool, key: &[u8], valid: ValidTime) -> Result<EventOperation> {
    Ok(match snapshot_step::event_form(tag, purged) {
        snapshot_step::EventForm::Put => {
            let row: Row = snapshot_read!(input);
            if !snapshot_w29_step::image_fits(row.key() == key, row.valid == valid) { return Err(invalid()); }
            EventOperation::Put(row)
        }
        snapshot_step::EventForm::Delete => EventOperation::Delete(snapshot_read!(input)),
        snapshot_step::EventForm::Erased => EventOperation::Erased,
        snapshot_step::EventForm::Refused => return Err(invalid()),
    })
}
