//! The transaction's records as its log carries them: each [`Record`] encoded into a log entry, and classified masking or not.
//! [`RecordCodec`] frames and seals the bytes; what a record means is the writer's.

use rtdb_storage_encoding::coord::Cut as Basis;
use rtdb_format_keys::log_record::{AlignedRecordFacts, Record as Operation, RecordFacts, RecordProjection, ContinuingRecord as Record, record_projection, reservation::{ReservationEvent, ReservationRecord}};
use rtdb_storage_encoding::coord::WriterEpoch;
use rtdb_log::{Frame, SegmentId};
use crate::record_codec::{Entry, FoldedWitness, FrameSlot, OpenedFrame, OpeningPurpose, PreparedFrame, RecordCodec, unframe_payload};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_frame_evidence::frame_header::{ContinuingTime, FrameCoordinates, FrameHeader, FrameStream, HeaderInput, commitment::names_decision};
use rtdb_storage_encoding::schema::Schema;
use rtdb_history::{Entry as HistoryEntry, SectionFamily, lineage::{Birth, ForkedBirth}};
use crate::log_entry_step::{self, HoldMask, WalCompactRoute};
use crate::{record_effect::{Effect, written_units}, transact::{EntryBatch, TransactionRecord}};
use rtdb_fold_persisted::history::{StagingRootEdit};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_storage_encoding::walks;

use rtdb_unit_store::{lineage::fork_fence::FrameClass, lineage::fork_fence::GatedFrame, lineage::fork_fence::FencedWrites};

pub struct HoldFrame<'a>(pub FrameStream, pub &'a Record, pub &'a HistoryEntry, pub &'a dyn RecordFacts);

impl FrameClass for HoldFrame<'_> {
    fn gated(&self) -> Result<Option<GatedFrame>> {
        let Self(stream, record, sections, facts) = self;
        let projection = record_projection(record, *facts)?;
        if *stream == FrameStream::Control { return Ok(None); }
        if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() {
            return Ok(Some(GatedFrame::Restore));
        }
        if let RecordProjection::Commit { transactions, .. } = projection {
            return Ok(Some(GatedFrame::Commit(commit_holds(&transactions)?)));
        }
        application_gate(sections)
    }
}

fn transaction_holds(tx: &crate::transact::ResolvedTransact) -> FencedWrites {
    let mut holds = hold_writes(tx.effects());
    holds.units.extend(tx.metadata().instant_units().map(|unit| rtdb_storage_encoding::key_id::KeyId::of(unit).0));
    holds
}

/// The exact known units and the conservative fence match of an erase without a family binding.
pub fn hold_writes(effects: &[Effect]) -> FencedWrites {
    let mut written = FencedWrites::default();
    written.units.extend(written_units(effects));
    let mut mask = HoldMask::Clean;
    for effect in effects {
        if let Effect::FamilyErase { units, .. } = effect { written.masked.extend(units); }
        mask = log_entry_step::hold_mask(mask, effect_mask(effect));
    }
    written.touches_all = log_entry_step::touches_all(mask);
    written
}

fn effect_mask(effect: &Effect) -> HoldMask {
    match effect {
        Effect::FamilyErase { .. } => HoldMask::Family,
        Effect::EraseVersions { .. } | Effect::RowsOwed { .. } => HoldMask::Unbound,
        | Effect::Put { .. } | Effect::Delete { .. } | Effect::DeletePlaced { .. } | Effect::Erase { .. }
        | Effect::EraseIid { .. } | Effect::CountGroup { .. } | Effect::Place { .. } | Effect::CensusIndex { .. }
        | Effect::FoldExpired { .. } => HoldMask::Clean,
    }
}

/// The holds of every transaction that a commit carries.
fn commit_holds(transactions: &[rtdb_format_keys::log_record::TransactionPayload]) -> Result<FencedWrites> {
    let mut written = FencedWrites::default();
    for transaction in transactions {
        let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(transaction.as_ref())?;
        let holds = transaction_holds(&tx);
        written.units.extend(holds.units);
        written.masked.extend(holds.masked);
        written.touches_all |= holds.touches_all;
    }
    Ok(written)
}

fn application_gate(sections: &HistoryEntry) -> Result<Option<GatedFrame>> {
    let Some(EntryBatch::Application(tx)) = EntryBatch::read(sections)? else { return Ok(None) };
    Ok(Some(GatedFrame::Transaction(transaction_holds(&tx))))
}

/// The sections a writer will append in its singleton genesis.
pub enum GenesisAppend {
    /// The lineage policy and the terms come from the database's registered birth root.
    Created { terms: rtdb_history::lineage::BirthTerms },
    EmptyLoss,
    Forked,
    /// A regional replacement's genesis, succeeding its source's declared loss at the certified cut: its birth root is
    /// an imported image of its own and its stream is aligned at the cut's version.
    Imported,
}

impl GenesisAppend {
    /// Refuses a genesis that is no beacon, or that stands at another place than its birth gives it.
    fn require_place(lsn: Lsn, coordinates: FrameCoordinates, entry: &Entry<Record>, birth: Birth) -> Result<()> {
        let at_birth = Self::opens_log(lsn, coordinates, birth)?;
        if !matches!(entry.record, Record::Beacon) || !at_birth { return Err(invalid_genesis()); }
        Ok(())
    }

    /// Every log begins at position one. A child's line starts at the version after its root's, above that position.
    fn opens_log(lsn: Lsn, coordinates: FrameCoordinates, birth: Birth) -> Result<bool> {
        Ok(match birth.forked() {
            None => coordinates.version(lsn)?.0 == lsn.0,
            Some(fork) => fork.open_import(lsn.0, coordinates.place()).is_some() || fork.opens_line(lsn.0, coordinates.place()),
        })
    }

    /// The signed birth of the genesis, and the fork that its entry names.
    fn birth(
        &self, codec: &RecordCodec, at: Lsn, coordinates: FrameCoordinates, epoch: WriterEpoch,
    ) -> Result<(Birth, Option<ForkedBirth>)> {
        match self {
            Self::Created { terms } => Ok((Birth::Created { database: codec.database().into(), writer_epoch: epoch, terms: *terms }, None)),
            Self::EmptyLoss => Ok((Birth::Forked(empty_loss_birth(codec)?), None)),
            Self::Imported => {
                let birth = authenticated_birth(codec, "The replacement has no authenticated birth")?;
                birth.open_import(at.0, coordinates.place()).ok_or_else(invalid_genesis)?;
                Ok((Birth::Forked(birth), None))
            }
            Self::Forked => {
                let birth = authenticated_birth(codec, "The fork has no authenticated parent cut")?;
                let birth = log_entry_step::fork_origin(birth, birth.point().is_some(), birth.import_cut().is_some())
                    .ok_or_else(invalid_genesis)?;
                Ok((Birth::Forked(birth), Some(birth)))
            }
        }
    }
}

/// The verified plaintext layout selected by the signed frame header.
#[derive(Debug)]
pub enum OpenedBody {
    Created(HistoryEntry),
    EmptyLoss(rtdb_history::lineage::ForkedBirth, HistoryEntry),
    /// A regional replacement's genesis: a loss succession at a certified point.
    Imported(rtdb_history::lineage::Imported, HistoryEntry),
    Forked {
        genesis: ForkedBirth,
        sections: HistoryEntry,
    },
    Sections(HistoryEntry),
    Reservation(ReservationRecord, HistoryEntry),
    Extension(Operation),
}

/// One accepted opening supplies both the logical entry and its physical evidence.
/// Imported images project to a beacon, so keep their birth until replay chooses a
/// checkpoint. Ordinary records need no allocation for a birth.
pub struct DecodedEntry {
    pub entry: Entry<Record>,
    pub charge: u64,
    pub digest: [u8; 32],
    /// Whether the record can change what a cut below it reads. The writer's own word in the sealed frame agrees with it.
    pub masking: bool,
    pub(crate) imported: Option<Box<rtdb_history::lineage::Imported>>,
}

/// Seals the first frame and its lineage sections under the signed birth.
pub async fn encode_genesis(
    codec: &RecordCodec, slot: FrameSlot, entry: &mut Entry<Record>, genesis: &GenesisAppend,
) -> Result<PreparedFrame> {
    let (at, coordinates) = (slot.at, slot.coordinates.require_aligned()?);
    let sections = genesis_qualifiers(&entry.sections, matches!(genesis, GenesisAppend::Forked))?;
    let (birth, fork) = genesis.birth(codec, at, coordinates, entry.epoch)?;
    GenesisAppend::require_place(at, coordinates, entry, birth)?;
    require_birth_fields(codec.database(), at, entry.epoch, birth)?;
    let frame = codec.seal(slot, entry.epoch, &sections.encode()?, false, HeaderInput::Genesis { birth }).await?;
    entry.witnessed = frame.witnessed.clone();
    entry.coordinates = coordinates;
    entry.fork = fork;
    Ok(frame)
}

fn authenticated_birth(codec: &RecordCodec, missing: &'static str) -> Result<ForkedBirth> {
    codec.fork_birth().ok_or_else(|| Anomaly::from_code(crate::errors::FORK_HEADER, missing))
}

/// Opens the entry that the log delivered at `at`. `None` where the key of its record was erased.
pub async fn decode(codec: &RecordCodec, at: Lsn, frame: &Frame, purpose: OpeningPurpose) -> Result<Option<DecodedEntry>> {
    codec.open(at, frame, purpose).await?.map(|opened| decoded(codec, at, opened)).transpose()
}

/// Reads the entry at `at` of a recovery image ([`RecordCodec::open_for_image`]).
pub fn decode_image(codec: &RecordCodec, at: Lsn, image: &[u8]) -> Result<DecodedEntry> {
    decoded(codec, at, codec.open_image(at, image)?)
}

fn decoded(codec: &RecordCodec, at: Lsn, opened: OpenedFrame) -> Result<DecodedEntry> {
    let OpenedFrame { header, coordinates, framed, charge } = opened;
    if !created_header_matches(codec.database(), at, framed.epoch, &header)? { return Err(invalid_genesis()); }
    let (record, fork, sections, imported) = if header.is_genesis() {
        let (fork, sections, imported) = genesis_parts(decode_body(&framed.record, &header, at)?)?;
        (Record::Beacon, fork, sections, imported)
    } else {
        let body = decode_admitted_continuing(&framed.record, coordinates)?;
        let (record, sections) = continuing_parts(codec, body, &header, at)?;
        (record, None, sections, None)
    };
    let observed = match &record {
        Record::Extension(_) => None,
        Record::Beacon | Record::Reservation(_) => Some(sections_masking(&sections)?),
    };
    let masking = log_entry_step::checked_masking(framed.masking, observed).ok_or_else(|| {
        Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The masking byte of a frame disagrees with its record")
    })?;
    let entry = Entry { epoch: framed.epoch, record, witnessed: framed.witnessed, fork, sections, coordinates };
    Ok(DecodedEntry { entry, charge, digest: header.digest(), masking, imported })
}

fn genesis_parts(body: OpenedBody) -> Result<(Option<ForkedBirth>, HistoryEntry, Option<Box<rtdb_history::lineage::Imported>>)> {
    match body {
        OpenedBody::Created(sections) | OpenedBody::EmptyLoss(_, sections) => Ok((None, sections, None)),
        OpenedBody::Imported(cut, sections) => Ok((None, sections, Some(Box::new(cut)))),
        OpenedBody::Forked { genesis, sections, .. } => Ok((Some(genesis), sections, None)),
        OpenedBody::Sections(_) | OpenedBody::Reservation(_, _) | OpenedBody::Extension(_) => Err(invalid_genesis()),
    }
}

fn continuing_parts(codec: &RecordCodec, body: ContinuingBody, header: &FrameHeader, at: Lsn) -> Result<(Record, HistoryEntry)> {
    match body {
        ContinuingBody::Sections(sections) => Ok((Record::Beacon, sections)),
        ContinuingBody::Reservation(edit, sections) => Ok((Record::Reservation(edit), sections)),
        ContinuingBody::Extension(operation) => {
            codec.validate_retained_operation(&operation, header, at)?;
            Ok((Record::Extension(operation), HistoryEntry::default()))
        }
    }
}

/// The authenticated birth of a successor that starts empty after a declared loss.
fn empty_loss_birth(codec: &RecordCodec) -> Result<rtdb_history::lineage::ForkedBirth> {
    use rtdb_history::lineage::{ForkOrigin, LossStart};
    let birth = codec.fork_birth().ok_or_else(|| Anomaly::from_code(crate::errors::FORK_HEADER, "The loss successor has no authenticated birth"))?;
    if !matches!(birth.origin(), ForkOrigin::SucceedsLoss { start: LossStart::Empty, .. }) {
        return Err(invalid_genesis());
    }
    Ok(birth)
}

/// Refuses a birth of another database, and one whose first position or epoch its kind does not allow.
fn require_birth_fields(database: uuid::Uuid, lsn: Lsn, epoch: WriterEpoch, birth: Birth) -> Result<()> {
    let is_empty_loss = birth.forked().is_some_and(|fork| fork.point().is_none());
    if !log_entry_step::genesis_birth_fields_valid(
        birth.database().0 == database.into_bytes(), birth.created().is_some(), lsn.0, database.is_nil(), epoch.0, is_empty_loss,
    ) {
        return Err(invalid_genesis());
    }
    Ok(())
}

fn decode_admitted_continuing(record: &[u8], coordinates: FrameCoordinates) -> Result<ContinuingBody> {
    let body = decode_continuing_body(record)?;
    if !log_entry_step::control_stream_body_admitted(
        coordinates.stream == FrameStream::Control,
        matches!(&body, ContinuingBody::Extension(_)),
    ) {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "Control requires a placement-control record"));
    }
    Ok(body)
}

fn folds_witness(sections: &HistoryEntry) -> bool {
    sections.section(<rtdb_fold_persisted::sections::RootPublish as Schema>::NAME).is_none()
}

/// A continuing frame whose place is frozen in the order of the log, so that its encoding can leave the writer.
#[derive(Clone)]
pub struct CapturedFrame {
    codec: std::sync::Arc<RecordCodec>,
    slot: FrameSlot,
}

impl CapturedFrame {
    pub fn database(&self) -> uuid::Uuid { self.codec.database() }
    pub fn at(&self) -> Lsn { self.slot.at }
    pub fn coordinates(&self) -> FrameCoordinates { self.slot.coordinates }
    /// The witnesses that the frame folds. A writer drops them from its outstanding ones when it captures the frame.
    pub fn witnessed(&self) -> &[FoldedWitness] { &self.slot.witnessed }
}

/// Freezes the place of `entry` at `at`, in the order of the log. `outstanding` are the witnesses that no frame carries yet.
///
/// A `RootPublish` carries none: its root was cut from the fold metadata before it, which replay checks it against
/// after folding the entry's witness, so the next entry carries the witness instead.
/// `stream` is the writer's map, which places the frame at `at` on the version line (SHARD-v1 §11 F2).
pub fn capture_continuing(
    codec: &std::sync::Arc<RecordCodec>, at: Lsn, stream: FrameCoordinates, segment: SegmentId, outstanding: &[FoldedWitness],
    entry: &Entry<Record>,
) -> Result<CapturedFrame> {
    let witnessed = if folds_witness(&entry.sections) { outstanding.to_vec() } else { Vec::new() };
    let slot = FrameSlot { at, coordinates: stream.require_aligned()?, segment, witnessed };
    Ok(CapturedFrame { codec: std::sync::Arc::clone(codec), slot })
}

/// Precomputed continuing frame metadata for a writer-authored application transaction,
/// eliminating redundant `TxBatch` protobuf decodes in `continuing_body`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ContinuingHints {
    pub(crate) time: ContinuingTime,
    /// The commitment to a typed decision's recorded outcome.
    decision: Option<[u8; 32]>,
    masks: bool,
}

fn committed_time(tx: &crate::transact::ResolvedTransact, frame_basis: Basis) -> Result<ContinuingTime> {
    let receipt = tx.receipt();
    if receipt.basis != frame_basis {
        return Err(crate::errors::invalid_record());
    }
    Ok(ContinuingTime::Committed(receipt.system_time))
}

/// Computes exact `ContinuingHints` directly from an in-memory `ResolvedTransact`.
pub(crate) fn tx_continuing_hints(tx: &crate::transact::ResolvedTransact, frame_basis: Basis) -> Result<ContinuingHints> {
    Ok(ContinuingHints {
        time: committed_time(tx, frame_basis)?,
        decision: tx.decision_commitment()?,
        masks: tx.effects().iter().any(Effect::is_erase),
    })
}

/// Encode using only the captured seat inputs and this entry.
pub async fn encode_captured(frame: CapturedFrame, entry: &mut Entry<Record>) -> Result<PreparedFrame> {
    encode_captured_with_hints(frame, entry, None).await
}

pub(crate) async fn encode_captured_with_hints(
    frame: CapturedFrame, entry: &mut Entry<Record>, hints: Option<ContinuingHints>,
) -> Result<PreparedFrame> {
    let CapturedFrame { codec, slot } = frame;
    let coordinates = slot.coordinates;
    let body = continuing_body_with_hints(&codec, slot.at, coordinates, entry, hints)?;
    let frame = codec.seal(slot, entry.epoch, &body.payload, body.masks, body.header).await?;
    entry.witnessed = frame.witnessed.clone();
    entry.coordinates = coordinates;
    Ok(frame)
}

struct ContinuingPayload {
    payload: Vec<u8>,
    masks: bool,
    header: HeaderInput,
}

fn continuing_body_with_hints(
    codec: &RecordCodec, at: Lsn, coordinates: FrameCoordinates, entry: &Entry<Record>,
    hints: Option<ContinuingHints>,
) -> Result<ContinuingPayload> {
    if let Some(hints) = admitted_hints(entry, hints) {
        let payload = encode_continuing(&entry.record, &entry.sections)?;
        let header = HeaderInput::Continuing { time: hints.time, decision: hints.decision };
        return Ok(ContinuingPayload { payload, masks: hints.masks, header });
    }
    let (time, decision) = entry_facts(codec, at, coordinates, entry)?;
    let payload = encode_continuing(&entry.record, &entry.sections)?;
    let masks = masking(&entry.record, &AlignedRecordFacts)? || sections_masking(&entry.sections)?;
    let header = match restored_control_fields(at, coordinates, &entry.sections)? {
        Some(fields) => HeaderInput::Restored { fields },
        None => HeaderInput::Continuing { time, decision },
    };
    Ok(ContinuingPayload { payload, masks, header })
}

fn admitted_hints(entry: &Entry<Record>, hints: Option<ContinuingHints>) -> Option<ContinuingHints> {
    let admitted = log_entry_step::can_use_continuing_hints(
        hints.is_some(), matches!(entry.record, Record::Beacon), entry.sections.any_in(SectionFamily::masks_older_cuts),
    );
    if admitted { hints } else { None }
}

fn entry_facts(
    codec: &RecordCodec, at: Lsn, coordinates: FrameCoordinates, entry: &Entry<Record>,
) -> Result<(ContinuingTime, Option<[u8; 32]>)> {
    match &entry.record {
        Record::Beacon | Record::Reservation(_) => {
            let basis = Basis::new(codec.database().into_bytes(), coordinates.version(at)?.0);
            sections_facts(&entry.sections, basis)
        }
        Record::Extension(_) => Err(rtdb_format_keys::log_record::extension_unsupported()),
    }
}

/// What a continuing header states of the transaction its sections carry: its time and its decision commitment.
pub(crate) fn sections_facts(
    sections: &HistoryEntry, frame_basis: Basis,
) -> Result<(ContinuingTime, Option<[u8; 32]>)> {
    if let Some(EntryBatch::Application(tx)) = EntryBatch::read(sections)? {
        return Ok((committed_time(&tx, frame_basis)?, tx.decision_commitment()?));
    }
    Ok((ContinuingTime::Untimed, None))
}

pub fn payload_body(plain: &[u8], header: &FrameHeader, at: Lsn) -> Result<(WriterEpoch, OpenedBody)> {
    let framed = unframe_payload(plain)?;
    Ok((framed.epoch, decode_body(&framed.record, header, at)?))
}

fn genesis_qualifiers(entry: &HistoryEntry, forked: bool) -> Result<HistoryEntry> {
    use rtdb_history::admission::SchemaAdmitted;

    if !entry.all_in(SectionFamily::qualifies_genesis) {
        return Err(invalid_genesis());
    }
    let admission = entry.decode_section::<SchemaAdmitted>()?.map(|admitted| admitted.is_empty());
    if !log_entry_step::genesis_admission(forked, admission) {
        return Err(invalid_genesis());
    }
    // Only a fork can owe the census of an inherited cut.
    let snapshot = entry.section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME).is_some();
    if !log_entry_step::genesis_census(forked, snapshot) {
        return Err(invalid_genesis());
    }
    Ok(entry.clone())
}

pub fn decode_body(bytes: &[u8], header: &FrameHeader, at: Lsn) -> Result<OpenedBody> {
    if let Some(birth) = header.birth() { return decode_genesis_body(bytes, birth, at, header); }
    header.coordinates()?;
    match decode_continuing_body(bytes)? {
        ContinuingBody::Reservation(record, sections) => Ok(OpenedBody::Reservation(record, sections)),
        ContinuingBody::Extension(_) => Err(rtdb_format_keys::log_record::extension_unsupported()),
        ContinuingBody::Sections(sections) => Ok(OpenedBody::Sections(sections)),
    }
}

fn decode_genesis_body(bytes: &[u8], birth: Birth, at: Lsn, header: &FrameHeader) -> Result<OpenedBody> {
    match birth {
        Birth::Created { .. } => Ok(OpenedBody::Created(decode_unforked_sections(bytes)?)),
        Birth::Forked(birth) if birth.point().is_none() => Ok(OpenedBody::EmptyLoss(birth, decode_unforked_sections(bytes)?)),
        Birth::Forked(birth) => decode_fork_body(bytes, birth, at, header.coordinates()?),
    }
}

fn decode_unforked_sections(bytes: &[u8]) -> Result<HistoryEntry> {
    genesis_qualifiers(&HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?, false)
}

fn decode_fork_body(
    bytes: &[u8], birth: rtdb_history::lineage::ForkedBirth, at: Lsn, coordinates: FrameCoordinates,
) -> Result<OpenedBody> {
    let entry = HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?;
    if birth.import_cut().is_some() {
        let cut = birth.open_import(at.0, coordinates.place()).ok_or_else(invalid_genesis)?;
        return Ok(OpenedBody::Imported(cut, genesis_qualifiers(&entry, false)?));
    }
    if !birth.opens_line(at.0, coordinates.place()) { return Err(invalid_genesis()); }
    Ok(OpenedBody::Forked { genesis: birth, sections: genesis_qualifiers(&entry, true)? })
}

pub fn created_header_matches(database: uuid::Uuid, at: Lsn, epoch: WriterEpoch, header: &FrameHeader) -> Result<bool> {
    let Some(Birth::Created { database: born, writer_epoch, .. }) = header.birth() else { return Ok(true); };
    let version = header.coordinates()?.version(at)?.0;
    Ok(log_entry_step::created_birth_matches(
        born.0 == database.into_bytes(), database.is_nil(), epoch == writer_epoch, epoch.0, at.0, version,
    ))
}

pub fn invalid_genesis() -> Anomaly {
    Anomaly::from_code(rtdb_frame_evidence::errors::PLAIN_COMMITMENT, "The genesis entry disagrees with its signed birth")
}

pub fn restored_control_fields(
    marker_position: Lsn, coordinates: FrameCoordinates, sections: &HistoryEntry,
) -> Result<Option<rtdb_frame_evidence::frame_header::RestoredControlFields>> {
    let Some(section) = sections.section(<rtdb_history::lineage::Restored as Schema>::NAME) else {
        return Ok(None);
    };
    let restored: rtdb_history::lineage::Restored = section.decode()?;
    let cap_time_micros = if restored.position.0 == 0 {
        None
    } else {
        rtdb_history::lineage::restore::restore_cap_time_micros(restored.cap, restored.scope_change.as_ref())
    };
    Ok(Some(rtdb_frame_evidence::frame_header::RestoredControlFields {
        marker_position,
        marker_version: coordinates.version(marker_position)?,
        cap_position: restored.position,
        cap_time_micros,
        previous_marker: restored.previous_marker,
        restore_time_micros: Some(restored.marker_commit_micros),
    }))
}

pub fn agrees_with_header(
    database: uuid::Uuid, at: u64, epoch: WriterEpoch, body: &OpenedBody, header: &FrameHeader,
    purpose: OpeningPurpose,
    restore_digest: impl FnOnce(&rtdb_frame_evidence::frame_header::RestoredControlFields) -> Result<[u8; 32]>,
) -> Result<bool> {
    match header {
        FrameHeader::Genesis { birth, .. } => genesis_header_agrees(database, at, epoch, body, header, birth),
        FrameHeader::Continuing(next) => match body {
            OpenedBody::Sections(sections) => section_header_agrees(database, at, sections, next, purpose, restore_digest),
            OpenedBody::Reservation(_, sections) => reservation_header_agrees(database, at, sections, next),
            _ => Ok(false),
        },
        FrameHeader::Local(_) | FrameHeader::Extension { .. } => Ok(false),
    }
}

fn genesis_header_agrees(
    database: uuid::Uuid, at: u64, epoch: WriterEpoch, body: &OpenedBody, header: &FrameHeader, birth: &Birth,
) -> Result<bool> {
    match (body, birth) {
        (OpenedBody::Created(_), Birth::Created { .. }) => created_header_matches(database, Lsn(at), epoch, header),
        (_, Birth::Forked(birth)) if birth.child().0 == database.into_bytes() => fork_header_agrees(at, body, header, birth),
        _ => Ok(false),
    }
}

fn reservation_header_agrees(
    database: uuid::Uuid, at: u64, sections: &HistoryEntry, next: &rtdb_frame_evidence::frame_header::ContinuingHeader,
) -> Result<bool> {
    let basis = Basis::new(database.into_bytes(), next.coordinates.version(Lsn(at))?.0);
    let (time, decision) = sections_facts(sections, basis)?;
    Ok(log_entry_step::header_agreement(next.time == time, names_decision(&next.commitment, decision)))
}

fn fork_header_agrees(
    at: u64, body: &OpenedBody, header: &FrameHeader,
    birth: &rtdb_history::lineage::ForkedBirth,
) -> Result<bool> {
    match body {
        OpenedBody::EmptyLoss(body_birth, _) => loss_header_agrees(at, body_birth == birth, header, birth),
        OpenedBody::Imported(cut, _) => Ok(birth.open_import(at, header.coordinates()?.place()) == Some(*cut)),
        OpenedBody::Forked { genesis, .. } => Ok(birth == genesis && birth.opens_line(at, header.coordinates()?.place())),
        OpenedBody::Created(_) | OpenedBody::Sections(_) | OpenedBody::Reservation(_, _) | OpenedBody::Extension(_) => Ok(false),
    }
}

/// An empty loss restarts its version line with its first position.
fn loss_header_agrees(at: u64, same_birth: bool, header: &FrameHeader, birth: &ForkedBirth) -> Result<bool> {
    Ok(log_entry_step::empty_loss_origin(same_birth, birth.point().is_none(), at)
        && header.coordinates()?.version(Lsn(at))?.0 == 1)
}

fn section_header_agrees(
    database: uuid::Uuid, at: u64, sections: &HistoryEntry, next: &rtdb_frame_evidence::frame_header::ContinuingHeader,
    purpose: OpeningPurpose,
    restore_digest: impl FnOnce(&rtdb_frame_evidence::frame_header::RestoredControlFields) -> Result<[u8; 32]>,
) -> Result<bool> {
    // Only keepers prove an idle bound, and the log keeps their rounds to itself.
    if matches!(next.time, ContinuingTime::Idle(_)) { return Ok(false); }
    // Positioned replay checks the trust carrier against its exact predecessor.
    if purpose == OpeningPurpose::OrderedReplay && crate::transact::has_trust_batch(sections)? {
        return Ok(log_entry_step::header_agreement(next.time == ContinuingTime::Untimed, next.commitment.is_none()));
    }
    ordinary_header_agrees(database, at, sections, next, restore_digest)
}

fn ordinary_header_agrees(
    database: uuid::Uuid, at: u64, sections: &HistoryEntry, next: &rtdb_frame_evidence::frame_header::ContinuingHeader,
    restore_digest: impl FnOnce(&rtdb_frame_evidence::frame_header::RestoredControlFields) -> Result<[u8; 32]>,
) -> Result<bool> {
    let basis = Basis::new(database.into_bytes(), next.coordinates.version(Lsn(at))?.0);
    let (time, decision) = sections_facts(sections, basis)?;
    if next.time != time { return Ok(false); }
    if let Some(fields) = restored_control_fields(Lsn(at), next.coordinates, sections)? {
        return Ok(next.restore_digest() == Some(restore_digest(&fields)?));
    }
    Ok(names_decision(&next.commitment, decision))
}

/// Whether any section in `sections` masks older cuts.
pub(crate) fn sections_masking(sections: &HistoryEntry) -> Result<bool> {
    if sections.any_in(SectionFamily::masks_older_cuts) {
        return Ok(true);
    }
    // The metadata of a transaction masks nothing: a cut below the head reads the definitions in force at its own system
    // time, and the release of a hold changes no row.
    Ok(match EntryBatch::read(sections)? {
        Some(EntryBatch::Application(tx)) => tx.effects().iter().any(Effect::is_erase),
        Some(EntryBatch::Trust(_)) | None => false,
    })
}

/// Whether `record` can change what a cut below its own position reads: a row it erases (CONTRACT §5a).
/// A reader may serve such a cut from a head behind the log only while no masking record lies between
/// that head and the log's.
pub fn masking(record: &Record, facts: &dyn RecordFacts) -> Result<bool> {
    let mut masks = false;
    for transaction in record_projection(record, facts)?.transactions() {
        let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(transaction.as_ref())?;
        masks |= tx.effects().iter().any(Effect::is_erase);
    }
    Ok(masks)
}

/// Encodes the one sectioned body used by continuing log entries and copied tails.
pub fn encode_continuing(record: &Record, sections: &HistoryEntry) -> Result<Vec<u8>> {
    match record {
        Record::Beacon => {
            require_unmixed(log_entry_step::beacon_sections_allowed(
                sections.section(Operation::NAME).is_some(), sections.section(ReservationRecord::NAME).is_some(),
            ))?;
            sections.encode()
        }
        Record::Reservation(edit) => encode_reservation(edit, sections),
        Record::Extension(operation) => {
            require_unmixed(sections.is_empty())?;
            HistoryEntry::single(operation)?.encode()
        }
    }
}

fn encode_reservation(edit: &ReservationRecord, sections: &HistoryEntry) -> Result<Vec<u8>> {
    require_unmixed(sections.section(Operation::NAME).is_none())?;
    require_reservation_sections(edit, sections)?;
    let edit = rtdb_storage_encoding::schema::Framed::encode(edit)?;
    HistoryEntry::new(sections.sections().iter().cloned().chain([edit]).collect())?.encode()
}

fn require_unmixed(allowed: bool) -> Result<()> {
    if allowed { Ok(()) } else { Err(mixed_entry()) }
}

/// The continuing section envelope before the selected codec opens a critical operation.
pub enum ContinuingBody {
    Sections(HistoryEntry),
    Reservation(ReservationRecord, HistoryEntry),
    Extension(Operation),
}

pub fn decode_continuing(bytes: &[u8]) -> Result<(Record, HistoryEntry)> {
    Ok(match decode_continuing_body(bytes)? {
        ContinuingBody::Sections(sections) => (Record::Beacon, sections),
        ContinuingBody::Reservation(edit, sections) => (Record::Reservation(edit), sections),
        ContinuingBody::Extension(_) => return Err(rtdb_format_keys::log_record::extension_unsupported()),
    })
}

pub fn decode_continuing_body(bytes: &[u8]) -> Result<ContinuingBody> {
    let entry = HistoryEntry::try_decode(bytes)?;
    if let Some(operation) = entry.decode_section::<Operation>()? {
        require_unmixed(log_entry_step::extension_singleton_valid(entry.sections().len()))?;
        return Ok(ContinuingBody::Extension(operation));
    }
    if let Some(edit) = entry.decode_section::<ReservationRecord>()? {
        let sections = HistoryEntry::new(entry.sections().iter()
            .filter(|section| section.family() != ReservationRecord::NAME).cloned().collect())?;
        require_reservation_sections(&edit, &sections)?;
        return Ok(ContinuingBody::Reservation(edit, sections));
    }
    Ok(ContinuingBody::Sections(entry))
}

fn require_reservation_sections(edit: &ReservationRecord, sections: &HistoryEntry) -> Result<()> {
    use rtdb_fold_persisted::sections::TxBatch;
    if log_entry_step::reservation_sections(
        sections.is_empty(), matches!(edit.event, ReservationEvent::Ended),
        sections.section(TxBatch::NAME).is_some(), sections.section(rtdb_history::lineage::Restored::NAME).is_some(),
    ) {
        return Ok(());
    }
    Err(mixed_entry())
}

pub fn mixed_entry() -> Anomaly {
    Anomaly::from_code(crate::errors::MIXED_ENTRY, "A dedicated turn or shard record has incompatible log sections")
}

/// An erase-only submit derives change entries and closed-unit markers.
pub(crate) fn erasure_derived_tables(
    submission: &crate::transact::RecordedSubmission, effects: &[Effect],
) -> Option<std::collections::BTreeSet<rtdb_storage_encoding::id::TableRef>> {
    if !submission.applied_ops().is_some_and(rtdb_query::submit::erases_only) { return None; }
    let mut tables = posted_changes(effects);
    tables.insert(crate::erased_units::marker_table());
    Some(tables)
}

/// The `changes` index of each typed table that `effects` erase versions of. Every such erase posts its row there.
fn posted_changes(effects: &[Effect]) -> std::collections::BTreeSet<rtdb_storage_encoding::id::TableRef> {
    use rtdb_typed_index::seek::Index;
    use rtdb_schema::model::TableName;
    effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, .. } => {
            Some(Index::Changes.of(&TableName { schema: table.schema.clone(), name: table.table.clone() }))
        }
        _ => None,
    }).collect()
}

/// Erasure may post changes and refund bounds without ending a suspension.
pub(crate) fn effects_commit_beyond_erasure(submission: Option<&crate::transact::RecordedSubmission>, effects: &[Effect]) -> bool {
    let derived = derived_tables(submission, effects);
    let models = erased_models(effects);
    effects.iter().filter(|effect| !router_taint(effect, &models)).any(|effect| commits_independently(effect, derived.as_ref()))
}

fn erased_models(effects: &[Effect]) -> std::collections::BTreeSet<&rtdb_storage_encoding::id::EntityId> {
    let models = rtdb_index::generation::router_models_table();
    effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, id, .. } if *table == models => Some(id),
        _ => None,
    }).collect()
}

fn commits_independently(
    effect: &Effect, derived: Option<&std::collections::BTreeSet<rtdb_storage_encoding::id::TableRef>>,
) -> bool {
    let commits = effect.commits_beyond_erasure();
    let derived = commits && derived.is_some_and(|tables| derived_write(effect, tables));
    log_entry_step::independent_commit(commits, derived)
}

fn derived_tables(
    submission: Option<&crate::transact::RecordedSubmission>, effects: &[Effect],
) -> Option<std::collections::BTreeSet<rtdb_storage_encoding::id::TableRef>> {
    match submission {
        Some(submission) => erasure_derived_tables(submission, effects),
        None => effects.iter().find_map(|effect| match effect {
            Effect::FamilyErase { .. } => Some(posted_changes(effects)),
            _ => None,
        }),
    }
}

fn derived_write(effect: &Effect, derived: &std::collections::BTreeSet<rtdb_storage_encoding::id::TableRef>) -> bool {
    let (table, put) = match effect {
        Effect::Put { table, .. } => (table, true),
        Effect::Delete { table, .. } | Effect::DeletePlaced { table, .. } => (table, false),
        _ => return false,
    };
    let bound = rtdb_bounds::bound::is_bound_table_parts(&table.schema, &table.table);
    log_entry_step::erasure_write(bound, put, derived.contains(table))
}

fn router_taint(effect: &Effect, models: &std::collections::BTreeSet<&rtdb_storage_encoding::id::EntityId>) -> bool {
    let Effect::Put { table, cells, .. } = effect else { return false; };
    if models.is_empty() || *table != rtdb_index::generation::router_generations_table() { return false; }
    log_entry_step::removed_model_taint(taints_generation(cells), names_model(cells, models))
}

type Cells = rtdb_storage_encoding::ordered::StructFields<rtdb_storage_encoding::value::Value>;

/// A generation that no reader decodes taints nothing, so its put counts as a commit.
fn taints_generation(cells: &Cells) -> bool {
    use rtdb_index::generation::RouterGenerationState;
    rtdb_fold_persisted::router_rows::decode_generation(cells)
        .is_ok_and(|generation| matches!(generation.state(), RouterGenerationState::Tainted { .. }))
}

fn names_model(cells: &Cells, models: &std::collections::BTreeSet<&rtdb_storage_encoding::id::EntityId>) -> bool {
    cells.get("_id").and_then(|id| id.entity_id().ok()).is_some_and(|id| models.contains(&id))
}

/// Whether the resolved transaction `tx` commits anything beyond erasure: any metadata (a definition, hold or source
/// step), or an effect that does ([`effects_commit_beyond_erasure`]); its request is decoded only when an
/// effect would otherwise commit, and one that does not decode derives nothing, so the record commits.
fn tx_commits_beyond_erasure(tx: &crate::transact::ResolvedTransact) -> bool {
    tx.metadata().has_non_staging_edits() || staging_commits(tx) || changes_beyond_erasure(tx)
}

/// The adapter frame is decoded only for a release that an erase made.
fn staging_commits(tx: &crate::transact::ResolvedTransact) -> bool {
    let settled = tx.staging_settlement().is_some();
    let released = settled && tx.has_erasure_staging_release();
    let published = released && tx.adapter_frame().is_some_and(publishes_manifest);
    log_entry_step::staging_commits(settled, released, published)
}

/// Whether an adapter frame publishes a manifest. One that does not decode counts as a publication.
fn publishes_manifest(frame: &[u8]) -> bool {
    rtdb_tx_derive::adapter::SubmitFrame::decode(frame).map_or(true, |frame| frame.publication_manifest().is_some())
}

/// Whether the effects of `tx` commit anything beyond erasure.
fn changes_beyond_erasure(tx: &crate::transact::ResolvedTransact) -> bool {
    if !log_entry_step::tx_effects_need_erasure_check(
        tx.effects().iter().any(Effect::commits_beyond_erasure),
        tx.is_router_retirement(),
    ) {
        return false;
    }
    let submission = tx.decoded_request().ok().and_then(|request| request.submission());
    effects_commit_beyond_erasure(submission, tx.effects())
}

/// Every transaction the committed entry `record`/`sections` holds: its application batch, else each transaction its record carries.
pub fn committed_transactions(
    record: &Record, sections: &HistoryEntry, facts: &dyn RecordFacts,
) -> Result<Vec<crate::transact::ResolvedTransact>> {
    if let Some(EntryBatch::Application(tx)) = EntryBatch::read(sections)? {
        return Ok(vec![tx]);
    }
    record_projection(record, facts)?.transactions().iter().map(|transaction| {
        let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(transaction.as_ref())?;
        Ok(tx)
    }).collect()
}

/// Whether an event of the turn book commits more than an erase. A turn that lapsed serves nothing, and an erase waits for
/// a root without it, so a suspended database records its lapse. Every other event belongs to a client's attempt.
fn turn_commits_beyond_erasure(event: &ReservationEvent) -> bool {
    match event {
        ReservationEvent::Lapsed => false,
        ReservationEvent::Reserved { .. } | ReservationEvent::Redeemed { .. } | ReservationEvent::Ended => true,
    }
}

/// Whether the entry commits more than an erase: a transaction with any other effect, a history window, a restore, a turn
/// event other than a lapse, or an edit of the staged parts that does more than expire releases.
pub fn commits_beyond_erasure(record: &Record, sections: &HistoryEntry, facts: &dyn RecordFacts) -> Result<bool> {
    let projection = record_projection(record, facts)?;
    if sections.any_in(SectionFamily::commits_beyond_erasure) { return Ok(true); }
    let structural = matches!(&projection, RecordProjection::Structural { .. });
    if log_entry_step::beyond_erasure(batch_commits_beyond_erasure(sections)?, record_commits_beyond_erasure(record), structural) {
        return Ok(true);
    }
    projected_transactions_beyond_erasure(&projection)
}

fn batch_commits_beyond_erasure(sections: &HistoryEntry) -> Result<bool> {
    Ok(match EntryBatch::read(sections)? {
        Some(EntryBatch::Application(tx)) => tx_commits_beyond_erasure(&tx),
        Some(EntryBatch::Trust(_)) | None =>
            sections.decode_section::<StagingRootEdit>()?.is_some_and(|edit| !edit.only_expires_releases()),
    })
}

fn record_commits_beyond_erasure(record: &Record) -> bool {
    match record {
        Record::Reservation(turn) => turn_commits_beyond_erasure(&turn.event),
        // The projection says what an extension commits.
        Record::Beacon | Record::Extension(_) => false,
    }
}

fn projected_transactions_beyond_erasure(projection: &RecordProjection) -> Result<bool> {
    let mut beyond = false;
    for transaction in projection.transactions() {
        let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(transaction.as_ref())?;
        beyond |= tx_commits_beyond_erasure(&tx);
    }
    Ok(beyond)
}

/// Whether a server from before [`commits_beyond_erasure`] told turn events and staging edits apart counts the entry as more
/// than erasure. It took every one of either for a commit.
pub fn commits_beyond_erasure_to_an_older_server(record: &Record, sections: &HistoryEntry) -> Result<bool> {
    let turn = matches!(record, Record::Reservation(_));
    let staging = match EntryBatch::read(sections)? {
        Some(EntryBatch::Application(_)) => false,
        Some(EntryBatch::Trust(_)) | None => sections.section(StagingRootEdit::NAME).is_some(),
    };
    Ok(log_entry_step::older_server_commits_beyond_erasure(turn, staging))
}

/// Whether the entry erases at least one version this database stores. An erase that closes a unit with no stored version
/// does not, so nothing else in its submit counts as erasure on its account.
pub fn erases_stored_versions(record: &Record, sections: &HistoryEntry, facts: &dyn RecordFacts) -> Result<bool> {
    Ok(committed_transactions(record, sections, facts)?.iter().any(|tx| tx.effects().iter().any(erases_versions)))
}

fn erases_versions(effect: &Effect) -> bool {
    match effect {
        Effect::EraseVersions { versions, .. } => log_entry_step::erase_versions_nonempty(true, versions.is_empty()),
        _ => log_entry_step::erase_versions_nonempty(false, true),
    }
}

#[cfg(test)]
mod tests;

/// The transaction a frame carries: its own, or the one its record holds as a payload.
pub fn frame_transaction(
    projection: &RecordProjection, sections: &rtdb_history::Entry,
) -> Result<Option<crate::transact::ResolvedTransact>> {
    let application = match EntryBatch::read(sections)? {
        Some(EntryBatch::Application(tx)) => Some(tx),
        Some(EntryBatch::Trust(_)) | None => None,
    };
    rtdb_tx_derive::log_entry::frame_transaction(projection, application, |carried| {
        let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(carried)?;
        Ok(tx)
    })
}

/// Passive WAL batch framing codec backed by a shared [`rtdb_format::batch_ipc::SchemaRegistry`]
/// and segment-scoped emitted-schema tracker.
/// Default compact encoding emits an inline `DEF` frame on first sight of a schema in a segment
/// and a 24-byte `REF` frame (omitting the ~1.5 KB Arrow IPC Flatbuffers `Schema` message) on every
/// subsequent batch, while decoding both compact and legacy self-describing Arrow IPC frames identically
/// and registering decoded `DEF` schemas into the shared dictionary for subsequent `REF` frames.
#[derive(Clone, Default)]
pub struct WalBatchCodec {
    registry: std::sync::Arc<rtdb_format::batch_ipc::SchemaRegistry>,
    emitted: std::sync::Arc<std::sync::RwLock<std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>>>,
}

impl WalBatchCodec {
    pub fn new() -> Self {
        Self {
            registry: std::sync::Arc::new(rtdb_format::batch_ipc::SchemaRegistry::new()),
            emitted: std::sync::Arc::new(std::sync::RwLock::new(std::collections::BTreeSet::new())),
        }
    }

    pub fn with_shared_state(
        registry: std::sync::Arc<rtdb_format::batch_ipc::SchemaRegistry>,
        emitted: std::sync::Arc<std::sync::RwLock<std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>>>,
    ) -> Self {
        Self { registry, emitted }
    }

    pub fn registry(&self) -> &std::sync::Arc<rtdb_format::batch_ipc::SchemaRegistry> {
        &self.registry
    }

    /// Resets per-segment emitted-schema tracking (e.g. on segment roll or writer epoch reopen)
    /// so the next batch for each schema emits a self-contained `DEF` frame before returning to `REF`.
    pub fn reset_segment(&self) {
        if let Ok(mut emitted) = self.emitted.write() {
            emitted.clear();
        }
    }

    pub fn register_table_schema(
        &self,
        table_id: u64,
        schema_version: u64,
        wire_schema: &std::sync::Arc<arrow_schema::Schema>,
    ) -> Result<std::sync::Arc<rtdb_format::batch_ipc::RegisteredSchema>> {
        self.registry.register_table_schema(table_id, schema_version, wire_schema)
    }

    pub fn resolve_table_schema(
        &self,
        table_id: u64,
        schema_version: u64,
    ) -> Option<std::sync::Arc<rtdb_format::batch_ipc::RegisteredSchema>> {
        self.registry.resolve_table_schema(table_id, schema_version)
    }

    /// Encodes `batch` with compact Schema-ID framing, registering its schema in the shared dictionary.
    pub fn encode_batch(
        &self,
        batch: &rtdb_columnar::ColumnBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<(arrow_buffer::Buffer, Vec<rtdb_format::batch_ipc::SchemaId>)> {
        rtdb_format::batch_ipc::encode_buffer(memory, |out| {
            rtdb_format::batch_ipc::encode_batch_compact(batch, &self.registry, memory, out)
        })
    }

    /// Fast-path encoder for a known `(table_id, schema_version)`: uses the pre-registered schema directly
    /// when present, otherwise registers the schema and encodes compactly.
    pub fn encode_table_batch(
        &self,
        table_id: u64,
        schema_version: u64,
        batch: &rtdb_columnar::ColumnBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<arrow_buffer::Buffer> {
        if let Some(registered) = self.registry.resolve_table_schema(table_id, schema_version) {
            let (buffer, ()) = rtdb_format::batch_ipc::encode_buffer(memory, |out| {
                rtdb_format::batch_ipc::encode_batch_with_registered_schema(batch, &registered, memory, out)
            })?;
            return Ok(buffer);
        }
        let (buffer, ids) = self.encode_batch(batch, memory)?;
        self.register_single_schema_id(table_id, schema_version, &ids)?;
        Ok(buffer)
    }

    /// Encodes `batch` into a self-contained stream that emits inline schema definitions once per `SchemaId`
    /// in `emitted` and compact 24-byte reference frames thereafter.
    pub fn encode_batch_stream(
        &self,
        batch: &rtdb_columnar::ColumnBatch,
        emitted: &mut std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<(arrow_buffer::Buffer, Vec<rtdb_format::batch_ipc::SchemaId>)> {
        rtdb_format::batch_ipc::encode_buffer(memory, |out| {
            rtdb_format::batch_ipc::encode_batch_compact_stream(batch, emitted, &self.registry, memory, out)
        })
    }

    fn register_single_schema_id(&self, table_id: u64, schema_version: u64, ids: &[rtdb_format::batch_ipc::SchemaId]) -> Result<()> {
        if let [id] = ids
            && let Some(registered) = self.registry.get(*id)
        {
            self.registry.register_table_schema(table_id, schema_version, registered.wire_schema())?;
        }
        Ok(())
    }

    fn emitted_write_guard(&self) -> Result<std::sync::RwLockWriteGuard<'_, std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>>> {
        self.emitted.write()
            .map_err(|_| Anomaly::from_code(rtdb_format::errors::FRAGMENT_ENCODE, "WAL emitted-schema lock poisoned"))
    }

    /// Default self-contained fast-path compact encoder for a known `(table_id, schema_version)`:
    /// emits `COMPACT_KIND_DEF` once per segment/writer epoch and `COMPACT_KIND_REF` thereafter,
    /// using the pre-registered schema fast path to skip wire-schema reconstruction on cache hits.
    pub fn encode_table_batch_default(
        &self,
        table_id: u64,
        schema_version: u64,
        batch: &rtdb_columnar::ColumnBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<arrow_buffer::Buffer> {
        let registered = self.registry.resolve_table_schema(table_id, schema_version);
        let route = log_entry_step::wal_compact_route(registered.is_some(), self.already_emitted(registered.as_deref()));
        let (buffer, ()) = rtdb_format::batch_ipc::encode_buffer(memory, |out| {
            match (route, registered) {
                (WalCompactRoute::RegisteredRef, Some(reg)) => {
                    rtdb_format::batch_ipc::encode_batch_with_registered_schema(batch, &reg, memory, out)
                }
                (WalCompactRoute::RegisteredDefStream, Some(reg)) => {
                    let mut emitted = self.emitted_write_guard()?;
                    rtdb_format::batch_ipc::encode_batch_with_registered_schema_stream(batch, &reg, &mut emitted, memory, out)
                }
                _ => {
                    let mut emitted = self.emitted_write_guard()?;
                    let ids = rtdb_format::batch_ipc::encode_batch_compact_stream(batch, &mut emitted, &self.registry, memory, out)?;
                    drop(emitted);
                    self.register_single_schema_id(table_id, schema_version, &ids)
                }
            }
        })?;
        Ok(buffer)
    }

    fn already_emitted(&self, registered: Option<&rtdb_format::batch_ipc::RegisteredSchema>) -> bool {
        registered.is_some_and(|registered| self.emitted.read().is_ok_and(|seen| seen.contains(&registered.id())))
    }

    /// Default self-contained compact WAL encoder for an Arrow `RecordBatch` under `(table_id, schema_version)`.
    pub fn encode_record_batch_default(
        &self,
        table_id: u64,
        schema_version: u64,
        record: &arrow_array::RecordBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<arrow_buffer::Buffer> {
        let batch = column_batch_from_record(record, memory)?;
        self.encode_table_batch_default(table_id, schema_version, &batch, memory)
    }

    /// Decodes compact Schema-ID WAL batch frames and legacy self-describing Arrow IPC frames identically.
    pub fn decode_batches(
        &self,
        bytes: arrow_buffer::Buffer,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Vec<rtdb_columnar::ColumnBatch>> {
        rtdb_format::batch_ipc::decode_batches_with_schema(bytes, self.registry.as_ref(), memory)
    }

    /// Encodes an Arrow `RecordBatch` with compact Schema-ID framing under `(table_id, schema_version)`.
    pub fn encode_record_batch(
        &self,
        table_id: u64,
        schema_version: u64,
        record: &arrow_array::RecordBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<arrow_buffer::Buffer> {
        let batch = column_batch_from_record(record, memory)?;
        self.encode_table_batch(table_id, schema_version, &batch, memory)
    }

    /// Encodes an Arrow `RecordBatch` into a self-contained compact stream (`DEF` on first sight, `REF` thereafter).
    pub fn encode_record_batch_stream(
        &self,
        record: &arrow_array::RecordBatch,
        emitted: &mut std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<(arrow_buffer::Buffer, Vec<rtdb_format::batch_ipc::SchemaId>)> {
        let batch = column_batch_from_record(record, memory)?;
        self.encode_batch_stream(&batch, emitted, memory)
    }

    /// Encodes an Arrow `RecordBatch` with legacy self-describing Arrow IPC framing.
    pub fn encode_record_batch_legacy(
        record: &arrow_array::RecordBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<arrow_buffer::Buffer> {
        let batch = column_batch_from_record(record, memory)?;
        let (buffer, ()) = rtdb_format::batch_ipc::encode_buffer(memory, |out| rtdb_format::encode_batch(&batch, memory, out))?;
        Ok(buffer)
    }

    /// Decodes compact Schema-ID and legacy Arrow IPC frames back into Arrow `RecordBatch`es with restored field names.
    pub fn decode_record_batches(
        &self,
        bytes: bytes::Bytes,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        let batches = self.decode_batches(arrow_buffer::Buffer::from(bytes), memory)?;
        batches.iter().map(|batch| record_from_batch(batch, memory)).collect()
    }
}

fn record_from_batch(
    batch: &rtdb_columnar::ColumnBatch, memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<arrow_array::RecordBatch> {
    let mut fields = Vec::with_capacity(batch.columns.len());
    let mut arrays = Vec::with_capacity(batch.columns.len());
    for column in &batch.columns {
        let (field, array) = arrow_column(column, batch.len, memory)?;
        fields.push(field);
        arrays.push(array);
    }
    let schema = std::sync::Arc::new(arrow_schema::Schema::new(fields));
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.len));
    arrow_array::RecordBatch::try_new_with_options(schema, arrays, &options)
        .map_err(|error| Anomaly::from_code(rtdb_format::errors::FRAGMENT_DECODE, error.to_string()))
}

/// The field and the array of a whole column. Rows of one source share its array.
fn arrow_column(
    column: &rtdb_columnar::Column, rows: usize, memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<(arrow_schema::FieldRef, arrow_array::ArrayRef)> {
    match column {
        rtdb_columnar::Column::Arrow { array, field, .. } => Ok((std::sync::Arc::clone(field), std::sync::Arc::clone(array))),
        rtdb_columnar::Column::Selected(selected) => {
            if let Some(((source, field, _), rows)) = selected.fragment_source(0..rows) {
                return Ok((field, source.slice(rows.start, rows.len())));
            }
            let ((array, field, _), _grant) = selected.fragment_vector(0..rows, memory)?;
            Ok((field, array))
        }
    }
}

fn column_batch_from_record(
    record: &arrow_array::RecordBatch,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<rtdb_columnar::ColumnBatch> {
    let schema = record.schema();
    let mut columns = Vec::with_capacity(record.num_columns());
    walks::visit(&mut columns, schema.fields().iter().zip(record.columns()), |columns: &mut Vec<_>, (field, array)| {
        columns.push(rtdb_columnar::Column::Arrow {
            array: std::sync::Arc::clone(array),
            field: std::sync::Arc::clone(field),
            logical: None,
        });
    });
    rtdb_columnar::ColumnBatch::settled(columns, record.num_rows(), memory.reserve(256)?)
}

#[cfg(test)]
mod wal_batch_codec_tests;
