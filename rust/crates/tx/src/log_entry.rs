//! The transaction's records as its log carries them: each [`Record`] encoded into a log entry, and classified masking or not.
//! The log band frames the bytes (`SegmentLog::frame`); what a record means is the writer's.

use rtdb_value::coord::{Cut as Basis, HOME_OWNER};
use rtdb_format::log_record::{AlignedRecordFacts, Record as Operation, RecordFacts, RecordProjection, ContinuingRecord as Record, record_projection, reservation::{ReservationEvent, ReservationRecord}};
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLog, Entry, CapturedFrame, PreparedFrame, commitment::StoredFrame}};
use rtdb_log::physical::Lsn;
use rtdb_frame_evidence::frame_header::{ContinuingTime, FrameCoordinates, FrameHeader, FrameStream, HeaderInput, commitment::names_decision};
use rtdb_value::schema::Schema;
use rtdb_history::{Entry as HistoryEntry, SectionFamily, lineage::{Birth, ForkBirthProof, ForkCatalog, ForkGenesis}};
use crate::log_entry_step::{self, HoldMask, WalCompactRoute};
use crate::{record_effect::{Effect, written_units}, transact::{EntryBatch, TransactionRecord}};
use rtdb_fold_persisted::history::{StagingRootEdit, held_copies_step::HeldCopiesStep};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_value::walks;

use rtdb_lineage::{lineage::fork_fence::FrameClass, lineage::fork_fence::GatedFrame, lineage::fork_fence::FencedWrites};

pub struct HoldFrame<'a>(pub FrameStream, pub &'a Record, pub &'a HistoryEntry, pub &'a dyn RecordFacts);

impl FrameClass for HoldFrame<'_> {
    fn gated(&self) -> Result<Option<GatedFrame>> {
        let Self(stream, record, sections, facts) = self;
        let projection = record_projection(record, *facts)?;
        if *stream == FrameStream::Control {
            return Ok(None);
        }
        if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() {
            return Ok(Some(GatedFrame::Restore));
        }
        if let RecordProjection::Commit { transactions, .. } = projection {
            let mut written = FencedWrites::default();
            for transaction in &transactions {
                let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(transaction.as_ref())?;
                let holds = transaction_holds(&tx);
                written.units.extend(holds.units);
                written.masked.extend(holds.masked);
                written.touches_all |= holds.touches_all;
            }
            return Ok(Some(GatedFrame::Commit(written)));
        }
        let Some(EntryBatch::Application(tx)) = EntryBatch::read(sections)? else { return Ok(None) };
        Ok(Some(GatedFrame::Transaction(transaction_holds(&tx))))
    }
}

fn transaction_holds(tx: &crate::transact::ResolvedTransact) -> FencedWrites {
    let mut holds = hold_writes(tx.effects());
    holds.units.extend(tx.metadata().instant_units().map(|unit| rtdb_value::key_id::KeyId::of(unit).0));
    holds
}

/// The exact known units and the conservative fence match of an erase without a family binding.
pub fn hold_writes(effects: &[Effect]) -> FencedWrites {
    let mut written = FencedWrites::default();
    written.units.extend(written_units(effects));
    let mut mask = HoldMask::Clean;
    for effect in effects {
        let next = match effect {
            Effect::FamilyErase { units, .. } => {
                written.masked.extend(units);
                HoldMask::Family
            }
            Effect::HeldCopies { unit, step: HeldCopiesStep::Removed { .. } } => HoldMask::Removal(unit),
            Effect::EraseVersions { .. } | Effect::RowsOwed { .. } => HoldMask::Unbound,
            Effect::HeldCopies { step: HeldCopiesStep::Written { .. } | HeldCopiesStep::Finished { .. }, .. }
            | Effect::Put { .. } | Effect::Delete { .. } | Effect::DeletePlaced { .. } | Effect::Erase { .. }
            | Effect::EraseIid { .. } | Effect::CountGroup { .. } | Effect::Place { .. } | Effect::CensusIndex { .. }
            | Effect::FoldExpired { .. } | Effect::BindingPremise { .. } | Effect::LineageAttach(_) => continue,
        };
        mask = log_entry_step::hold_mask(mask, next);
    }
    match mask {
        HoldMask::Clean | HoldMask::Family => {}
        HoldMask::Removal(unit) => { written.masked.insert(*unit); }
        HoldMask::Unbound => written.touches_all = true,
    }
    written
}

/// The sections a writer will append in its singleton genesis.
pub enum GenesisAppend {
    /// The lineage policy and the terms come from the database's registered birth root.
    Created { lineage_policy: rtdb_history::lineage::LineagePolicy, terms: rtdb_history::lineage::BirthTerms },
    EmptyLoss,
    Forked { catalog: ForkCatalog, opening: Option<ForkBirthProof> },
    /// A regional replacement's genesis, succeeding its source's declared loss at the certified cut: its birth root is
    /// an imported image of its own, so it names no fork catalog, and its stream is aligned at the cut's version.
    Imported,
}

impl GenesisAppend {
    /// Refuses a genesis that is no beacon, or that stands at another place than its birth gives it.
    fn require_place(lsn: Lsn, coordinates: FrameCoordinates, entry: &Entry<Record>, birth: Birth) -> Result<()> {
        // Every log begins at position one. A child's line starts at the version after its root's, above that position.
        let at_birth = match birth.forked() {
            None => coordinates.version(lsn)?.0 == lsn.0,
            Some(fork) => fork.open_import(lsn.0, coordinates.place()).is_some() || fork.opens_line(lsn.0, coordinates.place()),
        };
        if !matches!(entry.record, Record::Beacon) || !at_birth { return Err(invalid_genesis()); }
        Ok(())
    }
}

/// The verified plaintext layout selected by the signed frame header.
#[derive(Debug)]
pub enum OpenedBody {
    Created(HistoryEntry),
    EmptyLoss(rtdb_history::lineage::ForkedBirth, HistoryEntry),
    /// A regional replacement's genesis: a loss succession at a point, whose body carries no fork catalog.
    Imported(rtdb_history::lineage::Imported, HistoryEntry),
    Forked {
        genesis: ForkGenesis,
        opening: Option<ForkBirthProof>,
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

/// A database log read and written in the writer's records.
#[async_trait::async_trait]
pub trait RecordLog {
    /// The entry takes the witnesses the log folds into it.
    /// A `RootPublish` carries none: its root was cut from the fold metadata before it, which replay checks it against
    /// after folding the entry's witness, so the next entry carries the witness instead.
    /// `stream` is the writer's map, which places the frame at `lsn` on the version line (SHARD-v1 §11 F2).
    async fn encode(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>,
    ) -> Result<PreparedFrame>;

    /// Seals the first frame and its lineage sections under the signed birth.
    async fn encode_genesis(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, genesis: &GenesisAppend,
    ) -> Result<PreparedFrame>;

    fn decode_charged(&self, at: Lsn, bytes: &[u8]) -> Result<DecodedEntry>;

    fn decode(&self, at: Lsn, bytes: &[u8]) -> Result<Entry<Record>> {
        self.decode_charged(at, bytes).map(|opened| opened.entry)
    }
}

#[async_trait::async_trait]
impl RecordLog for SegmentLog {
    async fn encode(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>,
    ) -> Result<PreparedFrame> {
        let coordinates = stream.require_aligned()?;
        let body = continuing_body(self, lsn, coordinates, entry)?;
        let frame = self.frame(
            lsn, coordinates, entry.epoch, &body.payload, folds_witness(&entry.sections), body.masks, body.header,
        ).await?;
        entry.witnessed = frame.witnessed.clone();
        entry.coordinates = coordinates;
        Ok(frame)
    }

    async fn encode_genesis(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, genesis: &GenesisAppend,
    ) -> Result<PreparedFrame> {
        let coordinates = stream.require_aligned()?;
        let sections = genesis_qualifiers(&entry.sections, matches!(genesis, GenesisAppend::Forked { .. }))?;
        let (birth, fork, body, filter) = match genesis {
            GenesisAppend::Created { lineage_policy, terms } => (
                Birth::Created { database: self.database.into(), writer_epoch: entry.epoch, lineage_policy: *lineage_policy, terms: *terms },
                None, sections, None,
            ),
            GenesisAppend::EmptyLoss => (Birth::Forked(empty_loss_birth(self)?), None, sections, None),
            GenesisAppend::Imported => {
                let birth = self.fork_birth().ok_or_else(|| Anomaly::from_code(crate::errors::FORK_HEADER, "The replacement has no authenticated birth"))?;
                if birth.open_import(lsn.0, coordinates.place()).is_none() {
                    return Err(invalid_genesis());
                }
                (Birth::Forked(birth), None, sections, None)
            }
            GenesisAppend::Forked { catalog, opening } => {
                let (birth, fork, body) = forked_genesis(self, *catalog, opening.as_ref(), &sections)?;
                (birth, Some(fork), body, opening.as_ref().map(ForkBirthProof::filter))
            }
        };
        GenesisAppend::require_place(lsn, coordinates, entry, birth)?;
        require_birth_fields(self.database, lsn, entry.epoch, birth)?;
        let header = HeaderInput::Genesis { birth, filter };
        let frame = self.frame(lsn, coordinates, entry.epoch, &body.encode()?, true, false, header).await?;
        entry.witnessed = frame.witnessed.clone();
        entry.coordinates = coordinates;
        entry.fork = fork;
        Ok(frame)
    }

    fn decode_charged(&self, at: Lsn, bytes: &[u8]) -> Result<DecodedEntry> {
        let (header, coordinates, framed, charge) = self.decode_record_frame(bytes)?;
        if !created_header_matches(self.database, at, framed.epoch, &header)? { return Err(invalid_genesis()); }
        let (record, fork, sections, imported) = if header.is_genesis() {
            let (fork, sections, imported) = genesis_parts(decode_body(&framed.record, &header, at)?)?;
            (Record::Beacon, fork, sections, imported)
        } else {
            let body = decode_admitted_continuing(&framed.record, coordinates)?;
            let (record, sections) = continuing_parts(self, body, &header, at)?;
            (record, None, sections, None)
        };
        check_idle_witness(&header, at, &framed.witnessed, &record, &sections)?;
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
}

fn genesis_parts(body: OpenedBody) -> Result<(Option<ForkGenesis>, HistoryEntry, Option<Box<rtdb_history::lineage::Imported>>)> {
    match body {
        OpenedBody::Created(sections) | OpenedBody::EmptyLoss(_, sections) => Ok((None, sections, None)),
        OpenedBody::Imported(cut, sections) => Ok((None, sections, Some(Box::new(cut)))),
        OpenedBody::Forked { genesis, sections, .. } => Ok((Some(genesis), sections, None)),
        OpenedBody::Sections(_) | OpenedBody::Reservation(_, _) | OpenedBody::Extension(_) => Err(invalid_genesis()),
    }
}

fn continuing_parts(log: &SegmentLog, body: ContinuingBody, header: &FrameHeader, at: Lsn) -> Result<(Record, HistoryEntry)> {
    match body {
        ContinuingBody::Sections(sections) => Ok((Record::Beacon, sections)),
        ContinuingBody::Reservation(edit, sections) => Ok((Record::Reservation(edit), sections)),
        ContinuingBody::Extension(operation) => {
            log.validate_retained_operation(&operation, header, at)?;
            Ok((Record::Extension(operation), HistoryEntry::default()))
        }
    }
}

/// The authenticated birth of a successor that starts empty after a declared loss.
fn empty_loss_birth(log: &SegmentLog) -> Result<rtdb_history::lineage::ForkedBirth> {
    use rtdb_history::lineage::{ForkOrigin, LossStart};
    let birth = log.fork_birth().ok_or_else(|| Anomaly::from_code(crate::errors::FORK_HEADER, "The loss successor has no authenticated birth"))?;
    if !matches!(birth.origin(), ForkOrigin::SucceedsLoss { start: LossStart::Empty, .. }) {
        return Err(invalid_genesis());
    }
    Ok(birth)
}

/// The birth of a fork with its genesis, and the body of its first frame: the lineage sections before the qualifiers.
fn forked_genesis(
    log: &SegmentLog, catalog: ForkCatalog, opening: Option<&ForkBirthProof>, qualifiers: &HistoryEntry,
) -> Result<(Birth, ForkGenesis, HistoryEntry)> {
    let birth = log.fork_birth().ok_or_else(|| Anomaly::from_code(crate::errors::FORK_HEADER, "The fork has no authenticated parent cut"))?;
    let (fork, body) = ForkGenesis::encode(birth, catalog, opening)?;
    let body = HistoryEntry::new(body.sections().iter().cloned().chain(qualifiers.sections().iter().cloned()).collect())?;
    Ok((Birth::Forked(birth), fork, body))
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

/// Capture in LSN order, including the RootPublish exception to witness folding.
pub fn capture_continuing(
    log: &std::sync::Arc<SegmentLog>, at: Lsn, stream: FrameCoordinates, entry: &Entry<Record>,
) -> Result<CapturedFrame> {
    log.capture_frame(at, stream.require_aligned()?, folds_witness(&entry.sections))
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

/// Encode a recorded decision. The header states and the body records the one decision given, whatever `entry` held before.
/// A decision whose body already went into `entry` is read back from it.
pub async fn encode_decided(
    frame: CapturedFrame, entry: &mut Entry<Record>, decision: crate::replay::RecordedDecision,
) -> Result<(PreparedFrame, crate::replay::RecordedDecision)> {
    let basis = Basis::new(frame.log().database.into_bytes(), frame.coordinates().version(frame.at())?.0);
    let (decision, sealed) = decision.materialize()?.seal(|tx| tx_continuing_hints(tx, basis))?;
    let hints = sealed.map(|(hints, body)| {
        entry.sections = body;
        hints
    });
    Ok((encode_captured_with_hints(frame, entry, hints).await?, decision))
}

async fn encode_captured_with_hints(
    frame: CapturedFrame, entry: &mut Entry<Record>, hints: Option<ContinuingHints>,
) -> Result<PreparedFrame> {
    let coordinates = frame.coordinates();
    let body = continuing_body_with_hints(frame.log(), frame.at(), coordinates, entry, hints)?;
    let frame = frame.seal(entry.epoch, &body.payload, body.masks, body.header).await?;
    entry.witnessed = frame.witnessed.clone();
    entry.coordinates = coordinates;
    Ok(frame)
}

struct ContinuingPayload {
    payload: Vec<u8>,
    masks: bool,
    header: HeaderInput<'static>,
}

fn continuing_body(
    log: &SegmentLog, at: Lsn, coordinates: FrameCoordinates, entry: &Entry<Record>,
) -> Result<ContinuingPayload> {
    continuing_body_with_hints(log, at, coordinates, entry, None)
}

fn continuing_body_with_hints(
    log: &SegmentLog, at: Lsn, coordinates: FrameCoordinates, entry: &Entry<Record>,
    hints: Option<ContinuingHints>,
) -> Result<ContinuingPayload> {
    if log_entry_step::can_use_continuing_hints(
        hints.is_some(),
        matches!(entry.record, Record::Beacon),
        entry.sections.any_in(SectionFamily::masks_older_cuts),
    ) && let Some(hints) = hints
    {
        let payload = encode_continuing(&entry.record, &entry.sections)?;
        return Ok(ContinuingPayload {
            payload,
            masks: hints.masks,
            header: HeaderInput::Continuing { time: hints.time, decision: hints.decision },
        });
    }
    let (time, decision) = match &entry.record {
        Record::Beacon | Record::Reservation(_) => {
            let basis = Basis::new(log.database.into_bytes(), coordinates.version(at)?.0);
            sections_facts(&entry.sections, basis)?
        }
        Record::Extension(_) => return Err(rtdb_format::log_record::extension_unsupported()),
    };
    let payload = encode_continuing(&entry.record, &entry.sections)?;
    let masks = masking(&entry.record, &AlignedRecordFacts)? || sections_masking(&entry.sections)?;
    let header = match restored_control_fields(at, coordinates, &entry.sections)? {
        Some(fields) => HeaderInput::Restored { fields },
        None => HeaderInput::Continuing { time, decision },
    };
    Ok(ContinuingPayload { payload, masks, header })
}

/// Encodes the singleton idle Beacon on the aligned Home stream.
pub async fn encode_idle_beacon(
    log: &SegmentLog, at: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>,
    sample: rtdb_log::segment_log::IdleTimeSample,
) -> Result<PreparedFrame> {
    let coordinates = stream.require_aligned()?;
    if !log_entry_step::idle_beacon_encode_valid(matches!(entry.record, Record::Beacon), entry.sections.is_empty()) {
        return Err(invalid_idle_witness());
    }
    let payload = encode_continuing(&entry.record, &entry.sections)?;
    let frame = log.frame_idle_beacon(at, coordinates, entry.epoch, &payload, sample).await?;
    entry.witnessed = frame.witnessed.clone();
    entry.coordinates = coordinates;
    Ok(frame)
}

fn check_idle_witness(
    header: &FrameHeader, at: Lsn, witnesses: &[rtdb_log::FoldedWitness], record: &Record, sections: &HistoryEntry,
) -> Result<()> {
    if let Some(lo) = header.idle_witness() {
        let last_ok = witnesses.last().is_some_and(|sample| sample.through == at);
        let max_ok = witnesses.iter().map(|folded| folded.safe_lower().as_micros()).max() == Some(lo.0);
        if !log_entry_step::idle_witness_valid(matches!(record, Record::Beacon), sections.is_empty(), last_ok, max_ok) {
            return Err(invalid_idle_witness());
        }
    }
    Ok(())
}

fn invalid_idle_witness() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "An idle Beacon must open its folded keeper lower bound")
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
    let framed = rtdb_log::segment_log::unframe_frame_payload(plain, header)?;
    let body = decode_body(&framed.record, header, at)?;
    if header.idle_witness().is_some() {
        let OpenedBody::Sections(sections) = &body else { return Err(invalid_idle_witness()); };
        check_idle_witness(header, at, &framed.witnessed, &Record::Beacon, sections)?;
    }
    Ok((framed.epoch, body))
}

fn genesis_qualifiers(entry: &HistoryEntry, forked: bool) -> Result<HistoryEntry> {
    use rtdb_fold_persisted::history::custody_edep::{CustodyEdep, EdepHeadRestore};
    use rtdb_history::admission::SchemaAdmitted;

    if !entry.all_in(SectionFamily::qualifies_genesis) {
        return Err(invalid_genesis());
    }
    if entry.decode_section::<SchemaAdmitted>()?.is_some_and(|admitted| !forked || admitted.is_empty()) {
        return Err(invalid_genesis());
    }
    // Only a fork can owe the census of an inherited cut.
    if !forked && entry.section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME).is_some() {
        return Err(invalid_genesis());
    }
    if EdepHeadRestore::read(entry)?.is_some() != entry.section(CustodyEdep::NAME).is_some() {
        return Err(invalid_genesis());
    }
    Ok(entry.clone())
}

pub fn decode_body(bytes: &[u8], header: &FrameHeader, at: Lsn) -> Result<OpenedBody> {
    match header.birth() {
        Some(Birth::Created { .. }) => Ok(OpenedBody::Created(
            genesis_qualifiers(&HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?, false)?,
        )),
        Some(Birth::Forked(birth)) if birth.point().is_none() => Ok(OpenedBody::EmptyLoss(
            birth, genesis_qualifiers(&HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?, false)?,
        )),
        Some(Birth::Forked(birth)) => decode_fork_body(bytes, birth, at, header.coordinates()?),
        None => {
            header.coordinates()?;
            match decode_continuing_body(bytes)? {
                ContinuingBody::Reservation(record, sections) => Ok(OpenedBody::Reservation(record, sections)),
                ContinuingBody::Extension(_) => Err(rtdb_format::log_record::extension_unsupported()),
                ContinuingBody::Sections(sections) => Ok(OpenedBody::Sections(sections)),
            }
        }
    }
}

fn decode_fork_body(
    bytes: &[u8], birth: rtdb_history::lineage::ForkedBirth, at: Lsn, coordinates: FrameCoordinates,
) -> Result<OpenedBody> {
    let entry = HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?;
    let (qualifiers, lineage): (Vec<_>, Vec<_>) = entry.sections().iter().cloned()
        .partition(|section| SectionFamily::of(section.family()).is_some_and(SectionFamily::qualifies_genesis));
    if lineage.is_empty() {
        let cut = birth.open_import(at.0, coordinates.place()).ok_or_else(invalid_genesis)?;
        return Ok(OpenedBody::Imported(cut, genesis_qualifiers(&entry, false)?));
    }
    let sections = genesis_qualifiers(&HistoryEntry::new(qualifiers)?, true)?;
    let lineage = HistoryEntry::new(lineage)?;
    let (genesis, opening) = ForkGenesis::decode(birth, &lineage).map_err(|_| invalid_genesis())?;
    Ok(OpenedBody::Forked { genesis, opening, sections })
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
    purpose: rtdb_log::segment_log::commitment::OpeningPurpose,
    fork_salt: impl FnOnce() -> [u8; 32],
    restore_digest: impl FnOnce(&rtdb_frame_evidence::frame_header::RestoredControlFields) -> Result<[u8; 32]>,
) -> Result<bool> {
    match (body, header) {
        (OpenedBody::Created(_), FrameHeader::Genesis { birth: Birth::Created { .. }, .. }) =>
            created_header_matches(database, Lsn(at), epoch, header),
        (_, FrameHeader::Genesis { birth: Birth::Forked(birth), .. }) if birth.child().0 == database.into_bytes() =>
            fork_header_agrees(at, body, header, birth, fork_salt),
        (OpenedBody::Sections(sections), FrameHeader::Continuing(next)) =>
            section_header_agrees(database, at, sections, next, purpose, restore_digest),
        (OpenedBody::Reservation(_, sections), FrameHeader::Continuing(next)) => {
            let basis = Basis::new(database.into_bytes(), next.coordinates.version(Lsn(at))?.0);
            let (time, decision) = sections_facts(sections, basis)?;
            Ok(log_entry_step::header_agreement(next.time == time, names_decision(&next.commitment, decision)))
        }
        _ => Ok(false),
    }
}

fn fork_header_agrees(
    at: u64, body: &OpenedBody, header: &FrameHeader,
    birth: &rtdb_history::lineage::ForkedBirth, fork_salt: impl FnOnce() -> [u8; 32],
) -> Result<bool> {
    match body {
        OpenedBody::EmptyLoss(body_birth, _) => Ok(
            log_entry_step::empty_loss_origin(body_birth == birth, birth.point().is_none(), at)
                && header.coordinates()?.version(Lsn(at))?.0 == 1,
        ),
        OpenedBody::Imported(cut, _) => Ok(birth.open_import(at, header.coordinates()?.place()) == Some(*cut)),
        OpenedBody::Forked { genesis, opening, .. } => Ok(
            *birth == genesis.origin() && birth.opens_line(at, header.coordinates()?.place())
                && opening.as_ref().is_none_or(|opening| *opening.salt() == fork_salt()),
        ),
        OpenedBody::Created(_) | OpenedBody::Sections(_) | OpenedBody::Reservation(_, _) | OpenedBody::Extension(_) => Ok(false),
    }
}

fn section_header_agrees(
    database: uuid::Uuid, at: u64, sections: &HistoryEntry, next: &rtdb_frame_evidence::frame_header::ContinuingHeader,
    purpose: rtdb_log::segment_log::commitment::OpeningPurpose,
    restore_digest: impl FnOnce(&rtdb_frame_evidence::frame_header::RestoredControlFields) -> Result<[u8; 32]>,
) -> Result<bool> {
    if matches!(next.time, ContinuingTime::Idle(_)) {
        return Ok(log_entry_step::header_agreement(sections.is_empty(), next.idle_only_commitment()));
    }
    // Positioned replay checks the trust carrier against its exact predecessor.
    if purpose == rtdb_log::segment_log::commitment::OpeningPurpose::OrderedReplay
        && crate::transact::has_trust_batch(sections)?
    {
        return Ok(log_entry_step::header_agreement(next.time == ContinuingTime::Untimed, next.commitment.is_none()));
    }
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
        Record::Beacon if log_entry_step::beacon_sections_allowed(
            sections.section(Operation::NAME).is_some(),
            sections.section(ReservationRecord::NAME).is_some(),
        ) => sections.encode(),
        Record::Reservation(edit) if sections.section(Operation::NAME).is_none() => {
            require_reservation_sections(edit, sections)?;
            let edit = rtdb_value::schema::Framed::encode(edit)?;
            HistoryEntry::new(sections.sections().iter().cloned().chain([edit]).collect())?.encode()
        }
        Record::Extension(operation) if sections.is_empty() => HistoryEntry::single(operation)?.encode(),
        _ => Err(mixed_entry()),
    }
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
        ContinuingBody::Extension(_) => return Err(rtdb_format::log_record::extension_unsupported()),
    })
}

pub fn decode_continuing_body(bytes: &[u8]) -> Result<ContinuingBody> {
    let entry = HistoryEntry::try_decode(bytes)?;
    if let Some(operation) = entry.decode_section::<Operation>()? {
        if !log_entry_step::extension_singleton_valid(entry.sections().len()) { return Err(mixed_entry()); }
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
    if sections.is_empty() { return Ok(()); }
    if matches!(edit.event, ReservationEvent::Ended)
        && sections.section(TxBatch::NAME).is_some()
        && sections.section(rtdb_history::lineage::Restored::NAME).is_none()
    {
        return Ok(());
    }
    Err(mixed_entry())
}

pub fn mixed_entry() -> Anomaly {
    Anomaly::from_code(crate::errors::MIXED_ENTRY, "A dedicated turn or shard record has incompatible log sections")
}

/// The tables an erase-only typed submit's own lowering (`adapter_resolve::lower`) puts rows in: the change entry of each
/// row it erases (the `Index::Changes` of every table its `EraseVersions` name), the closed-unit markers and, under a hold, its `rtdb.held` copies
/// of the erased versions with their index entries. Only a batch consisting entirely of applied erases qualifies.
pub(crate) fn erasure_derived_tables(
    submission: &crate::transact::RecordedSubmission, effects: &[Effect],
) -> Option<std::collections::BTreeSet<rtdb_value::id::TableRef>> {
    use rtdb_typed_model::submit::Mutation;
    if !submission.erased_only() { return None; }
    let mut tables = posted_changes(effects);
    tables.insert(crate::erased_units::marker_table());
    if submission.kept_ops().iter().any(|op| matches!(op, Mutation::Erase(erase) if erase.hold.is_some())) {
        tables.extend(crate::record_effect::held_tables());
    }
    Some(tables)
}

/// The `changes` index of each typed table that `effects` erase versions of. Every such erase posts its row there.
fn posted_changes(effects: &[Effect]) -> std::collections::BTreeSet<rtdb_value::id::TableRef> {
    use rtdb_typed_model::{seek::Index, model::TableName};
    effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, .. } => {
            Some(Index::Changes.of(&TableName { schema: table.schema.clone(), name: table.table.clone() }))
        }
        _ => None,
    }).collect()
}

/// Whether `effects`, of the transaction that applied `submission`, commit anything beyond erasure: any effect that does
/// ([`Effect::commits_beyond_erasure`]) other than a write the erasure itself derives ([`erasure_derived_tables`]): the
/// closed-unit markers, change entries and `rtdb.held` copies of an erase-only submit, the change entries of a fork's
/// resolution and of a removal of unfinished copies, which have no submission, the copies that a record of the writer's own
/// puts ahead of their erase, and what any of them gives back to the bounds of the rows it ends. A suspension never
/// blocks the right to erasure, a hold's copies included; a put is classified by its origin, so a client's put is never
/// erasure-derived.
pub(crate) fn effects_commit_beyond_erasure(submission: Option<&crate::transact::RecordedSubmission>, effects: &[Effect]) -> bool {
    use rtdb_index::generation::router_models_table;
    let derived = derived_tables(submission, effects);
    let models = effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, id, .. } if *table == router_models_table() => Some(id),
        _ => None,
    }).collect::<std::collections::BTreeSet<_>>();
    effects.iter().filter(|effect| !router_taint(effect, &models)).any(|effect| {
        let commits = effect.commits_beyond_erasure();
        let derived = commits && derived.as_ref().is_some_and(|tables| derived_write(effect, tables));
        log_entry_step::independent_commit(commits, derived)
    })
}

fn derived_tables(
    submission: Option<&crate::transact::RecordedSubmission>, effects: &[Effect],
) -> Option<std::collections::BTreeSet<rtdb_value::id::TableRef>> {
    match submission {
        Some(submission) => erasure_derived_tables(submission, effects),
        None => effects.iter().find_map(|effect| match effect {
            Effect::FamilyErase { .. } | Effect::HeldCopies { step: HeldCopiesStep::Removed { .. }, .. } => Some(posted_changes(effects)),
            Effect::HeldCopies { step: HeldCopiesStep::Written { .. }, .. } => Some(crate::record_effect::held_tables()),
            _ => None,
        }),
    }
}

fn derived_write(effect: &Effect, derived: &std::collections::BTreeSet<rtdb_value::id::TableRef>) -> bool {
    let (table, put) = match effect {
        Effect::Put { table, .. } => (table, true),
        Effect::Delete { table, .. } | Effect::DeletePlaced { table, .. } => (table, false),
        _ => return false,
    };
    let bound = rtdb_typed_model::model::TableName::new(&table.schema, &table.table)
        .is_some_and(|name| rtdb_typed_model::bound::is_bound_table(&name));
    log_entry_step::erasure_write(bound, put, derived.contains(table))
}

fn router_taint(effect: &Effect, models: &std::collections::BTreeSet<&rtdb_value::id::EntityId>) -> bool {
    use rtdb_fold_persisted::router_rows::decode_generation;
    use rtdb_index::generation::{RouterGenerationState, router_generations_table};

    let Effect::Put { table, cells, .. } = effect else { return false; };
    if models.is_empty() || *table != router_generations_table() { return false; }
    let taint = decode_generation(cells).is_ok_and(|generation| matches!(generation.state(), RouterGenerationState::Tainted { .. }));
    let matched = cells.get("_id").and_then(|id| id.entity_id().ok()).is_some_and(|id| models.contains(&id));
    log_entry_step::removed_model_taint(taint, matched)
}

/// Whether the resolved transaction `tx` commits anything beyond erasure: any metadata (a definition, hold or source
/// step), or an effect that does ([`effects_commit_beyond_erasure`]); its request is decoded only when an
/// effect would otherwise commit, and one that does not decode derives nothing, so the record commits.
fn tx_commits_beyond_erasure(tx: &crate::transact::ResolvedTransact) -> bool {
    if tx.metadata().has_non_staging_edits() || tx.custody_edep().is_some() {
        return true;
    }
    if tx.staging_settlement().is_some()
        && (!tx.has_erasure_staging_release() || tx.adapter_frame().is_some_and(|frame| {
            crate::adapter::SubmitFrame::decode(frame).map_or(true, |frame| frame.publication_manifest().is_some())
        }))
    {
        return true;
    }
    changes_beyond_erasure(tx)
}

/// Whether the generation floors or the effects of `tx` commit anything beyond erasure.
fn changes_beyond_erasure(tx: &crate::transact::ResolvedTransact) -> bool {
    if log_entry_step::tx_generation_floors_commit_beyond(
        tx.metadata().generation_floors().is_some(),
        tx.decoded_request().ok().and_then(|request| request.submission()).is_some(),
    ) {
        return true;
    }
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
    if sections.any_in(SectionFamily::commits_beyond_erasure) {
        return Ok(true);
    }
    let batch_beyond = match EntryBatch::read(sections)? {
        Some(EntryBatch::Application(tx)) => tx_commits_beyond_erasure(&tx),
        Some(EntryBatch::Trust(_)) | None =>
            sections.decode_section::<StagingRootEdit>()?.is_some_and(|edit| !edit.only_expires_releases()),
    };
    let record_beyond = match record {
        Record::Reservation(turn) => turn_commits_beyond_erasure(&turn.event),
        // The projection says what an extension commits.
        Record::Beacon | Record::Extension(_) => false,
    };
    let structural = match &projection {
        RecordProjection::Structural { .. } => true,
        RecordProjection::None | RecordProjection::Commit { .. } | RecordProjection::Copy(_) => false,
    };
    if log_entry_step::beyond_erasure(batch_beyond, record_beyond, structural) {
        return Ok(true);
    }
    projected_transactions_beyond_erasure(&projection)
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
mod tests {

    #[test]
    fn framing_a_critical_extension_preserves_its_bytes_and_base_decode_refuses_it() -> Result<()> {
        let bytes = [0xc2, 0x03, 0x02, 0xff, 0x00];
        let operation = Operation::try_decode(&bytes)?;
        let record = Record::Extension(operation.clone());
        let framed = encode_continuing(&record, &HistoryEntry::default())?;
        let ContinuingBody::Extension(opened) = decode_continuing_body(&framed)? else {
            panic!("a critical operation body");
        };
        assert_eq!(opened, operation);
        assert_eq!(opened.encode()?, bytes);
        assert_eq!(decode_continuing(&framed).unwrap_err().code, rtdb_format::errors::RECORD_EXTENSION_UNSUPPORTED);
        Ok(())
    }

    use rtdb_fold_persisted::sections::BATCH_SEAL_BYTES;
    use rtdb_value::coord::Version;

    use super::*;


    #[test]
    fn hold_gate_resolves_exact_erase_units_only_from_its_own_family_erase_batch() {
        let erase = Effect::EraseVersions {
            table: rtdb_value::id::TableRef::new("app", "rows"),
            id: rtdb_value::id::EntityId::Binary(vec![4]), iid: rtdb_value::id::Iid([3; 16]),
            versions: Vec::new(), ends_visible: true, kept_counts: Default::default(),
        };
        assert!(hold_writes(&[erase.clone()]).touches_all);
        let writes = hold_writes(&[erase, Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[5; 32]], part: 0, more: false }]);
        assert!(hold_writes(&[Effect::RowsOwed { subjects: 3 }]).touches_all, "an erase that leaves its rows to later records reaches them all");
        assert!(!writes.touches_all);
        assert_eq!(writes.masked, [[5; 32]].into());
        assert!(writes.units.is_empty());
    }

    #[test]
    fn a_family_mask_supersedes_a_removed_preparation_in_either_order() {
        let removal = Effect::HeldCopies { unit: [7; 32], step: HeldCopiesStep::Removed { part: 0, more: false } };
        let owed = Effect::RowsOwed { subjects: 1 };
        let family = |unit| Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[unit; 32]], part: 0, more: false };
        let copies = hold_writes(&[owed.clone(), removal.clone()]);
        assert_eq!(copies.masked, [[7; 32]].into());
        assert!(!copies.touches_all);
        for effects in [
            [owed.clone(), removal.clone(), family(5), family(6)],
            [family(6), family(5), removal, owed],
        ] {
            let writes = hold_writes(&effects);
            assert!(!writes.touches_all);
            assert_eq!(writes.masked, [[5; 32], [6; 32]].into());
        }
    }

    #[test]
    fn only_a_router_taint_paired_with_its_models_erase_is_erasure_work() {
        use rtdb_fold_persisted::router_rows::{generation_cells, router_row_id};
        use rtdb_index::generation::{router_generations_table, router_models_table};
        use rtdb_index::generation::{RouterGeneration, RouterScope};
        use rtdb_value::{id::{EntityId, Iid, TableRef}, time::Interval};

        let staged = RouterGeneration::staged(RouterScope {
            table: TableRef::new("app", "items"), projection: [1; 32], table_generation: 1, place: b"alpha".to_vec(),
        }, Version(9));
        let id = router_row_id(staged.id()).unwrap();
        let row = |generation| Effect::Put {
            table: router_generations_table(), valid: Interval::ALL, cells: generation_cells(generation).unwrap(),
        };
        let erase = |id| Effect::EraseVersions {
            table: router_models_table(), id, iid: Iid([3; 16]), versions: Vec::new(), ends_visible: true,
            kept_counts: Default::default(),
        };
        let tainted = staged.clone().taint(Version(10)).unwrap();
        assert!(!effects_commit_beyond_erasure(None, &[row(&tainted), erase(id.clone())]));
        assert!(effects_commit_beyond_erasure(None, &[row(&staged), erase(id)]));
        assert!(effects_commit_beyond_erasure(None, &[row(&tainted), erase(EntityId::String("unrelated".into()))]));
    }

    #[test]
    fn created_genesis_refuses_a_body_or_a_mismatched_epoch() {
        let database = uuid::Uuid::from_u128(1);
        let epoch = WriterEpoch(2);
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0),
            birth: Birth::Created { database: database.into(), writer_epoch: epoch, lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) },
            coordinates: FrameCoordinates::default(),
            digest: [0; 32],
        };
        assert!(matches!(decode_body(&[], &header, Lsn(1)).unwrap(), OpenedBody::Created(sections) if sections.is_empty()));
        let extra = HistoryEntry::new(vec![
            rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }).unwrap(),
        ]).unwrap().encode().unwrap();
        assert_eq!(decode_body(&extra, &header, Lsn(1)).unwrap_err().code.name, "rtdb.log/plain-commitment");
        assert!(created_header_matches(database, Lsn(1), epoch, &header).unwrap());
        assert!(!created_header_matches(database, Lsn(1), WriterEpoch(3), &header).unwrap());
        assert!(!created_header_matches(database, Lsn(2), epoch, &header).unwrap());
    }

    #[test]
    fn opened_fork_requires_the_salt_derived_from_its_record() {
        use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth};
        use {rtdb_history::fork_scope::ForkScopeFilter, rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp}};

        let database = uuid::Uuid::from_u128(1);
        let filter = ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let opening = ForkBirthProof::new(filter, [2; 32]);
        let filtered = ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint {
                cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) },
                filter: Some(opening.digest().unwrap()),
            },
        }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let (_, entry) = ForkGenesis::encode(filtered, catalog, Some(&opening)).unwrap();
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth: Birth::Forked(filtered), coordinates: FrameCoordinates::aligned(4), digest: [0; 32] };
        let body = decode_body(&entry.encode().unwrap(), &header, Lsn(1)).unwrap();
        assert!(agrees_with_header(database, 1, WriterEpoch(2), &body, &header, rtdb_log::segment_log::commitment::OpeningPurpose::Read, || [2; 32], |_| unreachable!()).unwrap());
        assert!(!agrees_with_header(database, 5, WriterEpoch(2), &body, &header, rtdb_log::segment_log::commitment::OpeningPurpose::Read, || [2; 32], |_| unreachable!()).unwrap(), "the parent's next position");
        assert!(!agrees_with_header(database, 1, WriterEpoch(2), &body, &header, rtdb_log::segment_log::commitment::OpeningPurpose::Read, || [9; 32], |_| unreachable!()).unwrap());
    }

    #[tokio::test]
    async fn only_a_fork_at_a_point_is_sealed_above_its_log_position() {
        use rtdb_history::lineage::{FilterDigest, ForkOrigin, ForkPoint, ForkedBirth};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let at_point = |filter: Option<FilterDigest>| ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) }, filter },
        }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let mut log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard);
        log.set_fork_birth(at_point(Some(FilterDigest([5; 32]))), None);
        let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
        let forked = || GenesisAppend::Forked { catalog, opening: None };
        // A filtered birth without its opening is refused at any offset, before the coordinates are looked at.
        for offset in [0, 7] {
            let error = log.encode_genesis(Lsn(1), FrameCoordinates::aligned(offset), &mut entry(), &forked()).await.unwrap_err();
            assert_eq!(error.code.name, "rtdb.history/invalid-birth", "offset {offset}");
        }
        // A child starts above its log position, filtered or not. Its genesis passes the checks and reaches sealing, which this
        // unprotected log refuses for another reason.
        let opening = {
            use rtdb_history::fork_scope::ForkScopeFilter;
            ForkBirthProof::new(ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap(), [2; 32])
        };
        log.set_fork_birth(at_point(Some(opening.digest().unwrap())), None);
        let filtered = GenesisAppend::Forked { catalog, opening: Some(opening) };
        let error = log.encode_genesis(Lsn(1), FrameCoordinates::aligned(7), &mut entry(), &filtered).await.unwrap_err();
        assert_ne!(error.code.name, "rtdb.log/plain-commitment", "a filtered child's line above its log position");
        log.set_fork_birth(at_point(None), None);
        let error = log.encode_genesis(Lsn(1), FrameCoordinates::aligned(7), &mut entry(), &forked()).await.unwrap_err();
        assert_ne!(error.code.name, "rtdb.log/plain-commitment", "a child's line above its log position");
        // A created one is refused there.
        let error = log.encode_genesis(Lsn(1), FrameCoordinates::aligned(1), &mut entry(), &GenesisAppend::Created { lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) }).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.log/plain-commitment");
        // The first version of a child follows every one it inherits, and its log begins at one, wherever its parent's root lies.
        for (at, offset) in [(1, 0), (1, 3), (5, 0), (5, 4)] {
            let error = log.encode_genesis(Lsn(at), FrameCoordinates::aligned(offset), &mut entry(), &forked()).await.unwrap_err();
            assert_eq!(error.code.name, "rtdb.log/plain-commitment", "position {at}, offset {offset}");
        }
    }

    #[test]
    fn a_fork_genesis_keeps_its_inherited_admission_with_its_signed_origin() -> Result<()> {
        use rtdb_history::{admission::AdmittedSchemas, lineage::{ForkOrigin, ForkPoint, ForkedBirth}};
        use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let birth = ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) }, filter: None },
        }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let (expected, base) = ForkGenesis::encode(birth, catalog, None)?;
        let inventory = rtdb_fold_persisted::catalog::roots::base_inventory();
        let empty = AdmittedSchemas::default();
        let admitted = empty.apply(empty.lazy_admissions_for(&inventory, |_| true)?.unwrap(), &inventory)?;
        let admission = admitted.repeat_for_birth(&["rtdb.fold.CustodyEdep", "rtdb.fold.CustodyEdepHistory"])?;
        let mut sections = base.sections().to_vec();
        sections.push(Framed::encode(&admission)?);
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth: Birth::Forked(birth), coordinates: FrameCoordinates::aligned(4), digest: [0; 32] };

        let body = decode_body(&HistoryEntry::new(sections.clone())?.encode()?, &header, Lsn(1))?;
        assert!(agrees_with_header(database, 1, WriterEpoch(2), &body, &header, rtdb_log::segment_log::commitment::OpeningPurpose::Read, || [0; 32], |_| unreachable!())?);
        let OpenedBody::Forked { genesis, opening: None, sections: qualifiers } = body else {
            panic!("the genesis carries the admission");
        };
        assert_eq!(genesis, expected);
        assert_eq!(qualifiers.decode_section::<rtdb_history::admission::SchemaAdmitted>()?, Some(admission));
        sections.remove(0);
        assert!(decode_body(&HistoryEntry::new(sections)?.encode()?, &header, Lsn(1)).is_err());
        let OpenedBody::Forked { sections, .. } = decode_body(&base.encode()?, &header, Lsn(1))? else {
            panic!("a plain genesis carries no admission");
        };
        assert!(sections.is_empty());
        Ok(())
    }

    #[test]
    fn stamped_head_genesis_keeps_its_birth_and_one_cover() -> Result<()> {
        use rtdb_fold_persisted::history::custody_edep::{EdepHeadRestore};

        let database = uuid::Uuid::from_u128(17);
        let epoch = WriterEpoch(2);
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0),
            coordinates: FrameCoordinates::default(),
            birth: Birth::Created { database: database.into(), writer_epoch: epoch, lineage_policy: rtdb_history::lineage::LineagePolicy::Mutable, terms: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])) }, digest: [0; 32],
        };
        let order = EdepHeadRestore { cut: Version(0), retry_digest: [7; 32] };
        let cover = 0;
        let body = decode_body(&order.entry(cover.clone())?.encode()?, &header, Lsn(1))?;
        assert!(agrees_with_header(database, 1, epoch, &body, &header, rtdb_log::segment_log::commitment::OpeningPurpose::Read, || [0; 32], |_| unreachable!())?);
        let OpenedBody::Created(sections) = body else { panic!("expected the signed birth") };
        assert_eq!(EdepHeadRestore::read(&sections)?, Some((order, cover)));
        assert!(decode_body(&HistoryEntry::single(&order)?.encode()?, &header, Lsn(1)).is_err());
        Ok(())
    }

    /// RG-833 (unrun): a regional replacement's genesis succeeds its source's loss at the certified cut with no fork
    /// catalog, at position one on the stream aligned at the cut's version; a fork genesis at the same point still decodes
    /// as a fork, and an imported genesis off its first position or below its cut is refused.
    #[tokio::test]
    async fn a_replacements_imported_genesis_sits_above_its_certified_cut() -> Result<()> {
        use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let source = uuid::Uuid::from_bytes([2; 16]);
        let point = ForkPoint { cut: TimedCut { basis: Cut::new(*source.as_bytes(), 40), system_time: Timestamp(10) }, filter: None };
        let birth = ForkedBirth::imported(database.into(), source.into(), point, [8; 32], rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
        let aligned = FrameCoordinates::aligned_at(Lsn(0), Version(40))?;
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth: Birth::Forked(birth), coordinates: aligned, digest: [0; 32] };
        let body = decode_body(&HistoryEntry::default().encode()?, &header, Lsn(1))?;
        assert!(matches!(&body, OpenedBody::Imported(opened, sections) if Some(*opened) == birth.import_cut() && sections.is_empty()));
        let read = rtdb_log::segment_log::commitment::OpeningPurpose::Read;
        assert!(agrees_with_header(database, 1, WriterEpoch(2), &body, &header, read, || [0; 32], |_| unreachable!())?);
        assert!(!agrees_with_header(database, 2, WriterEpoch(2), &body, &header, read, || [0; 32], |_| unreachable!())?);
        let unaligned = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth: Birth::Forked(birth), coordinates: FrameCoordinates::default(), digest: [0; 32] };
        assert!(!agrees_with_header(database, 1, WriterEpoch(2), &body, &unaligned, read, || [0; 32], |_| unreachable!())?);

        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        assert!(ForkGenesis::encode(birth, catalog, None).is_err());
        let ordinary = ForkedBirth::new(database.into(), birth.origin(), rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
        let (_, fork) = ForkGenesis::encode(ordinary, catalog, None)?;
        let ordinary_header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), birth: Birth::Forked(ordinary), coordinates: aligned, digest: [0; 32] };
        assert!(matches!(decode_body(&fork.encode()?, &ordinary_header, Lsn(1))?, OpenedBody::Forked { .. }));
        assert!(decode_body(&HistoryEntry::default().encode()?, &ordinary_header, Lsn(1)).is_err());

        let mut log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard);
        log.set_fork_birth(birth, None);
        let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
        let error = log.encode_genesis(Lsn(1), FrameCoordinates::default(), &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
        let bad_birth = invalid_genesis();
        assert_eq!(error.code, bad_birth.code, "an imported genesis below its cut");
        assert_eq!(error.message, bad_birth.message);
        let error = log.encode_genesis(Lsn(2), aligned, &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
        assert_eq!(error.code, bad_birth.code, "an imported genesis past its first position");
        assert_eq!(error.message, bad_birth.message);
        for offset in [39, 41] {
            let coordinates = FrameCoordinates::aligned(offset);
            let moved = FrameHeader::Genesis {
                segment: logkeeper_contract::SegmentId(0), birth: Birth::Forked(birth), coordinates, digest: [0; 32],
            };
            assert!(!agrees_with_header(database, 1, WriterEpoch(2), &body, &moved, read, || [0; 32], |_| unreachable!())?);
            assert_eq!(decode_body(&HistoryEntry::default().encode()?, &moved, Lsn(1)).unwrap_err().code, bad_birth.code);
            let error = log.encode_genesis(Lsn(1), coordinates, &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
            assert_eq!(error.code, bad_birth.code);
        }
        let unrelated = ForkedBirth::new(database.into(), ForkOrigin::SucceedsLoss {
            lost: uuid::Uuid::from_u128(3).into(), start: LossStart::At(point),
        }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])))?;
        assert!(unrelated.open_import(1, aligned.place()).is_none());
        // At position one above the cut the birth is valid, and sealing requires a seat.
        let error = log.encode_genesis(Lsn(1), aligned, &mut entry(), &GenesisAppend::Imported).await.unwrap_err();
        assert_eq!(error.code, rtdb_log::errors::LOG_UNAVAILABLE);
        Ok(())
    }

    /// SHARD-v2 R60 RV2 (unrun): the genesis of the successor `D′` of a lost home of shards may lie above its log position, at `F′`
    /// through the aligned offset its birth fixes; a smaller offset than zero is refused, and any other genesis but a fork's or an import's stays at offset 0.
    #[tokio::test]
    async fn a_lost_homes_successor_seals_its_genesis_at_its_aligned_offset() {
        use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let point = ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) }, filter: None };
        let successor = ForkedBirth::new(database.into(), ForkOrigin::SucceedsLoss { lost: uuid::Uuid::from_bytes([2; 16]).into(), start: LossStart::At(point) }, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let mut log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard);
        log.set_fork_birth(successor, None);
        let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
        let forked = || GenesisAppend::Forked { catalog, opening: None };
        // The aligned offset passes the genesis checks and reaches sealing, which this unprotected log refuses for another reason.
        let error = log.encode_genesis(Lsn(1), FrameCoordinates::aligned(50), &mut entry(), &forked()).await.unwrap_err();
        assert_ne!(error.code.name, "rtdb.log/plain-commitment", "F′ = 51 at log position 1");
    }

    #[test]
    fn a_beacon_does_not_carry_a_system_time() {
        use rtdb_frame_evidence::frame_header::{FrameHeader, FrameOpening};
        use rtdb_log::segment_log::commitment::frame_digest;

        let beacon = Record::Beacon;
        let time = sections_facts(&HistoryEntry::default(), Basis::new([1; 16], 1)).unwrap().0;
        let header = FrameHeader::Continuing(rtdb_frame_evidence::frame_header::ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), time, coordinates: Default::default(), digest: [3; 32], commitment: None });
        let opening = FrameOpening { header, record_leaf: [7; 32] };
        let frame = StoredFrame { opening, ciphertext: b"ciphertext" }.encode().unwrap();
        let FrameHeader::Continuing(decoded) = StoredFrame::decode(&frame).unwrap().opening.header else { panic!("continuing frame") };
        assert_eq!(decoded.system_time(), None);
        assert_eq!(encode_continuing(&beacon, &HistoryEntry::default()).unwrap(), Vec::<u8>::new());
        assert_eq!(frame_digest(&frame).unwrap(), [3; 32]);
    }

    #[test]
    fn erases_mask_older_cuts_and_row_writes_and_floor_raises_do_not() {
        use rtdb_value::{id::{EntityId, TableRef}, time::Interval};
        let table = TableRef::new("public", "notes");
        let id = EntityId::Integer(1);

        assert!(Effect::is_erase(&Effect::Erase { table: table.clone(), id: id.clone() }));
        assert!(!Effect::is_erase(&Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: rtdb_value::id::Iid([7; 16]), valid: Interval::ALL, units: Default::default() }),
            "a placed delete is a row write, as a delete is");
        assert!(!Effect::is_erase(&Effect::Delete { table, id, valid: Interval::ALL, units: Default::default() }));

        for entry in [
            section_entry(&rtdb_fold_persisted::sections::FlushCut::Own { through_tx: Version(1), seal: [0; BATCH_SEAL_BYTES] }),
            section_entry(&rtdb_fold_persisted::sections::Removed { table_oid: 1, names: Vec::new() }),
            section_entry(&root_publish()),
        ] {
            assert!(!sections_masking(&entry.sections).unwrap(), "{:?}", entry.sections);
        }
        let window_entry = section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 5 });
        assert!(!sections_masking(&window_entry.sections).unwrap());
        assert!(commits_beyond_erasure(&window_entry.record, &window_entry.sections, &AlignedRecordFacts).unwrap());
        let punctured_entry = section_entry(&rtdb_fold_persisted::sections::Punctured {
            issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: Version(3),
        });
        assert!(sections_masking(&punctured_entry.sections).unwrap(), "a puncture is masking");
        let lineage_mask = Entry {
            epoch: WriterEpoch(1),
            record: Record::Beacon,
            witnessed: Vec::new(),
            fork: None,
            sections: HistoryEntry::new(vec![
                rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::history::lineage_mask::LineageMask {
                    erases: vec![(rtdb_value::coord::DatabaseId([1; 16]), Version(4))],
                    rows: Vec::new(),
                    subjects: Default::default(),
                }).unwrap(),
                rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot {
                    entries: vec![rtdb_fold_persisted::sections::PersistedCensus {
                        shard: HOME_OWNER, digest: [1; 32],
                    }],
                }).unwrap(),
            ]).unwrap(),
            coordinates: FrameCoordinates::default(),
        };
        assert!(sections_masking(&lineage_mask.sections).unwrap(), "a lineage mask is masking");
        assert!(!commits_beyond_erasure(&lineage_mask.record, &lineage_mask.sections, &AlignedRecordFacts).unwrap(),
            "a lineage mask is admitted on a suspended child as an erase effect");
    }

    #[test]
    fn a_lapse_and_an_expiry_of_releases_commit_nothing_beyond_erasure_and_every_other_turn_or_staging_edit_does() {
        use rtdb_fold_persisted::history::StagingRoot;
        let beyond = |entry: &Entry<Record>| commits_beyond_erasure(&entry.record, &entry.sections, &AlignedRecordFacts).unwrap();
        let turn = |event| entry_of(Record::Reservation(ReservationRecord { sequence: 1, event }));
        let older = |entry: &Entry<Record>| commits_beyond_erasure_to_an_older_server(&entry.record, &entry.sections).unwrap();
        assert!(!beyond(&turn(ReservationEvent::Lapsed)));
        assert!(older(&turn(ReservationEvent::Lapsed)), "an older server seals the lapse as more than erasure");
        assert!(!older(&entry_of(Record::Beacon)));
        assert!(beyond(&turn(ReservationEvent::Ended)));
        assert!(beyond(&turn(ReservationEvent::Reserved { principal: [1; 32], lapse: 5, footprint: vec![1] })));
        assert!(beyond(&turn(ReservationEvent::Redeemed {
            principal: [1; 32], lapse: 5, footprint: vec![1], predecessor: 1, attempt: [2; 32], lease_micros: 5,
        })));

        let page = |sequence| rtdb_cow_tree::cow_page::RootRef::try_from(rtdb_cow_tree::cow_page::RootParts {
            address: rtdb_value::object::PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x00000000000040008000000000000002), sequence },
            digest: rtdb_cow_tree::cow_page::PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
        }).unwrap();
        let root = |directory: Option<u64>, charged, ledger: Option<u64>| {
            StagingRoot::new(directory.map(page), charged, ledger.map(page), None).unwrap()
        };
        let edit = |from, to| StagingRootEdit::new(from, to);
        let held = || root(Some(3), 2048, Some(4));
        assert!(!beyond(&section_entry(&edit(held(), root(Some(3), 2048, Some(5))))), "some releases expired");
        assert!(!beyond(&section_entry(&edit(held(), root(Some(3), 2048, None)))), "every release expired");
        assert!(older(&section_entry(&edit(held(), root(Some(3), 2048, None)))), "an older server takes that for a commit too");
        for (other, why) in [
            (edit(held(), root(Some(6), 2048, Some(5))), "a staged part changed"),
            (edit(held(), root(Some(3), 1024, Some(5))), "its charge changed"),
            (edit(held(), root(None, 0, Some(5))), "an abandon ends a part and records its release"),
            (edit(root(Some(3), 2048, None), held()), "a first release"),
            (edit(held(), held()), "no release left"),
            (edit(held(), root(Some(3), 2048, Some(5))).at_stage_decision(Timestamp(1), None).unwrap(), "a decision took a time"),
        ] {
            assert!(beyond(&section_entry(&other)), "{why}");
        }
    }

    fn entry_of(record: Record) -> Entry<Record> {
        Entry { epoch: WriterEpoch(1), record, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() }
    }

    fn section_entry<T: Schema>(section: &T) -> Entry<Record> {
        Entry {
            epoch: WriterEpoch(1),
            record: Record::Beacon,
            witnessed: Vec::new(),
            fork: None,
            sections: HistoryEntry::new(vec![rtdb_value::schema::Framed::encode(section).unwrap()]).unwrap(),
            coordinates: FrameCoordinates::default(),
        }
    }

    /// An unplaced database's continuing header binds its segment and digest
    /// without placement flags or a control trailer.
    #[test]
    fn an_unplaced_database_seals_the_single_log_header() {
        use rtdb_frame_evidence::frame_header::ContinuingHeader;
        let header = FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            time: ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(5)), coordinates: FrameCoordinates::default(),
            digest: [3; 32], commitment: None,
        });
        let mut expected = vec![10_u8, 1];
        expected.extend(0_u128.to_be_bytes());
        expected.extend([3; 32]);
        expected.push(1);
        expected.extend(5_i64.to_be_bytes());
        assert_eq!(header.encode().unwrap(), expected);
        assert_eq!(FrameHeader::decode(&expected).unwrap(), header);
    }

    #[test]
    fn a_tail_of_flushes_and_a_history_window_narrowing_masks_nothing_and_a_restore_does() {
        let committed = 10;
        let last_masking = |tail: &[Entry<Record>]| (committed + 1..).zip(tail)
            .filter(|(_, entry)| sections_masking(&entry.sections).unwrap() || masking(&entry.record, &AlignedRecordFacts).unwrap())
            .map(|(at, _)| at)
            .last()
            .unwrap_or(committed - 1);
        let floor_raises = [
            section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
            section_entry(&rtdb_fold_persisted::sections::FlushCut::Own { through_tx: Version(11), seal: [0; BATCH_SEAL_BYTES] }),
            section_entry(&root_publish()),
        ];
        assert_eq!(last_masking(&floor_raises), committed - 1);

        let tail = [
            section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
            section_entry(&rtdb_history::lineage::Restored {
                cap: 4, marker_commit_micros: 40, position: rtdb_value::coord::Version(3), at: rtdb_value::coord::Lsn(10), root: [1; 32], kept: None, scope_change: None,
                previous_marker: None,
            }),
        ];
        assert_eq!(last_masking(&tail), committed + 2);
    }

    #[test]
    fn the_restored_header_binds_physical_position_cap_and_version() {
        let entry = section_entry(&rtdb_history::lineage::Restored {
            cap: 4, marker_commit_micros: 40, position: Version(30), at: rtdb_value::coord::Lsn(46), root: [1; 32], kept: None, scope_change: None,
            previous_marker: None,
        });
        let fields = restored_control_fields(Lsn(47), FrameCoordinates::aligned(3), &entry.sections).unwrap().unwrap();
        assert_eq!((fields.marker_position, fields.cap_position, fields.marker_version), (Lsn(47), Version(30), Version(50)));
    }

    #[test]
    fn a_flush_control_opens_only_under_the_untimed_header_its_sections_determine() {
        use rtdb_fold_persisted::sections::{FlushCut, RootCovered};
        use rtdb_frame_evidence::frame_header::ContinuingHeader;
        use rtdb_log::segment_log::commitment::OpeningPurpose;

        let database = uuid::Uuid::from_u128(7);
        for entry in [
            section_entry(&FlushCut::Own { through_tx: Version(1), seal: [0; BATCH_SEAL_BYTES] }),
            section_entry(&FlushCut::Boundary { end: rtdb_value::coord::Lsn(9), through_tx: None }),
            section_entry(&root_publish()),
            section_entry(&RootCovered { publication: 3, through: 1, root: [1; 32] }),
        ] {
            let body = OpenedBody::Sections(entry.sections);
            let agrees = |time, purpose| {
                let header = FrameHeader::Continuing(ContinuingHeader {
                    segment: logkeeper_contract::SegmentId(1), idle_rounds: Vec::new(), time,
                    coordinates: FrameCoordinates::aligned(0), digest: [3; 32], commitment: None,
                });
                agrees_with_header(database, 10, WriterEpoch(2), &body, &header, purpose, || unreachable!(), |_| unreachable!()).unwrap()
            };
            for purpose in [OpeningPurpose::Read, OpeningPurpose::OrderedReplay] {
                assert!(agrees(ContinuingTime::Untimed, purpose));
                assert!(!agrees(ContinuingTime::Committed(Timestamp(5)), purpose));
            }
        }
    }

    fn root_publish() -> rtdb_fold_persisted::sections::RootPublish {
        rtdb_fold_persisted::sections::RootPublish(rtdb_catalog::publish::RootPublish {
            frontier: rtdb_value::coord::Version(1), through: rtdb_value::coord::Lsn(1), root: [1; 32], chain: [2; 32], fold: [3; 32],
            t_through: rtdb_value::timestamp::Timestamp(4),
            reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
            writer_history_floor: 0,
        })
    }
}

/// The transaction a frame carries: its own, or the one its record holds as a payload.
pub fn frame_transaction(
    projection: &RecordProjection, sections: &rtdb_history::Entry,
) -> Result<Option<crate::transact::ResolvedTransact>> {
    if let Some(EntryBatch::Application(tx)) = EntryBatch::read(sections)? {
        return Ok(Some(tx));
    }
    let Some(carried) = projection.local_transaction()? else { return Ok(None); };
    let TransactionRecord::Tx(tx) = TransactionRecord::from_carried(carried)?;
    Ok(Some(tx))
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
    ) -> Result<(rtdb_ipc::fragment::FragmentBytes, Vec<rtdb_format::batch_ipc::SchemaId>)> {
        let mut out = rtdb_ipc::fragment::FragmentBytes::new(memory);
        let ids = rtdb_format::batch_ipc::encode_batch_compact(batch, &self.registry, memory, &mut out)?;
        Ok((out, ids))
    }

    /// Fast-path encoder for a known `(table_id, schema_version)`: uses the pre-registered schema directly
    /// when present, otherwise registers the schema and encodes compactly.
    pub fn encode_table_batch(
        &self,
        table_id: u64,
        schema_version: u64,
        batch: &rtdb_columnar::ColumnBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<rtdb_ipc::fragment::FragmentBytes> {
        let mut out = rtdb_ipc::fragment::FragmentBytes::new(memory);
        if let Some(registered) = self.registry.resolve_table_schema(table_id, schema_version) {
            rtdb_format::batch_ipc::encode_batch_with_registered_schema(batch, &registered, memory, &mut out)?;
            return Ok(out);
        }
        let ids = rtdb_format::batch_ipc::encode_batch_compact(batch, &self.registry, memory, &mut out)?;
        if let [id] = ids.as_slice()
            && let Some(registered) = self.registry.get(*id)
        {
            self.registry.register_table_schema(table_id, schema_version, registered.wire_schema())?;
        }
        Ok(out)
    }

    /// Encodes `batch` into a self-contained stream that emits inline schema definitions once per `SchemaId`
    /// in `emitted` and compact 24-byte reference frames thereafter.
    pub fn encode_batch_stream(
        &self,
        batch: &rtdb_columnar::ColumnBatch,
        emitted: &mut std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<(rtdb_ipc::fragment::FragmentBytes, Vec<rtdb_format::batch_ipc::SchemaId>)> {
        let mut out = rtdb_ipc::fragment::FragmentBytes::new(memory);
        let ids = rtdb_format::batch_ipc::encode_batch_compact_stream(batch, emitted, &self.registry, memory, &mut out)?;
        Ok((out, ids))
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
    ) -> Result<rtdb_ipc::fragment::FragmentBytes> {
        let mut out = rtdb_ipc::fragment::FragmentBytes::new(memory);
        let registered = self.registry.resolve_table_schema(table_id, schema_version);
        let already_emitted = registered.as_ref().is_some_and(|reg| {
            self.emitted.read().is_ok_and(|seen| seen.contains(&reg.id()))
        });
        match (log_entry_step::wal_compact_route(registered.is_some(), already_emitted), registered) {
            (WalCompactRoute::RegisteredRef, Some(reg)) => {
                rtdb_format::batch_ipc::encode_batch_with_registered_schema(batch, &reg, memory, &mut out)?;
            }
            (WalCompactRoute::RegisteredDefStream, Some(reg)) => {
                let mut emitted = self.emitted_write_guard()?;
                rtdb_format::batch_ipc::encode_batch_with_registered_schema_stream(batch, &reg, &mut emitted, memory, &mut out)?;
            }
            _ => {
                let ids = {
                    let mut emitted = self.emitted_write_guard()?;
                    rtdb_format::batch_ipc::encode_batch_compact_stream(batch, &mut emitted, &self.registry, memory, &mut out)?
                };
                self.register_single_schema_id(table_id, schema_version, &ids)?;
            }
        }
        Ok(out)
    }

    /// Default self-contained compact WAL encoder for an Arrow `RecordBatch` under `(table_id, schema_version)`.
    pub fn encode_record_batch_default(
        &self,
        table_id: u64,
        schema_version: u64,
        record: &arrow_array::RecordBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<rtdb_ipc::fragment::FragmentBytes> {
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
    ) -> Result<rtdb_ipc::fragment::FragmentBytes> {
        let batch = column_batch_from_record(record, memory)?;
        self.encode_table_batch(table_id, schema_version, &batch, memory)
    }

    /// Encodes an Arrow `RecordBatch` into a self-contained compact stream (`DEF` on first sight, `REF` thereafter).
    pub fn encode_record_batch_stream(
        &self,
        record: &arrow_array::RecordBatch,
        emitted: &mut std::collections::BTreeSet<rtdb_format::batch_ipc::SchemaId>,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<(rtdb_ipc::fragment::FragmentBytes, Vec<rtdb_format::batch_ipc::SchemaId>)> {
        let batch = column_batch_from_record(record, memory)?;
        self.encode_batch_stream(&batch, emitted, memory)
    }

    /// Encodes an Arrow `RecordBatch` with legacy self-describing Arrow IPC framing.
    pub fn encode_record_batch_legacy(
        record: &arrow_array::RecordBatch,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<rtdb_ipc::fragment::FragmentBytes> {
        let batch = column_batch_from_record(record, memory)?;
        let mut out = rtdb_ipc::fragment::FragmentBytes::new(memory);
        rtdb_format::encode_batch(&batch, memory, &mut out)?;
        Ok(out)
    }

    /// Decodes compact Schema-ID and legacy Arrow IPC frames back into Arrow `RecordBatch`es with restored field names.
    pub fn decode_record_batches(
        &self,
        bytes: bytes::Bytes,
        memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        let batches = self.decode_batches(arrow_buffer::Buffer::from(bytes), memory)?;
        let mut records = Vec::with_capacity(batches.len());
        for batch in batches {
            let mut fields = Vec::with_capacity(batch.columns.len());
            let mut arrays = Vec::with_capacity(batch.columns.len());
            for column in &batch.columns {
                match column {
                    rtdb_columnar::Column::Arrow { array, field, .. } => {
                        fields.push(std::sync::Arc::clone(field));
                        arrays.push(std::sync::Arc::clone(array));
                    }
                    rtdb_columnar::Column::Selected(selected) => {
                        if let Some(((source, field, _), rows)) = selected.fragment_source(0..batch.len) {
                            fields.push(field);
                            arrays.push(source.slice(rows.start, rows.len()));
                        } else {
                            let ((array, field, _), _grant) = selected.fragment_vector(0..batch.len, memory)?;
                            fields.push(field);
                            arrays.push(array);
                        }
                    }
                }
            }
            let schema = std::sync::Arc::new(arrow_schema::Schema::new(fields));
            let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.len));
            let record = arrow_array::RecordBatch::try_new_with_options(schema, arrays, &options)
                .map_err(|error| Anomaly::from_code(rtdb_format::errors::FRAGMENT_DECODE, error.to_string()))?;
            records.push(record);
        }
        Ok(records)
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
mod wal_batch_codec_tests {
    use std::{collections::BTreeSet, sync::Arc};

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::{Column, ColumnBatch};
    use rtdb_value::{decimal_text::DecimalValue, logical::TimeUnit, value::Value};

    use super::WalBatchCodec;

    fn sample_wal_row(memory: &Arc<MemoryBudget>, id: i64, label: &str) -> ColumnBatch {
        let cols: Vec<(&str, Value)> = vec![
            ("_id", Value::I64(id)),
            ("tenant", Value::Utf8("org-42".into())),
            ("label", Value::Utf8(label.into())),
            ("amount", Value::Decimal(DecimalValue::new(99_500i128.to_be_bytes().to_vec(), 38, 2, 128).unwrap())),
            ("active", Value::Bool(true)),
            ("ts", Value::instant(1_700_000_000_000_000, TimeUnit::Microsecond, "UTC")),
        ];
        let mut columns = Vec::with_capacity(cols.len());
        for (name, val) in cols {
            let logical = val.logical_type().maybe();
            let field = Arc::new(rtdb_columnar::to_field(name, &logical).unwrap());
            let array = rtdb_columnar::copy_array(&logical, &[val]).unwrap();
            columns.push(Column::Arrow { array, field, logical: Some(logical) });
        }
        ColumnBatch::settled(columns, 1, memory.reserve(1024).unwrap()).unwrap()
    }

    #[test]
    fn wal_batch_codec_round_trips_compact_stream_and_legacy_batches_and_fails_closed_when_unregistered() {
        let memory = MemoryBudget::new(8 << 20);
        let writer_codec = WalBatchCodec::new();
        let row1 = sample_wal_row(&memory, 1, "first");
        let row2 = sample_wal_row(&memory, 2, "second");

        let mut legacy = rtdb_ipc::fragment::FragmentBytes::new(&memory);
        rtdb_format::encode_batch(&row1, &memory, &mut legacy).unwrap();
        let legacy_len = legacy.as_slice().len();

        let compact1 = writer_codec.encode_table_batch(7, 1, &row1, &memory).unwrap();
        let compact2 = writer_codec.encode_table_batch(7, 1, &row2, &memory).unwrap();
        assert!(compact1.as_slice().len() * 3 < legacy_len);
        assert!(legacy_len - compact1.as_slice().len() > 1_000);

        // Cold reader without the schema fails closed on compact REF frame.
        let cold_codec = WalBatchCodec::new();
        let err = cold_codec.decode_batches(compact1.as_slice().to_vec().into(), &memory).err().unwrap();
        assert_eq!(err.code.name, "rtdb.query/fragment-decode");

        // Same cold reader decodes legacy self-describing Arrow IPC frames cleanly.
        let legacy_decoded = cold_codec.decode_batches(legacy.into_ipc_buffer(), &memory).unwrap();
        assert_eq!(legacy_decoded[0].columns[0].value(0).unwrap(), Value::I64(1));

        // Reader sharing the schema catalog decodes compact REF frames identically.
        let d1 = writer_codec.decode_batches(compact1.into_ipc_buffer(), &memory).unwrap();
        let d2 = writer_codec.decode_batches(compact2.into_ipc_buffer(), &memory).unwrap();
        assert_eq!(d1[0].columns[0].value(0).unwrap(), Value::I64(1));
        assert_eq!(d1[0].columns[2].value(0).unwrap(), Value::Utf8("first".into()));
        assert_eq!(d2[0].columns[0].value(0).unwrap(), Value::I64(2));
        assert_eq!(d2[0].columns[2].value(0).unwrap(), Value::Utf8("second".into()));

        // Self-contained DEF+REF stream replays on a brand-new cold codec with zero pre-shared state.
        let mut emitted = BTreeSet::new();
        let (def_frame, _) = writer_codec.encode_batch_stream(&row1, &mut emitted, &memory).unwrap();
        let (ref_frame, _) = writer_codec.encode_batch_stream(&row2, &mut emitted, &memory).unwrap();
        let combined = [def_frame.as_slice(), ref_frame.as_slice()].concat();
        drop((def_frame, ref_frame));
        let replayed = cold_codec.decode_batches(combined.into(), &memory).unwrap();
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed[0].columns[0].value(0).unwrap(), Value::I64(1));
        assert_eq!(replayed[1].columns[0].value(0).unwrap(), Value::I64(2));
        drop((legacy_decoded, d1, d2, replayed, row1, row2));
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn wal_batch_codec_default_emits_def_once_per_segment_then_ref_and_replays_frame_by_frame() {
        let memory = MemoryBudget::new(8 << 20);
        let writer = WalBatchCodec::new();
        let row1 = sample_wal_row(&memory, 101, "one");
        let row2 = sample_wal_row(&memory, 102, "two");
        let row3 = sample_wal_row(&memory, 103, "three");

        let mut legacy = rtdb_ipc::fragment::FragmentBytes::new(&memory);
        rtdb_format::encode_batch(&row2, &memory, &mut legacy).unwrap();

        let f1 = writer.encode_table_batch_default(9, 1, &row1, &memory).unwrap();
        let f2 = writer.encode_table_batch_default(9, 1, &row2, &memory).unwrap();
        assert!(rtdb_format::batch_ipc::is_compact_def_frame(f1.as_slice()));
        assert!(rtdb_format::batch_ipc::is_compact_ref_frame(f2.as_slice()));
        assert!(legacy.as_slice().len() - f2.as_slice().len() > 1_000);

        // Cold follower/recovery decodes each WAL frame separately without pre-shared schemas.
        let cold = WalBatchCodec::new();
        let d1 = cold.decode_batches(f1.into_ipc_buffer(), &memory).unwrap();
        let d2 = cold.decode_batches(f2.into_ipc_buffer(), &memory).unwrap();
        assert_eq!(d1[0].columns[0].value(0).unwrap(), Value::I64(101));
        assert_eq!(d2[0].columns[0].value(0).unwrap(), Value::I64(102));

        // Segment reopen resets emitted tracking so the new segment starts self-contained with DEF.
        writer.reset_segment();
        let f3 = writer.encode_table_batch_default(9, 1, &row3, &memory).unwrap();
        assert!(rtdb_format::batch_ipc::is_compact_def_frame(f3.as_slice()));
        let fresh_segment_reader = WalBatchCodec::new();
        let d3 = fresh_segment_reader.decode_batches(f3.into_ipc_buffer(), &memory).unwrap();
        assert_eq!(d3[0].columns[0].value(0).unwrap(), Value::I64(103));

        drop((legacy, d1, d2, d3, row1, row2, row3));
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[cfg(test)]
mod idle_witness_tests {
    use logkeeper_contract::{
        ClockBounds, ED25519, IdentitySignature, IdentitySigner, KeeperId, Lsn, NodeId,
        PositionState, SegmentId, SignKind, SignedPosition, Signer, Stamps,
    };
    use rtdb_fold_persisted::sections::HistoryPinReleased;
    use rtdb_format::log_record::reservation::{ReservationEvent, ReservationRecord};
    use {rtdb_history::Entry as HistoryEntry, rtdb_frame_evidence::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, HeaderCommitment, IdleRound}};
    use rtdb_log::segment_log::{
        SegmentLog, commitment::OpeningPurpose, unframe_frame_payload,
    };
    use rtdb_value::{coord::WriterEpoch, timestamp::Timestamp};
    use uuid::Uuid;

    use super::{
        OpenedBody, Record, agrees_with_header, check_idle_witness, encode_continuing, payload_body,
    };

    struct TestSigner {
        id: KeeperId,
        signer: Signer,
    }

    impl IdentitySigner for TestSigner {
        fn node(&self) -> NodeId {
            NodeId(self.id.0)
        }

        fn sign(&self, kind: SignKind, bytes: &[u8]) -> std::io::Result<IdentitySignature> {
            IdentitySignature::new(
                vec![self.signer.public_key().to_vec()],
                ED25519,
                self.signer.sign(kind, bytes).to_vec(),
            )
        }
    }

    fn idle_header(
        segment: SegmentId,
        at: Lsn,
        lo: Timestamp,
        bounds: ClockBounds,
        commitment: Option<HeaderCommitment>,
    ) -> FrameHeader {
        let nonce = [0x7a; 32];
        let floor = match &commitment {
            Some(HeaderCommitment::IdleTail(evidence)) => evidence.floor,
            _ => ClockBounds::EXACT,
        };
        let effective = bounds.union(floor).unwrap();
        let raw_at = lo.0 + i64::try_from(effective.max_ahead_us).unwrap();
        let stamps = [1u8, 2, 3]
            .into_iter()
            .map(|k| {
                let signer = TestSigner {
                    id: KeeperId(u128::from(k)),
                    signer: Signer::from_seed(&[k; 32]),
                };
                SignedPosition::sign(
                    &signer,
                    logkeeper_contract::StoreIncarnation::volatile_for(&signer),
                    segment,
                    PositionState::Open,
                    Lsn(at.0.saturating_sub(1)),
                    [0xaa; 32],
                    raw_at,
                    bounds,
                    nonce,
                )
                .expect("valid test SignedPosition")
            })
            .collect();
        FrameHeader::Continuing(ContinuingHeader {
            segment,
            idle_rounds: vec![IdleRound {
                through: at,
                stamps: Stamps { segment, nonce: Some(nonce), stamps },
            }],
            time: ContinuingTime::Idle(lo),
            coordinates: FrameCoordinates::aligned(0),
            digest: [0x11; 32],
            commitment,
        })
    }

    /// Independent consumer regression for idle Beacon decode, `unframe_frame_payload`,
    /// `payload_body`, `check_idle_witness`, and `agrees_with_header` across differing
    /// widened lower bounds and paired negative controls.
    #[test]
    fn idle_beacon_payload_body_and_check_idle_witness_enforce_exact_widened_lower_bound() {
        let database = Uuid::from_u128(55);
        let log = SegmentLog::aligned(database, logkeeper_contract::Replication::Standard);
        let segment = SegmentId(9);
        let at = Lsn(4);
        let epoch = WriterEpoch(2);
        let empty_sections = HistoryEntry::default();
        let beacon_bytes = encode_continuing(&Record::Beacon, &empty_sections).unwrap();
        let plain = log.prepare_plain(at, epoch, &beacon_bytes, false, false).unwrap();
        let wide = ClockBounds { max_behind_us: 10_000_000, max_ahead_us: 10_000_000, max_rate_ppm: 500 };
        let floor_3s = ClockBounds { max_behind_us: 3_000_000, max_ahead_us: 3_000_000, max_rate_ppm: 500 };

        // Positive: differing widened bounds (10 s signed -> 10_000_000, 1.5 s signed -> 18_500_000,
        // and durable 3 s floor over 1.5 s signed -> 17_000_000) round-trip through
        // unframe_frame_payload -> payload_body -> agrees_with_header with zero double margin
        // and preserve exact `widened_under()` provenance (F15-P8-9).
        for (lo, signed_bounds, commitment, expected_widened_under) in [
            (Timestamp(10_000_000), wide, None, wide),
            (Timestamp(18_500_000), ClockBounds::DEFAULT, None, ClockBounds::DEFAULT),
            (Timestamp(17_000_000), ClockBounds::DEFAULT, HeaderCommitment::idle(floor_3s, Default::default()), floor_3s),
        ] {
            let header = idle_header(segment, at, lo, signed_bounds, commitment);
            let framed = unframe_frame_payload(plain.bytes(), &header).unwrap();
            assert_eq!(framed.epoch, epoch);
            assert_eq!(framed.witnessed.len(), 1);
            assert_eq!(framed.witnessed[0].through, at);
            assert_eq!(framed.witnessed[0].safe_lower().as_micros(), lo.0);
            assert_eq!(framed.witnessed[0].durable_fact().widened_under(), expected_widened_under);

            let (opened_epoch, body) = payload_body(plain.bytes(), &header, at).unwrap();
            assert_eq!(opened_epoch, epoch);
            assert!(matches!(&body, OpenedBody::Sections(sections) if sections.is_empty()));
            assert!(agrees_with_header(
                database,
                at.0,
                epoch,
                &body,
                &header,
                OpeningPurpose::Read,
                || [0; 32],
                |_| Ok([0; 32]),
            ).unwrap());
        }

        // Negative 1: wrong fresh round position (`through != at`) rejected by payload_body / check_idle_witness.
        let wrong_pos_header = idle_header(segment, Lsn(at.0 - 1), Timestamp(18_500_000), ClockBounds::DEFAULT, None);
        let err = payload_body(plain.bytes(), &wrong_pos_header, at).unwrap_err();
        assert_eq!(err.code, rtdb_log::errors::LOG_CORRUPTED);

        // Negative 2: perturbed header idle_witness (+1 us / -1 us) rejected by check_idle_witness.
        let valid_header = idle_header(segment, at, Timestamp(18_500_000), ClockBounds::DEFAULT, None);
        let framed = unframe_frame_payload(plain.bytes(), &valid_header).unwrap();
        for perturbed in [Timestamp(18_500_001), Timestamp(18_499_999)] {
            let perturbed_header = idle_header(segment, at, perturbed, ClockBounds::DEFAULT, None);
            let err = check_idle_witness(&perturbed_header, at, &framed.witnessed, &Record::Beacon, &empty_sections)
                .unwrap_err();
            assert_eq!(err.code, rtdb_log::errors::LOG_CORRUPTED);
        }

        // Negative 3: non-empty sections on an idle Beacon rejected by both payload_body and agrees_with_header.
        let non_empty_sections = HistoryEntry::single(&HistoryPinReleased { name: "p".into() }).unwrap();
        let non_empty_bytes = encode_continuing(&Record::Beacon, &non_empty_sections).unwrap();
        let non_empty_plain = log.prepare_plain(at, epoch, &non_empty_bytes, false, false).unwrap();
        let err = payload_body(non_empty_plain.bytes(), &valid_header, at).unwrap_err();
        assert_eq!(err.code, rtdb_log::errors::LOG_CORRUPTED);
        assert!(!agrees_with_header(
            database,
            at.0,
            epoch,
            &OpenedBody::Sections(non_empty_sections.clone()),
            &valid_header,
            OpeningPurpose::Read,
            || [0; 32],
            |_| Ok([0; 32]),
        ).unwrap());

        // Negative 4: non-Beacon record (Reservation) on an idle Beacon rejected by payload_body,
        // check_idle_witness, and agrees_with_header.
        let reservation = Record::Reservation(ReservationRecord {
            sequence: 7,
            event: ReservationEvent::Ended,
        });
        let reservation_bytes = encode_continuing(&reservation, &empty_sections).unwrap();
        let reservation_plain = log.prepare_plain(at, epoch, &reservation_bytes, false, false).unwrap();
        let err = payload_body(reservation_plain.bytes(), &valid_header, at).unwrap_err();
        assert_eq!(err.code, rtdb_log::errors::LOG_CORRUPTED);
        assert_eq!(
            check_idle_witness(&valid_header, at, &framed.witnessed, &reservation, &empty_sections)
                .unwrap_err()
                .code,
            rtdb_log::errors::LOG_CORRUPTED,
        );

        // Negative 5: non-idle HeaderCommitment::Restore on an idle Beacon refused by agrees_with_header.
        let restore_header = idle_header(
            segment,
            at,
            Timestamp(18_500_000),
            ClockBounds::DEFAULT,
            Some(HeaderCommitment::Restore([0x33; 32])),
        );
        assert!(!agrees_with_header(
            database,
            at.0,
            epoch,
            &OpenedBody::Sections(empty_sections),
            &restore_header,
            OpeningPurpose::Read,
            || [0; 32],
            |_| Ok([0; 32]),
        ).unwrap());

        // Negative 6: idle Beacon carrying non-empty RTE\x05 payload witnesses rejected by unframe_frame_payload.
        let mut with_payload_witness = b"RTE\x05\x00".to_vec();
        with_payload_witness.extend_from_slice(&epoch.0.to_be_bytes());
        with_payload_witness.extend_from_slice(&1u32.to_be_bytes());
        with_payload_witness.extend_from_slice(&3u64.to_be_bytes());
        with_payload_witness.extend_from_slice(&18_500_000i64.to_be_bytes());
        with_payload_witness.extend_from_slice(&21_500_000i64.to_be_bytes());
        with_payload_witness.extend_from_slice(&beacon_bytes);
        let err = unframe_frame_payload(&with_payload_witness, &valid_header).unwrap_err();
        assert_eq!(err.code, rtdb_log::errors::LOG_ENTRY);
    }
}
