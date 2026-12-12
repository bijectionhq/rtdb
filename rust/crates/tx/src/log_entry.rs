//! The transaction's records as its log carries them: each [`Record`] encoded into a log entry, and classified masking or not.
//! The log band frames the bytes (`SegmentLog::frame`); what a record means is the writer's.

use rtdb_format::log_record::{Record, XactCutoverScan, shard::{Share, ShareRef, ShardRecord, XactOutcome}};
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLog, Entry, PreparedFrame, commitment::StoredFrame, opened_charge, unframe}};
use logkeeper_contract::Lsn;
use rtdb_history::frame_header::{ContinuingHeader, ContinuingTime, FrameCoordinates, FrameHeader, FrameStream, HeaderInput, TenancyCommitment};
use rtdb_history::merkle::TreeRoot;
use rtdb_value::schema::Schema;
use rtdb_history::{Entry as HistoryEntry, lineage::{Birth, ForkCatalog, ForkFilterOpening, ForkGenesis}};
use crate::transact::{Effect, TransactionRecord};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use sha2::{Digest, Sha256};

use rtdb_unit_store::crypt::lineage::hold_fence::{FrameClass, GatedFrame, HoldWrites};

pub struct HoldFrame<'a>(pub FrameStream, pub &'a Record, pub &'a HistoryEntry);

impl FrameClass for HoldFrame<'_> {
    fn gated(&self) -> Result<Option<GatedFrame>> {
        let Self(stream, record, sections) = self;
        if *stream == FrameStream::Control {
            return Ok(None);
        }
        if sections.section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some() {
            return Ok(Some(GatedFrame::Restore));
        }
        if let Record::Shard(ShardRecord::Xact { outcome: XactOutcome::Commit, writes, .. }) = record {
            let mut written = HoldWrites::default();
            for share in writes.iter().filter(|share| !share.payload.is_empty()) {
                let TransactionRecord::Tx(tx) = share_transaction(share.as_ref())?;
                let share = hold_writes(tx.effects());
                written.units.extend(share.units);
                written.masked.extend(share.masked);
                written.touches_all |= share.touches_all;
            }
            return Ok(Some(GatedFrame::Commit(written)));
        }
        let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(sections)? else { return Ok(None) };
        Ok(Some(GatedFrame::Transaction(hold_writes(tx.effects()))))
    }
}

/// The exact known units and the conservative fence match of an erase without a family binding.
pub fn hold_writes(effects: &[Effect]) -> HoldWrites {
    let mut written = HoldWrites::default();
    written.units.extend(written_units(effects));
    let family_erase = effects.iter().any(|effect| matches!(effect, Effect::FamilyErase { .. }));
    if family_erase {
        for effect in effects {
            if let Effect::FamilyErase { units, .. } = effect {
                written.masked.extend(units);
            }
        }
    } else {
        written.touches_all = effects.iter().any(|effect| matches!(effect, Effect::EraseVersions { .. }));
    }
    written
}

/// The units put into rows and registered at a place or an anchor.
pub fn written_units(effects: &[Effect]) -> impl Iterator<Item = [u8; 32]> + '_ {
    use rtdb_fold_persisted::history::AnchorChange;
    use rtdb_value::unit_digest::UnitDigest;

    effects.iter().flat_map(|effect| match effect {
        Effect::Put { cells, .. } => crate::erased_units::row_units(cells.get(rtdb_typed::model::UNITS)).into_iter()
            .map(|unit| UnitDigest::of(&unit).0).collect::<Vec<_>>(),
        Effect::Marker { unit, .. } => vec![*unit],
        Effect::Anchor { unit, change: AnchorChange::Register { .. } } => vec![unit.digest().0],
        _ => Vec::new(),
    })
}

/// The sections a writer will append in its singleton genesis.
pub enum GenesisAppend {
    Created,
    EmptyLoss,
    Forked { catalog: ForkCatalog, opening: Option<ForkFilterOpening> },
}

/// The verified plaintext layout selected by the signed frame header.
#[derive(Debug)]
pub enum OpenedBody {
    Created(HistoryEntry),
    EmptyLoss(rtdb_history::lineage::ForkedBirth, HistoryEntry),
    Forked {
        genesis: ForkGenesis,
        opening: Option<ForkFilterOpening>,
        sections: HistoryEntry,
    },
    Sections(HistoryEntry),
    Shard(ShardRecord),
}

/// A database log read and written in the writer's records.
#[async_trait::async_trait]
pub trait RecordLog {
    /// The entry takes the witnesses the log folds into it.
    /// A `RootPublish` carries none: its root was cut from the fold metadata before it, which replay checks it against
    /// after folding the entry's witness, so the next entry carries the witness instead.
    /// `stream` is the writer's map, which places the frame at `lsn` on the version line (SHARD-v1 §11 F2).
    /// An unplaced Home frame supplies the tenancy edition after this entry's effect, even when empty.
    async fn encode(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, tenancy: Option<TenancyCommitment>,
    ) -> Result<PreparedFrame>;

    /// As [`Self::encode`], at the `coordinates` the appender places the frame at: on home's log,
    /// another shard's stream or a version no aligned map names (SHARD-v1 §0, §11 F2).
    async fn encode_placed(
        &self, lsn: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>, tenancy: Option<TenancyCommitment>,
    ) -> Result<PreparedFrame>;

    /// Seals a Held or its terminal with the original grant's time on a placed data stream.
    async fn encode_timed_xact(
        &self, lsn: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>, grant_time: Timestamp,
    ) -> Result<PreparedFrame>;

    /// Seals the first frame and its lineage sections under the signed birth.
    async fn encode_genesis(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, genesis: &GenesisAppend, tenancy_tree: TreeRoot,
    ) -> Result<PreparedFrame>;

    fn decode(&self, at: Lsn, bytes: &[u8]) -> Result<Entry<Record>>;

    fn decode_charged(&self, lsn: Lsn, bytes: &[u8]) -> Result<(Entry<Record>, u64)> {
        Ok((self.decode(lsn, bytes)?, opened_charge(bytes)?))
    }
}

#[async_trait::async_trait]
impl RecordLog for SegmentLog {
    async fn encode(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, tenancy: Option<TenancyCommitment>,
    ) -> Result<PreparedFrame> {
        self.encode_placed(lsn, stream.require_aligned()?, entry, tenancy).await
    }

    async fn encode_placed(
        &self, lsn: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>, tenancy: Option<TenancyCommitment>,
    ) -> Result<PreparedFrame> {
        encode_placed_entry(self, lsn, coordinates, entry, None, tenancy).await
    }

    async fn encode_timed_xact(
        &self, lsn: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>, grant_time: Timestamp,
    ) -> Result<PreparedFrame> {
        encode_placed_entry(self, lsn, coordinates, entry, Some(grant_time), None).await
    }

    async fn encode_genesis(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, genesis: &GenesisAppend, tenancy_tree: TreeRoot,
    ) -> Result<PreparedFrame> {
        let coordinates = stream.require_aligned()?;
        let sections = genesis_qualifiers(&entry.sections, matches!(genesis, GenesisAppend::Forked { .. }))?;
        let (birth, fork, body, filter) = match genesis {
            GenesisAppend::Created => (
                Birth::Created { database: self.database.into(), writer_epoch: entry.epoch }, None, sections, None,
            ),
            GenesisAppend::EmptyLoss => {
                let birth = self.fork_birth().ok_or_else(|| Anomaly::from_code(crate::errors::FORK_HEADER, "The loss successor has no authenticated birth"))?;
                if !matches!(birth.origin(), rtdb_history::lineage::ForkOrigin::SucceedsLoss { start: rtdb_history::lineage::LossStart::Empty, .. }) {
                    return Err(invalid_genesis());
                }
                (Birth::Forked(birth), None, sections, None)
            }
            GenesisAppend::Forked { catalog, opening } => {
                let birth = self.fork_birth().ok_or_else(|| Anomaly::from_code(crate::errors::FORK_HEADER, "The fork has no authenticated parent cut"))?;
                let (fork, body) = ForkGenesis::encode(birth, *catalog, opening.as_ref())?;
                let body = HistoryEntry::new(body.sections().iter().cloned().chain(sections.sections().iter().cloned()).collect())?;
                (Birth::Forked(birth), Some(fork), body, opening.as_ref().map(|opening| &opening.filter))
            }
        };
        let is_empty_loss = birth.forked().is_some_and(|fork| fork.point().is_none());
        // Every genesis, created, forked or empty-loss, is sealed at offset 0: its version is its log position, the birth address a
        // fork's filter is staged at. The exception is a birth forked at an unfiltered point whose birth root places its own line
        // above its log position, through the aligned offset its replay fixes and checks: the successor `D′` of a lost home of
        // shards at `F′`, above every version the lost line used (SHARD-v2 R60 RV2), and a fork child composed from a database of
        // shards above its birth cap, its parent's root of roots' version frontier (R60 P1 §4).
        let placed_at_point = birth.forked().is_some_and(|fork| fork.point().is_some_and(|point| point.filter.is_none()));
        let version = coordinates.version(lsn)?.0;
        let at_birth = version == lsn.0 || (placed_at_point && version > lsn.0);
        if !matches!(entry.record, Record::Beacon) || birth.database().0 != self.database.into_bytes()
            || (birth.created().is_some() && (lsn != Lsn(1) || self.database.is_nil() || entry.epoch.0 == 0))
            || (is_empty_loss && lsn != Lsn(1))
            || (fork.is_some_and(|fork| fork.catalog().through.0.checked_add(1) != Some(lsn.0)))
            || !at_birth
        {
            return Err(invalid_genesis());
        }
        let tenancy = header_tenancy(false, Some(TenancyCommitment { tree: tenancy_tree, incarnation_marker: Version(0) }));
        let header = HeaderInput::Genesis { birth, filter, tenancy };
        let frame = self.frame(lsn, coordinates, entry.epoch, &body.encode()?, true, false, header).await?;
        entry.witnessed = frame.witnessed.clone();
        entry.coordinates = coordinates;
        entry.fork = fork;
        Ok(frame)
    }

    fn decode(&self, at: Lsn, bytes: &[u8]) -> Result<Entry<Record>> {
        let (header, framed) = self.decode_record_frame(bytes)?;
        if !created_header_matches(self.database, at, framed.epoch, &header)? {
            return Err(invalid_genesis());
        }
        let (record, fork, sections) = match decode_body(&framed.record, &header, at)? {
            OpenedBody::Shard(operation) => (Record::Shard(operation), None, HistoryEntry::default()),
            OpenedBody::Sections(sections) => (Record::Beacon, None, sections),
            OpenedBody::Created(sections) | OpenedBody::EmptyLoss(_, sections) => (Record::Beacon, None, sections),
            OpenedBody::Forked { genesis, sections, .. } => (Record::Beacon, Some(genesis), sections),
        };
        check_idle_witness(&header, at, &framed.witnessed, &record, &sections)?;
        Ok(Entry { epoch: framed.epoch, record, witnessed: framed.witnessed, fork, sections, coordinates: header.coordinates() })
    }
}

/// Encodes the singleton idle Beacon on the aligned Home stream.
pub async fn encode_idle_beacon(
    log: &SegmentLog, at: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, tenancy: TenancyCommitment,
    sample: rtdb_log::segment_log::IdleTimeSample,
) -> Result<PreparedFrame> {
    let coordinates = stream.require_aligned()?;
    if !matches!(entry.record, Record::Beacon) || !entry.sections.is_empty() {
        return Err(invalid_idle_witness());
    }
    let payload = encode_continuing(&entry.record, &entry.sections)?;
    let frame = log.frame_idle_beacon(at, coordinates, entry.epoch, &payload, header_tenancy(false, Some(tenancy)), sample).await?;
    entry.witnessed = frame.witnessed.clone();
    entry.coordinates = coordinates;
    Ok(frame)
}

fn check_idle_witness(
    header: &FrameHeader, at: Lsn, witnesses: &[rtdb_log::FoldedWitness], record: &Record, sections: &HistoryEntry,
) -> Result<()> {
    if let Some(lo) = header.idle_witness()
        && (!matches!(record, Record::Beacon) || !sections.is_empty()
            || !witnesses.last().is_some_and(|sample| sample.through == at)
            || witnesses.iter().map(|folded| folded.interval().lo).max() != Some(lo.0)
            || !header.idle_rounds().iter().map(|round| (round.through, &round.stamps))
                .eq(witnesses.iter().map(|folded| (folded.through, &folded.stamps))))
    {
        return Err(invalid_idle_witness());
    }
    Ok(())
}

fn invalid_idle_witness() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "An idle Beacon must open its folded keeper lower bound")
}

async fn encode_placed_entry(
    log: &SegmentLog, lsn: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>, grant_time: Option<Timestamp>,
    tenancy: Option<TenancyCommitment>,
) -> Result<PreparedFrame> {
    let control = coordinates.stream == FrameStream::Control;
    let control_record = matches!(&entry.record, Record::Shard(record) if record.is_control_entry());
    if control != control_record || control && !entry.sections.is_empty() {
        return Err(Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED, "Control carries only placement-control records"));
    }
    coordinates.version(lsn)?;
    let placed = coordinates.stream != FrameStream::Home || tenancy.is_none()
        || matches!(entry.record, Record::Shard(ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. }));
    let tenancy = header_tenancy(placed, tenancy);
    if matches!(&entry.record, Record::Shard(ShardRecord::CutoverChecked { .. }))
        && (coordinates.stream != FrameStream::Home || !entry.sections.is_empty())
    {
        return Err(Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED, "A CutoverChecked belongs to Home data"));
    }
    let timed_xact = placed_xact_time(&entry.record, placed, coordinates, lsn, grant_time)?;
    let payload = encode_continuing(&entry.record, &entry.sections)?;
    let folds_witness = entry.sections.section(<rtdb_fold_persisted::sections::RootPublish as Schema>::NAME).is_none();
    let header = match restored_control_fields(lsn, coordinates, &entry.sections)? {
        Some(fields) => HeaderInput::Restored { fields, placed, tenancy },
        None => HeaderInput::Continuing {
            time: match timed_xact {
                Some(time) => time,
                None => match &entry.record {
                    Record::Shard(operation) => shard_header_time(operation, coordinates.stream),
                    Record::Beacon => sections_time(&entry.sections)?,
                },
            },
            placed,
            control: control_of(&entry.record),
            tenancy,
        },
    };
    let masks = masking(&entry.record)? || sections_masking(&entry.sections)?;
    let frame = log.frame(lsn, coordinates, entry.epoch, &payload, folds_witness, masks, header).await?;
    entry.witnessed = frame.witnessed.clone();
    entry.coordinates = coordinates;
    Ok(frame)
}

fn header_tenancy(placed: bool, tenancy: Option<TenancyCommitment>) -> Option<TenancyCommitment> {
    tenancy.filter(|commitment| !placed && commitment.tree.size != 0)
}

fn placed_xact_time(
    record: &Record, placed: bool, coordinates: FrameCoordinates, at: Lsn, grant_time: Option<Timestamp>,
) -> Result<Option<ContinuingTime>> {
    if let Record::Shard(ShardRecord::CutoverChecked { time }) = record {
        return Ok(Some(ContinuingTime::Committed(*time)));
    }
    let Some(time) = grant_time else {
        return if matches!(record, Record::Shard(ShardRecord::Held { .. })) {
            Err(Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED, "A Held requires its reserved time"))
        } else {
            Ok(None)
        };
    };
    let valid = match record {
        Record::Shard(ShardRecord::Held { v, terminal_time, .. }) =>
            coordinates.version(at)?.0 < *v && time <= *terminal_time,
        Record::Shard(ShardRecord::Copy { v, .. }) => terminal_after_decision(*v, coordinates, at),
        _ => false,
    };
    if !placed || coordinates.stream == FrameStream::Control || !valid {
        return Err(Anomaly::from_code(crate::errors::SHARD_FRAME_UNSUPPORTED,
            "A reserved time requires a Held or terminal at its placed data position"));
    }
    Ok(Some(ContinuingTime::Committed(time)))
}

fn sections_time(sections: &HistoryEntry) -> Result<ContinuingTime> {
    if let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(sections)? {
        return Ok(ContinuingTime::Committed(tx.receipt().system_time));
    }
    Ok(ContinuingTime::Untimed)
}

fn shard_header_time(operation: &ShardRecord, stream: FrameStream) -> ContinuingTime {
    if stream == FrameStream::Control
        && let ShardRecord::Mark { time_floor: Some(time), .. } = operation
    {
        return ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(*time));
    }
    ContinuingTime::Untimed
}

fn terminal_after_decision(v: u64, coordinates: FrameCoordinates, at: Lsn) -> bool {
    v.checked_add(1).is_some_and(|decision| coordinates.version(at).is_ok_and(|version| version.0 > decision))
}

fn agrees_with_shard_header(operation: &ShardRecord, next: &ContinuingHeader, at: Lsn) -> bool {
    if let ShardRecord::CutoverChecked { time } = operation {
        return next.coordinates.stream == FrameStream::Home
            && next.time == ContinuingTime::Committed(*time) && next.commitment.is_none();
    }
    if let ShardRecord::Held { v, .. } = operation {
        return next.placed && next.coordinates.stream != FrameStream::Control
            && matches!(next.time, ContinuingTime::Committed(_)) && next.commitment.is_none()
            && next.coordinates.version(at).is_ok_and(|held_at| held_at.0 < *v);
    }
    if let ShardRecord::Copy { v, .. } = operation
        && next.time != ContinuingTime::Untimed
    {
        return next.placed && next.coordinates.stream != FrameStream::Control
            && matches!(next.time, ContinuingTime::Committed(_)) && next.commitment.is_none()
            && terminal_after_decision(*v, next.coordinates, at);
    }
    if let ShardRecord::Xact { v, coordinator, outcome: XactOutcome::Void, .. } = operation
        && !(next.placed && next.coordinates.stream != FrameStream::Control
            && next.coordinates.stream.ordinal() == coordinator.0
            && v.checked_add(1).is_some_and(|decision| next.coordinates.version(at).is_ok_and(|version| version.0 > decision)))
    {
        return false;
    }
    // Marks written before HC3 remain valid, with no sealed time evidence.
    (next.time == ContinuingTime::Untimed || next.time == shard_header_time(operation, next.coordinates.stream))
        && next.commitment == shard_control(operation).map(rtdb_history::frame_header::HeaderCommitment::Control)
}

pub fn payload_body(plain: &[u8], header: &FrameHeader, at: Lsn) -> Result<(WriterEpoch, OpenedBody)> {
    let framed = rtdb_log::segment_log::unframe_payload(plain)?;
    let body = decode_body(&framed.record, header, at)?;
    if header.idle_witness().is_some() {
        let OpenedBody::Sections(sections) = &body else { return Err(invalid_idle_witness()); };
        check_idle_witness(header, at, &framed.witnessed, &Record::Beacon, sections)?;
    }
    Ok((framed.epoch, body))
}

fn genesis_qualifier(family: &str) -> bool {
    use rtdb_fold_persisted::history::edep_cover::{EdepCoverSection, EdepHeadRestore};
    use rtdb_history::admission::SchemaAdmitted;

    matches!(family, SchemaAdmitted::NAME | EdepCoverSection::NAME | EdepHeadRestore::NAME)
}

fn genesis_qualifiers(entry: &HistoryEntry, forked: bool) -> Result<HistoryEntry> {
    use rtdb_fold_persisted::history::edep_cover::{EdepCoverSection, EdepHeadRestore};
    use rtdb_history::admission::SchemaAdmitted;

    if entry.sections().iter().any(|section| !genesis_qualifier(section.family())) {
        return Err(invalid_genesis());
    }
    if entry.decode_section::<SchemaAdmitted>()?.is_some_and(|admitted| !forked || admitted.is_empty()) {
        return Err(invalid_genesis());
    }
    if EdepHeadRestore::read(entry)?.is_some() != entry.section(EdepCoverSection::NAME).is_some() {
        return Err(invalid_genesis());
    }
    Ok(entry.clone())
}

fn decode_body(bytes: &[u8], header: &FrameHeader, at: Lsn) -> Result<OpenedBody> {
    match header.birth() {
        Some(Birth::Created { .. }) => Ok(OpenedBody::Created(
            genesis_qualifiers(&HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?, false)?,
        )),
        Some(Birth::Forked(birth)) if birth.point().is_none() => Ok(OpenedBody::EmptyLoss(
            birth, genesis_qualifiers(&HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?, false)?,
        )),
        Some(Birth::Forked(birth)) => {
            let entry = HistoryEntry::try_decode(bytes).map_err(|_| invalid_genesis())?;
            let (qualifiers, lineage): (Vec<_>, Vec<_>) = entry.sections().iter().cloned()
                .partition(|section| genesis_qualifier(section.family()));
            let sections = genesis_qualifiers(&HistoryEntry::new(qualifiers)?, true)?;
            let lineage = HistoryEntry::new(lineage)?;
            let (genesis, opening) = ForkGenesis::decode(birth, &lineage).map_err(|_| invalid_genesis())?;
            Ok(OpenedBody::Forked { genesis, opening, sections })
        }
        None => {
            let (record, sections) = decode_continuing(bytes)?;
            let on_control = header.coordinates().stream == FrameStream::Control;
            match &record {
                Record::Shard(operation @ ShardRecord::Held { .. }) => {
                    if !matches!(header, FrameHeader::Continuing(next) if agrees_with_shard_header(operation, next, at)) {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "A Held requires a timed, placed data frame below its transaction version"));
                    }
                }
                Record::Shard(operation @ ShardRecord::CutoverChecked { .. }) => {
                    if !matches!(header, FrameHeader::Continuing(next) if agrees_with_shard_header(operation, next, at)) {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "A CutoverChecked requires its signed time on Home data"));
                    }
                }
                Record::Shard(operation @ ShardRecord::Copy { .. })
                    if matches!(header, FrameHeader::Continuing(next) if next.time != ContinuingTime::Untimed) =>
                {
                    if !matches!(header, FrameHeader::Continuing(next) if agrees_with_shard_header(operation, next, at)) {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "A timed terminal requires a placed data frame above the coordinator's decision"));
                    }
                }
                Record::Shard(operation @ ShardRecord::Xact { outcome: XactOutcome::Void, .. }) => {
                    if !matches!(header, FrameHeader::Continuing(next) if agrees_with_shard_header(operation, next, at)) {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "An Xact Void requires its coordinator's placed data stream above the decision slot"));
                    }
                }
                Record::Shard(ShardRecord::FenceIntent { .. }) => {
                    if !matches!(header, FrameHeader::Continuing(next)
                        if next.placed && on_control && next.time == ContinuingTime::Untimed && next.commitment.is_none())
                    {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "A FenceIntent requires an untimed, placed Control frame"));
                    }
                }
                Record::Shard(ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. }) => {
                    if !matches!(header, FrameHeader::Continuing(next)
                        if next.placed && on_control && next.time == ContinuingTime::Untimed && next.commitment.is_none())
                    {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                            "A loss batch or outcome requires an untimed, placed Control frame"));
                    }
                }
                Record::Shard(operation) if on_control && operation.is_control_entry() => {
                    if let FrameHeader::Continuing(next) = header
                        && !agrees_with_shard_header(operation, next, at)
                    {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "The Control header disagrees with its record"));
                    }
                }
                Record::Shard(ShardRecord::Lease { .. } | ShardRecord::Mark { tenure_from: Some(_), .. }) => {
                    return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A Lease or explicit Mark tenure requires Control"));
                }
                _ if on_control => {
                    return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "Control requires a placement-control record"));
                }
                _ => {}
            }
            Ok(match record {
                Record::Shard(operation) => OpenedBody::Shard(operation),
                Record::Beacon => OpenedBody::Sections(sections),
            })
        }
    }
}

fn created_header_matches(database: uuid::Uuid, at: Lsn, epoch: WriterEpoch, header: &FrameHeader) -> Result<bool> {
    let Some(Birth::Created { database: born, writer_epoch }) = header.birth() else { return Ok(true); };
    Ok(born.0 == database.into_bytes() && !database.is_nil() && epoch == writer_epoch && epoch.0 > 0
        && at == Lsn(1) && header.coordinates().version(at)?.0 == 1)
}

fn invalid_genesis() -> Anomaly {
    Anomaly::from_code(rtdb_unit_store::errors::PLAIN_COMMITMENT, "The genesis entry disagrees with its signed birth")
}

pub fn restored_control_fields(
    marker_position: Lsn, coordinates: FrameCoordinates, sections: &HistoryEntry,
) -> Result<Option<rtdb_history::frame_header::RestoredControlFields>> {
    let Some(section) = sections.section(<rtdb_history::lineage::Restored as Schema>::NAME) else {
        return Ok(None);
    };
    let restored: rtdb_history::lineage::Restored = section.decode()?;
    let restore_time_micros = if restored.position.0 == 0 {
        None
    } else {
        rtdb_history::lineage::restore::restore_cap_time_micros(restored.cap, restored.scope_change.as_ref())
    };
    Ok(Some(rtdb_history::frame_header::RestoredControlFields {
        marker_position,
        marker_version: coordinates.version(marker_position)?,
        cap_position: restored.position,
        cap_time_micros: restore_time_micros,
        previous_marker: restored.previous_marker,
        restore_time_micros,
    }))
}

/// R79 §3.1: the `HEADER_CONTROL` commitment `record`'s frame carries: a home Mark's fold digest, or a coordinator's `Xact`
/// digest over its version, its coordinator and its participants (the coordinator among them). Every other record's
/// frame carries none.
pub fn control_of(record: &Record) -> Option<rtdb_history::frame_header::ControlCommitment> {
    match record {
        Record::Shard(operation) => shard_control(operation),
        Record::Beacon => None,
    }
}

fn shard_control(operation: &ShardRecord) -> Option<rtdb_history::frame_header::ControlCommitment> {
    use rtdb_history::frame_header::{ControlCommitment, ControlKind, xact_control_digest};
    match operation {
        ShardRecord::Mark { fold, .. } => Some(ControlCommitment { kind: ControlKind::Mark, digest: *fold }),
        ShardRecord::Xact { v, coordinator, writes, .. } => Some(ControlCommitment {
            kind: ControlKind::Xact,
            digest: xact_control_digest(rtdb_value::coord::Version(*v), coordinator.0, &writes.iter().map(|share| share.shard.0).collect::<Vec<_>>()),
        }),
        _ => None,
    }
}

pub fn agrees_with_header(
    database: uuid::Uuid, at: u64, epoch: WriterEpoch, body: &OpenedBody, header: &FrameHeader,
    fork_salt: impl FnOnce() -> [u8; 32],
    restore_digest: impl FnOnce(&rtdb_history::frame_header::RestoredControlFields) -> Result<[u8; 32]>,
) -> Result<bool> {
    match (body, header) {
        (OpenedBody::Created(_), FrameHeader::Genesis { birth: Birth::Created { .. }, .. }) =>
            created_header_matches(database, Lsn(at), epoch, header),
        (OpenedBody::EmptyLoss(body_birth, _), FrameHeader::Genesis { birth: Birth::Forked(header_birth), .. }) => Ok(
            body_birth == header_birth
                && header_birth.child().0 == database.into_bytes()
                && header_birth.point().is_none()
                && at == 1
                && header.coordinates().version(Lsn(at))?.0 == 1,
        ),
        (OpenedBody::Forked { genesis, opening, .. }, FrameHeader::Genesis { birth: Birth::Forked(birth), .. }) => Ok(
            *birth == genesis.origin() && birth.child().0 == database.into_bytes()
                && opening.as_ref().is_none_or(|opening| opening.salt == fork_salt()),
        ),
        (OpenedBody::Sections(sections), FrameHeader::Continuing(next)) => {
            if matches!(next.time, ContinuingTime::Idle(_)) {
                return Ok(sections.is_empty() && !next.placed && next.commitment.is_none());
            }
            if next.time != sections_time(sections)? { return Ok(false); }
            if let Some(fields) = restored_control_fields(Lsn(at), next.coordinates, sections)? {
                return Ok(next.restore_digest() == Some(restore_digest(&fields)?));
            }
            Ok(next.commitment.is_none())
        }
        // CONTROL commits a Mark or a coordinator's Xact to its operation section.
        (OpenedBody::Shard(operation), FrameHeader::Continuing(next)) => Ok(agrees_with_shard_header(operation, next, Lsn(at))),
        _ => Ok(false),
    }
}

/// The applied record and its byte digest, when the caller read the log bytes at the head.
pub struct AppliedLogHead<'a> {
    pub at: Lsn,
    pub epoch: WriterEpoch,
    pub record: Option<&'a Record>,
    pub sections: Option<&'a HistoryEntry>,
    pub digest: Option<[u8; 32]>,
}

impl AppliedLogHead<'_> {
    pub fn matches(&self, db_log: &SegmentLog, lsn: Lsn, bytes: &[u8]) -> Result<bool> {
        if let Some(tail) = self.digest {
            return Ok(<[u8; 32]>::from(Sha256::digest(bytes)) == tail);
        }
        // A state that applied its head without the log bytes compares the record and sections decoded.
        let entry = db_log.decode(lsn, bytes)?;
        Ok(entry.epoch == self.epoch
            && self.record == Some(&entry.record)
            && self.sections.is_none_or(|sections| sections == &entry.sections))
    }
}

/// Whether any section in `sections` masks older cuts.
pub(crate) fn sections_masking(sections: &HistoryEntry) -> Result<bool> {
    if sections.sections().iter().any(|section| matches!(section.family(),
        <rtdb_fold_persisted::sections::Punctured as Schema>::NAME
        | <rtdb_fold_persisted::sections::LineageMask as Schema>::NAME
        | <rtdb_history::lineage::Restored as Schema>::NAME))
    {
        return Ok(true);
    }
    Ok(match TransactionRecord::from_entry(sections)? {
        Some(TransactionRecord::Tx(tx)) => tx.effects().iter().any(effect_masks),
        None => false,
    })
}

/// Whether `record` can change what a cut below its own position reads: a row it erases (CONTRACT §5a).
/// A reader may serve such a cut from a head behind the log only while no masking record lies between
/// that head and the log's.
pub(crate) fn masking(record: &Record) -> Result<bool> {
    Ok(match record {
        Record::Beacon => false,
        // A placement moves who writes a place, never a version a cut reads; an adoption takes over frames already in
        // the log, and hides none of them.
        Record::Shard(ShardRecord::Place { .. } | ShardRecord::Adopted { .. } | ShardRecord::FlushedPlace { .. } | ShardRecord::AdoptedRoots { .. }) => false,
        // Stage 2's records name where a shard's stream lives and how far home grants (SHARD-v1 §9, V7): no row of any
        // cut.
        Record::Shard(ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. }) => false,
        // The scoped erase's control record (SHARD-v2 §5.1): home's write-ahead grant, no row.
        Record::Shard(ShardRecord::ScopedGrant { .. } | ShardRecord::Lease { .. } | ShardRecord::FenceIntent { .. }
            | ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. }) => false,
        // A declared loss and its succession (SHARD-v2 R60 L1, L2) name who writes a stream from which cut: no row. What they
        // undo is undone by the `Restored` that follows them, which masks as a restore does.
        Record::Shard(ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. }) => false,
        // An owner segment's registration (R79 §3.2) names where a stream's frames lie: no row.
        Record::Shard(ShardRecord::OwnerSegment { .. }) => false,
        Record::Shard(ShardRecord::ScanCovered { .. } | ShardRecord::Held { .. } | ShardRecord::CutoverChecked { .. }) => false,
        // The cross-shard protocol (SHARD-v2 §4): a refused or voided decision folds no row; an `Xact` or a copy of it
        // masks as a share it folds does.
        Record::Shard(record @ (ShardRecord::Xact { .. } | ShardRecord::Copy { .. })) => {
            let mut masks = false;
            for share in carried_shares(record) {
                let TransactionRecord::Tx(tx) = share_transaction(share)?;
                masks |= tx.effects().iter().any(effect_masks);
            }
            masks
        }
    })
}

/// The code of the refusal of a cross-shard share that is not one resolved transaction.
pub const SHARD_SHARE_INVALID: &str = "rtdb.shard/share-invalid";

/// Encodes the one sectioned body used by continuing log entries and copied tails.
pub fn encode_continuing(record: &Record, sections: &HistoryEntry) -> Result<Vec<u8>> {
    match record {
        Record::Beacon if sections.section(ShardRecord::NAME).is_none() => sections.encode(),
        Record::Shard(operation) if sections.is_empty() => HistoryEntry::single(operation)?.encode(),
        _ => Err(mixed_entry()),
    }
}

fn decode_continuing(bytes: &[u8]) -> Result<(Record, HistoryEntry)> {
    let entry = continuing_entry(bytes)?;
    let Some(operation) = entry.decode_section::<ShardRecord>()? else {
        return Ok((Record::Beacon, entry));
    };
    if entry.sections().len() != 1 { return Err(mixed_entry()); }
    Ok((Record::Shard(operation), HistoryEntry::default()))
}

fn continuing_entry(bytes: &[u8]) -> Result<HistoryEntry> {
    let entry = HistoryEntry::try_decode(bytes)?;
    if entry.encode()? != bytes {
        return Err(Anomaly::from_code(rtdb_unit_store::errors::PLAIN_COMMITMENT, "Noncanonical continuing log entry"));
    }
    Ok(entry)
}

fn mixed_entry() -> Anomaly {
    Anomaly::from_code(crate::errors::MIXED_ENTRY, "A shard operation must occupy its own log entry")
}

/// The giver's copied frame carries the version followed by its canonical entry.
pub fn copied_frame(version: rtdb_value::coord::Version, record: &Record, sections: &HistoryEntry) -> Result<Vec<u8>> {
    let body = encode_continuing(record, sections).map_err(|error| {
        if error.code == crate::errors::MIXED_ENTRY {
            Anomaly::from_code(crate::errors::COPIED_FRAME_AMBIGUOUS, "A copied shard operation must occupy its own log entry")
        } else {
            error
        }
    })?;
    let mut bytes = version.0.to_be_bytes().to_vec();
    bytes.extend(body);
    Ok(bytes)
}

/// Reads the version and canonical entry of a copied adopted frame.
pub fn decode_copied(bytes: &[u8]) -> Result<(rtdb_value::coord::Version, Record, HistoryEntry)> {
    let (version, body) = copied_parts(bytes)?;
    let (record, sections) = decode_continuing(body)?;
    Ok((version, record, sections))
}

/// Classifies an already authenticated copied tail frame for the first-open Xact cutover.
pub fn scan_copied_xact_cutover(bytes: &[u8]) -> Result<XactCutoverScan> {
    let (version, body) = copied_parts(bytes)?;
    let entry = continuing_entry(body)?;
    let classified = classify_cutover_entry(&entry)?;
    check_kindless_decision_slot(&classified, version)?;
    Ok(classified)
}

/// A scan-only frame paired with the coordinates of its authenticated header.
pub struct CutoverFrame {
    pub stream: FrameStream,
    pub version: Version,
    pub operation: XactCutoverScan,
}

/// Classifies an authenticated retained frame before strict Xact replay.
/// The caller reads `bytes` from the sealed prefix of the physical database under inspection.
pub fn scan_retained_xact_cutover(
    database: uuid::Uuid, at: Lsn, bytes: &[u8],
) -> Result<CutoverFrame> {
    let framed = unframe(bytes)?;
    let header = StoredFrame::opening(bytes)?.header;
    if !created_header_matches(database, at, framed.epoch, &header)? {
        return Err(invalid_genesis());
    }
    let classified = classify_cutover_body(&framed.record, &header, at)?;
    let coordinates = header.coordinates();
    Ok(CutoverFrame { stream: coordinates.stream, version: coordinates.version(at)?, operation: classified })
}

fn classify_cutover_body(bytes: &[u8], header: &FrameHeader, at: Lsn) -> Result<XactCutoverScan> {
    let version = header.coordinates().version(at)?;
    if header.birth().is_some() {
        decode_body(bytes, header, at)?;
        return Ok(XactCutoverScan::Ready);
    }
    let entry = continuing_entry(bytes)?;
    let classified = classify_cutover_entry(&entry)?;
    if let XactCutoverScan::KindAbsent { coordinator, .. } = &classified {
        let stream = header.coordinates().stream;
        if stream == FrameStream::Control || stream.ordinal() != coordinator.0 {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A retained Xact requires its coordinator's data stream"));
        }
        check_kindless_decision_slot(&classified, version)?;
    } else {
        decode_body(bytes, header, at)?;
    }
    Ok(classified)
}

fn check_kindless_decision_slot(classified: &XactCutoverScan, version: rtdb_value::coord::Version) -> Result<()> {
    if let XactCutoverScan::KindAbsent { v, .. } = classified
        && v.checked_add(1) != Some(version.0)
    {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A retained Xact requires its reserved decision version"));
    }
    Ok(())
}

fn classify_cutover_entry(entry: &HistoryEntry) -> Result<XactCutoverScan> {
    let Some(section) = entry.section(ShardRecord::NAME) else {
        return Ok(XactCutoverScan::Ready);
    };
    let classified = ShardRecord::scan_xact_cutover(section)?;
    if entry.sections().len() != 1 {
        return Err(mixed_entry());
    }
    Ok(classified)
}

fn copied_parts(bytes: &[u8]) -> Result<(rtdb_value::coord::Version, &[u8])> {
    let (version, body) = bytes.split_first_chunk::<8>()
        .ok_or_else(|| Anomaly::from_code(crate::errors::SHARE_INVALID, "A copied adopted frame is shorter than its version"))?;
    Ok((rtdb_value::coord::Version(u64::from_be_bytes(*version)), body))
}

/// The transaction a participant's share folds, with its placed-only sections paired.
pub fn share_transaction(share: ShareRef<'_>) -> Result<TransactionRecord> {
    TransactionRecord::from_share(share)
}

/// Every non-empty cross-shard share `record` carries: a committed `Xact`'s, one per participant that writes, and a
/// copy's own (SHARD-v2 §4). Nothing for a refused or voided decision.
pub fn carried_shares(record: &ShardRecord) -> Vec<ShareRef<'_>> {
    use rtdb_format::log_record::shard::CopyKind;
    match record {
        ShardRecord::Xact { outcome: XactOutcome::Commit, writes, .. } => {
            writes.iter().filter(|share| !share.payload.is_empty()).map(Share::as_ref).collect()
        }
        ShardRecord::Copy { kind: CopyKind::Xact { share, sections }, .. } if !share.is_empty() => vec![ShareRef { payload: share, sections }],
        _ => Vec::new(),
    }
}

/// The transaction shard `own` folds from a cross-shard share (SHARD-v1 §6.3 step 6), its placement read from `head`:
/// the rows its coordinator split for it, and the transaction's receipt row only where `own` owns the transaction's
/// anchor. Whether a receipt row lies elsewhere is never encoded, so each participant decides it from its own placement
/// map at the fold without re-filtering the coordinator's already-split row effects.
pub fn share_for(
    share: ShareRef<'_>, head: &rtdb_fold_persisted::head::HeadState, own: rtdb_format::log_record::shard::ShardId,
) -> Result<TransactionRecord> {
    let TransactionRecord::Tx(tx) = share_transaction(share)?;
    // A router change's receipt is each owner's, as its rows are (SHARD-v2 R57 §3): every owner answers a retry of it.
    let placement = head.meta.shard_placement();
    let elsewhere = !tx.is_router_change() && placement.owner(tx.anchor().anchor_cell()).shard != own;
    let foreign = foreign_deadlines(&tx, head, own)?;
    Ok(TransactionRecord::Tx(tx.with_receipt_elsewhere(elsewhere).with_foreign_deadlines(foreign).with_kept_owner(own)))
}

/// The rows whose deadlines a cross-shard share's submit frame arms that `own` does not own by `head`'s placement map
/// (SHARD-v2 R12): a share carries the whole frame, so each participant arms only the deadlines of the rows it owns, at the
/// cell the row's table gives its key ([`crate::typed::placer::declared_cell`]).
fn foreign_deadlines(
    tx: &crate::transact::ResolvedTransact, head: &rtdb_fold_persisted::head::HeadState, own: rtdb_format::log_record::shard::ShardId,
) -> Result<std::collections::BTreeSet<rtdb_history::row_deadline::RowAddress>> {
    use rtdb_typed::judge::BatchOutcome;

    let Some(bytes) = tx.adapter_frame() else { return Ok(Default::default()) };
    let frame = crate::adapter::SubmitFrame::decode(bytes)?;
    let BatchOutcome::Writes { row_deadlines, .. } = frame.outcome() else { return Ok(Default::default()) };
    let placement = head.meta.shard_placement();
    let declared = tx.declared_placements();
    Ok(row_deadlines.iter().map(|edit| rtdb_history::row_deadline::RowAddress {
        table: edit.address.key.table.clone(), row_key: edit.address.key.bytes.to_vec(),
    }).filter(|row| {
        let cell = match (declared.get(&row.table), rtdb_value::place::split_key(&row.row_key)) {
            (Some(class), Some((name, _))) => {
                let keys = head.snapshot().lineage_keys();
                let place = crate::typed::placer::place_in(keys, class, name);
                crate::typed::placer::cell_in(keys, &row.table, place, &row.row_key)
            }
            _ => crate::typed::placer::declared_cell(head, &row.table, &row.row_key),
        };
        placement.owner(cell).shard != own
    }).collect())
}

/// Whether an effect masks what an older cut reads. A transaction's metadata never does, and is no effect: a cut below
/// the head reads the definitions in force at its own system time, and a hold release changes no row.
fn effect_masks(effect: &Effect) -> bool {
    match effect {
        Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. } | Effect::FamilyErase { .. } => true,
        Effect::Put { .. } | Effect::Delete { .. } | Effect::CountGroup { .. } | Effect::Place { .. } | Effect::DeletePlaced { .. }
        | Effect::CensusIndex { .. } => false,
        Effect::FoldExpired { .. } => false,
        // An anchor change or a marker changes no row a cut reads (SHARD-v2 §5.1).
        Effect::Anchor { .. } | Effect::Marker { .. } => false,
        Effect::BindingPremise { .. } | Effect::LineageAttach(_) => false,
        // A scoped erase's closure hides nothing of itself: its share's version erases are what mask (SHARD-v2 §5.1 K6).
        Effect::Closure { .. } => false,
    }
}

/// Whether an effect commits anything beyond erasure: what no record a suspended database appends may carry, as no
/// record's metadata may ([`tx_commits_beyond_erasure`]).
/// A size or group tally follows the row effects of its record, an erase's included, and commits nothing of its own.
pub(crate) fn effect_commits_beyond_erasure(effect: &Effect) -> bool {
    match effect {
        Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. } | Effect::FamilyErase { .. }
        | Effect::CountGroup { .. } => false,
        Effect::Put { .. } | Effect::Delete { .. } => true,
        Effect::Place { .. } | Effect::DeletePlaced { .. } | Effect::CensusIndex { .. } => true,
        Effect::FoldExpired { .. } => false,
        // A registration commits a write's place; a freeze, a clear, a closure or a compaction is the erase's own (SHARD-v2 §5.1).
        Effect::Marker { .. } | Effect::Anchor { change: rtdb_fold_persisted::history::AnchorChange::Register { .. }
            | rtdb_fold_persisted::history::AnchorChange::Parent { .. } | rtdb_fold_persisted::history::AnchorChange::Child { .. }, .. } => true,
        Effect::Anchor { .. } | Effect::Closure { .. } => false,
        Effect::BindingPremise { .. } | Effect::LineageAttach(_) => true,
    }
}

/// The tables an erase-only typed submit's own lowering (`adapter_resolve::lower`) puts rows in: the change entry of each
/// row it erases (the `Index::Changes` of every table its `EraseVersions` name) and, under a hold, its `sys.held` copies
/// of the erased versions with their index entries. `None` unless `request` is one typed submit that
/// [`rtdb_typed::submit::erases_only`] classes as erasure, with no otherwise branch (the writer's `transact_kind`): a
/// submit with any other operation is no erasure, so no client put is ever erasure-derived.
pub(crate) fn erasure_derived_tables(
    request: &crate::transact::GuardedWrite, effects: &[Effect],
) -> Option<std::collections::BTreeSet<rtdb_value::id::TableRef>> {
    use rtdb_typed::{submit::Mutation, seek::Index, model::{TableName, legal_hold_definition}};
    let (_, submit) = request.adapter_submit()?;
    let erase_only = request.otherwise.is_empty() && rtdb_typed::submit::erases_only(&submit.ops, submit.alternative.as_ref());
    if !erase_only { return None; }
    let mut tables: std::collections::BTreeSet<_> = effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, .. } => {
            Some(Index::Changes.of(&TableName { schema: table.schema.clone(), name: table.table.clone() }))
        }
        _ => None,
    }).collect();
    if submit.all_ops().any(|op| matches!(op, Mutation::Erase(erase) if erase.hold.is_some())) {
        let held = legal_hold_definition();
        tables.insert(held.table.table_ref());
        tables.extend(Index::ALL.map(|kind| kind.of(&held.table)));
    }
    Some(tables)
}

/// Whether `effects`, of the transaction `request` asked for, commit anything beyond erasure: any effect that does
/// ([`effect_commits_beyond_erasure`]) other than a put the erasure itself derives ([`erasure_derived_tables`]): the
/// change entries and `sys.held` copies of an erase-only submit. A suspension never blocks the right to erasure, a
/// hold's copies included; a put is classified by its origin, so a client's put is never erasure-derived.
pub(crate) fn effects_commit_beyond_erasure(request: Option<&crate::transact::GuardedWrite>, effects: &[Effect]) -> bool {
    use crate::typed::routers::{decode_generation, router_generations_table, router_models_table};
    use rtdb_index::generation::RouterGenerationState;
    let derived = request.and_then(|request| erasure_derived_tables(request, effects)).unwrap_or_default();
    let models = effects.iter().filter_map(|effect| match effect {
        Effect::EraseVersions { table, id, .. } if *table == router_models_table() => Some(id),
        _ => None,
    }).collect::<std::collections::BTreeSet<_>>();
    let router_taint = |effect: &Effect| match effect {
        Effect::Put { table, cells, .. } if !models.is_empty() && *table == router_generations_table() => {
            let taint = decode_generation(cells).is_ok_and(|generation| matches!(generation.state(), RouterGenerationState::Tainted { .. }));
            let matched = cells.get("_id").and_then(|id| id.entity_id().ok()).is_some_and(|id| models.contains(&id));
            taint && matched
        }
        _ => false,
    };
    effects.iter().filter(|effect| !router_taint(effect)).any(|effect| {
        effect_commits_beyond_erasure(effect) && !matches!(effect, Effect::Put { table, .. } if derived.contains(table))
    })
}

/// Whether the resolved transaction `tx` commits anything beyond erasure: any metadata (a definition, hold or source
/// step), or an effect that does ([`effects_commit_beyond_erasure`]); its canonical request is decoded only when an
/// effect would otherwise commit, and one that does not decode derives nothing, so the record commits.
fn tx_commits_beyond_erasure(tx: &crate::transact::ResolvedTransact) -> bool {
    if !tx.metadata().is_empty_except_generation_floors() {
        return true;
    }
    if tx.metadata().generation_floors().is_some()
        && tx.canonical_request().and_then(|request| request.decode().ok()).is_none_or(|request| {
            request.adapter_submit().is_none_or(|(_, submit)| submit.explicitly_raises_generation_floor())
        })
    {
        return true;
    }
    if !tx.effects().iter().any(effect_commits_beyond_erasure) {
        return false;
    }
    if tx.is_router_retirement() || tx.is_hold_precopy() { return false; }
    let request = tx.canonical_request().and_then(|request| request.decode().ok());
    effects_commit_beyond_erasure(request.as_ref(), tx.effects())
}

/// Whether `entry` commits more than an erase: a transaction with any other effect, a history window or a restore.
pub fn commits_beyond_erasure(entry: &Entry<Record>) -> Result<bool> {
    if entry.sections.sections().iter().any(|section| matches!(section.family(),
        <rtdb_fold_persisted::sections::HistoryWindow as Schema>::NAME
        | <rtdb_fold_persisted::history::StagingRootEdit as Schema>::NAME
        | <rtdb_fold_persisted::sections::CensusRegisterEdit as Schema>::NAME
        | <rtdb_history::lineage::Restored as Schema>::NAME))
    {
        return Ok(true);
    }
    if let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&entry.sections)?
        && tx_commits_beyond_erasure(&tx)
    {
        return Ok(true);
    }
    Ok(match &entry.record {
        Record::Beacon => false,
        Record::Shard(ShardRecord::Held { .. }) => false,
        Record::Shard(ShardRecord::Place { .. } | ShardRecord::Adopted { .. } | ShardRecord::FlushedPlace { .. } | ShardRecord::AdoptedRoots { .. }) => true,
        Record::Shard(ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. }) => true,
        Record::Shard(ShardRecord::ScopedGrant { .. } | ShardRecord::Lease { .. } | ShardRecord::FenceIntent { .. }
            | ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. }) => true,
        Record::Shard(ShardRecord::ShardLossDeclared { .. } | ShardRecord::ShardSuccession { .. } | ShardRecord::OwnerSegment { .. }) => true,
        Record::Shard(ShardRecord::ScanCovered { .. } | ShardRecord::CutoverChecked { .. }) => true,
        Record::Shard(record @ (ShardRecord::Xact { .. } | ShardRecord::Copy { .. })) => {
            let mut beyond = false;
            for share in carried_shares(record) {
                let TransactionRecord::Tx(tx) = share_transaction(share)?;
                beyond |= tx_commits_beyond_erasure(&tx);
            }
            beyond
        }
    })
}

/// Whether `entry`, appended by home, is a global record of the visible class (SHARD-v1 V6), which no grant to another
/// shard may pass until it commits: a definition or a table's placement class, a `Place` or a
/// `Stream`, a `Restored`, any masking record, or an erase by unit, whose marker rows every shard's ledger of closed
/// units folds at the record's version (SHARD-v2 A13, [`crate::erased_units::closed_by`]). Retention records (pins, holds, the window)
/// are global but never gate a grant, except a history floor raise, which gates until every shard folded it (A13).
pub fn gates_shard_grants(entry: &Entry<Record>) -> Result<bool> {
    if sections_masking(&entry.sections)? {
        return Ok(true);
    }
    if entry.sections.section(<rtdb_fold_persisted::history::edep_cover::EdepHeadRestore as Schema>::NAME).is_some() {
        return Ok(true);
    }
    // SHARD-v2 §5, A13, A21: a history floor raise is visible-class. R1's contract is that once a raise is answered no
    // read below the floor is served on any shard, and "a shard trims only after folding" protects storage, not
    // readability: no other shard is granted above the raise before it folded it, and the raise is answered only once
    // every shard acknowledged folding it (the writer's `raise_floor`).
    if entry.sections.section(<rtdb_fold_persisted::sections::HistoryFloorRaised as Schema>::NAME).is_some() {
        return Ok(true);
    }
    if entry.sections.section(<rtdb_fold_persisted::sections::CensusRegisterEdit as Schema>::NAME).is_some() {
        return Ok(true);
    }
    if entry.sections.section(<rtdb_fold_persisted::history::GenerationFloorSection as Schema>::NAME).is_some() {
        return Ok(true);
    }
    if entry.sections.section(<rtdb_fold_persisted::history::FenceEdits as Schema>::NAME).is_some() {
        return Ok(true);
    }
    if entry.sections.section(<rtdb_fold_persisted::history::FencesEnrolled as Schema>::NAME).is_some() {
        return Ok(true);
    }
    if let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&entry.sections)?
        && (!tx.metadata().defines().is_empty() || tx.metadata().sets_globals()
            || tx.effects().iter().any(|effect| effect_masks(effect) || matches!(effect, Effect::Place { .. }))
            || !crate::erased_units::closed_by(tx.effects()).is_empty())
    {
        return Ok(true);
    }
    Ok(match &entry.record {
        Record::Shard(ShardRecord::Place { .. } | ShardRecord::Stream { .. } | ShardRecord::FlushedPlace { .. }) => true,
        Record::Shard(_) => false,
        record => masking(record)?,
    })
}

/// Whether a shard's replay of home's log folds `entry`'s transaction, which home must therefore ship to every shard
/// (SHARD-v1 V6, §7): metadata that names no row (a definition, a released hold, generation floors or fence edits,
/// [`crate::transact::Metadata::folds_globally`]) or a placement class it declares, as `Committed::fold_global` and a
/// live shard's `apply_global` fold them. A record that only retention changes shipped is global but gates no grant ([`gates_shard_grants`]); the live
/// shard and its replay fold the same records.
pub fn folds_on_shards(entry: &Entry<Record>) -> Result<bool> {
    let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&entry.sections)? else { return Ok(false) };
    Ok(tx.metadata().folds_globally() || !tx.declared_placements().is_empty())
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::sections::BATCH_SEAL_BYTES;
    use rtdb_log::QuorumHead;
    use rtdb_value::coord::Version;

    use super::*;

    #[test]
    fn hold_gate_exempts_control_beacons_and_xact_obligations() {
        use rtdb_format::log_record::shard::{CopyKind, ShardId};
        let empty = HistoryEntry::default();
        let decision = |outcome| Record::Shard(ShardRecord::Xact {
            v: 10, transaction: [1; 32], coordinator: ShardId::HOME,
            outcome, writes: Vec::new(), scoped: None,
        });
        let records = [
            Record::Beacon,
            Record::Shard(ShardRecord::Held { hold: None,
                v: 10, terminal_at: 12, coordinator: ShardId(1), coordinator_epoch: 1,
                transaction: [1; 32], terminal_time: Timestamp(12),
            }),
            Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Xact { share: vec![1], sections: Vec::new() } }),
            Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Void }),
            decision(XactOutcome::Refuse),
            decision(XactOutcome::Void),
        ];
        for record in records {
            assert!(HoldFrame(FrameStream::Home, &record, &empty).gated().unwrap().is_none());
        }
        let control = Record::Shard(ShardRecord::FenceIntent { shard: ShardId(1), epoch: 1, batch: None });
        assert!(HoldFrame(FrameStream::Control, &control, &empty).gated().unwrap().is_none());
        let commit = decision(XactOutcome::Commit);
        assert!(HoldFrame(FrameStream::Control, &commit, &empty).gated().unwrap().is_none());
        assert!(matches!(HoldFrame(FrameStream::Home, &commit, &empty).gated().unwrap(), Some(GatedFrame::Commit(_))));
    }

    #[test]
    fn hold_gate_resolves_exact_erase_units_only_from_its_own_family_erase_batch() {
        let erase = Effect::EraseVersions {
            table: rtdb_value::id::TableRef::new("app", "rows"),
            id: rtdb_value::id::EntityId::Binary(vec![4]), iid: rtdb_value::id::Iid([3; 16]),
            versions: Vec::new(), ends_visible: true, kept_counts: Default::default(),
        };
        assert!(hold_writes(&[erase.clone()]).touches_all);
        let writes = hold_writes(&[erase, Effect::FamilyErase { issuer: [3; 16], position: 11, units: vec![[5; 32]] }]);
        assert!(!writes.touches_all);
        assert_eq!(writes.masked, [[5; 32]].into());
        assert!(writes.units.is_empty());
    }

    #[test]
    fn only_a_router_taint_paired_with_its_models_erase_is_erasure_work() {
        use crate::typed::routers::{generation_cells, router_generations_table, router_models_table, router_row_id};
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

    /// `decode_copied` inverts `copied_frame` (SHARD-v1 §8 step 2, a stage-2 copied adopted tail): a bare record, a
    /// beacon, and an entry of sections (a transaction's `TxBatch`, a history window) each come back with their version.
    /// A frame is either a record or a sections entry, whose record is the `Beacon`.
    #[test]
    fn a_copied_adopted_frame_round_trips_its_version_record_and_sections() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        let entry = |section: rtdb_value::schema::Framed| HistoryEntry::new(vec![section]).unwrap();
        let frames = [
            (Version(1), Record::Beacon, HistoryEntry::default()),
            (Version(7), Record::Shard(ShardRecord::Place {
                places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 3, seat: None,
            }), HistoryEntry::default()),
            (Version(9), Record::Shard(ShardRecord::Copy { v: 5, kind: rtdb_format::log_record::shard::CopyKind::Xact { share: vec![1, 2, 3], sections: Vec::new() } }), HistoryEntry::default()),
            (Version(u64::MAX), Record::Beacon, entry(rtdb_value::schema::Framed::encode(
                &rtdb_fold_persisted::sections::TxBatch { payload: vec![9, 8, 7], objects: Vec::new() },
            ).unwrap().into_untyped())),
            (Version(12), Record::Beacon, entry(rtdb_value::schema::Framed::encode(
                &rtdb_fold_persisted::sections::HistoryWindow { micros: 1 },
            ).unwrap().into_untyped())),
        ];
        for (version, record, sections) in frames {
            let bytes = copied_frame(version, &record, &sections).unwrap();
            assert_eq!(decode_copied(&bytes).unwrap(), (version, record, sections));
        }
        assert!(decode_copied(&[0; 7]).is_err(), "a copied frame shorter than its version is refused");

        let window = entry(rtdb_value::schema::Framed::encode(
            &rtdb_fold_persisted::sections::HistoryWindow { micros: 2 },
        ).unwrap().into_untyped());
        let place = Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId(2), epoch: 1, seat: None });
        assert_eq!(copied_frame(Version(4), &place, &window).unwrap_err().code, crate::errors::COPIED_FRAME_AMBIGUOUS);
        let old_body = [4_u64.to_be_bytes().as_slice(), b"RTDBR\x02", &place.encode().unwrap()[6..]].concat();
        assert!(decode_copied(&old_body).is_err());
        let bytes = copied_frame(Version(4), &Record::Beacon, &window).unwrap();
        assert_eq!(decode_copied(&bytes).unwrap(), (Version(4), Record::Beacon, window), "a Beacon with sections round-trips");
    }

    #[test]
    fn copying_a_shard_operation_in_the_sections_argument_is_refused() {
        let operation = ShardRecord::Place {
            places: vec![rtdb_format::log_record::shard::PlaceRange::Home],
            shard: rtdb_format::log_record::shard::ShardId(2), epoch: 1, seat: None,
        };
        let sections = HistoryEntry::single(&operation).unwrap();
        let error = copied_frame(Version(4), &Record::Beacon, &sections).unwrap_err();
        assert_eq!(error.code, crate::errors::COPIED_FRAME_AMBIGUOUS);
    }

    #[test]
    fn created_genesis_refuses_a_body_or_a_mismatched_epoch() {
        let database = uuid::Uuid::from_u128(1);
        let epoch = WriterEpoch(2);
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0),
            tenancy: None,
            birth: Birth::Created { database: database.into(), writer_epoch: epoch },
            coordinates: FrameCoordinates::default(),
            digest: [0; 32],
        };
        assert!(matches!(decode_body(&[], &header, Lsn(1)).unwrap(), OpenedBody::Created(sections) if sections.is_empty()));
        let extra = HistoryEntry::new(vec![
            rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }).unwrap().into_untyped(),
        ]).unwrap().encode().unwrap();
        assert_eq!(decode_body(&extra, &header, Lsn(1)).unwrap_err().code.name, "rtdb.log/plain-commitment");
        assert!(created_header_matches(database, Lsn(1), epoch, &header).unwrap());
        assert!(!created_header_matches(database, Lsn(1), WriterEpoch(3), &header).unwrap());
        assert!(!created_header_matches(database, Lsn(2), epoch, &header).unwrap());
    }

    #[test]
    fn opened_fork_requires_the_salt_derived_from_its_record() {
        use rtdb_history::lineage::{FilterDigest, ForkOrigin, ForkPoint, ForkedBirth, fork_filter_digest};
        use {rtdb_history::fork_filter::ForkFilter, rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp}};

        let database = uuid::Uuid::from_u128(1);
        let filter = ForkFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"orders/").unwrap();
        let opening = ForkFilterOpening { salt: [2; 32], filter };
        let filtered = ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint {
                cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) },
                filter: Some(FilterDigest(fork_filter_digest(&opening.salt, &opening.filter).unwrap())),
            },
        }).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let (_, entry) = ForkGenesis::encode(filtered, catalog, Some(&opening)).unwrap();
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), tenancy: None, birth: Birth::Forked(filtered), coordinates: FrameCoordinates::default(), digest: [0; 32] };
        let body = decode_body(&entry.encode().unwrap(), &header, Lsn(5)).unwrap();
        assert!(agrees_with_header(database, 5, WriterEpoch(2), &body, &header, || [2; 32], |_| unreachable!()).unwrap());
        assert!(!agrees_with_header(database, 5, WriterEpoch(2), &body, &header, || [9; 32], |_| unreachable!()).unwrap());
    }

    #[tokio::test]
    async fn every_genesis_is_sealed_at_offset_zero() {
        use rtdb_history::lineage::{FilterDigest, ForkOrigin, ForkPoint, ForkedBirth};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let at_point = |filter: Option<FilterDigest>| ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) }, filter },
        }).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let mut log = SegmentLog::new(database);
        log.set_fork_birth(at_point(Some(FilterDigest([5; 32]))), None);
        let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
        let forked = || GenesisAppend::Forked { catalog, opening: None };
        // A filtered fork's genesis on a stream with a non-zero offset is refused: its filter is staged at the birth address.
        for offset in [1, 7] {
            let error = log.encode_genesis(Lsn(5), FrameCoordinates::aligned(offset), &mut entry(), &forked(), TreeRoot::empty()).await.unwrap_err();
            assert_eq!(error.code.name, "rtdb.history/invalid-birth", "offset {offset}");
        }
        // SHARD-v2 R60 P1 §4: an unfiltered fork child composed from a database of shards starts its line above its birth cap; its
        // genesis above its log position passes the genesis checks and reaches sealing, which this unprotected log refuses for
        // another reason.
        log.set_fork_birth(at_point(None), None);
        let error = log.encode_genesis(Lsn(5), FrameCoordinates::aligned(7), &mut entry(), &forked(), TreeRoot::empty()).await.unwrap_err();
        assert_ne!(error.code.name, "rtdb.log/plain-commitment", "a composed child's line above its cap");
        // So is a created one.
        let error = log.encode_genesis(Lsn(1), FrameCoordinates::aligned(1), &mut entry(), &GenesisAppend::Created, TreeRoot::empty()).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.log/plain-commitment");
        // A fork at offset 0, as every existing fork is made, passes the genesis checks and reaches sealing, which this
        // unprotected log then refuses for another reason.
        let error = log.encode_genesis(Lsn(5), FrameCoordinates::default(), &mut entry(), &forked(), TreeRoot::empty()).await.unwrap_err();
        assert_ne!(error.code.name, "rtdb.log/plain-commitment");
    }

    #[test]
    fn a_fork_genesis_keeps_its_inherited_admission_with_its_signed_origin() -> Result<()> {
        use rtdb_history::{admission::AdmittedSchemas, lineage::{ForkOrigin, ForkPoint, ForkedBirth}};
        use rtdb_value::{coord::{Cut, TimedCut}, schema::Framed, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let birth = ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) }, filter: None },
        })?;
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let (expected, base) = ForkGenesis::encode(birth, catalog, None)?;
        let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
        let empty = AdmittedSchemas::default();
        let admitted = empty.apply(empty.lazy_admissions(&inventory)?.unwrap(), &inventory)?;
        let admission = admitted.repeat_for_birth(&["rtdb.fold.SlicedDefinitions", "rtdb.fold.SlicedDefinitionsSnapshot"])?;
        let mut sections = base.sections().to_vec();
        sections.push(Framed::encode(&admission)?.into_untyped());
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0), tenancy: None, birth: Birth::Forked(birth), coordinates: FrameCoordinates::default(), digest: [0; 32] };

        let body = decode_body(&HistoryEntry::new(sections.clone())?.encode()?, &header, Lsn(5))?;
        assert!(agrees_with_header(database, 5, WriterEpoch(2), &body, &header, || [0; 32], |_| unreachable!())?);
        let OpenedBody::Forked { genesis, opening: None, sections: qualifiers } = body else {
            panic!("the genesis carries the admission");
        };
        assert_eq!(genesis, expected);
        assert_eq!(qualifiers.decode_section::<rtdb_history::admission::SchemaAdmitted>()?, Some(admission));
        sections.remove(0);
        assert!(decode_body(&HistoryEntry::new(sections)?.encode()?, &header, Lsn(5)).is_err());
        let OpenedBody::Forked { sections, .. } = decode_body(&base.encode()?, &header, Lsn(5))? else {
            panic!("a plain genesis carries no admission");
        };
        assert!(sections.is_empty());
        Ok(())
    }

    #[test]
    fn stamped_head_genesis_keeps_its_birth_and_one_cover() -> Result<()> {
        use rtdb_fold_persisted::history::edep_cover::{EdepCoverStamp, EdepHeadRestore};

        let database = uuid::Uuid::from_u128(17);
        let epoch = WriterEpoch(2);
        let header = FrameHeader::Genesis { segment: logkeeper_contract::SegmentId(0),
            coordinates: FrameCoordinates::default(), tenancy: None,
            birth: Birth::Created { database: database.into(), writer_epoch: epoch }, digest: [0; 32],
        };
        let order = EdepHeadRestore { cut: Version(0), retry_digest: [7; 32] };
        let cover = EdepCoverStamp::default();
        let body = decode_body(&order.entry(cover.clone())?.encode()?, &header, Lsn(1))?;
        assert!(agrees_with_header(database, 1, epoch, &body, &header, || [0; 32], |_| unreachable!())?);
        let OpenedBody::Created(sections) = body else { panic!("expected the signed birth") };
        assert_eq!(EdepHeadRestore::read(&sections)?, Some((order, cover)));
        assert!(decode_body(&HistoryEntry::single(&order)?.encode()?, &header, Lsn(1)).is_err());
        Ok(())
    }

    /// SHARD-v2 R60 RV2 (unrun): the genesis of the successor `D′` of a lost home of shards may lie above its log position, at `F′`
    /// through the aligned offset its birth fixes; a filtered fork's, a smaller offset than zero, and any other genesis stay at offset 0.
    #[tokio::test]
    async fn a_lost_homes_successor_seals_its_genesis_at_its_aligned_offset() {
        use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth, LossStart};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let point = ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) }, filter: None };
        let successor = ForkedBirth::new(database.into(), ForkOrigin::SucceedsLoss { lost: uuid::Uuid::from_bytes([2; 16]).into(), start: LossStart::At(point) }).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let mut log = SegmentLog::new(database);
        log.set_fork_birth(successor, None);
        let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
        let forked = || GenesisAppend::Forked { catalog, opening: None };
        // The aligned offset passes the genesis checks and reaches sealing, which this unprotected log refuses for another reason.
        let error = log.encode_genesis(Lsn(5), FrameCoordinates::aligned(46), &mut entry(), &forked(), TreeRoot::empty()).await.unwrap_err();
        assert_ne!(error.code.name, "rtdb.log/plain-commitment", "F′ = 51 at log position 5");
    }

    #[test]
    fn a_beacon_does_not_carry_a_system_time() {
        use rtdb_history::frame_header::{FrameHeader, FrameOpening};
        use rtdb_log::segment_log::commitment::{FrameTime, frame_evidence};

        let beacon = Record::Beacon;
        let time = sections_time(&HistoryEntry::default()).unwrap();
        let header = FrameHeader::Continuing(rtdb_history::frame_header::ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(), tenancy: None, time, coordinates: Default::default(), digest: [3; 32], placed: false, commitment: None });
        let opening = FrameOpening { header, record_leaf: [7; 32] };
        let frame = StoredFrame { opening, ciphertext: b"ciphertext" }.encode().unwrap();
        let FrameHeader::Continuing(decoded) = StoredFrame::decode(&frame).unwrap().opening.header else { panic!("continuing frame") };
        assert_eq!(decoded.system_time(), None);
        assert_eq!(beacon.encode().unwrap(), HistoryEntry::default().encode().unwrap());
        let (digest, time) = frame_evidence(&frame).unwrap();
        assert_eq!(digest, [3; 32]);
        assert!(matches!(time, FrameTime::Control));
    }

    #[test]
    fn erases_mask_older_cuts_and_row_writes_and_floor_raises_do_not() {
        use rtdb_value::{id::{EntityId, TableRef}, time::Interval};
        let table = TableRef::new("public", "notes");
        let id = EntityId::Integer(1);

        assert!(effect_masks(&Effect::Erase { table: table.clone(), id: id.clone() }));
        assert!(!effect_masks(&Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: rtdb_value::id::Iid([7; 16]), valid: Interval::ALL }),
            "a placed delete is a row write, as a delete is");
        assert!(!effect_masks(&Effect::Delete { table, id, valid: Interval::ALL }));

        for entry in [
            section_entry(&rtdb_fold_persisted::sections::FlushCut { through_tx: Version(1), seal: [0; BATCH_SEAL_BYTES] }),
            section_entry(&rtdb_fold_persisted::sections::Removed { names: Vec::new() }),
            section_entry(&root_publish()),
        ] {
            assert!(!sections_masking(&entry.sections).unwrap(), "{:?}", entry.sections);
        }
        let window_entry = section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 5 });
        assert!(!sections_masking(&window_entry.sections).unwrap());
        assert!(commits_beyond_erasure(&window_entry).unwrap());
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
                rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::LineageMask {
                    erases: vec![(rtdb_value::coord::DatabaseId([1; 16]), Version(4))],
                    rows: Vec::new(),
                    subjects: Default::default(),
                }).unwrap().into_untyped(),
                rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::CensusSnapshot {
                    entries: vec![rtdb_fold_persisted::sections::PersistedCensus {
                        shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [1; 32],
                    }],
                }).unwrap().into_untyped(),
            ]).unwrap(),
            coordinates: FrameCoordinates::default(),
        };
        assert!(sections_masking(&lineage_mask.sections).unwrap(), "a lineage mask is masking");
        assert!(!commits_beyond_erasure(&lineage_mask).unwrap(), "a lineage mask is admitted on a suspended child as an erase effect");
        assert!(gates_shard_grants(&lineage_mask).unwrap(), "a lineage mask is a visible-class global record");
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
            sections: HistoryEntry::new(vec![rtdb_value::schema::Framed::encode(section).unwrap().into_untyped()]).unwrap(),
            coordinates: FrameCoordinates::default(),
        }
    }

    #[test]
    fn a_fence_edit_gates_the_other_owners() {
        use rtdb_fold_persisted::history::{FenceEdits, FencesEnrolled};
        use rtdb_typed::fence::{FenceIncarnation, FenceIssuer, FenceLineage, FenceNamespace, FenceWrite};
        use rtdb_value::coord::DatabaseId;
        use std::num::NonZeroU64;

        let database = DatabaseId([6; 16]);
        let lineage = FenceLineage::first(DatabaseId([7; 16]));
        let issued_under = FenceIssuer { store_epoch: 0, generation: NonZeroU64::new(1).unwrap(), lineage };
        let edits = FenceEdits::new(FenceNamespace([8; 32]), FenceIncarnation { database, marker: Version(0) },
            vec![FenceWrite::Confirm { lineage, issued_under }]).unwrap();
        assert!(gates_shard_grants(&section_entry(&edits)).unwrap());
        let open = FencesEnrolled {
            incarnation: FenceIncarnation { database, marker: Version(0) },
            open: NonZeroU64::MIN,
            tags: Default::default(),
        };
        assert!(gates_shard_grants(&section_entry(&open)).unwrap());
        assert!(!gates_shard_grants(&entry_of(Record::Beacon)).unwrap());
    }

    /// R79 §7, CR8: a database never placed seals today's bytes: its log was never preceded by a `Place`, none of its
    /// records carries a control commitment, and its continuing header is version 8, variant 1, with no `PLACED` bit and no
    /// trailer.
    #[test]
    fn a_database_never_placed_seals_today_s_header_bytes() {
        use rtdb_history::frame_header::ContinuingHeader;
        let log = SegmentLog::new(uuid::Uuid::from_u128(1));
        assert!(!log.placed(), "no Place precedes a fresh log's frames");
        assert_eq!(control_of(&Record::Beacon), None);
        let header = FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(5)), coordinates: FrameCoordinates::default(),
            digest: [3; 32], placed: log.placed(), commitment: None,
        });
        let mut today = vec![8_u8, 1];
        today.extend([3; 32]);
        today.push(1);
        today.extend(5_i64.to_be_bytes());
        assert_eq!(header.encode().unwrap(), today);
    }

    /// R79 §3.1: CONTROL appears only on a Mark's and a coordinator's `Xact`'s frame, and commits to its record: a Mark frame
    /// whose commitment is absent or names another fold, a plain record's frame that carries one, and an `Xact` frame naming
    /// other participants are each refused by the opener.
    #[test]
    fn control_appears_only_on_mark_and_xact_frames_and_commits_to_the_record() {
        use rtdb_format::log_record::shard::{LastGrant, Share, ShardId, XactOutcome};
        use rtdb_history::frame_header::{ContinuingHeader, ControlCommitment, ControlKind, HeaderCommitment, xact_control_digest};
        let header = |commitment| FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Untimed, coordinates: FrameCoordinates::default(), digest: [3; 32], placed: true, commitment,
        });
        let agrees = |record: Record, header: &FrameHeader| {
            let Record::Shard(operation) = record else { panic!("expected a shard operation") };
            agrees_with_header(
                uuid::Uuid::from_u128(1), 5, WriterEpoch(1), &OpenedBody::Shard(operation), header, || [0; 32], |_| Ok([0; 32]),
            ).unwrap()
        };
        let mark = Record::Shard(ShardRecord::Mark {
            time_floor: None, tenure_from: None, issued: Vec::new(), w: 9, lease_v: 9, lease_t: 1, lease_r: 0, last_grant: LastGrant::Delta(Vec::new()), home_epoch: 2, fold: [7; 32],
        });
        let control = |kind, digest| Some(HeaderCommitment::Control(ControlCommitment { kind, digest }));
        assert_eq!(control_of(&mark), Some(ControlCommitment { kind: ControlKind::Mark, digest: [7; 32] }));
        assert!(agrees(mark.clone(), &header(control(ControlKind::Mark, [7; 32]))));
        assert!(!agrees(mark.clone(), &header(None)), "a Mark frame without its control commitment");
        assert!(!agrees(mark.clone(), &header(control(ControlKind::Mark, [8; 32]))), "a forged fold digest");
        assert!(!agrees(mark, &header(control(ControlKind::Xact, [7; 32]))), "another control kind");
        let xact = Record::Shard(ShardRecord::Xact {
            v: 7, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Refuse,
            writes: vec![
                Share { kind: rtdb_format::log_record::shard::ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: Vec::new(), sections: Vec::new() },
                Share {
                    kind: rtdb_format::log_record::shard::ShareKind::Holder(rtdb_format::log_record::shard::HolderSlots {
                        held_at: Version(6), terminal_at: Version(9),
                    }),
                    hold: None, shard: ShardId(2), payload: Vec::new(), sections: Vec::new(),
                },
            ], scoped: None,
        });
        let digest = xact_control_digest(Version(7), 1, &[1, 2]);
        assert!(agrees(xact.clone(), &header(control(ControlKind::Xact, digest))));
        assert!(!agrees(xact, &header(control(ControlKind::Xact, xact_control_digest(Version(7), 1, &[1])))), "other participants");
        let copy = Record::Shard(ShardRecord::Copy { v: 7, kind: rtdb_format::log_record::shard::CopyKind::Void });
        assert_eq!(control_of(&copy), None);
        assert!(agrees(copy.clone(), &header(None)));
        assert!(!agrees(copy, &header(control(ControlKind::Mark, [7; 32]))), "CONTROL on a frame that is neither a Mark nor an Xact");
    }

    #[test]
    fn a_place_is_classified_unmasking_and_committing_beyond_erasure() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        let place = entry_of(Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [1, 0, 0, 0], end: None }], shard: ShardId(1), epoch: 1, seat: None }));
        assert!(!masking(&place.record).unwrap());
        assert!(commits_beyond_erasure(&place).unwrap());
    }

    #[test]
    fn an_adopted_tail_is_classified_unmasking_committing_beyond_erasure_and_gating_no_grant() {
        use rtdb_format::log_record::shard::{AdoptedTail, ShardId};
        let adopted = entry_of(Record::Shard(ShardRecord::Adopted { place: 4, from: ShardId(1), root: None, giver_cover: None, tail: AdoptedTail::Reference { first: 2, last: 3 } }));
        assert!(!masking(&adopted.record).unwrap());
        assert!(commits_beyond_erasure(&adopted).unwrap());
        assert!(!gates_shard_grants(&adopted).unwrap());
    }

    #[test]
    fn only_the_visible_class_of_global_records_gates_a_shard_grant() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        let place = entry_of(Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId::HOME, epoch: 0, seat: None }));
        assert!(gates_shard_grants(&place).unwrap());
        assert!(gates_shard_grants(&section_entry(&rtdb_history::lineage::Restored {
            cap: 4, position: Version(3), at: rtdb_value::coord::Lsn(10), root: [1; 32], kept: None, scope_change: None,
            previous_marker: None,
        })).unwrap());
        assert!(gates_shard_grants(&section_entry(&rtdb_fold_persisted::sections::Punctured {
            issuer: rtdb_value::coord::DatabaseId([1; 16]), erase: Version(3),
        })).unwrap());
        assert!(gates_shard_grants(&section_entry(&rtdb_fold_persisted::sections::HistoryFloorRaised {
            position: Version(3), time: 30,
        })).unwrap(), "a history floor raise is visible-class: no shard is granted above it before it folded it (A13)");
        for retention in [
            section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
            entry_of(Record::Beacon),
            entry_of(Record::Shard(ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 9, lease_v: 9, lease_t: 1, lease_r: 0, last_grant: rtdb_format::log_record::shard::LastGrant::Delta(Vec::new()), home_epoch: 0, fold: [0; 32] })),
            entry_of(Record::Shard(ShardRecord::Copy { v: 2, kind: rtdb_format::log_record::shard::CopyKind::Void })),
        ] {
            assert!(!gates_shard_grants(&retention).unwrap());
        }
    }

    #[test]
    fn the_cross_shard_records_fold_no_row_but_a_committed_share_and_gate_no_grant() {
        use rtdb_format::log_record::shard::{CopyKind, Share, ShardId, XactOutcome};
        let refused = ShardRecord::Xact { v: 7, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Refuse, writes: Vec::new(), scoped: None };
        let refuse_copy = ShardRecord::Copy { v: 7, kind: CopyKind::Refuse };
        let void_copy = ShardRecord::Copy { v: 7, kind: CopyKind::Void };
        let empty = ShardRecord::Copy { v: 7, kind: CopyKind::Xact { share: Vec::new(), sections: Vec::new() } };
        for record in [refused, refuse_copy, void_copy, empty] {
            let entry = entry_of(Record::Shard(record));
            assert!(!masking(&entry.record).unwrap());
            assert!(!commits_beyond_erasure(&entry).unwrap());
            assert!(!gates_shard_grants(&entry).unwrap());
        }
        let invalid_share = b"not-a-resolved-tx".to_vec();
        assert_eq!(share_transaction(ShareRef { payload: &invalid_share, sections: &[] }).unwrap_err().code.name, SHARD_SHARE_INVALID);
        let copy = entry_of(Record::Shard(ShardRecord::Copy { v: 7, kind: CopyKind::Xact { share: invalid_share.clone(), sections: Vec::new() } }));
        assert_eq!(masking(&copy.record).unwrap_err().code.name, SHARD_SHARE_INVALID, "a share is one resolved transaction");
        assert_eq!(commits_beyond_erasure(&copy).unwrap_err().code.name, SHARD_SHARE_INVALID);
        let xact = entry_of(Record::Shard(ShardRecord::Xact {
            v: 7, transaction: [1; 32], coordinator: ShardId(1), outcome: XactOutcome::Commit, writes: vec![Share { kind: rtdb_format::log_record::shard::ShareKind::Coordinator, hold: None, shard: ShardId(1), payload: invalid_share, sections: Vec::new() }],
            scoped: None,
        }));
        assert_eq!(masking(&xact.record).unwrap_err().code.name, SHARD_SHARE_INVALID, "an xact's shares are resolved transactions");
    }

    #[test]
    fn fence_intent_opens_only_as_untimed_placed_control() {
        let record = Record::Shard(ShardRecord::FenceIntent {
            batch: None,
            shard: rtdb_format::log_record::shard::ShardId(1), epoch: 7,
        });
        let bytes = encode_continuing(&record, &HistoryEntry::default()).unwrap();
        let decode = |stream, placed, time| {
            let header = FrameHeader::Continuing(ContinuingHeader {
                segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
                tenancy: None,
                time, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
                digest: [0; 32], placed, commitment: None,
            });
            decode_body(&bytes, &header, Lsn(1))
        };
        assert!(matches!(decode(FrameStream::Control, true, ContinuingTime::Untimed).unwrap(),
            OpenedBody::Shard(ShardRecord::FenceIntent { epoch: 7, .. })));
        for (stream, placed, time) in [
            (FrameStream::Home, true, ContinuingTime::Untimed),
            (FrameStream::Control, false, ContinuingTime::Untimed),
            (FrameStream::Control, true, ContinuingTime::Committed(Timestamp(42))),
        ] {
            assert!(matches!(decode(stream, placed, time), Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
    }

    #[test]
    fn owner_loss_decision_opens_only_as_untimed_placed_control() {
        use rtdb_format::log_record::shard::{LossDecision, LossRefutation, ShardId};

        let decision = ShardRecord::LossOwnerDecided {
            batch: uuid::Uuid::from_u128(42), shard: ShardId(1), outcome: LossDecision::Refuted(LossRefutation::Quorum),
        };
        let bytes = encode_continuing(&Record::Shard(decision.clone()), &HistoryEntry::default()).unwrap();
        let decode = |stream, placed, time| {
            let header = FrameHeader::Continuing(ContinuingHeader {
                segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
                tenancy: None, time, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
                digest: [0; 32], placed, commitment: None,
            });
            decode_body(&bytes, &header, Lsn(1))
        };
        assert!(matches!(decode(FrameStream::Control, true, ContinuingTime::Untimed).unwrap(),
            OpenedBody::Shard(record) if record == decision));
        for (stream, placed, time) in [
            (FrameStream::Home, true, ContinuingTime::Untimed),
            (FrameStream::Control, false, ContinuingTime::Untimed),
            (FrameStream::Control, true, ContinuingTime::Committed(Timestamp(42))),
        ] {
            assert!(matches!(decode(stream, placed, time), Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
    }

    #[test]
    fn checked_cutover_opens_only_with_its_signed_time_on_home_data() {
        let time = Timestamp(42);
        let record = Record::Shard(ShardRecord::CutoverChecked { time });
        let bytes = encode_continuing(&record, &HistoryEntry::default()).unwrap();
        let decode = |stream, placed, time| {
            let header = FrameHeader::Continuing(ContinuingHeader {
                segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
                tenancy: None,
                time, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
                digest: [0; 32], placed, commitment: None,
            });
            decode_body(&bytes, &header, Lsn(1))
        };
        for placed in [true, false] {
            assert!(matches!(decode(FrameStream::Home, placed, ContinuingTime::Committed(time)).unwrap(),
                OpenedBody::Shard(ShardRecord::CutoverChecked { time: observed }) if observed == time));
        }
        for (stream, placed, header_time) in [
            (FrameStream::Home, true, ContinuingTime::Untimed),
            (FrameStream::Home, true, ContinuingTime::Committed(Timestamp(41))),
            (FrameStream::Control, true, ContinuingTime::Committed(time)),
        ] {
            assert!(matches!(decode(stream, placed, header_time), Err(error) if error.code == rtdb_log::errors::LOG_CORRUPTED));
        }
    }

    #[test]
    fn control_body_requires_a_placement_record_and_the_matching_commitment() {
        use rtdb_format::log_record::shard::{LastGrant, PlaceRange, ShardId};
        use rtdb_history::frame_header::{ContinuingHeader, HeaderCommitment};

        let header = |stream, commitment| FrameHeader::Continuing(ContinuingHeader {
            segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Untimed, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
            digest: [0; 32], placed: true, commitment,
        });
        let lease = Record::Shard(ShardRecord::Lease {
            lease_v: 20, lease_t: 30, lease_r: 0, issued: vec![], home_epoch: 1, tenure_from: Some(5),
        });
        let lease_bytes = encode_continuing(&lease, &HistoryEntry::default()).unwrap();
        assert!(matches!(decode_body(&lease_bytes, &header(FrameStream::Control, None), Lsn(1)).unwrap(),
            OpenedBody::Shard(ShardRecord::Lease { .. })));
        assert!(decode_body(&lease_bytes, &header(FrameStream::Home, None), Lsn(1)).is_err());

        let mark = Record::Shard(ShardRecord::Mark {
            w: 6, lease_v: 0, lease_t: 0, lease_r: 0, last_grant: LastGrant::Delta(vec![]),
            issued: vec![], home_epoch: 1, fold: [1; 32], time_floor: None, tenure_from: None,
        });
        let commitment = control_of(&mark).map(HeaderCommitment::Control);
        let mark_bytes = encode_continuing(&mark, &HistoryEntry::default()).unwrap();
        assert!(decode_body(&mark_bytes, &header(FrameStream::Control, commitment), Lsn(1)).is_ok());
        assert!(decode_body(&mark_bytes, &header(FrameStream::Control, None), Lsn(1)).is_err());
        assert!(decode_body(&lease_bytes, &header(FrameStream::Control, commitment), Lsn(1)).is_err());

        let place = Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [1, 0, 0, 0], end: None }],
            shard: ShardId(1), epoch: 1, seat: None });
        let place = encode_continuing(&place, &HistoryEntry::default()).unwrap();
        assert!(decode_body(&place, &header(FrameStream::Control, None), Lsn(1)).is_err());
    }

    #[test]
    fn cutover_classifies_kindless_retained_data_without_decoding_it_for_replay() {
        let mut legacy = vec![0xa2, 0x03, 40, 0x08, 10, 0x12, 32];
        legacy.extend([4; 32]);
        legacy.extend([0x18, 1, 0x22, 0]);
        let section = rtdb_value::schema::Framed::from_parts(
            ShardRecord::NAME.into(), ShardRecord::ID, legacy,
        );
        let bytes = HistoryEntry::new(vec![section]).unwrap().encode().unwrap();
        let header = |stream| FrameHeader::Continuing(ContinuingHeader {
            segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time: ContinuingTime::Untimed, coordinates: FrameCoordinates { stream, ..FrameCoordinates::default() },
            digest: [0; 32], placed: true, commitment: None,
        });
        let owner = FrameStream::Shard { shard: 1_u32.try_into().unwrap(), epoch: 5, home_epoch: 3 };
        let kindless = XactCutoverScan::KindAbsent { coordinator: rtdb_format::log_record::shard::ShardId::HOME, v: 10 };
        assert_eq!(classify_cutover_body(&bytes, &header(FrameStream::Home), Lsn(11)).unwrap(), kindless);
        for (stream, at) in [(FrameStream::Control, Lsn(11)), (owner, Lsn(11)), (FrameStream::Home, Lsn(12))] {
            assert_eq!(classify_cutover_body(&bytes, &header(stream), at).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        }
        let copied = |version: u64| [version.to_be_bytes().as_slice(), &bytes].concat();
        assert_eq!(scan_copied_xact_cutover(&copied(11)).unwrap(), kindless);
        assert_eq!(scan_copied_xact_cutover(&copied(12)).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn held_opens_only_as_a_timed_placed_data_frame() {
        use rtdb_format::log_record::shard::ShardId;
        use rtdb_history::frame_header::{ControlCommitment, ControlKind, HeaderCommitment};

        let held = ShardRecord::Held { hold: None,
            v: 10, coordinator: ShardId(2), coordinator_epoch: 7, transaction: [4; 32], terminal_at: 12, terminal_time: rtdb_value::timestamp::Timestamp(60),
        };
        let record = Record::Shard(held.clone());
        let bytes = encode_continuing(&record, &HistoryEntry::default()).unwrap();
        let time = ContinuingTime::Committed(rtdb_value::timestamp::Timestamp(50));
        let header = |stream, placed, time, commitment| FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time, coordinates: FrameCoordinates { stream, offset: 4, ordinal: 0 }, digest: [0; 32], placed, commitment,
        });
        let owner = FrameStream::Shard { shard: 1_u32.try_into().unwrap(), epoch: 5, home_epoch: 3 };
        for stream in [FrameStream::Home, owner] {
            let header = header(stream, true, time, None);
            let agrees = |at| agrees_with_header(uuid::Uuid::from_u128(1), at, WriterEpoch(5), &OpenedBody::Shard(held.clone()),
                &header, || [0; 32], |_| Ok([0; 32])).unwrap();
            assert!(matches!(decode_body(&bytes, &header, Lsn(5)).unwrap(), OpenedBody::Shard(operation) if operation == held));
            assert!(agrees(5));
            for at in [6, 7] {
                assert_eq!(decode_body(&bytes, &header, Lsn(at)).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
                assert!(!agrees(at));
            }
        }
        let commitment = HeaderCommitment::Control(ControlCommitment { kind: ControlKind::Xact, digest: [1; 32] });
        for header in [
            header(FrameStream::Control, true, time, None),
            header(FrameStream::Home, false, time, None),
            header(FrameStream::Home, true, ContinuingTime::Untimed, None),
            header(FrameStream::Home, true, time, Some(commitment)),
        ] {
            assert_eq!(decode_body(&bytes, &header, Lsn(5)).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        }
        assert!(!masking(&record).unwrap());
        assert_eq!(held.share_of(), None);
    }

    #[test]
    fn timed_xact_terminal_keeps_the_granted_time_and_requires_placed_data_above_the_decision() {
        use rtdb_format::log_record::shard::CopyKind;

        let coordinates = FrameCoordinates { stream: FrameStream::Home, offset: 4, ordinal: 0 };
        let term_at = Lsn(8);
        let time = Timestamp(80);
        let committed = ContinuingTime::Committed(time);
        let record = Record::Shard(ShardRecord::Copy { v: 10, kind: CopyKind::Xact {
            share: vec![], sections: vec![],
        } });
        let bytes = encode_continuing(&record, &HistoryEntry::default()).unwrap();
        let header = |coordinates, placed, time| FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time, coordinates, placed, digest: [0; 32], commitment: None,
        });
        let control = FrameCoordinates { stream: FrameStream::Control, ..coordinates };
        assert_eq!(placed_xact_time(&record, true, coordinates, term_at, Some(time)).unwrap(), Some(committed));
        assert!(matches!(decode_body(&bytes, &header(coordinates, true, committed), term_at).unwrap(),
            OpenedBody::Shard(ShardRecord::Copy { v: 10, .. })));
        for (coordinates, placed, at, header_time) in [
            (coordinates, true, Lsn(7), committed),
            (coordinates, false, term_at, committed),
            (control, true, term_at, committed),
            (coordinates, true, term_at, ContinuingTime::Pending(time)),
        ] {
            assert_eq!(decode_body(&bytes, &header(coordinates, placed, header_time), at).unwrap_err().code,
                rtdb_log::errors::LOG_CORRUPTED);
        }
        assert_eq!(placed_xact_time(&record, true, coordinates, Lsn(7), Some(time)).unwrap_err().code,
            crate::errors::SHARD_FRAME_UNSUPPORTED);
        assert!(decode_body(&bytes, &header(coordinates, true, ContinuingTime::Untimed), term_at).is_ok());
        assert_eq!(placed_xact_time(&Record::Beacon, true, coordinates, term_at, None).unwrap(), None);
        assert_eq!(placed_xact_time(&Record::Beacon, true, coordinates, term_at, Some(time)).unwrap_err().code,
            crate::errors::SHARD_FRAME_UNSUPPORTED);
    }

    #[test]
    fn xact_void_opens_only_on_the_coordinator_data_stream_above_the_decision_slot() {
        use rtdb_format::log_record::shard::{ShardId, XactOutcome};
        use rtdb_history::frame_header::HeaderCommitment;

        let owner = |id: u32| FrameStream::Shard { shard: id.try_into().unwrap(), epoch: 5, home_epoch: 3 };
        for (coordinator, stream, wrong_stream) in [
            (ShardId::HOME, FrameStream::Home, owner(1)),
            (ShardId(1), owner(1), FrameStream::Home),
        ] {
            let record = Record::Shard(ShardRecord::Xact {
                v: 10, transaction: [4; 32], coordinator, outcome: XactOutcome::Void,
                writes: vec![Share { kind: rtdb_format::log_record::shard::ShareKind::Coordinator, hold: None, shard: coordinator, payload: vec![], sections: vec![] }], scoped: None,
            });
            let bytes = encode_continuing(&record, &HistoryEntry::default()).unwrap();
            let commitment = control_of(&record).map(HeaderCommitment::Control);
            let header = |stream, placed| FrameHeader::Continuing(ContinuingHeader { segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
                tenancy: None,
                time: ContinuingTime::Untimed, coordinates: FrameCoordinates { stream, offset: 4, ordinal: 0 },
                digest: [0; 32], placed, commitment,
            });
            assert!(matches!(decode_body(&bytes, &header(stream, true), Lsn(8)).unwrap(),
                OpenedBody::Shard(operation) if operation.share_of().is_none()));
            for (header, lsn) in [
                (header(stream, true), Lsn(7)),
                (header(wrong_stream, true), Lsn(8)),
                (header(FrameStream::Control, true), Lsn(8)),
                (header(stream, false), Lsn(8)),
            ] {
                assert_eq!(decode_body(&bytes, &header, lsn).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
            }
        }
    }

    #[test]
    fn a_control_mark_authenticates_the_composed_line_time() {
        use rtdb_format::log_record::shard::LastGrant;
        use rtdb_history::frame_header::HeaderCommitment;
        use rtdb_value::timestamp::Timestamp;

        let expected = ContinuingTime::Committed(Timestamp(-20));
        let mark = |time_floor| ShardRecord::Mark {
            w: 6, lease_v: 0, lease_t: 0, lease_r: 0, last_grant: LastGrant::Delta(vec![]),
            issued: vec![], home_epoch: 1, fold: [1; 32], time_floor, tenure_from: None,
        };
        let timed = mark(Some(-20));
        let unknown = mark(None);
        assert_eq!(shard_header_time(&timed, FrameStream::Control), expected);
        assert_eq!(shard_header_time(&unknown, FrameStream::Control), ContinuingTime::Untimed);
        assert_eq!(shard_header_time(&timed, FrameStream::Home), ContinuingTime::Untimed);

        let payload = |mark| encode_continuing(&Record::Shard(mark), &HistoryEntry::default()).unwrap();
        let header = |time| FrameHeader::Continuing(ContinuingHeader {
            segment: logkeeper_contract::SegmentId(0), idle_rounds: Vec::new(),
            tenancy: None,
            time, coordinates: FrameCoordinates { stream: FrameStream::Control, ..FrameCoordinates::default() },
            digest: [0; 32], placed: true, commitment: shard_control(&timed).map(HeaderCommitment::Control),
        });
        let bytes = payload(timed.clone());
        let committed = header(expected);
        assert_eq!(committed.system_time(), Some(Timestamp(-20)));
        assert!(decode_body(&bytes, &committed, Lsn(1)).is_ok());
        assert!(decode_body(&bytes, &header(ContinuingTime::Untimed), Lsn(1)).is_ok());
        assert!(decode_body(&payload(unknown), &committed, Lsn(1)).is_err());
        assert_eq!(decode_body(&bytes, &header(ContinuingTime::Committed(Timestamp(-21))), Lsn(1)).unwrap_err().code,
            rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn stage_2_s_records_mask_nothing_and_commit_more_than_an_erase() {
        use rtdb_format::log_record::shard::{ShardId, ShardRecord};
        let database = uuid::Uuid::from_u128(1);
        for record in [
            ShardRecord::Prepare { shard: ShardId(1), database, capacity: 16 }, ShardRecord::Stream { shard: ShardId(1), database },
            ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 9, lease_v: 9, lease_t: 1, lease_r: 0, last_grant: rtdb_format::log_record::shard::LastGrant::Delta(Vec::new()), home_epoch: 0, fold: [0; 32] },
        ] {
            let entry = entry_of(Record::Shard(record));
            assert!(!masking(&entry.record).unwrap());
            assert!(commits_beyond_erasure(&entry).unwrap());
        }
        let stream = entry_of(Record::Shard(ShardRecord::Stream { shard: ShardId(1), database }));
        assert!(gates_shard_grants(&stream).unwrap(), "a stream's move is placement, of the visible class (V6)");
    }

    #[test]
    fn a_tail_of_flushes_and_a_history_window_narrowing_leaves_an_older_committed_head_serving_and_an_applied_notice_does_not() {
        let committed = 10;
        let last_masking = |tail: &[Entry<Record>]| (committed + 1..).zip(tail)
            .filter(|(_, entry)| sections_masking(&entry.sections).unwrap() || masking(&entry.record).unwrap())
            .map(|(at, _)| at)
            .last()
            .unwrap_or(committed - 1);
        let floor_raises = [
            section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
            section_entry(&rtdb_fold_persisted::sections::FlushCut { through_tx: Version(11), seal: [0; BATCH_SEAL_BYTES] }),
            section_entry(&root_publish()),
        ];
        let head = QuorumHead { head: Lsn(committed + 3), last_masking: Lsn(last_masking(&floor_raises)) };
        assert!(head.agrees_through(Lsn(committed)).unwrap());

        let tail = [
            section_entry(&rtdb_fold_persisted::sections::HistoryWindow { micros: 1 }),
            section_entry(&rtdb_history::lineage::Restored {
                cap: 4, position: rtdb_value::coord::Version(3), at: rtdb_value::coord::Lsn(10), root: [1; 32], kept: None, scope_change: None,
                previous_marker: None,
            }),
        ];
        let head = QuorumHead { head: Lsn(committed + 2), last_masking: Lsn(last_masking(&tail)) };
        assert!(!head.agrees_through(Lsn(committed)).unwrap());
    }

    /// R79 §6: the Mark fold's incarnation is the `Restored` marker's home log position with its cap and its own version,
    /// exactly the control fields its header commits to and Bijection's lineage opens (`restored_control_fields`).
    #[test]
    fn the_fold_s_incarnation_is_the_restored_marker_s_header_fields() {
        let entry = section_entry(&rtdb_history::lineage::Restored {
            cap: 4, position: Version(30), at: rtdb_value::coord::Lsn(46), root: [1; 32], kept: None, scope_change: None,
            previous_marker: None,
        });
        let fields = restored_control_fields(Lsn(47), FrameCoordinates::aligned(3), &entry.sections).unwrap().unwrap();
        assert_eq!(
            rtdb_history::mark_fold::Incarnation::of_restored(&fields),
            rtdb_history::mark_fold::Incarnation { marker_lsn: 47, cap_version: 30, marker_version: 50 },
            "the incarnation id is the marker's log position, not its version",
        );
    }

    fn root_publish() -> rtdb_fold_persisted::sections::RootPublish {
        rtdb_fold_persisted::sections::RootPublish(rtdb_fold_persisted::catalog::publish::RootPublish {
            frontier: rtdb_value::coord::Version(1), through: rtdb_value::coord::Lsn(1), root: [1; 32], codec: 0, chain: [2; 32], fold: [3; 32],
            t_through: rtdb_value::timestamp::Timestamp(4),
            reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
            writer_history_floor: 0,
        })
    }
}

/// The transaction a frame carries: its own, or the share of a cross-shard transaction it folds.
pub fn frame_transaction(
    record: &rtdb_format::log_record::Record, sections: &rtdb_history::Entry,
) -> Result<Option<crate::transact::ResolvedTransact>> {
    Ok(match TransactionRecord::from_entry(sections)? {
        Some(TransactionRecord::Tx(tx)) => Some(tx),
        None => match record {
            rtdb_format::log_record::Record::Shard(record) => match record.share_of() {
                Some((_, share)) => {
                    let TransactionRecord::Tx(tx) = share_transaction(share)?;
                    Some(tx)
                }
                None => None,
            },
            _ => None,
        },
    })
}
