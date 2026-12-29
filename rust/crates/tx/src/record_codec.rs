//! The passive codec between a writer's records and the frames of its log.
//!
//! It holds what a database's frames are read and written under: the protection of its records, the facts that their
//! headers assert, and the birth of its log. It has no seat, no reader and no memory of what was appended. A caller names
//! the position, the place on the version line and the generation of each frame, and sends the frame itself. The segment
//! that a header names is the one of that generation, so such a frame goes out with `Writer::append_on`.

use std::sync::Arc;

use bytes::Bytes;
use rtdb_domain::{lapse::{ClockBounds, DurableTimeFact, SafeLowerBound, WitnessedLower}, time::TimeWindow};
use rtdb_format_keys::log_record::RecordFacts;
use rtdb_frame_evidence::{
    frame_facts::FrameFacts,
    frame_header::{
        ContinuingHeader, ContinuingTime, FrameAddress, FrameCoordinates, FrameHeader, FrameOpening, HeaderCommitment,
        HeaderInput, RestoredControlFields, RestoredRecordOpening, commitment,
    },
    stored_frame::StoredFrame,
};
use rtdb_history::lineage::ForkedBirth;
use rtdb_log::{DurableRoot, Frame, MAX_APPEND_BYTES, SegmentId, errors};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, Lsn, WriterEpoch};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;
use zeroize::Zeroizing;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec_step;
#[cfg(any(test, feature = "test-support"))]
#[allow(clippy::indexing_slicing, reason = "The loop stays inside the eight-byte position prefix.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fixture_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_frame;

use codec_step::{Carriage, CoordinateReader};
use record_frame::MAX_DECODED_RECORD_BYTES;

/// The most bytes that one record may take as it is stored.
const PAYLOAD_BYTES: usize = 4 * 1024 * 1024;
const _: () = assert!(PAYLOAD_BYTES <= MAX_APPEND_BYTES);

/// The part of [`PAYLOAD_BYTES`] for the record itself. The rest is for the entry's tag, epoch and witnesses and for the
/// frame's opening and seal.
const RECORD_ROOM: usize = PAYLOAD_BYTES - 64 * 1024;

/// One framed log entry carrying its decoded record.
pub struct Entry<R> {
    pub epoch: WriterEpoch,
    pub record: R,
    pub fork: Option<ForkedBirth>,
    pub sections: rtdb_history::Entry,
    /// What the log's time said after an earlier append, folded into this entry: read on decode, and set on encode to
    /// what the caller folds.
    pub witnessed: Vec<FoldedWitness>,
    /// Where the frame sits on the version line, which its header carries: read on decode, and set on encode.
    pub coordinates: FrameCoordinates,
}

/// A bound on trusted time that a writer folded into its log. The backend applied every clock allowance before the writer
/// recorded it, so replay gives the same bound whatever the allowances are later.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FoldedWitness {
    /// The last position that was committed when the time was asked, or the position of the Beacon that records it.
    pub through: Lsn,
    lower: SafeLowerBound,
    /// The same bound, as the fold of a database keeps it.
    fact: DurableTimeFact,
    /// The upper end of the same reading. Nothing decides by it.
    upper_us: i64,
}

impl FoldedWitness {
    /// A reading asked for after `through` was committed.
    pub fn sampled(through: Lsn, window: TimeWindow) -> Option<Self> {
        Self::restored(through, window.lower().bound_us(), window.upper().0)
    }

    fn restored(through: Lsn, lower_us: i64, upper_us: i64) -> Option<Self> {
        if !codec_step::ordered_window(lower_us, upper_us) { return None; }
        let bounds = ClockBounds::DEFAULT;
        Some(Self {
            through, lower: SafeLowerBound::from_widened(lower_us, bounds)?,
            fact: DurableTimeFact::from_persisted(lower_us, None, bounds)?, upper_us,
        })
    }

    pub const fn durable_fact(&self) -> DurableTimeFact { self.fact }

    pub const fn safe_lower(&self) -> SafeLowerBound { self.lower }

    pub const fn witnessed_lower(&self) -> WitnessedLower { WitnessedLower::from_durable_fact(self.fact) }

    pub const fn upper(&self) -> Timestamp { Timestamp(self.upper_us) }

    fn wire(&self) -> record_frame::Witness {
        codec_step::witness_row(self.through.0, self.fact.safe_lower_us(), self.upper_us)
    }
}

type EncodeHeader<'a> = &'a (dyn Fn([u8; 32]) -> Result<FrameHeader> + Sync);
type EncodeRestored<'a> = &'a (dyn Fn([u8; 32], [u8; 32]) -> Result<FrameHeader> + Sync);

/// A header builder, which the protection calls with commitments from the payload that it sealed.
pub enum SealHeader<'a> {
    Continuing(EncodeHeader<'a>),
    Genesis { encode: EncodeHeader<'a> },
    Restored { fields: RestoredControlFields, encode: EncodeRestored<'a> },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum OpeningPurpose {
    Read,
    OrderedReplay,
}

/// A position that an installed root covers, so its record may be erased.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReleasedRecord(Lsn);

impl ReleasedRecord {
    pub fn under(root: &DurableRoot, database: DatabaseId, at: Lsn) -> Option<Self> {
        let cursor = root.cursor();
        codec_step::releases_record(cursor.database() == database, at.0, cursor.through().0).then_some(Self(at))
    }

    pub fn at(self) -> Lsn { self.0 }
}

/// Seals and opens the bodies of one database's records.
#[async_trait::async_trait]
pub trait RecordProtection: Send + Sync {
    fn coordinates(&self, header: &FrameHeader) -> Result<FrameCoordinates> { header.coordinates() }

    fn validate_retained_operation(
        &self, _: &rtdb_format_keys::log_record::Record, _: &FrameHeader, _: Lsn,
    ) -> Result<()> {
        Err(rtdb_format_keys::log_record::extension_unsupported())
    }

    async fn seal(
        &self, at: Lsn, address: FrameAddress, header: SealHeader<'_>, plain: &[u8],
    ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)>;

    /// `None` where the key of the record was erased. A body that does not open its commitment is refused, never `None`.
    async fn open(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], facts: &dyn RecordFacts, purpose: OpeningPurpose,
    ) -> Result<Option<Bytes>>;

    /// Recovers the keyless [`RestoredRecordOpening`] of a committed restore with its record key.
    async fn open_restore_opening(
        &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], facts: &dyn RecordFacts,
    ) -> Result<Option<RestoredRecordOpening>>;

    /// Erases the record that `released` lets go, whose keyring unit `opening` names (SHARD-v1 §11 F3).
    async fn puncture(
        &self, released: ReleasedRecord, opening: &FrameOpening, sealed: &[u8], facts: &dyn RecordFacts,
    ) -> Result<()>;
}

/// What needs an interpreter that this process does not have.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtensionKind {
    Frame,
    Record,
}

impl ExtensionKind {
    pub fn from_anomaly(error: &Anomaly) -> Option<Self> {
        codec_step::extension_kind(
            error.code == rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED,
            error.code == rtdb_format_keys::errors::RECORD_EXTENSION_UNSUPPORTED,
            Self::Frame, Self::Record,
        )
    }

    pub fn anomaly(self) -> Anomaly {
        match self {
            Self::Frame => rtdb_frame_evidence::frame_header::extension_unsupported(),
            Self::Record => rtdb_format_keys::log_record::extension_unsupported(),
        }
    }
}

/// Where one frame goes, frozen before its encoding leaves the writer.
#[derive(Clone)]
pub struct FrameSlot {
    pub at: Lsn,
    pub coordinates: FrameCoordinates,
    /// The segment of the generation that the frame is appended under (`rtdb_log::Generation::segment`).
    pub segment: SegmentId,
    pub witnessed: Vec<FoldedWitness>,
}

/// A frame to append, with what its writer keeps of it.
#[derive(Debug, PartialEq, Eq)]
pub struct PreparedFrame {
    pub frame: Frame,
    pub digest: [u8; 32],
    pub witnessed: Vec<FoldedWitness>,
    pub restore_opening: Option<RestoredRecordOpening>,
}

impl PreparedFrame {
    /// The bytes that the frame's record holds of the log.
    pub fn charge(&self) -> u64 { codec_step::retained_charge(self.frame.body.len()) }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Framed {
    pub epoch: WriterEpoch,
    /// Its writer's word that the record hides something that an earlier one shows.
    pub masking: bool,
    pub witnessed: Vec<FoldedWitness>,
    pub record: Vec<u8>,
}

/// An opened frame, before its record is interpreted.
pub(crate) struct OpenedFrame {
    pub header: FrameHeader,
    pub coordinates: FrameCoordinates,
    pub framed: Framed,
    pub charge: u64,
}

#[derive(Clone)]
pub struct RecordCodec {
    database: Uuid,
    cell: Option<Arc<str>>,
    protection: Option<Arc<dyn RecordProtection>>,
    frame_facts: &'static dyn FrameFacts,
    record_facts: &'static dyn RecordFacts,
    fork_birth: Option<ForkedBirth>,
}

impl RecordCodec {
    pub fn aligned(database: Uuid) -> Self {
        Self::new(database, &rtdb_frame_evidence::frame_facts::AlignedFacts, &rtdb_format_keys::log_record::AlignedRecordFacts)
    }

    pub fn new(database: Uuid, frame_facts: &'static dyn FrameFacts, record_facts: &'static dyn RecordFacts) -> Self {
        Self { database, cell: None, protection: None, frame_facts, record_facts, fork_birth: None }
    }

    pub fn with_record_protection(self, protection: Arc<dyn RecordProtection>) -> Self {
        Self { protection: Some(protection), ..self }
    }

    /// Checks the trust observations in the log against the cell that serves it.
    pub fn in_cell(self, cell: &str) -> Self { Self { cell: Some(cell.into()), ..self } }

    /// The registered birth that the log's genesis states.
    pub fn with_fork_birth(self, birth: ForkedBirth) -> Self { Self { fork_birth: Some(birth), ..self } }

    pub fn database(&self) -> Uuid { self.database }
    pub fn database_id(&self) -> DatabaseId { DatabaseId::from_uuid(self.database) }
    pub fn cell(&self) -> Option<&str> { self.cell.as_deref() }
    pub fn facts(&self) -> &'static dyn FrameFacts { self.frame_facts }
    pub fn record_facts(&self) -> &'static dyn RecordFacts { self.record_facts }
    pub fn fork_birth(&self) -> Option<ForkedBirth> { self.fork_birth }
    pub fn protection(&self) -> Option<Arc<dyn RecordProtection>> { self.protection.clone() }

    fn protected(&self) -> Result<&dyn RecordProtection> {
        self.protection.as_deref()
            .ok_or_else(|| Anomaly::from_code(errors::RECORD_OPENING, "The records of this log have no protection here"))
    }

    /// Seals `record`, a writer's encoded record, under `epoch`. `masking` is the writer's classification of the record,
    /// which the frame carries under its seal.
    pub async fn seal(
        &self, slot: FrameSlot, epoch: WriterEpoch, record: &[u8], masking: bool, header: HeaderInput,
    ) -> Result<PreparedFrame> {
        let FrameSlot { at, coordinates, segment, witnessed } = slot;
        let plain = frame_payload(epoch, record, &witnessed, masking)?;
        let protection = self.protected()?;
        let address = coordinates.address(at)?;
        let continuing = move |time, digest, commitment| FrameHeader::Continuing(ContinuingHeader {
            segment, idle_rounds: Vec::new(), time, coordinates, digest, commitment,
        });
        let (opening, ciphertext, restore_opening) = match header {
            HeaderInput::Genesis { birth } => {
                let encode = move |digest| Ok(FrameHeader::Genesis { segment, birth, coordinates, digest });
                protection.seal(at, address, SealHeader::Genesis { encode: &encode }, &plain).await?
            }
            // Only keepers can sign the rounds that an idle bound stands on, and the log keeps them to itself.
            HeaderInput::Continuing { time: ContinuingTime::Idle(_), .. } => return Err(invalid_entry()),
            HeaderInput::Continuing { time, decision } => {
                let encode = move |digest| Ok(continuing(time, digest, commitment::of_decision(decision)));
                protection.seal(at, address, SealHeader::Continuing(&encode), &plain).await?
            }
            HeaderInput::Restored { fields } => {
                let encode = move |digest, restore|
                    Ok(continuing(ContinuingTime::Untimed, digest, Some(HeaderCommitment::Restore(restore))));
                protection.seal(at, address, SealHeader::Restored { fields, encode: &encode }, &plain).await?
            }
        };
        let digest = opening.header.digest();
        let body = StoredFrame { opening, ciphertext }.encode()?;
        let cut = Cut { database: self.database_id(), version: coordinates.version(at)? };
        Ok(PreparedFrame { frame: Frame { cut, epoch, body }, digest, witnessed, restore_opening })
    }

    fn coordinates(&self, header: &FrameHeader) -> Result<FrameCoordinates> {
        // A bound that only keepers can prove is not taken from a writer.
        match codec_step::coordinate_reader(header.idle_witness().is_some(), self.protection.as_ref()) {
            CoordinateReader::RejectIdle => Err(corrupted("A frame states an idle bound that its log cannot prove")),
            CoordinateReader::Protected(protection) => protection.coordinates(header),
            CoordinateReader::Header => header.coordinates(),
        }
    }

    /// The stored opening of a frame of this database at `at`, whose place on the version line is the one the log gives it.
    fn stored(&self, at: Lsn, frame: &Frame) -> Result<(StoredFrame, FrameCoordinates)> {
        let stored = StoredFrame::decode(&frame.body)?;
        let header = &stored.opening.header;
        let coordinates = self.coordinates(header)?;
        let derived = if frame.cut.database == self.database_id() { Some(coordinates.version(at)?.0) } else { None };
        if !codec_step::placed_at(derived, frame.cut.version.0) {
            return Err(corrupted("A frame's header places it elsewhere than its log does"));
        }
        Ok((stored, coordinates))
    }

    /// Opens a frame that the log delivered at `at`. `None` where the key of its record was erased.
    pub(crate) async fn open(&self, at: Lsn, frame: &Frame, purpose: OpeningPurpose) -> Result<Option<OpenedFrame>> {
        let (stored, coordinates) = self.stored(at, frame)?;
        let commit = stored.opening.commitment()?;
        let opened = self.protected()?
            .open(at, &stored.opening, &commit, &stored.ciphertext, self.record_facts, purpose).await?;
        let Some(plain) = opened else { return Ok(None) };
        let framed = unframe_payload(&plain)?;
        if !codec_step::writer_matches(framed.epoch.0, frame.epoch.0) { return Err(corrupted("A frame's record names another writer than its log does")); }
        let charge = codec_step::retained_charge(frame.body.len());
        Ok(Some(OpenedFrame { header: stored.opening.header, coordinates, framed, charge }))
    }

    /// The frame with its plaintext in place of its ciphertext, for an image that must stay readable after the keys of its
    /// region are gone. `None` where the key of the record was erased. The image is as secret as the record, and nothing
    /// in it proves that the log held the record: its container authenticates it.
    pub async fn open_for_image(&self, at: Lsn, frame: &Frame) -> Result<Option<Zeroizing<Vec<u8>>>> {
        let (stored, _) = self.stored(at, frame)?;
        let commit = stored.opening.commitment()?;
        let opened = self.protected()?
            .open(at, &stored.opening, &commit, &stored.ciphertext, self.record_facts, OpeningPurpose::Read).await?;
        opened.map(|ciphertext| {
            Ok(Zeroizing::new(Vec::from(StoredFrame { opening: stored.opening, ciphertext }.encode()?)))
        }).transpose()
    }

    /// Reads what [`Self::open_for_image`] wrote for the record at `at`. It needs no key.
    pub(crate) fn open_image(&self, at: Lsn, image: &[u8]) -> Result<OpenedFrame> {
        let stored = StoredFrame::decode(&Bytes::copy_from_slice(image))?;
        let coordinates = self.coordinates(&stored.opening.header)?;
        coordinates.version(at)?;
        let framed = unframe_payload(&stored.ciphertext)?;
        Ok(OpenedFrame { header: stored.opening.header, coordinates, framed, charge: codec_step::retained_charge(image.len()) })
    }

    /// The keyless opening of the restore that `frame` records, if it records one that can still be opened.
    pub async fn open_restore_opening(&self, at: Lsn, frame: &Frame) -> Result<Option<RestoredRecordOpening>> {
        let (stored, _) = self.stored(at, frame)?;
        let commit = stored.opening.commitment()?;
        self.protected()?.open_restore_opening(at, &stored.opening, &commit, &stored.ciphertext, self.record_facts).await
    }

    /// Erases the record of `frame` at the position that `released` lets go.
    pub async fn puncture(&self, released: ReleasedRecord, frame: &Frame) -> Result<()> {
        let (stored, _) = self.stored(released.at(), frame)?;
        self.protected()?.puncture(released, &stored.opening, &stored.ciphertext, self.record_facts).await
    }

    /// Rechecks the positioned operation of a frame that was already opened.
    pub fn validate_retained_operation(
        &self, operation: &rtdb_format_keys::log_record::Record, header: &FrameHeader, at: Lsn,
    ) -> Result<()> {
        self.record_facts.require_extension()?;
        self.protection.as_ref().ok_or_else(rtdb_format_keys::log_record::extension_unsupported)?
            .validate_retained_operation(operation, header, at)
    }
}

/// The digest that a frame's header hides its record under. It does not open the record.
pub fn frame_digest(frame: &Frame) -> Result<[u8; 32]> {
    Ok(StoredFrame::decode(&frame.body)?.opening.header.digest())
}

/// The plaintext that a frame seals.
pub fn frame_payload(epoch: WriterEpoch, record: &[u8], witnessed: &[FoldedWitness], masking: bool) -> Result<Vec<u8>> {
    if !codec_step::within_room(record.len(), MAX_DECODED_RECORD_BYTES) { return Err(too_large(MAX_DECODED_RECORD_BYTES)); }
    let packed = if codec_step::try_compression(record.len(), PAYLOAD_BYTES) { Some(compress(record)?) } else { None };
    let rows: Vec<_> = witnessed.iter().map(FoldedWitness::wire).collect();
    let plain = record_frame::encode(masking, epoch.0, &rows, record, packed.as_deref()).ok_or_else(invalid_entry)?;
    if !codec_step::within_room(plain.len(), PAYLOAD_BYTES) { return Err(too_large(PAYLOAD_BYTES)); }
    Ok(plain)
}

pub fn unframe_payload(plain: &[u8]) -> Result<Framed> {
    let (masking, epoch, witnessed, record) = record_frame::decode(
        plain,
        |(at, lower, upper)| FoldedWitness::restored(Lsn(at), lower, upper),
        |encoded, length| zstd::bulk::decompress(encoded, length).ok(),
    ).map_err(|issue| match issue {
        record_frame::Issue::Entry => invalid_entry(),
        record_frame::Issue::Compression =>
            Anomaly::from_code(errors::LOG_RECORD_COMPRESSION, "Invalid compressed log record"),
    })?;
    Ok(Framed { epoch: WriterEpoch(epoch), masking, witnessed, record })
}

/// What a record has that no payload can carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordExcess {
    /// The bytes found: as stored, or before compression where that bound is the one that is passed.
    pub bytes: usize,
    /// The bytes of that kind that the record may have.
    pub room: usize,
    /// The bound that leaves this room.
    max: usize,
}

/// How far `record` is over what one payload can carry when `beside` more bytes go with it. It compresses as
/// [`frame_payload`] does, and only a record that does not fit as it is.
pub fn record_excess(record: &[u8], beside: usize) -> Result<Option<RecordExcess>> {
    let stored = codec_step::remaining_bytes(RECORD_ROOM, beside);
    let decoded = codec_step::remaining_bytes(MAX_DECODED_RECORD_BYTES, beside);
    match codec_step::carriage(record.len(), stored, decoded) {
        Carriage::Whole => return Ok(None),
        Carriage::Never => {
            return Ok(Some(RecordExcess { bytes: record.len(), room: decoded, max: MAX_DECODED_RECORD_BYTES }));
        }
        Carriage::Compressed => {}
    }
    let packed = compress(record)?.len();
    Ok((!codec_step::within_room(packed, stored)).then_some(RecordExcess { bytes: packed, room: stored, max: PAYLOAD_BYTES }))
}

/// Refuses a record that no payload can carry, before anything is staged on it or sent.
pub fn require_record_fits(record: &[u8]) -> Result<()> {
    record_excess(record, 0)?.map_or(Ok(()), |excess| Err(too_large(excess.max)))
}

/// What one record may still take before compression. A caller that knows a part of a record charges it here, so that a
/// record that cannot fit is refused before the rest of it is made. [`require_record_fits`] measures the whole.
pub struct RecordRoom(rtdb_storage_encoding::budget::ByteBudget);

impl RecordRoom {
    /// The bytes of a whole record before compression.
    pub const BYTES: usize = MAX_DECODED_RECORD_BYTES;

    /// The bytes of a whole record as it is stored.
    pub const STORED: usize = RECORD_ROOM;

    pub fn whole() -> Self { Self(rtdb_storage_encoding::budget::ByteBudget::new(MAX_DECODED_RECORD_BYTES as u64)) }

    pub fn take(&mut self, bytes: usize) -> Result<()> {
        if self.0.spend(bytes as u64) { return Ok(()); }
        Err(too_large(MAX_DECODED_RECORD_BYTES))
    }
}

fn compress(record: &[u8]) -> Result<Vec<u8>> {
    zstd::bulk::compress(record, 1).map_err(|error| Anomaly::from_code(errors::LOG_RECORD_COMPRESSION, error.to_string()))
}

fn too_large(max: usize) -> Anomaly {
    Anomaly::from_code(errors::RECORD_TOO_LARGE, format!("A log record is over the limit of {max} bytes"))
}

fn invalid_entry() -> Anomaly {
    Anomaly::from_code(errors::LOG_ENTRY, "A log entry's header is malformed")
}

fn corrupted(message: &'static str) -> Anomaly { Anomaly::from_code(errors::LOG_CORRUPTED, message) }

/// A protection that seals nothing and forgets the records it is told to. It opens what it sealed.
#[cfg(any(test, feature = "test-support"))]
pub mod fixture {
    use std::{collections::BTreeSet, sync::Mutex};

    use rtdb_frame_evidence::frame_header;

    use super::*;

    #[derive(Default)]
    pub struct PlainRecords(Mutex<BTreeSet<Lsn>>);

    impl PlainRecords {
        fn erased(&self, at: Lsn) -> bool { self.0.lock().unwrap().contains(&at) }
    }

    #[async_trait::async_trait]
    impl RecordProtection for PlainRecords {
        async fn seal(
            &self, at: Lsn, _: FrameAddress, header: SealHeader<'_>, plain: &[u8],
        ) -> Result<(FrameOpening, Bytes, Option<RestoredRecordOpening>)> {
            let salt = fixture_step::salt(at.0);
            let digest = frame_header::hiding_digest(&salt, plain);
            let (header, restored) = match header {
                SealHeader::Continuing(encode) | SealHeader::Genesis { encode } => (encode(digest)?, None),
                SealHeader::Restored { fields, encode } => {
                    let restored = RestoredRecordOpening { fields, salt: frame_header::restore_open_salt(&salt) };
                    (encode(digest, restored.digest()?)?, Some(restored))
                }
            };
            let record_leaf = frame_header::record_leaf(&salt, plain);
            Ok((FrameOpening { header, record_leaf }, Bytes::copy_from_slice(plain), restored))
        }

        async fn open(
            &self, at: Lsn, opening: &FrameOpening, commit: &[u8; 32], sealed: &[u8], _: &dyn RecordFacts, _: OpeningPurpose,
        ) -> Result<Option<Bytes>> {
            if self.erased(at) { return Ok(None); }
            if opening.commitment()? != *commit || !frame_header::verify_record_opening(opening, &fixture_step::salt(at.0), sealed) {
                return Err(Anomaly::from_code(rtdb_frame_evidence::errors::PLAIN_COMMITMENT, "The record is not the committed one"));
            }
            Ok(Some(Bytes::copy_from_slice(sealed)))
        }

        async fn open_restore_opening(
            &self, _: Lsn, _: &FrameOpening, _: &[u8; 32], _: &[u8], _: &dyn RecordFacts,
        ) -> Result<Option<RestoredRecordOpening>> {
            Ok(None)
        }

        async fn puncture(&self, released: ReleasedRecord, _: &FrameOpening, _: &[u8], _: &dyn RecordFacts) -> Result<()> {
            self.0.lock().unwrap().insert(released.at());
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn codec() -> RecordCodec {
        RecordCodec::aligned(Uuid::from_u128(7)).with_record_protection(Arc::new(fixture::PlainRecords::default()))
    }

    fn slot(at: u64) -> FrameSlot {
        let window = TimeWindow::from_bound(100, 9).unwrap();
        FrameSlot {
            at: Lsn(at), coordinates: FrameCoordinates::default(), segment: SegmentId(3),
            witnessed: vec![FoldedWitness::sampled(Lsn(at - 1), window).unwrap()],
        }
    }

    fn untimed() -> HeaderInput { HeaderInput::Continuing { time: ContinuingTime::Untimed, decision: None } }

    async fn prepared(at: u64) -> PreparedFrame {
        codec().seal(slot(at), WriterEpoch(4), b"record", true, untimed()).await.unwrap()
    }

    #[tokio::test]
    async fn a_sealed_frame_opens_only_as_what_the_log_says_of_it() {
        let PreparedFrame { frame, digest, witnessed, .. } = prepared(5).await;
        assert_eq!(frame_digest(&frame).unwrap(), digest);
        let opened = codec().open(Lsn(5), &frame, OpeningPurpose::Read).await.unwrap().unwrap();
        assert_eq!(opened.framed, Framed { epoch: WriterEpoch(4), masking: true, witnessed, record: b"record".to_vec() });
        assert_eq!(opened.charge, frame.body.len() as u64);
        let refused = async |at, frame: &Frame| codec().open(Lsn(at), frame, OpeningPurpose::Read).await.err().unwrap().code;
        assert_eq!(refused(6, &frame).await, errors::LOG_CORRUPTED);
        assert_eq!(refused(5, &Frame { epoch: WriterEpoch(5), ..frame.clone() }).await, errors::LOG_CORRUPTED);
        let foreign = Cut { database: DatabaseId([1; 16]), ..frame.cut };
        assert_eq!(refused(5, &Frame { cut: foreign, ..frame.clone() }).await, errors::LOG_CORRUPTED);
        let mut body = frame.body.to_vec();
        *body.last_mut().unwrap() ^= 1;
        assert_eq!(refused(5, &Frame { body: body.into(), ..frame }).await, rtdb_frame_evidence::errors::PLAIN_COMMITMENT);
    }

    #[tokio::test]
    async fn an_idle_bound_is_never_sealed_without_the_rounds_that_prove_it() {
        let idle = HeaderInput::Continuing { time: ContinuingTime::Idle(Timestamp(9)), decision: None };
        assert_eq!(codec().seal(slot(5), WriterEpoch(4), b"", false, idle).await.unwrap_err().code, errors::LOG_ENTRY);
    }

    #[test]
    fn a_record_that_compresses_fits_and_one_past_the_decoded_bound_never_does() {
        assert!(require_record_fits(&vec![42; 2 * PAYLOAD_BYTES]).is_ok());
        assert_eq!(require_record_fits(&vec![42; MAX_DECODED_RECORD_BYTES + 1]).unwrap_err().code, errors::RECORD_TOO_LARGE);
        let excess = record_excess(&vec![0; MAX_DECODED_RECORD_BYTES], 1024).unwrap().unwrap();
        assert_eq!(excess.room, MAX_DECODED_RECORD_BYTES - 1024);
        let mut room = RecordRoom::whole();
        room.take(RecordRoom::BYTES - 1).unwrap();
        assert!(room.take(2).is_err());
        room.take(1).unwrap();
    }
}
