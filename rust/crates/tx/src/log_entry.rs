//! The transaction's records as its log carries them: each [`Record`] encoded into a log entry, and classified masking or not.
//! The log band frames the bytes (`SegmentLog::frame`); what a record means is the writer's.

use rtdb_format::log_record::{Record, shard::ShardRecord};
use rtdb_fold_persisted::meta::FoldMetaEffect;
use {rtdb_value::coord::WriterEpoch, rtdb_log::segment_log::{SegmentLog, Entry, PreparedFrame, commitment::StoredFrame, opened_charge, unframe}};
use logkeeper_contract::Lsn;
use rtdb_log::frame_header::{FrameCoordinates, ContinuingTime, FrameHeader, HeaderInput};
use rtdb_format::schema::Schema;
use rtdb_history::{Entry as HistoryEntry, lineage::{Birth, ForkCatalog, ForkFilterOpening, ForkGenesis}};
use crate::transact::{Effect, TransactionRecord};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

/// The sections a writer will append in its singleton genesis.
pub enum GenesisAppend {
    Created,
    EmptyLoss,
    Forked { catalog: ForkCatalog, opening: Option<ForkFilterOpening> },
}

/// The verified plaintext layout selected by the signed frame header.
#[derive(Debug)]
pub enum OpenedBody {
    Created,
    EmptyLoss(rtdb_history::lineage::ForkedBirth),
    Forked { genesis: ForkGenesis, opening: Option<ForkFilterOpening> },
    Sections(HistoryEntry),
    Continuing(Record),
}

/// A database log read and written in the writer's records.
#[async_trait::async_trait]
pub trait RecordLog {
    /// `settled` is what a `Settle` takes hold of: the timed transaction's effects, which the record doesn't name.
    /// The entry takes the witnesses the log folds into it.
    /// A `RootPublish` carries none: its root was cut from the fold metadata before it, which replay checks it against
    /// after folding the entry's witness, so the next entry carries the witness instead.
    /// `stream` is the writer's map, which places the frame at `lsn` on the version line (SHARD-v1 §11 F2).
    async fn encode(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, settled: Option<&[Effect]>,
    ) -> Result<PreparedFrame>;

    /// As [`Self::encode`], at the `coordinates` the appender places the frame at: on home's multiplexed log in stage 1,
    /// another shard's stream or a version no aligned map names (SHARD-v1 §0, §11 F2).
    async fn encode_placed(
        &self, lsn: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>, settled: Option<&[Effect]>,
    ) -> Result<PreparedFrame>;

    /// Seals the first frame and its lineage sections under the signed birth.
    async fn encode_genesis(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, genesis: &GenesisAppend,
    ) -> Result<PreparedFrame>;

    fn decode(&self, at: Lsn, bytes: &[u8]) -> Result<Entry<Record>>;

    fn decode_charged(&self, lsn: Lsn, bytes: &[u8]) -> Result<(Entry<Record>, u64)> {
        Ok((self.decode(lsn, bytes)?, opened_charge(bytes)?))
    }
}

#[async_trait::async_trait]
impl RecordLog for SegmentLog {
    async fn encode(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, settled: Option<&[Effect]>,
    ) -> Result<PreparedFrame> {
        self.encode_placed(lsn, stream.require_aligned()?, entry, settled).await
    }

    async fn encode_placed(
        &self, lsn: Lsn, coordinates: FrameCoordinates, entry: &mut Entry<Record>, settled: Option<&[Effect]>,
    ) -> Result<PreparedFrame> {
        coordinates.version(lsn)?;
        let (payload, folds_witness, masks, header) = if !entry.sections.is_empty() {
            if !matches!(entry.record, Record::Beacon) {
                return Err(Anomaly::incorrect("rtdb.log/mixed-entry", "An entry cannot carry both sections and a legacy record"));
            }
            (entry.sections.encode()?, true, false, HeaderInput::Continuing(ContinuingTime::Untimed))
        } else {
            let masks = masking(&entry.record, settled)?;
            let folds_witness = !matches!(entry.record, Record::RootPublish(_));
            let header = match restored_control_fields(lsn.0, &entry.record) {
                Some(restore) => HeaderInput::Restored(restore),
                None => HeaderInput::Continuing(frame_time(&entry.record)?),
            };
            (entry.record.encode()?, folds_witness, masks, header)
        };
        let frame = self.frame(lsn, coordinates, entry.epoch, &payload, folds_witness, masks, header).await?;
        entry.witnessed = frame.witnessed.clone();
        entry.coordinates = coordinates;
        Ok(frame)
    }

    async fn encode_genesis(
        &self, lsn: Lsn, stream: FrameCoordinates, entry: &mut Entry<Record>, genesis: &GenesisAppend,
    ) -> Result<PreparedFrame> {
        let coordinates = stream.require_aligned()?;
        let (birth, fork, body, filter) = match genesis {
            GenesisAppend::Created => (
                Birth::Created { database: self.database.into(), writer_epoch: entry.epoch }, None, HistoryEntry::default(), None,
            ),
            GenesisAppend::EmptyLoss => {
                let birth = self.fork_birth().ok_or_else(|| Anomaly::fault("rtdb.log/fork-header", "The loss successor has no authenticated birth"))?;
                if !matches!(birth.origin(), rtdb_history::lineage::ForkOrigin::SucceedsLoss { start: rtdb_history::lineage::LossStart::Empty, .. }) {
                    return Err(invalid_genesis());
                }
                (Birth::Forked(birth), None, HistoryEntry::default(), None)
            }
            GenesisAppend::Forked { catalog, opening } => {
                let birth = self.fork_birth().ok_or_else(|| Anomaly::fault("rtdb.log/fork-header", "The fork has no authenticated parent cut"))?;
                let (fork, body) = ForkGenesis::encode(birth, *catalog, opening.as_ref())?;
                (Birth::Forked(birth), Some(fork), body, opening.as_ref().map(|opening| &opening.filter))
            }
        };
        let is_empty_loss = birth.forked().is_some_and(|fork| fork.point().is_none());
        // Every genesis, created, forked or empty-loss, is sealed at offset 0: its version is its log position.
        let at_birth = coordinates.version(lsn)?.0 == lsn.0;
        if !matches!(entry.record, Record::Beacon) || birth.database().0 != self.database.into_bytes()
            || (birth.created().is_some() && (lsn != Lsn(1) || self.database.is_nil() || entry.epoch.0 == 0))
            || (is_empty_loss && lsn != Lsn(1))
            || (fork.is_some_and(|fork| fork.catalog().through.0.checked_add(1) != Some(lsn.0)))
            || !at_birth
        {
            return Err(invalid_genesis());
        }
        let header = HeaderInput::Genesis { birth, filter };
        let frame = self.frame(lsn, coordinates, entry.epoch, &body.encode()?, true, false, header).await?;
        entry.witnessed = frame.witnessed.clone();
        entry.coordinates = coordinates;
        entry.fork = fork;
        Ok(frame)
    }

    fn decode(&self, at: Lsn, bytes: &[u8]) -> Result<Entry<Record>> {
        let framed = unframe(bytes)?;
        let header = StoredFrame::opening(bytes)?.header;
        if !created_header_matches(self.database, at, framed.epoch, &header)? {
            return Err(invalid_genesis());
        }
        let (record, fork, sections) = match decode_body(&framed.record, &header)? {
            OpenedBody::Continuing(record) => (record, None, HistoryEntry::default()),
            OpenedBody::Sections(sections) => (Record::Beacon, None, sections),
            OpenedBody::Created | OpenedBody::EmptyLoss(_) => (Record::Beacon, None, HistoryEntry::default()),
            OpenedBody::Forked { genesis, .. } => (Record::Beacon, Some(genesis), HistoryEntry::default()),
        };
        Ok(Entry { epoch: framed.epoch, record, witnessed: framed.witnessed, fork, sections, coordinates: header.coordinates() })
    }
}

fn frame_time(record: &Record) -> Result<ContinuingTime> {
    match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
            TransactionRecord::Tx(tx) => {
                let time = tx.receipt().system_time;
                Ok(if tx.needs_terminal() { ContinuingTime::Pending(time) } else { ContinuingTime::Committed(time) })
            }
            _ => Ok(ContinuingTime::Untimed),
        },
        // The header names the original by its version; a reader of the log alone maps it through the frame's offset.
        Record::Settle { tx } | Record::Refuse { tx } => Ok(ContinuingTime::Terminal(*tx)),
        _ => Ok(ContinuingTime::Untimed),
    }
}

pub fn payload_body(plain: &[u8], header: &FrameHeader) -> Result<(WriterEpoch, OpenedBody)> {
    let framed = rtdb_log::segment_log::unframe_payload(plain)?;
    Ok((framed.epoch, decode_body(&framed.record, header)?))
}

fn decode_body(bytes: &[u8], header: &FrameHeader) -> Result<OpenedBody> {
    match header.birth() {
        Some(Birth::Created { .. }) if bytes.is_empty() => Ok(OpenedBody::Created),
        Some(Birth::Created { .. }) => Err(invalid_genesis()),
        Some(Birth::Forked(birth)) if birth.point().is_none() => {
            if bytes.is_empty() { Ok(OpenedBody::EmptyLoss(birth)) } else { Err(invalid_genesis()) }
        }
        Some(Birth::Forked(birth)) => {
            let (genesis, opening) = HistoryEntry::try_decode(bytes)
                .and_then(|entry| ForkGenesis::decode(birth, &entry))
                .map_err(|_| invalid_genesis())?;
            Ok(OpenedBody::Forked { genesis, opening })
        }
        None if bytes.is_empty() || Record::is_legacy_envelope(bytes) => Record::decode(bytes).map(OpenedBody::Continuing),
        None => HistoryEntry::try_decode(bytes).map(OpenedBody::Sections),
    }
}

fn created_header_matches(database: uuid::Uuid, at: Lsn, epoch: WriterEpoch, header: &FrameHeader) -> Result<bool> {
    let Some(Birth::Created { database: born, writer_epoch }) = header.birth() else { return Ok(true); };
    Ok(born.0 == database.into_bytes() && !database.is_nil() && epoch == writer_epoch && epoch.0 > 0
        && at == Lsn(1) && header.coordinates().version(at)?.0 == 1)
}

fn invalid_genesis() -> Anomaly {
    Anomaly::fault("rtdb.log/plain-commitment", "The genesis entry disagrees with its signed birth")
}

pub fn restored_control_fields(
    marker_position: u64, record: &Record,
) -> Option<rtdb_log::frame_header::RestoredControlFields> {
    let Record::Restored { cap, position, scope_change, previous_marker, .. } = record else {
        return None;
    };
    let restore_time_micros = if position.0 == 0 {
        None
    } else {
        rtdb_format::log_record::restore::restore_cap_time_micros(*cap, scope_change.as_ref())
    };
    Some(rtdb_log::frame_header::RestoredControlFields {
        marker_position,
        cap_position: position.0,
        cap_time_micros: restore_time_micros,
        previous_marker: previous_marker.map(|marker| marker.0),
        restore_time_micros,
    })
}

pub fn agrees_with_header(
    database: uuid::Uuid, at: u64, epoch: WriterEpoch, body: &OpenedBody, header: &FrameHeader,
    fork_salt: impl FnOnce() -> [u8; 32],
    restore_digest: impl FnOnce(&rtdb_log::frame_header::RestoredControlFields) -> Result<[u8; 32]>,
) -> Result<bool> {
    match (body, header) {
        (OpenedBody::Created, FrameHeader::Genesis { birth: Birth::Created { .. }, .. }) =>
            created_header_matches(database, Lsn(at), epoch, header),
        (OpenedBody::EmptyLoss(body_birth), FrameHeader::Genesis { birth: Birth::Forked(header_birth), .. }) => Ok(
            body_birth == header_birth
                && header_birth.child().0 == database.into_bytes()
                && header_birth.point().is_none()
                && at == 1
                && header.coordinates().version(Lsn(at))?.0 == 1,
        ),
        (OpenedBody::Forked { genesis, opening }, FrameHeader::Genesis { birth: Birth::Forked(birth), .. }) => Ok(
            *birth == genesis.origin() && birth.child().0 == database.into_bytes()
                && opening.as_ref().is_none_or(|opening| opening.salt == fork_salt()),
        ),
        (OpenedBody::Sections(_), FrameHeader::Continuing(next)) => Ok(
            next.time == ContinuingTime::Untimed && next.restore_digest.is_none(),
        ),
        (OpenedBody::Continuing(record), FrameHeader::Continuing(next)) => {
            if next.time != frame_time(record)? { return Ok(false); }
            if let Some(fields) = restored_control_fields(at, record) {
                return Ok(next.restore_digest == Some(restore_digest(&fields)?));
            }
            Ok(next.restore_digest.is_none())
        }
        _ => Ok(false),
    }
}

/// The applied record and its byte digest, when the caller read the log bytes at the head.
pub struct AppliedLogHead<'a> {
    pub at: Lsn,
    pub epoch: WriterEpoch,
    pub record: Option<&'a Record>,
    pub digest: Option<[u8; 32]>,
}

impl AppliedLogHead<'_> {
    pub fn matches(&self, db_log: &SegmentLog, lsn: Lsn, bytes: &[u8]) -> Result<bool> {
        if let Some(tail) = self.digest {
            return Ok(<[u8; 32]>::from(Sha256::digest(bytes)) == tail);
        }
        // A state that applied its head without the log bytes compares the record decoded.
        let entry = db_log.decode(lsn, bytes)?;
        Ok(entry.epoch == self.epoch
            && self.record == Some(&entry.record))
    }
}

/// Whether `record` can change what a cut below its own position reads: a row it erases, custody it revokes or
/// transfers (CONTRACT §5a). A reader may serve such a cut from a head behind the log only
/// while no masking record lies between that head and the log's.
/// A floor raise is not masking: it leaves the versions at a cut as they were, and only makes the cut refusable.
/// A `Settle` is classified by `settled`, the effects it takes hold of, which only its writer knows.
pub(crate) fn masking(record: &Record, settled: Option<&[Effect]>) -> Result<bool> {
    let settles = || settled.map(|effects| effects.iter().any(effect_masks)).ok_or_else(unclassified_settle);
    Ok(match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
            TransactionRecord::Tx(tx) => tx.effects().iter().any(effect_masks),
            TransactionRecord::Settle { .. } => settles()?,
            TransactionRecord::Refuse { .. } => false,
        },
        Record::Settle { .. } => settles()?,
        Record::Refuse { .. } => false,
        // The erase it arms masked when it committed.
        Record::EraseRecorded { .. } => false,
        // A page a cut below it read may no longer open, the inherited erase's included, which this log never carried.
        Record::Punctured { .. } => true,
        // Inherited erasures and custody revocations advancing this fold's head and logical census mask older cuts.
        Record::LineageMask { .. } => true,
        Record::HistoryWindow { .. } | Record::CensusRegister { .. } => false,
        Record::RootPublish(_) | Record::Publish(_) | Record::Removed { .. } | Record::FlushCut { .. } => false,
        // Sketches feed planning's estimates, never a row a cut reads.
        Record::SketchesDropped { .. } => false,
        Record::Pin(_) | Record::Unpin { .. } => false,
        Record::Fork { .. } | Record::ForkReleased { .. } | Record::ForkMaterialized { .. } => false,
        Record::HistoryPin { .. } | Record::HistoryPinReleased { .. } => false,
        // A restore hides every version above its time from the cuts it reaches back over.
        Record::Restored { .. } => true,
        Record::Beacon => false,
        // A placement moves who writes a place, never a version a cut reads; an adoption takes over frames already in
        // the log, and hides none of them.
        Record::Shard(ShardRecord::Place { .. } | ShardRecord::Adopted { .. }) => false,
        // Stage 2's records name where a shard's stream lives and how far home grants (SHARD-v1 §9, V7): no row of any
        // cut.
        Record::Shard(ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. }) => false,
        // The cross-shard protocol (SHARD-v1 §6): a slot, the coordinator's settle and a void fold no row; an apply masks
        // as the share it folds does.
        Record::Shard(ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Void { .. }) => false,
        Record::Shard(ShardRecord::Apply { share, .. }) => match share_transaction(share)? {
            TransactionRecord::Tx(tx) => tx.effects().iter().any(effect_masks),
            TransactionRecord::Settle { .. } | TransactionRecord::Refuse { .. } => false,
        },
    })
}

/// The code of the refusal of a cross-shard share that is not one resolved transaction.
pub const SHARD_SHARE_INVALID: &str = "rtdb.shard/share-invalid";

/// One frame of stage 2's copied adopted tail (SHARD-v1 §8 step 2, `AdoptedTail::Copied`): the giver's frame at
/// `version`, as its version in eight big-endian bytes and then its record's encoding. A stage-2 giver's frames lie in
/// its own log, which the receiver's log cannot reference, so the receiver copies them, at most `U` bytes.
pub fn copied_frame(version: rtdb_value::coord::Version, record: &Record) -> Result<Vec<u8>> {
    let mut bytes = version.0.to_be_bytes().to_vec();
    bytes.extend(record.encode()?);
    Ok(bytes)
}

/// The version and record of one frame of a copied adopted tail ([`copied_frame`]).
pub fn decode_copied(bytes: &[u8]) -> Result<(rtdb_value::coord::Version, Record)> {
    let (version, record) = bytes.split_first_chunk::<8>()
        .ok_or_else(|| Anomaly::incorrect(SHARD_SHARE_INVALID, "A copied adopted frame is shorter than its version"))?;
    Ok((rtdb_value::coord::Version(u64::from_be_bytes(*version)), Record::decode(record)?))
}

/// The transaction a participant's share folds (SHARD-v1 §6): the resolved transaction an `Apply` carries, encoded.
pub fn share_transaction(share: &[u8]) -> Result<TransactionRecord> {
    match TransactionRecord::decode(share)? {
        record @ TransactionRecord::Tx(_) => Ok(record),
        TransactionRecord::Settle { .. } | TransactionRecord::Refuse { .. } => {
            Err(Anomaly::incorrect(SHARD_SHARE_INVALID, "A cross-shard share is one resolved transaction"))
        }
    }
}

/// The transaction shard `own` folds from a cross-shard share (SHARD-v1 §6.3 step 6), its placement read from `head`:
/// the rows its coordinator split for it, and the transaction's receipt row only where `own` owns the transaction's
/// anchor. Whether a receipt row lies elsewhere is never encoded, so each participant decides it from its own placement
/// map at the fold without re-filtering the coordinator's already-split row effects.
pub fn share_for(
    share: &[u8], head: &rtdb_fold_persisted::head::HeadState, own: rtdb_format::log_record::shard::ShardId,
) -> Result<TransactionRecord> {
    match share_transaction(share)? {
        TransactionRecord::Tx(tx) => {
            let placement = head.meta.shard_placement();
            let elsewhere = placement.owner(tx.anchor()).shard != own;
            Ok(TransactionRecord::Tx(tx.with_receipt_elsewhere(elsewhere)))
        }
        record => Ok(record),
    }
}

fn unclassified_settle() -> Anomaly {
    Anomaly::fault("rtdb/log-settle-unclassified", "A Settle is appended without the effects it settles")
}

fn effect_masks(effect: &Effect) -> bool {
    match effect {
        Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseScope { .. } => true,
        Effect::Meta(change) => fold_meta_masks(change),
        Effect::Put { .. } | Effect::Delete { .. } | Effect::CountGroup { .. } | Effect::Place { .. } | Effect::DeletePlaced { .. }
        | Effect::CensusIndex { .. } => false,
    }
}

fn fold_meta_masks(change: &FoldMetaEffect) -> bool {
    match change {
        FoldMetaEffect::RevokeCustodyGroup { .. } => true,
        FoldMetaEffect::CustodyRelease(_) => false,
        FoldMetaEffect::SetHistoryWindow { .. } => false,
        // A cut below the head reads the definitions in force at its own system time.
        FoldMetaEffect::Define { .. } => false,
        FoldMetaEffect::CreateCustodyGroup { .. } | FoldMetaEffect::ReserveCustodyPlacement { .. }
        | FoldMetaEffect::ActivateCustodyOccurrence { .. } | FoldMetaEffect::ActivateDerivedCustodyOccurrence { .. }
        | FoldMetaEffect::ScopedHold { .. } => false,
        FoldMetaEffect::ForkPinned { .. } | FoldMetaEffect::ForkReleased { .. } | FoldMetaEffect::ForkMaterialized { .. } => false,
        FoldMetaEffect::Pin { .. } | FoldMetaEffect::ReleasePin { .. } | FoldMetaEffect::Witnessed { .. } => false,
        FoldMetaEffect::BindSource { .. } | FoldMetaEffect::AdvanceSource { .. } | FoldMetaEffect::UnbindSource => false,
        FoldMetaEffect::PlaceShard { .. } | FoldMetaEffect::PrepareShard { .. } | FoldMetaEffect::StreamShard { .. }
        | FoldMetaEffect::LeaseVersions { .. } => false,
    }
}

/// Whether `record` commits more than an erase: a transaction with any other effect, a history window or a restore.
pub fn commits_beyond_erasure(record: &Record) -> Result<bool> {
    Ok(match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
            TransactionRecord::Tx(tx) => tx.writes_beyond_erasure(),
            TransactionRecord::Settle { .. } | TransactionRecord::Refuse { .. } => false,
        },
        Record::HistoryWindow { .. } | Record::Restored { .. } => true,
        Record::CensusRegister { .. } => true,
        Record::Publish(_) | Record::RootPublish(_) | Record::Removed { .. } | Record::Pin(_) | Record::Unpin { .. }
        | Record::Settle { .. } | Record::Refuse { .. } | Record::Fork { .. } | Record::ForkReleased { .. }
        | Record::ForkMaterialized { .. } | Record::HistoryPin { .. } | Record::HistoryPinReleased { .. }
        | Record::EraseRecorded { .. } | Record::Punctured { .. } | Record::LineageMask { .. } | Record::FlushCut { .. }
        | Record::Beacon | Record::SketchesDropped { .. } => false,
        Record::Shard(ShardRecord::Place { .. } | ShardRecord::Adopted { .. }) => true,
        Record::Shard(ShardRecord::Prepare { .. } | ShardRecord::Stream { .. } | ShardRecord::VersionLease { .. }) => true,
        Record::Shard(ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Void { .. }) => false,
        Record::Shard(ShardRecord::Apply { share, .. }) => match share_transaction(share)? {
            TransactionRecord::Tx(tx) => tx.writes_beyond_erasure(),
            TransactionRecord::Settle { .. } | TransactionRecord::Refuse { .. } => false,
        },
    })
}

/// Whether `record`, appended by home, is a global record of the visible class (SHARD-v1 V6), which no grant to another
/// shard may pass until it commits: a definition or a table's placement class, a custody revocation, a `Place` or a
/// `Stream`, a `Restored`, an erase-ledger record, or any masking record. Retention records (pins, holds, the window)
/// are global but never gate a grant. A `Settle` is classified by `settled`, as [`masking`] classifies it.
pub fn gates_shard_grants(record: &Record, settled: Option<&[Effect]>) -> Result<bool> {
    Ok(match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
            TransactionRecord::Tx(tx) => tx.effects().iter().any(|effect| {
                effect_masks(effect) || matches!(effect, Effect::Place { .. } | Effect::Meta(FoldMetaEffect::Define { .. }))
            }),
            TransactionRecord::Settle { .. } => masking(record, settled)?,
            TransactionRecord::Refuse { .. } => false,
        },
        Record::Shard(ShardRecord::Place { .. } | ShardRecord::Stream { .. }) => true,
        Record::Shard(_) => false,
        Record::Restored { .. } | Record::CensusRegister { .. } | Record::EraseRecorded { .. } | Record::LineageMask { .. } => true,
        record => masking(record, settled)?,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::BATCH_SEAL_BYTES;
    use rtdb_log::QuorumHead;
    use rtdb_value::coord::Version;

    use super::*;

    #[test]
    fn created_genesis_refuses_a_body_or_a_mismatched_epoch() {
        let database = uuid::Uuid::from_u128(1);
        let epoch = WriterEpoch(2);
        let header = FrameHeader::Genesis {
            birth: Birth::Created { database: database.into(), writer_epoch: epoch },
            coordinates: FrameCoordinates::default(),
            digest: [0; 32],
        };
        assert!(matches!(decode_body(&[], &header).unwrap(), OpenedBody::Created));
        let extra = Record::HistoryWindow { micros: 1 }.encode().unwrap();
        assert_eq!(decode_body(&extra, &header).unwrap_err().code, "rtdb.log/plain-commitment");
        assert!(created_header_matches(database, Lsn(1), epoch, &header).unwrap());
        assert!(!created_header_matches(database, Lsn(1), WriterEpoch(3), &header).unwrap());
        assert!(!created_header_matches(database, Lsn(2), epoch, &header).unwrap());
    }

    #[test]
    fn opened_fork_requires_the_salt_derived_from_its_record() {
        use rtdb_history::lineage::{FilterDigest, ForkOrigin, ForkPoint, ForkedBirth, fork_filter_digest};
        use {rtdb_history::lineage::ForkFilter, rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp}};

        let database = uuid::Uuid::from_u128(1);
        let filter = ForkFilter::prefix(b"orders/");
        let opening = ForkFilterOpening { salt: [2; 32], filter };
        let filtered = ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint {
                cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) },
                filter: Some(FilterDigest(fork_filter_digest(&opening.salt, &opening.filter).unwrap())),
            },
        }).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let (_, entry) = ForkGenesis::encode(filtered, catalog, Some(&opening)).unwrap();
        let header = FrameHeader::Genesis { birth: Birth::Forked(filtered), coordinates: FrameCoordinates::default(), digest: [0; 32] };
        let body = decode_body(&entry.encode().unwrap(), &header).unwrap();
        assert!(agrees_with_header(database, 5, WriterEpoch(2), &body, &header, || [2; 32], |_| unreachable!()).unwrap());
        assert!(!agrees_with_header(database, 5, WriterEpoch(2), &body, &header, || [9; 32], |_| unreachable!()).unwrap());
    }

    #[tokio::test]
    async fn every_genesis_is_sealed_at_offset_zero() {
        use rtdb_history::lineage::{ForkOrigin, ForkPoint, ForkedBirth};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        let database = uuid::Uuid::from_u128(1);
        let birth = ForkedBirth::new(database.into(), ForkOrigin::Branch {
            from: ForkPoint { cut: TimedCut { basis: Cut::new([2; 16], 4), system_time: Timestamp(10) }, filter: None },
        }).unwrap();
        let catalog = ForkCatalog { through: rtdb_value::coord::Lsn(4), root: [6; 32], cap_time: None };
        let mut log = SegmentLog::new(database);
        log.set_fork_birth(birth, None);
        let entry = || Entry { epoch: WriterEpoch(2), record: Record::Beacon, witnessed: Vec::new(), fork: None, sections: HistoryEntry::default(), coordinates: FrameCoordinates::default() };
        let forked = || GenesisAppend::Forked { catalog, opening: None };
        // A fork's genesis on a stream with a non-zero offset is refused.
        for offset in [1, 7] {
            let error = log.encode_genesis(Lsn(5), FrameCoordinates::aligned(offset), &mut entry(), &forked()).await.unwrap_err();
            assert_eq!(error.code, "rtdb.log/plain-commitment", "offset {offset}");
        }
        // So is a created one.
        let error = log.encode_genesis(Lsn(1), FrameCoordinates::aligned(1), &mut entry(), &GenesisAppend::Created).await.unwrap_err();
        assert_eq!(error.code, "rtdb.log/plain-commitment");
        // A fork at offset 0, as every existing fork is made, passes the genesis checks and reaches sealing, which this
        // unprotected log then refuses for another reason.
        let error = log.encode_genesis(Lsn(5), FrameCoordinates::default(), &mut entry(), &forked()).await.unwrap_err();
        assert_ne!(error.code, "rtdb.log/plain-commitment");
    }

    #[test]
    fn a_beacon_does_not_carry_a_system_time() {
        use rtdb_log::frame_header::{FrameHeader, FrameOpening};
        use rtdb_log::segment_log::commitment::{FrameTime, frame_evidence};

        let beacon = Record::Beacon;
        let time = frame_time(&beacon).unwrap();
        let header = FrameHeader::Continuing(rtdb_log::frame_header::ContinuingHeader { time, coordinates: Default::default(), digest: [3; 32], restore_digest: None });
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
    fn a_terminal_header_names_its_original_by_version() {
        let time = frame_time(&Record::Settle { tx: Version(14) }).unwrap();
        assert_eq!(time, ContinuingTime::Terminal(Version(14)));
    }

    #[test]
    fn erases_and_custody_revocations_mask_older_cuts_and_row_writes_and_floor_raises_do_not() {
        use rtdb_value::{id::{EntityId, TableRef}, time::Interval};
        let table = TableRef::new("public", "notes");
        let id = EntityId::Integer(1);

        assert!(effect_masks(&Effect::Erase { table: table.clone(), id: id.clone() }));
        assert!(effect_masks(&Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })));
        assert!(!effect_masks(&Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: rtdb_value::id::Iid([7; 16]), valid: Interval::ALL }),
            "a placed delete is a row write, as a delete is");
        assert!(!effect_masks(&Effect::Delete { table, id, valid: Interval::ALL }));
        assert!(!effect_masks(&Effect::Meta(FoldMetaEffect::CreateCustodyGroup { group: [5; 16] })));
        assert!(!effect_masks(&Effect::Meta(FoldMetaEffect::SetHistoryWindow { micros: 5 })));

        for record in [Record::FlushCut { through_tx: Version(1), seal: [0; BATCH_SEAL_BYTES] }, Record::Refuse { tx: Version(1) },
            Record::EraseRecorded { at: Version(3), ledger_at: 3, masked_through: 3 },
            Record::Removed { names: Vec::new() }, root_publish(), Record::HistoryWindow { micros: 5 }]
        {
            assert!(!masking(&record, None).unwrap(), "{record:?}");
        }
        assert!(masking(&Record::Punctured { issuer: uuid::Uuid::from_u128(1), erase: Version(3) }, None).unwrap(), "a puncture is masking");
        let lineage_mask = Record::LineageMask {
            erases: vec![([1; 16], 4)], revocations: vec![([2; 16], 7)],
            census: vec![rtdb_format::log_record::PersistedCensus { shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [1; 32] }],
        };
        assert!(masking(&lineage_mask, None).unwrap(), "a lineage mask is masking");
        assert!(!commits_beyond_erasure(&lineage_mask).unwrap(), "a lineage mask is admitted on a suspended child as an erase effect");
        assert!(gates_shard_grants(&lineage_mask, None).unwrap(), "a lineage mask is a visible-class global record");
    }

    #[test]
    fn a_settle_masks_iff_the_effects_it_settles_erase() {
        use rtdb_value::{id::{EntityId, TableRef}, time::Interval, ordered::StructFields, value::Value};
        let table = TableRef::new("public", "notes");
        let put = Effect::Put { table: table.clone(), valid: Interval::ALL, cells: StructFields::from([("_id".into(), Value::I64(1))]) };
        let erase = Effect::Erase { table, id: EntityId::Integer(1) };
        let settle = Record::Settle { tx: Version(1) };

        assert!(!masking(&settle, Some(&[put.clone(), put.clone()][..])).unwrap());
        assert!(masking(&settle, Some(&[put, erase][..])).unwrap());
        assert!(masking(&settle, Some(&[Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })][..])).unwrap());
        assert_eq!(masking(&settle, None).unwrap_err().code, "rtdb/log-settle-unclassified");
        assert!(!masking(&Record::Refuse { tx: Version(1) }, None).unwrap());
    }

    #[test]
    fn a_place_is_classified_unmasking_and_committing_beyond_erasure() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        let place = Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [1, 0, 0, 0], end: None }], shard: ShardId(1), epoch: 1 });
        assert!(!masking(&place, None).unwrap());
        assert!(commits_beyond_erasure(&place).unwrap());
    }

    #[test]
    fn an_adopted_tail_is_classified_unmasking_committing_beyond_erasure_and_gating_no_grant() {
        use rtdb_format::log_record::shard::{AdoptedTail, ShardId};
        let adopted = Record::Shard(ShardRecord::Adopted { place: 4, from: ShardId(1), root: None, tail: AdoptedTail::Reference { first: 2, last: 3 } });
        assert!(!masking(&adopted, None).unwrap());
        assert!(commits_beyond_erasure(&adopted).unwrap());
        assert!(!gates_shard_grants(&adopted, None).unwrap());
    }

    #[test]
    fn only_the_visible_class_of_global_records_gates_a_shard_grant() {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        let place = Record::Shard(ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId::HOME, epoch: 0 });
        assert!(gates_shard_grants(&place, None).unwrap());
        assert!(gates_shard_grants(&Record::Restored {
            cap: 4, position: Version(3), at: rtdb_value::coord::Lsn(10), root: [1; 32], kept: None, scope_change: None,
            previous_marker: None,
            census: vec![rtdb_format::log_record::PersistedCensus { shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [1; 32] }],
        }, None).unwrap());
        assert!(gates_shard_grants(&Record::Punctured { issuer: uuid::Uuid::from_u128(1), erase: Version(3) }, None).unwrap());
        for retention in [Record::HistoryWindow { micros: 1 }, Record::Beacon, Record::Shard(ShardRecord::VersionLease { through_version: 9, through_micros: 1 }), Record::Shard(ShardRecord::Void { slot: 2 })] {
            assert!(!gates_shard_grants(&retention, None).unwrap(), "{retention:?}");
        }
        let revoke = Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] });
        let settle = Record::Settle { tx: Version(1) };
        assert!(gates_shard_grants(&settle, Some(&[revoke][..])).unwrap());
        assert!(!gates_shard_grants(&Record::Refuse { tx: Version(1) }, None).unwrap());
    }

    #[test]
    fn the_cross_shard_records_fold_no_row_but_an_apply_s_share_and_gate_no_grant() {
        use rtdb_format::log_record::shard::{Hold, ShardId, ShardOutcome};
        let slot = ShardRecord::Slot { slot: 7, transaction: [1; 32], coordinator: ShardId(1), coordinator_epoch: 2, hold: Hold::default() };
        let settle = ShardRecord::Settle { slot: 7, transaction: [1; 32], outcome: ShardOutcome::Refused, shares: Vec::new() };
        for record in [slot, settle, ShardRecord::Void { slot: 7 }] {
            let record = Record::Shard(record);
            assert!(!masking(&record, None).unwrap(), "{record:?}");
            assert!(!commits_beyond_erasure(&record).unwrap(), "{record:?}");
            assert!(!gates_shard_grants(&record, None).unwrap(), "{record:?}");
        }
        let terminal = TransactionRecord::Settle { tx: 3 }.encode().unwrap().to_vec();
        assert_eq!(share_transaction(&terminal).unwrap_err().code, SHARD_SHARE_INVALID);
        let apply = Record::Shard(ShardRecord::Apply { slot: 7, share: terminal });
        assert_eq!(masking(&apply, None).unwrap_err().code, SHARD_SHARE_INVALID, "a share is one resolved transaction");
        assert_eq!(commits_beyond_erasure(&apply).unwrap_err().code, SHARD_SHARE_INVALID);
    }

    #[test]
    fn stage_2_s_records_mask_nothing_and_commit_more_than_an_erase() {
        use rtdb_format::log_record::shard::{ShardId, ShardRecord};
        let database = uuid::Uuid::from_u128(1);
        for record in [
            ShardRecord::Prepare { shard: ShardId(1), database }, ShardRecord::Stream { shard: ShardId(1), database },
            ShardRecord::VersionLease { through_version: 9, through_micros: 1 },
        ] {
            let record = Record::Shard(record);
            assert!(!masking(&record, None).unwrap(), "{record:?}");
            assert!(commits_beyond_erasure(&record).unwrap(), "{record:?}");
        }
        let stream = Record::Shard(ShardRecord::Stream { shard: ShardId(1), database });
        assert!(gates_shard_grants(&stream, None).unwrap(), "a stream's move is placement, of the visible class (V6)");
    }

    #[test]
    fn a_tail_of_flushes_and_a_history_window_narrowing_leaves_an_older_committed_head_serving_and_an_applied_notice_does_not() {
        let committed = 10;
        let last_masking = |tail: &[Record]| (committed + 1..).zip(tail)
            .filter(|(_, record)| masking(record, None).unwrap())
            .map(|(at, _)| at)
            .last()
            .unwrap_or(committed - 1);
        let floor_raises = [Record::HistoryWindow { micros: 1 }, Record::FlushCut { through_tx: Version(11), seal: [0; BATCH_SEAL_BYTES] }, root_publish()];
        let head = QuorumHead { head: committed + 3, last_masking: last_masking(&floor_raises) };
        assert!(head.agrees_through(committed).unwrap());

        let tail = [Record::HistoryWindow { micros: 1 }, Record::Restored {
            cap: 4, position: rtdb_value::coord::Version(3), at: rtdb_value::coord::Lsn(10), root: [1; 32], kept: None, scope_change: None,
            previous_marker: None,
            census: vec![rtdb_format::log_record::PersistedCensus { shard: rtdb_format::log_record::shard::ShardId::HOME, digest: [1; 32] }],
        }];
        let head = QuorumHead { head: committed + 2, last_masking: last_masking(&tail) };
        assert!(!head.agrees_through(committed).unwrap());
    }

    fn root_publish() -> Record {
        Record::RootPublish(rtdb_budget::kernel::RootPublish {
            frontier: rtdb_value::coord::Version(1), through: rtdb_value::coord::Lsn(1), root: [1; 32], codec: 0, chain: [2; 32], fold: [3; 32],
            t_through: rtdb_value::timestamp::Timestamp(4),
            reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
            writer_history_floor: 0,
        })
    }
}
