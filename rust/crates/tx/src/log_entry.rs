//! The transaction's records as its log carries them: each [`Record`] encoded into a log entry, and classified masking or not.
//! The log band frames the bytes (`DbLog::frame`); what a record means is the writer's.

use rtdb_format::db_log::Record;
use rtdb_fold::meta::FoldMetaEffect;
use rtdb_log::db_log::{DbLog, Entry, Epoch, retained_charge, unframe};
use logkeeper_contract::{Lsn, Record as DbLogRecord};
use crate::transact::{Effect, TransactionRecord};
use rtdb_types::{Anomaly, Result};
use sha2::{Digest, Sha256};

/// A database log read and written in the writer's records.
pub trait RecordLog {
    /// `settled` is what a `Settle` takes hold of: the timed transaction's effects, which the record doesn't name.
    /// The entry takes the witnesses the log folds into it.
    /// A `RootPublish` carries none: its root was cut from the fold metadata before it, which replay checks it against
    /// after folding the entry's witness, so the next entry carries the witness instead.
    fn encode(&self, lsn: Lsn, entry: &mut Entry<Record>, settled: Option<&[Effect]>) -> Result<DbLogRecord>;

    fn decode(&self, at: Lsn, bytes: &[u8]) -> Result<Entry<Record>>;

    fn decode_charged(&self, lsn: Lsn, bytes: &[u8]) -> Result<(Entry<Record>, u64)> {
        Ok((self.decode(lsn, bytes)?, retained_charge(bytes.len())))
    }
}

impl RecordLog for DbLog {
    fn encode(&self, lsn: Lsn, entry: &mut Entry<Record>, settled: Option<&[Effect]>) -> Result<DbLogRecord> {
        let masks = masking(&entry.record, settled)?;
        let folds_witness = !matches!(entry.record, Record::RootPublish(_));
        let (record, witnessed) = self.frame(lsn, entry.epoch, &entry.record.encode()?, folds_witness, masks)?;
        entry.witnessed = witnessed;
        Ok(record)
    }

    fn decode(&self, _at: Lsn, bytes: &[u8]) -> Result<Entry<Record>> {
        let framed = unframe(bytes)?;
        Ok(Entry { epoch: framed.epoch, record: Record::decode(&framed.record)?, witnessed: framed.witnessed })
    }
}

/// The digest an Exact read gives a frame, and the frame’s effect on recorded batch time.
pub fn frame_evidence(bytes: &[u8]) -> Result<([u8; 32], rtdb_log::scoped_head::FrameTime)> {
    use rtdb_log::scoped_head::FrameTime;

    let stored = || rtdb_fold::digest::stored_frame_digest(bytes);
    let record = Record::decode(&unframe(bytes)?.record)?;
    match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(&payload)? {
            TransactionRecord::Tx(tx) => {
                let receipt = tx.receipt();
                let digest = match receipt.adapter {
                    Some(rtdb_types::adapter::Evidence::Applied { batch_digest, .. }) => batch_digest,
                    _ => stored(),
                };
                let time = receipt.system_time.0;
                Ok((digest, if tx.needs_terminal() { FrameTime::Pending(time) } else { FrameTime::Batch(time) }))
            }
            // Legacy transaction control variants are carried as standalone records by the placed writer.
            _ => Ok((stored(), FrameTime::Control)),
        },
        Record::Settle { tx_lsn } | Record::Refuse { tx_lsn } => Ok((stored(), FrameTime::Terminal(Lsn(tx_lsn)))),
        _ => Ok((stored(), FrameTime::Control)),
    }
}

/// The digest an Exact read gives an already decoded frame.
pub fn exact_frame_digest(record: &Record, stored: [u8; 32]) -> Result<[u8; 32]> {
    if let Record::Tx { payload, .. } = record
        && let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)?
        && let Some(rtdb_types::adapter::Evidence::Applied { batch_digest, .. }) = tx.receipt().adapter
    {
        return Ok(batch_digest);
    }
    Ok(stored)
}

/// The applied record and its byte digest, when the caller read the log bytes at the head.
pub struct AppliedLogHead<'a> {
    pub at: Lsn,
    pub epoch: Epoch,
    pub record: Option<&'a Record>,
    pub digest: Option<[u8; 32]>,
}

impl AppliedLogHead<'_> {
    pub fn matches(&self, db_log: &DbLog, lsn: Lsn, bytes: &[u8]) -> Result<bool> {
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
        Record::HistoryWindow { .. } | Record::StorePurgeFloor { .. } | Record::StorePurgeReclaim { .. } => false,
        Record::FormatFloor { .. } => false,
        Record::RootPublish(_) | Record::Publish(_) | Record::Removed { .. } | Record::FlushCut { .. } => false,
        // Sketches feed planning's estimates, never a row a cut reads.
        Record::SketchesDropped { .. } => false,
        Record::Pin(_) | Record::Unpin { .. } => false,
        Record::Fork { .. } | Record::ForkReleased { .. } | Record::Forked { .. } | Record::ForkMaterialized { .. } => false,
        Record::HistoryPin { .. } | Record::HistoryPinReleased { .. } => false,
        // A restore hides every version above its time from the cuts it reaches back over.
        Record::Restored { .. } => true,
        Record::Commissioned | Record::Beacon => false,
    })
}

fn unclassified_settle() -> Anomaly {
    Anomaly::fault("rtdb/log-settle-unclassified", "A Settle is appended without the effects it settles")
}

fn effect_masks(effect: &Effect) -> bool {
    match effect {
        Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseScope { .. } => true,
        Effect::Meta(change) => fold_meta_masks(change),
        Effect::Put { .. } | Effect::Delete { .. } | Effect::StoreReading(_) | Effect::StoreKey(_)
        | Effect::StoreSize { .. } | Effect::CountGroup { .. } => false,
    }
}

fn fold_meta_masks(change: &FoldMetaEffect) -> bool {
    match change {
        FoldMetaEffect::RevokeCustodyGroup { .. } => true,
        FoldMetaEffect::CustodyRelease(_) => false,
        FoldMetaEffect::ReclaimStoreHistory { .. } | FoldMetaEffect::SetHistoryWindow { .. } => false,
        // A cut below the head reads the definitions in force at its own system time.
        FoldMetaEffect::Define { .. } => false,
        FoldMetaEffect::CreateCustodyGroup { .. } | FoldMetaEffect::ReserveCustodyPlacement { .. }
        | FoldMetaEffect::ActivateCustodyOccurrence { .. } | FoldMetaEffect::ActivateDerivedCustodyOccurrence { .. }
        | FoldMetaEffect::ScopedHold { .. } => false,
        FoldMetaEffect::StoreWriterFence { .. } | FoldMetaEffect::StoreWriterHandoff { .. }
        | FoldMetaEffect::ClaimStoreWriter { .. } => false,
        FoldMetaEffect::ForkPinned { .. } | FoldMetaEffect::ForkReleased { .. } | FoldMetaEffect::ForkMaterialized { .. } => false,
        FoldMetaEffect::Pin { .. } | FoldMetaEffect::ReleasePin { .. } | FoldMetaEffect::Witnessed { .. } => false,
        FoldMetaEffect::BindSource { .. } | FoldMetaEffect::AdvanceSource { .. } | FoldMetaEffect::UnbindSource => false,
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
        Record::Publish(_) | Record::RootPublish(_) | Record::Removed { .. } | Record::Pin(_) | Record::Unpin { .. }
        | Record::Settle { .. } | Record::Refuse { .. } | Record::Commissioned | Record::StorePurgeFloor { .. }
        | Record::StorePurgeReclaim { .. } | Record::Fork { .. } | Record::ForkReleased { .. }
        | Record::Forked { .. } | Record::ForkMaterialized { .. } | Record::HistoryPin { .. } | Record::HistoryPinReleased { .. }
        | Record::FormatFloor { .. } | Record::EraseRecorded { .. } | Record::Punctured { .. } | Record::FlushCut { .. }
        | Record::Beacon | Record::SketchesDropped { .. } => false,
    })
}

#[cfg(test)]
mod tests {
    use rtdb_format::db_log::BATCH_SEAL_BYTES;
    use rtdb_log::{Epoch, QuorumHead};
    use uuid::Uuid;

    use super::*;

    #[test]
    fn a_record_decodes_from_the_entry_it_encoded_into_and_carries_its_masking_bit() {
        let log = DbLog::new(Uuid::from_u128(1));
        let mut entry = Entry { epoch: Epoch(7), record: Record::Punctured { issuer: Uuid::from_u128(2), erase: 3 }, witnessed: Vec::new() };
        let encoded = log.encode(Lsn(1), &mut entry, None).unwrap();
        assert!(encoded.masking, "a puncture is masking");
        let decoded = log.decode(Lsn(1), &encoded.bytes).unwrap();
        assert_eq!((decoded.epoch, decoded.record, decoded.witnessed), (entry.epoch, entry.record, Vec::new()));
        let mut window = Entry { epoch: Epoch(7), record: Record::HistoryWindow { micros: 5 }, witnessed: Vec::new() };
        assert!(!log.encode(Lsn(2), &mut window, None).unwrap().masking);
    }

    #[test]
    fn fork_birth_plaintext_does_not_recompute_the_keeper_batch_chain() {
        use logkeeper_contract::{Key32, SegmentId, chain_base, chain_step, seal_record_payload_with_nonce};
        use rtdb_types::lineage::ForkFilter;

        let log = DbLog::new(Uuid::from_u128(2));
        let at = Lsn(8);
        let mut birth = Entry {
            epoch: Epoch(1),
            record: Record::Forked {
                parent: Uuid::from_u128(1), at: 7, root: [4; 32], cap: Some(11),
                filter: Some(ForkFilter::Prefix(b"orders/".to_vec())),
            },
            witnessed: Vec::new(),
        };
        let plain = log.encode(at, &mut birth, None).unwrap();
        let segment = SegmentId(3);
        let key = Key32::new([2; 32]);
        let sealed = |nonce| DbLogRecord::sealed(
            seal_record_payload_with_nonce(&key, segment, at, plain.masking, nonce, &plain.bytes).unwrap(),
        ).unwrap();
        let base = chain_base(segment);
        let signed_chain = chain_step(&base, &sealed([5; 12]));
        assert_ne!(signed_chain, chain_step(&base, &plain));
        assert_ne!(signed_chain, chain_step(&base, &sealed([6; 12])));
    }

    #[test]
    fn a_control_batch_has_a_derived_frame_digest_and_no_recorded_time_field() {
        use rtdb_log::scoped_head::FrameTime;

        let log = DbLog::new(Uuid::from_u128(2));
        let mut beacon = Entry { epoch: Epoch(1), record: Record::Beacon, witnessed: Vec::new() };
        let frame = log.encode(Lsn(1), &mut beacon, None).unwrap();
        let (digest, time) = frame_evidence(&frame.bytes).unwrap();
        assert_eq!(digest, rtdb_fold::digest::stored_frame_digest(&frame.bytes));
        assert!(matches!(time, FrameTime::Control));
    }

    #[test]
    fn erases_and_custody_revocations_mask_older_cuts_and_row_writes_and_floor_raises_do_not() {
        use rtdb_types::{EntityId, Interval, TableRef};
        let table = TableRef::new("public", "notes");
        let id = EntityId::Integer(1);

        assert!(effect_masks(&Effect::Erase { table: table.clone(), id: id.clone() }));
        assert!(effect_masks(&Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })));
        assert!(!effect_masks(&Effect::Delete { table, id, valid: Interval::ALL }));
        assert!(!effect_masks(&Effect::Meta(FoldMetaEffect::CreateCustodyGroup { group: [5; 16] })));
        for change in [FoldMetaEffect::SetHistoryWindow { micros: 5 }, FoldMetaEffect::ReclaimStoreHistory { keep_from: 5 }]
        {
            assert!(!effect_masks(&Effect::Meta(change.clone())), "{change:?}");
        }

        for record in [Record::FlushCut { tx_lsn: 1, seal: [0; BATCH_SEAL_BYTES] }, Record::Refuse { tx_lsn: 1 }, Record::EraseRecorded { at: 3 },
            Record::Removed { names: Vec::new() }, root_publish(), Record::HistoryWindow { micros: 5 },
            Record::FormatFloor { version: 2 }]
        {
            assert!(!masking(&record, None).unwrap(), "{record:?}");
        }
        assert!(masking(&Record::Punctured { issuer: uuid::Uuid::from_u128(1), erase: 3 }, None).unwrap(), "a puncture is masking");
    }

    #[test]
    fn a_settle_masks_iff_the_effects_it_settles_erase() {
        use rtdb_types::{EntityId, Interval, StructFields, TableRef, Value};
        let table = TableRef::new("public", "notes");
        let put = Effect::Put { table: table.clone(), valid: Interval::ALL, cells: StructFields::from([("_id".into(), Value::I64(1))]) };
        let erase = Effect::Erase { table, id: EntityId::Integer(1) };
        let settle = Record::Settle { tx_lsn: 1 };

        assert!(!masking(&settle, Some(&[put.clone(), put.clone()][..])).unwrap());
        assert!(masking(&settle, Some(&[put, erase][..])).unwrap());
        assert!(masking(&settle, Some(&[Effect::Meta(FoldMetaEffect::RevokeCustodyGroup { group: [5; 16] })][..])).unwrap());
        assert_eq!(masking(&settle, None).unwrap_err().code, "rtdb/log-settle-unclassified");
        assert!(!masking(&Record::Refuse { tx_lsn: 1 }, None).unwrap());
    }

    #[test]
    fn a_tail_of_flushes_and_a_history_window_narrowing_leaves_an_older_committed_head_serving_and_an_applied_notice_does_not() {
        let committed = 10;
        let last_masking = |tail: &[Record]| (committed + 1..).zip(tail)
            .filter(|(_, record)| masking(record, None).unwrap())
            .map(|(at, _)| at)
            .last()
            .unwrap_or(committed - 1);
        let floor_raises = [Record::HistoryWindow { micros: 1 }, Record::FlushCut { tx_lsn: 11, seal: [0; BATCH_SEAL_BYTES] }, root_publish()];
        let head = QuorumHead { head: committed + 3, last_masking: last_masking(&floor_raises) };
        assert!(head.agrees_through(committed).unwrap());

        let tail = [Record::HistoryWindow { micros: 1 }, Record::Restored { cap: 4, position: 3, at: 10, root: [1; 32], kept: None, scope_change: None }];
        let head = QuorumHead { head: committed + 2, last_masking: last_masking(&tail) };
        assert!(!head.agrees_through(committed).unwrap());
    }

    fn root_publish() -> Record {
        Record::RootPublish(rtdb_types::kernel::RootPublish {
            through: rtdb_types::kernel::Pos(1), root: [1; 32], codec: 0, chain: [2; 32], fold: [3; 32],
            t_through: rtdb_types::Timestamp(4),
            reader_lease_floor: rtdb_types::Timestamp::MIN,
            writer_history_floor: 0,
        })
    }
}
