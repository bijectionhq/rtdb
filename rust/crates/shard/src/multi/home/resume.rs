//! Reconstructs home sequencing and outstanding obligations from committed frames.

use super::*;

/// Where a new or reseated home resumes over a log that already holds frames (SHARD-v1 §5 "After home failover", §9
/// "Home dies", V1, V6): above the maximum `(v, t)` the log holds, each stream after its last version, and with the
/// global records of home's stream that a shard may not have applied yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HomeResume {
    /// The highest version the log holds.
    pub last: Version,
    /// The highest system time a transaction of the log took: every later grant's time lies above it.
    pub last_time: Option<Timestamp>,
    /// The highest keeper-witnessed commit timestamp a transaction of the log recorded.
    pub last_commit_ts: Timestamp,
    /// The last version home's stream holds; `None` for a stream that holds none.
    pub stream: Option<Version>,
    pub(crate) control_tail: Option<(Version, u32)>,
    /// The committed global records of home's stream, in version order, which home ships to every shard whose
    /// `globals_through` lies below them.
    pub globals: Vec<GlobalRecord>,
    /// The highest home epoch the log names, 0 for none: a resuming home runs under a later one, or this one where the
    /// same seat resumes.
    pub home_epoch: u64,
    /// The cross-shard transactions the log leaves open: those it holds an `Xact` for are decided and their copies
    /// owed; those only its Marks name stay undecided until their coordinators' installed ends are read (SHARD-v2 §4 X7,
    /// [`Home::resolve_resumed`]).
    pub(crate) xacts: XactLedger,
    /// The versions of visible-class global records the old home began and had not committed, as far as the new home
    /// learned them: a frame the old home granted above one is void (SHARD-v2 §7 condition 4).
    pub gating: BTreeSet<Version>,
    /// The newest entry of the database's own erase ledger the masking mark passed, as the seated writer last read it
    /// (SHARD-v2 §5.1 K9): the grant's mark home starts from. `None` where it was not read: every shard then reads its ledger
    /// again at its append until home learns it.
    pub erased_through: Option<Version>,
}

impl HomeResume {
    /// `self` with [`Self::gating`] rebuilt from home's installed end (SHARD-v2 §7 condition 4, A21): `assigned`, the
    /// versions of the visible-class globals ([`reach_of`]) the old home took and had not committed, less each one `frames`,
    /// every frame of home's log, hold, which is committed and durable. Each version left is a global the old home never
    /// landed, or whose landing is not yet read back, and a frame granted above it is void. A lone home takes no
    /// such version, so the set is empty at N = 1.
    pub fn gating_over(mut self, assigned: impl IntoIterator<Item = Version>, frames: &[(Lsn, LoggedFrame)]) -> Result<Self> {
        let mut landed = BTreeSet::new();
        for (lsn, frame) in frames {
            if matches!(frame.coordinates.stream, FrameStream::Home) {
                landed.insert(frame.version(*lsn)?);
            }
        }
        self.gating = assigned.into_iter().filter(|version| !landed.contains(version)).collect();
        Ok(self)
    }

    /// A home over a log that holds nothing above `last`, whose last transaction took `last_time`.
    pub fn after(last: Version, last_time: Option<Timestamp>) -> Self {
        Self {
            last, last_time, last_commit_ts: Timestamp::MIN, stream: None, control_tail: None, globals: Vec::new(), home_epoch: 0,
            xacts: XactLedger::default(), gating: BTreeSet::new(), erased_through: None,
        }
    }

    /// Replays the two streams of home's log in append order.
    /// Home's stream supplies the data frontier; both streams contribute to the sequencer's resume point.
    pub fn of_frames(frames: &[(Lsn, LoggedFrame)], mut meta: DbHead) -> Result<(Self, DbHead)> {
        let mut resume = Self::after(Version(0), None);
        let mut marks = Vec::new();
        let mut cross = Vec::new();
        resume.home_epoch = meta.shard_placement().mark_fold_state().tenures().last().map_or(0, |row| row.home_epoch);
        for (lsn, frame) in frames {
            let version = frame.version(*lsn)?;
            resume.last = resume.last.max(version);
            match frame.coordinates.stream {
                FrameStream::Control => {
                    if meta.shard_placement().is_absent() {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A Control frame precedes the first durable Prepare"));
                    }
                    let address = (version, frame.coordinates.ordinal);
                    if resume.control_tail.is_some_and(|previous| address <= previous) {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The Control stream is out of version and ordinal order"));
                    }
                    resume.control_tail = Some(address);
                    let Record::Shard(record) = &frame.record else {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Control requires a placement record"));
                    };
                    meta = meta.fold_shard_control(record, version.0)?;
                }
                FrameStream::Home => {
                    if frame.coordinates.ordinal != 0 || resume.stream.is_some_and(|previous| version <= previous) {
                        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home's stream is out of version order"));
                    }
                    resume.stream = Some(version);
                    resume.observe(&frame.record, &frame.sections)?;
                    if let Record::Shard(ShardRecord::Xact { .. } | ShardRecord::Copy { .. }) = &frame.record {
                        cross.push((version, ShardId::HOME, frame.record.clone()));
                    }
                    meta = admit_lazy_schemas(meta, &frame.sections)?;
                    fold_history_floor(&mut meta, version, &frame.sections)?;
                    // SHARD-v2 R60 §3: a `Restored` fences the reservation book at its own record.
                    if let Some(restored) = restored_section(&frame.sections)? {
                        meta = meta.fence_reservations(version.0, restored.position.0, Some(restored.cap));
                    }
                    if let Record::Shard(placement @ (ShardRecord::Place { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
                        | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. } | ShardRecord::ScopedGrant { .. }
                        | ShardRecord::ShardSuccession { .. } | ShardRecord::ShardLossDeclared { .. } | ShardRecord::OwnerSegment { .. }
                        | ShardRecord::Lease { .. } | ShardRecord::ScanCovered { .. })) = &frame.record
                    {
                        meta = meta.fold_shard_record(placement, version.0)?;
                    }
                    if ships_to_shards(&frame.record, &frame.sections) {
                        resume.globals.push(GlobalRecord { version, record: frame.record.clone(), sections: frame.sections.clone() });
                    }
                }
                FrameStream::Shard { .. } => return Err(Anomaly::from_code(
                    rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Another shard's frame lies in home's log",
                )),
            }
            match &frame.record {
                Record::Shard(ShardRecord::Mark { last_grant, home_epoch, .. }) => {
                    marks.push(last_grant);
                    resume.home_epoch = *home_epoch;
                }
                Record::Shard(ShardRecord::Lease { home_epoch, .. }) => resume.home_epoch = *home_epoch,
                _ => {}
            }
        }
        cross.sort_by_key(|(version, ..)| *version);
        // The Marks (SHARD-v2 §3) name the participants of a transaction no record of this log names, from the newest
        // full Mark on: it lists every transaction open when it was written, and the deltas after it the ones opened since.
        let mut predicted: BTreeMap<Version, Predicted> = BTreeMap::new();
        let newest_full = marks.iter().rposition(|last_grant| last_grant.is_full());
        for last_grant in marks.into_iter().skip(newest_full.unwrap_or(0)) {
            for grant in last_grant.grants() {
                if let Some(coordinator) = grant.owed {
                    let prediction = predicted.entry(Version(grant.version))
                        .or_insert_with(|| Predicted { coordinator, participants: BTreeSet::new() });
                    prediction.participants.insert(grant.shard);
                }
            }
        }
        resume.xacts = XactLedger::resumed(&cross, &predicted, meta.shard_placement().unit_scopes().grants());
        Ok((resume, meta))
    }

    /// Raises `last_time` and `last_commit_ts` to the timestamps `record` / `sections` took, where it is a
    /// transaction, share, or restore cap.
    pub(super) fn observe(&mut self, record: &Record, sections: &rtdb_history::Entry) -> Result<()> {
        // Stage 2: a merged shard's frames lie in its own log, copied into the `Adopted` that took them back (SHARD-v1
        // §8 step 2), so the time they took is read from the copies: home resumes above a merged shard's last frame.
        if let Record::Shard(ShardRecord::Adopted { tail: AdoptedTail::Copied(copied), .. }) = record {
            for bytes in copied {
                let (_, copied_record, copied_sections) = rtdb_tx::log_entry::decode_copied(bytes)?;
                self.observe(&copied_record, &copied_sections)?;
            }
        }
        if let Some(cap) = restored_cap(sections)? {
            self.last_time = Some(self.last_time.map_or(cap, |last| last.max(cap)));
            return Ok(());
        }
        // A transaction is its entry's `TxBatch` section (Pass B); a cross-shard share is an `Xact`'s or a copy's.
        let tx = match (rtdb_tx::transact::TransactionRecord::from_entry(sections)?, record) {
            (Some(rtdb_tx::transact::TransactionRecord::Tx(tx)), _) => Some(tx),
            (None, Record::Shard(record)) => match record.share_of() {
                Some((_, share)) => match rtdb_tx::log_entry::share_transaction(share)? {
                    rtdb_tx::transact::TransactionRecord::Tx(tx) => Some(tx),
                },
                None => None,
            },
            _ => None,
        };
        if let Some(tx) = tx {
            let time = tx.receipt().system_time;
            self.last_time = Some(self.last_time.map_or(time, |last| last.max(time)));
            self.last_commit_ts = self.last_commit_ts.max(tx.commit_ts());
        }
        Ok(())
    }
}

/// `meta` with the schema admission `sections` carry folded in, as a replay folds it; `meta` itself where they carry none.
pub(super) fn admit_lazy_schemas(meta: DbHead, sections: &rtdb_history::Entry) -> Result<DbHead> {
    match sections.decode_section::<rtdb_history::admission::SchemaAdmitted>()? {
        Some(admission) => meta.admit_schemas(admission, &rtdb_fold_persisted::catalog::roots::host_inventory()),
        None => Ok(meta),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::{CopyKind, LastGrant, MarkGrant, MarkIssued};
    use rtdb_history::frame_header::FrameCoordinates;
    use uuid::Uuid;

    fn logged(lsn: u64, version: u64, ordinal: u32, stream: FrameStream, record: ShardRecord) -> (Lsn, LoggedFrame) {
        let coordinates = FrameCoordinates { stream, offset: version as i64 - lsn as i64, ordinal };
        (Lsn(lsn), LoggedFrame::record(coordinates, Record::Shard(record)))
    }

    fn lease(lease_v: u64, tenure_from: Option<u64>) -> ShardRecord {
        ShardRecord::Lease { lease_v, lease_t: 90, lease_r: 10, issued: vec![MarkIssued { shard: ShardId(1), version: 18 }],
            home_epoch: 7, tenure_from }
    }

    #[tokio::test]
    async fn home_resume_folds_control_without_advancing_the_home_stream() {
        let meta = DbHead::genesis([1; 16]);
        let prepare = ShardRecord::Prepare { shard: ShardId(1), database: Uuid::from_u128(2) };
        let prepared = meta.fold_shard_record(&prepare, 2).unwrap();
        let lease = lease(30, Some(11));
        let folded = prepared.fold_shard_control(&lease, 10).unwrap();
        let lease = logged(3, 10, 0, FrameStream::Control, lease);
        let last_grant = LastGrant::Full(vec![MarkGrant { shard: ShardId::HOME, version: 8, owed: Some(ShardId(1)) }]);
        let mut mark = ShardRecord::Mark { w: 10, lease_v: 0, lease_t: 0, lease_r: 0, last_grant, issued: vec![], home_epoch: 7,
            fold: [0; 32], time_floor: Some(65), tenure_from: None };
        // The authenticated owner row carries the owed copy. Compose it from the same legacy listing for the fixture.
        let ShardRecord::Mark { last_grant, fold, .. } = &mut mark else { unreachable!() };
        *fold = folded.shard_placement().compose_mark_fold(10, 30, 90, 10, last_grant, &[], 7, 10).unwrap();
        let mark = logged(4, 10, 1, FrameStream::Control, mark);
        let copy = logged(5, 8, 0, FrameStream::Home, ShardRecord::Copy { v: 8, kind: CopyKind::Void });
        let prepare = logged(2, 2, 0, FrameStream::Home, prepare);
        let frames = vec![prepare, lease.clone(), mark, copy];

        let (resume, next) = HomeResume::of_frames(&frames, meta.clone()).unwrap();
        assert_eq!(resume.last, Version(10));
        assert_eq!(resume.stream, Some(Version(8)));
        assert_eq!(resume.home_epoch, 7);
        assert!(resume.globals.iter().all(|global| global.version < Version(10)));
        assert_eq!(next.shard_placement().lease().unwrap().through_version, 30);
        assert_eq!(next.shard_placement().mark_w(), Some(10));
        assert_eq!(next.shard_placement().mark_time_floor(), Some(65));
        assert_eq!(next.shard_placement().issued(ShardId(1)), Some(18));
        assert_eq!(next.shard_placement().mark_fold_state().tenures()[0].first_version, 11);
        assert_eq!(next.shard_placement().stream_of(ShardId(1)), None);

        assert_eq!(HomeResume::of_frames(&frames[1..], meta).err().unwrap().code, rtdb_log::errors::LOG_CORRUPTED);
        assert!(HomeResume::of_frames(&[lease], prepared).is_ok());

        let log = crate::MemoryHomeLog::starting_at(Lsn(2));
        crate::HomeLog::append(&log, frames.into_iter().map(|(_, frame)| frame).collect()).await.unwrap();
        let tail = crate::StreamTail::tail(&log, ShardId::HOME, Version(0), Version(8)).await.unwrap();
        assert_eq!(tail.iter().map(|frame| frame.version).collect::<Vec<_>>(), vec![Version(2), Version(8)]);
    }
}
