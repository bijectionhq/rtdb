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
        let mut marker = meta.fence_incarnation().marker
            .max(Version(meta.shard_placement().mark_fold_state().incarnation().marker_version));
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
                    if matches!(frame.record, Record::Shard(ShardRecord::FenceIntent { .. }
                        | ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. })) {
                        return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, "A fence intent, loss batch or loss outcome requires Control"));
                    }
                    resume.stream = Some(version);
                    resume.observe(&frame.record, &frame.sections)?;
                    if let Record::Shard(ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Held { .. }) = &frame.record {
                        cross.push((version, ShardId::HOME, frame.record.clone()));
                    }
                    meta = admit_lazy_schemas(meta, &frame.sections)?;
                    if let Some((at, edits)) = home_tenancy_edits(version, &frame.record, &frame.sections)? {
                        meta = meta.fold_home_tenancy_at(at, marker, &edits)?;
                    }
                    fold_history_floor(&mut meta, version, &frame.sections)?;
                    // SHARD-v2 R60 §3: a `Restored` fences the reservation book at its own record.
                    if let Some(restored) = restored_section(&frame.sections)? {
                        meta = meta.fence_reservations(version.0, restored.position.0, Some(restored.cap));
                        meta = meta.rewind_home_tenancy(version, restored.position)?;
                        marker = version;
                    }
                    if let Record::Shard(placement @ (ShardRecord::Place { .. } | ShardRecord::FlushedPlace { .. } | ShardRecord::AdoptedRoots { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
                        | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. } | ShardRecord::ScopedGrant { .. }
                        | ShardRecord::ShardSuccession { .. } | ShardRecord::ShardLossDeclared { .. } | ShardRecord::OwnerSegment { .. }
                        | ShardRecord::Lease { .. } | ShardRecord::ScanCovered { .. } | ShardRecord::CutoverChecked { .. })) = &frame.record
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
        let scoped = meta.shard_placement().unit_scopes().grants().iter().map(|(&version, grant)| (Version(version), grant));
        resume.xacts = XactLedger::resumed(&cross, &predicted, scoped);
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

/// Opens the one tenancy edit in Home's own frame, at the decision version rather than the Xact terminal.
pub(super) fn home_tenancy_edits(
    version: Version, record: &Record, sections: &rtdb_history::Entry,
) -> Result<Option<(Version, rtdb_fold_persisted::history::TenancyEdits)>> {
    use rtdb_fold_persisted::history::TenancyEdits;
    use rtdb_value::schema::Schema;

    let direct = sections.decode_section::<TenancyEdits>()?;
    if direct.is_some() && sections.section(<rtdb_fold_persisted::sections::TxBatch as Schema>::NAME).is_none() {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
            "A home tenancy section requires its transaction batch"));
    }
    let share = match record {
        Record::Shard(record) => record.share_of(),
        Record::Beacon => None,
    };
    if let Some((at, share)) = share
        && share.sections.iter().any(|section| section.family() == TenancyEdits::NAME)
    {
        if direct.is_some() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER,
                "A home tenancy copy has two edit sections"));
        }
        let entry = rtdb_history::Entry::new(share.sections.to_vec())?;
        return Ok(entry.decode_section::<TenancyEdits>()?.map(|edits| (Version(at), edits)));
    }
    Ok(direct.map(|edits| (version, edits)))
}

pub(super) fn has_home_tenancy_edits(record: &Record, sections: &rtdb_history::Entry) -> bool {
    use rtdb_fold_persisted::history::TenancyEdits;
    use rtdb_value::schema::Schema;
    sections.section(TenancyEdits::NAME).is_some()
        || matches!(record, Record::Shard(record) if record.share_of().is_some_and(|(_, share)| {
            share.sections.iter().any(|section| section.family() == TenancyEdits::NAME)
        }))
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

    #[test]
    fn home_tenancy_copy_projects_the_decision_version_without_advancing_the_data_head() -> Result<()> {
        use rtdb_fold_persisted::{catalog::roots::host_inventory, history::TenancyEdits, sections::TxBatch};
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_history::mark_fold::{TrailKind, tree_of};
        use rtdb_typed::tenancy::{SeatEdit, TenancySeat};
        use rtdb_value::{cell::{CellRange, KeyHashRange}, schema::Framed};

        let inventory = host_inventory();
        let home = DbHead::genesis([1; 16]);
        let home = home.admit_schemas(home.admitted_schemas().lazy_admissions(&inventory)?.unwrap(), &inventory)?
            .fold_shard_record(&ShardRecord::Place {
                places: vec![PlaceRange::Cells { start: 5_u64.to_be_bytes(), end: Some(20_u64.to_be_bytes()) }],
                shard: ShardId(1), epoch: 1, seat: None,
            }, 3)?;
        let edit = SeatEdit {
            replaced: vec![], vacate: vec![], decision: [3; 32],
            seats: vec![TenancySeat { range: KeyHashRange::new(5, 20).unwrap(), participant: [2; 32], claims_required: true }],
        };
        let edits = TenancyEdits::new(home.fence_incarnation(), [(rtdb_value::place::FamilyKey { prefix: [0; 4], family: rtdb_value::place::FamilyId([1; 32]) }, edit)].into()).unwrap();
        let section = Framed::encode(&edits)?.into_untyped();
        let copy = Record::Shard(ShardRecord::Copy { v: 9, kind: CopyKind::Xact {
            share: vec![1], sections: vec![section.clone()],
        } });
        let empty = rtdb_history::Entry::default();
        let (version, edit) = home_tenancy_edits(Version(10), &copy, &empty)?.unwrap();
        assert_eq!(version, Version(9));
        let projected = home.fold_home_tenancy_at(version, home.fence_incarnation().marker, &edit)?;
        assert_eq!(projected.head(), home.head());
        let trail = projected.shard_placement().mark_fold_state().trail();
        let leaf = trail.last_key_value().unwrap().1;
        assert_eq!(leaf.kind, TrailKind::Tenancy { changed: CellRange::new(5, Some(20))? });
        assert_eq!(leaf.version, 9);
        assert_eq!(leaf.tenancy, Some(tree_of(&projected.tenancy_leaves_at(version)?)));
        assert!(has_home_tenancy_edits(&copy, &empty));
        let visible = rtdb_history::Entry::new(vec![section.clone(), Framed::encode(&TxBatch { payload: vec![], objects: vec![] })?.into_untyped()])?;
        assert!(home_tenancy_edits(Version(10), &copy, &visible).is_err());
        assert!(home_tenancy_edits(Version(10), &Record::Beacon, &rtdb_history::Entry::new(vec![section])?).is_err());
        Ok(())
    }

    fn logged(lsn: Lsn, version: Version, ordinal: u32, stream: FrameStream, record: ShardRecord) -> (Lsn, LoggedFrame) {
        let coordinates = FrameCoordinates { stream, offset: version.0 as i64 - lsn.0 as i64, ordinal };
        (lsn, LoggedFrame::record(coordinates, Record::Shard(record)))
    }

    fn lease(lease_v: Version, tenure_from: Option<Version>) -> ShardRecord {
        ShardRecord::Lease { lease_v: lease_v.0, lease_t: 90, lease_r: 10, issued: vec![MarkIssued { shard: ShardId(1), version: 18 }],
            home_epoch: 7, tenure_from: tenure_from.map(|version| version.0) }
    }

    #[tokio::test]
    async fn home_resume_folds_control_without_advancing_the_home_stream() {
        let meta = DbHead::genesis([1; 16]);
        let prepare = ShardRecord::Prepare { shard: ShardId(1), database: Uuid::from_u128(2), capacity: 16 };
        let prepared = meta.fold_shard_record(&prepare, 2).unwrap();
        let lease = lease(Version(30), Some(Version(11)));
        let folded = prepared.fold_shard_control(&lease, 10).unwrap();
        let lease = logged(Lsn(3), Version(10), 0, FrameStream::Control, lease);
        let last_grant = LastGrant::Full(vec![MarkGrant { shard: ShardId::HOME, version: 8, owed: Some(ShardId(1)) }]);
        let mut mark = ShardRecord::Mark { w: 10, lease_v: 0, lease_t: 0, lease_r: 0, last_grant, issued: vec![], home_epoch: 7,
            fold: [0; 32], time_floor: Some(65), tenure_from: None };
        // The authenticated owner row carries the owed copy. Compose it from the same legacy listing for the fixture.
        let ShardRecord::Mark { last_grant, fold, .. } = &mut mark else { unreachable!() };
        *fold = folded.shard_placement().compose_mark_fold(10, 30, 90, 10, last_grant, &[], 7, 10).unwrap();
        let mark = logged(Lsn(4), Version(10), 1, FrameStream::Control, mark);
        let copy = logged(Lsn(5), Version(8), 0, FrameStream::Home, ShardRecord::Copy { v: 8, kind: CopyKind::Void });
        let prepare = logged(Lsn(2), Version(2), 0, FrameStream::Home, prepare);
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

    /// R87 X.36.1: a Mark keeps its Control position and certifies a cut below it; replay folds it in Control order, and
    /// refuses a cut above the position or below an earlier Mark's.
    #[test]
    fn x36_a_control_mark_certifies_below_its_position_and_replays_in_order() {
        let meta = DbHead::genesis([1; 16]);
        let prepare = ShardRecord::Prepare { shard: ShardId(1), database: Uuid::from_u128(2), capacity: 16 };
        let prepared = meta.fold_shard_record(&prepare, 2).unwrap();
        let lease = lease(Version(30), Some(Version(11)));
        let leased = prepared.fold_shard_control(&lease, 10).unwrap();
        let mark = |prefix: &DbHead, w: u64| {
            let last_grant = LastGrant::Full(vec![MarkGrant { shard: ShardId(1), version: 9, owed: None }]);
            let fold = prefix.shard_placement().compose_control_mark_fold(w, &last_grant, 7, None).unwrap();
            ShardRecord::Mark { w, lease_v: 0, lease_t: 0, lease_r: 0, last_grant, issued: vec![], home_epoch: 7, fold,
                time_floor: None, tenure_from: None }
        };
        let capped = mark(&leased, 8);
        let frames = vec![
            logged(Lsn(2), Version(2), 0, FrameStream::Home, prepare),
            logged(Lsn(3), Version(10), 0, FrameStream::Control, lease),
            logged(Lsn(4), Version(10), 1, FrameStream::Control, capped.clone()),
        ];
        let (resume, next) = HomeResume::of_frames(&frames, meta).unwrap();
        assert_eq!(resume.control_tail, Some((Version(10), 1)), "the Mark keeps its Control position");
        assert_eq!(next.shard_placement().mark_w(), Some(8), "the certified cut is the fold's w, not the frame version");

        let above = mark(&leased, 11);
        assert_eq!(leased.fold_shard_control(&above, 10).unwrap_err().code, rtdb_fold_persisted::errors::FOLD_MISMATCH,
            "a Mark never certifies past its own position");
        let marked = leased.fold_shard_control(&capped, 10).unwrap();
        let regressed = mark(&marked, 7);
        assert_eq!(marked.fold_shard_control(&regressed, 12).unwrap_err().code, rtdb_fold_persisted::errors::FOLD_MISMATCH,
            "a later Mark never certifies below an earlier one");
        let same = mark(&marked, 8);
        assert!(marked.fold_shard_control(&same, 12).is_ok(), "a capped Mark may repeat the cut it certified");
    }
}
