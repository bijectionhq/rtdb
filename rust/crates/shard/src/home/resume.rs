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
            last, last_time, last_commit_ts: Timestamp::MIN, stream: None, globals: Vec::new(), home_epoch: 0,
            xacts: XactLedger::default(), gating: BTreeSet::new(), erased_through: None,
        }
    }

    /// Where a home over `frames`, every frame of its log at its log position, resumes, and the placement map their
    /// `Place` records leave over `meta`, applied in version order. Home's log holds home's stream alone (SHARD-v2 §2): a
    /// frame of another stream is refused.
    pub fn of_frames(frames: &[(Lsn, LoggedFrame)], meta: DbHead) -> Result<(Self, DbHead)> {
        let mut resume = Self::after(Version(0), None);
        let mut home_frames = Vec::new();
        let mut cross = Vec::new();
        for (lsn, frame) in frames {
            let version = frame.version(*lsn)?;
            if !matches!(frame.coordinates.stream, FrameStream::Home) {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home's log holds home's stream alone: another shard's frame lies in it"));
            }
            resume.last = resume.last.max(version);
            resume.stream = Some(resume.stream.map_or(version, |head| head.max(version)));
            resume.observe(&frame.record, &frame.sections)?;
            if let Record::Shard(ShardRecord::Xact { .. } | ShardRecord::Copy { .. }) = &frame.record {
                cross.push((version, ShardId::HOME, frame.record.clone()));
            }
            home_frames.push((version, frame.record.clone(), frame.sections.clone()));
        }
        home_frames.sort_by_key(|(version, ..)| *version);
        let mut meta = meta;
        for (version, record, sections) in &home_frames {
            meta = admit_lazy_schemas(meta, sections)?;
            // SHARD-v2 R60 §3: a `Restored` fences the reservation book at its own record.
            if let Some(restored) = restored_section(sections)? {
                meta = meta.fence_reservations(version.0, restored.position.0, Some(restored.cap));
            }
            match record {
                Record::Shard(placement @ (ShardRecord::Place { .. } | ShardRecord::Prepare { .. } | ShardRecord::Stream { .. }
                    | ShardRecord::Mark { .. } | ShardRecord::Adoption { .. } | ShardRecord::Reservation { .. })) => {
                    meta = meta.fold_shard_record(placement, version.0)?;
                }
                // A reseated home rebuilds the scoped grants it owes from its log before it raises any mark (SHARD-v2 §5.1 K8).
                Record::Shard(scope @ ShardRecord::ScopedGrant { .. }) => {
                    meta = meta.fold_shard_record(scope, version.0)?;
                }
                // SHARD-v2 R60 L2: a succession moves the lost shard's stream to its successor under its new epoch.
                // R79 §3.1: a declared loss is a trail leaf of the fold, folded as every replay of home's log folds it.
                Record::Shard(succession @ (ShardRecord::ShardSuccession { .. } | ShardRecord::ShardLossDeclared { .. })) => {
                    meta = meta.fold_shard_record(succession, version.0)?;
                }
                // R79 §3.2: a reseated home rebuilds the owner segment index from its log.
                Record::Shard(segment @ ShardRecord::OwnerSegment { .. }) => {
                    meta = meta.fold_shard_record(segment, version.0)?;
                }
                _ => {}
            }
        }
        for (version, record, sections) in &home_frames {
            if ships_to_shards(record, sections) {
                resume.globals.push(GlobalRecord { version: *version, record: record.clone(), sections: sections.clone() });
            }
        }
        cross.sort_by_key(|(version, ..)| *version);
        // The Marks (SHARD-v2 §3) name the participants of a transaction no record of this log names, from the newest
        // full Mark on: it lists every transaction open when it was written, and the deltas after it the ones opened since.
        let mut predicted: BTreeMap<Version, Predicted> = BTreeMap::new();
        let newest_full = home_frames.iter().rposition(|(_, record, _)| matches!(record, Record::Shard(ShardRecord::Mark { last_grant, .. }) if last_grant.is_full()));
        for (_, record, _) in home_frames.iter().skip(newest_full.unwrap_or(0)) {
            let Record::Shard(ShardRecord::Mark { last_grant, .. }) = record else { continue };
            for grant in last_grant.grants() {
                if let Some(coordinator) = grant.owed {
                    let prediction = predicted.entry(Version(grant.version))
                        .or_insert_with(|| Predicted { coordinator, participants: BTreeSet::new() });
                    prediction.participants.insert(grant.shard);
                }
            }
        }
        resume.xacts = XactLedger::resumed(&cross, &predicted);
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
