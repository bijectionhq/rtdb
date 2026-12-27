//! What RTDB has against a write of a head, said before Logkeeper is called.
//!
//! Logkeeper fences the live segment before it writes the next head. A refusal of the register would then come too late: the
//! writer is gone, and the reason is lost on the way through Logkeeper. So a seal is judged over the head that it names first,
//! and only one without an objection is sent.
//!
//! The register writes bytes, and three facts about a seal are not in them: that it goes on in the tenure of the writer before
//! it, that it ends a segment at a batch that a quorum held, and that it ends a database under a restore. A [`Judgement`] holds
//! them for the put of that one seal, for as long as the seal runs. The register judges the bytes again on the object that it
//! replaces, so a judgement can only be outrun, never replayed: it names one version of one head.
//!
//! Every seal of RTDB goes through [`ScopedHeads`] or [`crate::scoped_head::staging::StagedLog`]. A seal that was not judged opens a new
//! tenure, waits for a restore, and is held back by a quarantine.

use super::register::selected_move;
use super::*;
use crate::refusal::HeadRefusal;

#[path = "judge_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w50_step;
use judge_w50_step::Review;

/// What the put of one judged seal has to know beside its bytes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Said {
    /// The segment that the seal rolls off.
    pub(super) roll: Option<SegmentId>,
    pub(super) recovers: bool,
    /// The marked object under which the seal ends the database, as its turn names it.
    pub(super) ends_over: Option<Bytes>,
}

#[derive(Debug)]
struct Entry {
    id: u64,
    key: String,
    /// The version that the seal replaces. `None` for the roll of a writer, which goes over any version of the head that names
    /// its segment.
    expected: Option<HeadVersion>,
    said: Said,
}

impl Entry {
    fn covers(&self, key: &str, version: Option<HeadVersion>) -> bool {
        self.key == key && (self.expected.is_none() || version.is_none() || self.expected == version)
    }
}

/// The seals that run now. A node has few of them at a time.
#[derive(Debug, Default)]
pub(super) struct Judged {
    next: u64,
    entries: Vec<Entry>,
}

/// A seal that nothing speaks against. It is held until Logkeeper has answered.
#[must_use = "The register forgets what the seal is once this is dropped"]
pub(crate) struct Judgement<'a> {
    registers: &'a ScopedHeadRegisters,
    id: u64,
}

impl Drop for Judgement<'_> {
    fn drop(&mut self) { self.registers.running().entries.retain(|entry| entry.id != self.id); }
}

/// Decorator: the [`Heads`] of a scoped log. It judges each write before it hands it on.
pub(crate) struct ScopedHeads {
    pub(crate) inner: Arc<dyn Heads>,
    pub(crate) registers: Arc<ScopedHeadRegisters>,
}

impl Heads for ScopedHeads {
    fn birth<'a>(&'a self, db: &'a LogRef, birth: Birth) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        self.inner.birth(db, birth)
    }

    fn seal(&self, envelope: SealEnvelope) -> BoxFuture<'_, WriteResult<Sealed>> {
        Box::pin(async move {
            envelope.check()?;
            let _judged = self.registers.judge_seal(None, &envelope).await?;
            self.inner.seal(envelope).await
        })
    }

    fn set_annex<'a>(
        &'a self, db: &'a LogRef, expected: HeadVersion, annex: Bytes,
    ) -> BoxFuture<'a, WriteResult<Versioned<Head>>> {
        Box::pin(async move {
            self.registers.judge_annex(db, expected, &annex).await?;
            self.inner.set_annex(db, expected, annex).await
        })
    }
}

impl ScopedHeadRegisters {
    fn running(&self) -> std::sync::MutexGuard<'_, Judged> {
        self.judged.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// What was said of the seal over `version` of the head at `key`. Nothing for a seal that was not judged.
    pub(super) fn judged(&self, key: &str, version: HeadVersion) -> Said {
        self.running().entries.iter().find(|entry| entry.covers(key, Some(version)))
            .map(|entry| entry.said.clone()).unwrap_or_default()
    }

    /// Two seals over one version have at most one winner, and their bytes do not tell them apart. So the second waits,
    /// unless the same is said of both.
    pub(super) fn hold(
        &self, key: String, expected: Option<HeadVersion>, said: Said,
    ) -> Result<Judgement<'_>, HeadRefusal> {
        let mut running = self.running();
        if running.entries.iter().any(|entry| entry.covers(&key, expected) && entry.said != said) {
            return Err(Cause::Busy.into());
        }
        let id = running.next;
        running.next = id.wrapping_add(1);
        running.entries.push(Entry { id, key, expected, said });
        Ok(Judgement { registers: self, id })
    }

    fn seal_facts(turn: Option<&RestoreTurn>, envelope: &SealEnvelope) -> Result<Said, HeadRefusal> {
        let db = envelope.log_ref();
        let recovers = envelope.recovery().is_some();
        let mut said = Said { roll: envelope.roll(), recovers, ends_over: None };
        if let Some(turn) = turn {
            if !turn.ends() || turn.db != *db { return Err(Cause::InvalidBasis.into()); }
            // The turn ends the database at a parked base and does nothing else. No keeper held a batch of that base.
            if recovers || !matches!(envelope.next(), Next::End(Ending::Closed { .. })) { return Err(Cause::Busy.into()); }
            said.ends_over = Some(turn.mark().clone());
        }
        Ok(said)
    }

    /// Judges `envelope` over the head that stands now. `turn` is that of an End under a restore, and nothing else has one
    /// here.
    ///
    /// A head at another version, or one that ended, is Logkeeper's to answer: the seal may have landed already, and only
    /// Logkeeper can tell. Logkeeper also has the last word on everything that the head itself rules out.
    pub(crate) async fn judge_seal(
        &self, turn: Option<&RestoreTurn>, envelope: &SealEnvelope,
    ) -> Result<Judgement<'_>, HeadRefusal> {
        let db = envelope.log_ref();
        let said = Self::seal_facts(turn, envelope)?;
        // It is held before the head is read, so nothing else is said of this version in between.
        let judgement = self.hold(head_key(db), Some(envelope.expected()), said)?;
        let observed = self.read_log(db, turn).await?;
        let head = &observed.head;
        if matches!(envelope.next(), Next::Open { .. }) {
            if !scoped_head_w30_step::serves_pool(self.source.get().map(|bound| head.owner == bound.served.owner)) {
                return Err(Cause::NotInScope.into());
            }
            check_seal_predecessor(head, envelope.expected())?;
        }
        match judge_w50_step::review(
            head.version == envelope.expected(), matches!(&head.value, Head::Ended { .. }), turn.is_some(), observed.is_hidden(),
        ) {
            Review::Defer => return Ok(judgement),
            Review::Busy => return Err(Cause::Busy.into()),
            Review::Judge => {}
        }
        self.judge_over(head, envelope).await.map_err(Unwritten::refusal)?;
        Ok(judgement)
    }

    /// Judges the roll of a writer off `segment`, which Logkeeper seals itself over each version that an annex change makes. A
    /// put that does not leave `segment` finds no tenure to go on in and is refused, so one word covers all these versions.
    pub(crate) async fn judge_roll(&self, db: &LogRef, segment: SegmentId) -> Result<Judgement<'_>, HeadRefusal> {
        let judgement = self.hold(head_key(db), None, Said { roll: Some(segment), ..Said::default() })?;
        let observed = self.read_log(db, None).await?;
        let head = &observed.head;
        if head.value.segment().is_none_or(|open| open.id != segment) { return Ok(judgement); }
        let roll = SealEnvelope::new(db, head.version, Next::Open { checkpoint: None, last_allowed: None }).rolling_from(segment);
        self.judge_over(head, &roll).await.map_err(Unwritten::refusal)?;
        Ok(judgement)
    }

    async fn judge_over(&self, head: &Versioned<Head>, envelope: &SealEnvelope) -> Result<(), Unwritten> {
        let consumes = match envelope.next() {
            Next::Open { .. } => self.judge_open(head, envelope).await?,
            Next::Move { to } => {
                let destination = self.source.get().is_none_or(|bound| bound.served.owner == *to);
                Self::judge_move(head, envelope, destination, head.owner != *to)?;
                true
            }
            Next::Park { cut } => {
                if matches!(&head.value, Head::Open { .. }) {
                    self.open_park_cut(envelope.log_ref(), head.version, cut, &envelope.annex_over(&head.annex), None).await?;
                }
                false
            }
            Next::End(_) => {
                self.judge_end(head, envelope).await?;
                false
            }
        };
        Self::passes(&head.annex, consumes, matches!(envelope.next(), Next::End(_)), envelope.recovery().is_some())
    }

    async fn judge_open(&self, head: &Versioned<Head>, envelope: &SealEnvelope) -> Result<bool, Unwritten> {
        let annex = HeadAnnex::decode(&head.annex).ok_or(Cause::Corrupted)?;
        if let Some(resume) = annex.selected_control(ControlKind::Resume) {
            if !ownership::prepares_resume(
                matches!(&head.value, Head::Sealed { .. }), head.owner == envelope.log_ref().owner,
                matches!(envelope.next(), Next::Open { checkpoint: None, last_allowed: None }),
                matches!(envelope.annex(), SealAnnex::Set(prepared) if *prepared == head.annex),
            ) {
                return Err(Ruling::Resuming.into());
            }
            self.prepare_resume_seal(envelope, resume).await?;
            return Ok(true);
        }
        Ok(false)
    }

    fn judge_move(
        head: &Versioned<Head>, envelope: &SealEnvelope, names_destination: bool, leaves_source: bool,
    ) -> Result<(), Unwritten> {
        // Logkeeper would fence a live writer for good before the register could refuse.
        if !matches!(&head.value, Head::Sealed { .. }) { return Err(Cause::NotFenced.into()); }
        let seal = ownership::MoveSeal {
            names_destination, keeps_annex: true, leaves_source,
            consumes: judge_w50_step::consumes_move(
                selected_move(&head.annex)?.is_some(),
                matches!(envelope.annex(), SealAnnex::Set(annex) if *annex == head.annex),
            ),
        };
        match ownership::adopts(seal, true, ownership::Unchanged { annex: true, image: true }) {
            ownership::Adoption::Adopted => Ok(()),
            ownership::Adoption::Lost | ownership::Adoption::Malformed => Err(Cause::NotFenced.into()),
        }
    }

    async fn judge_end(&self, head: &Versioned<Head>, envelope: &SealEnvelope) -> Result<(), Unwritten> {
        if !matches!(self.cut_source(envelope.log_ref()), CutSource::Own { .. }) {
            let annex = envelope.annex_over(&head.annex);
            self.check_order(envelope.log_ref(), head.version, false, &annex, envelope.recovery()).await?;
        }
        Ok(())
    }

    /// Whether the control and the quarantine of the head with `annex` let a seal pass. `consumes` says that the seal is the
    /// one that the selected Move or Resume waits for.
    ///
    /// A head has one control slot, and an incident recorded against a Move or a Resume takes that slot for the marked
    /// Standing, so a head that still selects one carries no mark.
    pub(super) fn passes(annex: &Bytes, consumes: bool, ending: bool, recovers: bool) -> Result<(), Unwritten> {
        let carried = HeadAnnex::decode(annex).ok_or_else(malformed)?;
        let fence = control::write_fence(carried.control.as_ref().map(|control| (control.kind(), ())));
        // A resolution passes whatever the mark says.
        let asks = match ownership::leave(consumes, control::selects_transfer(fence), ending, recovers) {
            ownership::Leave::Refused => return Err(malformed().into()),
            ownership::Leave::Consumes => return Ok(()),
            ownership::Leave::Resolves => false,
            ownership::Leave::Asks => true,
        };
        let marked = {
            let carried = Self::require_unfenced_annex(annex)?;
            asks && Self::marked(&carried)?
        };
        if ownership::held_back(marked, ending, recovers) { return Err(Ruling::Quarantined.into()); }
        Ok(())
    }

    /// Judges an edit of the annex that seals nothing, over the head that stands now.
    async fn judge_annex(&self, db: &LogRef, expected: HeadVersion, annex: &Bytes) -> Result<(), HeadRefusal> {
        let observed = self.read_log(db, None).await?;
        if observed.head.version != expected || matches!(&observed.head.value, Head::Ended { .. }) { return Ok(()); }
        Self::admit_annex(&observed.head.annex, annex).map_err(|error| match error {
            Unwritten::Refused(refusal) => refusal,
            // The head decoded, so what is wrong is the proposal.
            Unwritten::Register(_) => Cause::Malformed.into(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn born() -> (ScopedHeadRegisters, DbRef) {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper_testkit::MemoryRegisters::new()));
        let db = crate::memory::named("c", "p").db(Uuid::from_u128(1));
        let log = log_ref(&db);
        let head = HeadRecord {
            log_ref: log.clone(), version: HeadVersion(1), nonce: 1, annex: HeadAnnex::default().encode().unwrap(),
            head: Head::Sealed { cut: SealedCut::empty([9; 32]), proof: DurablePoint::Empty },
        };
        bijection_object_store::Objects::put_if(&registers, &head_key(&log), head.bytes().into(), Condition::Absent).await.unwrap();
        (registers, db)
    }

    #[tokio::test]
    async fn two_seals_over_one_version_wait_unless_the_same_is_said_of_both() {
        let (registers, db) = born().await;
        let key = head_key(&log_ref(&db));
        let roll = Said { roll: Some(SegmentId(5)), ..Said::default() };
        let held = registers.hold(key.clone(), Some(HeadVersion(1)), roll.clone()).unwrap();
        let same = registers.hold(key.clone(), Some(HeadVersion(1)), roll.clone()).unwrap();
        assert_eq!(registers.hold(key.clone(), Some(HeadVersion(1)), Said::default()).err(), Some(Cause::Busy.into()));
        assert!(registers.hold(key.clone(), Some(HeadVersion(2)), Said::default()).is_ok());
        drop(held);
        assert_eq!(registers.judged(&key, HeadVersion(1)), roll);
        drop(same);
        assert_eq!(registers.judged(&key, HeadVersion(1)), Said::default());
    }

    #[tokio::test]
    async fn the_roll_of_a_writer_speaks_for_every_version_of_its_head_until_it_is_over() {
        let (registers, db) = born().await;
        let key = head_key(&log_ref(&db));
        let rolls = registers.judge_roll(&log_ref(&db), SegmentId(5)).await.unwrap();
        for version in [HeadVersion(1), HeadVersion(7)] {
            assert_eq!(registers.judged(&key, version).roll, Some(SegmentId(5)));
            assert_eq!(registers.hold(key.clone(), Some(version), Said::default()).err(), Some(Cause::Busy.into()));
        }
        assert_eq!(registers.judged("another", HeadVersion(1)), Said::default());
        drop(rolls);
        assert_eq!(registers.judged(&key, HeadVersion(1)), Said::default());
        assert!(registers.hold(key, Some(HeadVersion(1)), Said::default()).is_ok());
    }

    #[tokio::test]
    async fn a_head_that_moves_or_resumes_refuses_a_plain_wake_by_name() {
        let id = Uuid::from_u128(3);
        for (control, ruling) in [
            (Control::moving(id, b"fence"), Ruling::Moving(id)), (Control::Resume(Bytes::from_static(b"resume")), Ruling::Resuming),
        ] {
            let (registers, db) = born().await;
            let before = registers.read(&db, None).await.unwrap();
            let head = registers.commit_exact_control(&db, &before, ControlBasis::Unfenced, Some(control)).await.unwrap();
            let wake = SealEnvelope::new(&log_ref(&db), head.version, Next::Open { checkpoint: None, last_allowed: None });
            assert_eq!(registers.judge_seal(None, &wake).await.err(), Some(ruling.into()));
        }
    }

    #[tokio::test]
    async fn an_end_without_its_order_is_refused_before_it_is_sent() {
        let (registers, db) = born().await;
        let end = Next::End(Ending::Closed { expected_end: Lsn(0), memo: Bytes::new() });
        let end = SealEnvelope::new(&log_ref(&db), HeadVersion(1), end);
        assert_eq!(registers.judge_seal(None, &end).await.err(), Some(Cause::Malformed.into()));
        let digest = registers.keep_evidence(&db, EvidenceKind::Terminal, Bytes::from_static(br#"{"predecessor":1}"#)).await.unwrap();
        let ordered = HeadAnnex { control: Some(Control::Terminal { digest }), ..HeadAnnex::default() }.encode().unwrap();
        assert!(registers.judge_seal(None, &end.with_annex(ordered)).await.is_ok());
    }
}
