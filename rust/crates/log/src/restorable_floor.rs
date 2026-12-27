#[path = "restorable_floor_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restorable_floor_step;

use logkeeper_contract::{Head, Lsn, Refusal, SealSends, Versioned, WriteResult};

use crate::{DatabaseLog, head_annex::HeadAnnex, scoped_head::HeadObservation};

/// The inclusive restore boundary in the head annex.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestorableFloor {
    pub position: u64,
    pub time_micros: Option<i64>,
}

impl Default for RestorableFloor {
    fn default() -> Self {
        let (position, time_micros) = restorable_floor_step::empty_floor();
        Self { position, time_micros }
    }
}

fn decoded_snapshot(bytes: &[u8]) -> Option<restorable_floor_step::Snapshot> {
    let annex = HeadAnnex::decode(bytes)?;
    restorable_floor_step::snapshot(
        annex.floor.position, annex.floor.time_micros, annex.floor_lsn.map(|at| at.0), annex.collected_before,
    )
}

impl RestorableFloor {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        Self::decode(&head.annex).ok_or(Refusal::Corrupted)
    }

    /// The physical archive boundary carried by a checked floor raise.
    pub fn recorded_lsn(head: &Versioned<Head>) -> Result<Option<Lsn>, Refusal> {
        let boundary = restorable_floor_step::archive(decoded_snapshot(&head.annex)).ok_or(Refusal::Corrupted)?;
        Ok(boundary.map(Lsn))
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        let (position, time_micros) = restorable_floor_step::floor(decoded_snapshot(bytes))?;
        Some(Self { position, time_micros })
    }
}

/// One head observation of read admission and certified cryptographic collection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedHistory {
    pub in_force: RestorableFloor,
    /// Collection has settled the historical copies strictly below this position.
    pub collected_before: u64,
}

impl Default for RetainedHistory {
    fn default() -> Self {
        let ((position, time_micros), collected_before) = restorable_floor_step::empty_history();
        Self { in_force: RestorableFloor { position, time_micros }, collected_before }
    }
}

impl RetainedHistory {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        let ((position, time_micros), collected_before) =
            restorable_floor_step::history(decoded_snapshot(&head.annex)).ok_or(Refusal::Corrupted)?;
        Ok(Self { in_force: RestorableFloor { position, time_micros }, collected_before })
    }
}

/// A prepared change to the row deadline index. Firing state
/// belongs to the head that wins the comparison and is never replaced here.
pub struct DeadlineTrim {
    /// The head the change was staged over, the only one that takes it. A sweep of the index pages moves the head to end
    /// what was staged before it.
    pub over: logkeeper_contract::HeadVersion,
    pub to: Option<logkeeper_contract::Digest32>,
}

impl DatabaseLog {
    /// A policy checkpoint may use only the hot observation whose holds the
    /// writer checked. A competing annex edit sends it back for validation.
    pub async fn compare_hot_retention(
        &self, observed: HeadObservation, floor: RestorableFloor, at: Lsn, trim: Option<&DeadlineTrim>,
    ) -> WriteResult<Versioned<Head>> {
        observed.require_source(&self.db, self.scoped_heads().map(std::sync::Arc::as_ref))?;
        let head = observed.into_head();
        self.check_head(&head.value)?;
        self.require_not_moving(&head).await?;
        if !matches!(&head.value, Head::Open { .. }) { return Err(Refusal::NotWriter.into()); }
        let mut open = self.open_annex(head).await?;
        let version = open.over().version;
        let annex = open.value();
        let staged_here = trim.map(|trim| raise::trim_ready(version.0, trim.over.0, annex.has_pending_row_deadline_append()));
        let reserved = annex.row_deadline_append.map(|pending| pending.at().0);
        let raises = match raise::judge_hot(annex.floor.position, floor.position, reserved, at.0, staged_here) {
            raise::HotEdit::Nothing => return Ok(open.into_parts().0),
            raise::HotEdit::Held => return Err(Refusal::Busy.into()),
            raise::HotEdit::Moved => return Err(Refusal::HeadMoved { current: Box::new(open.into_parts().0) }.into()),
            raise::HotEdit::Write { raises } => raises,
        };
        let annex = open.value_mut();
        (annex.floor, annex.floor_lsn, annex.row_deadlines.slots) = raise::hot_fields(
            raises, (annex.floor, annex.floor_lsn), (floor, at), annex.row_deadlines.slots, trim.map(|trim| trim.to),
        );
        let committed = self.update_annex(open).await?;
        if !raise::reached(RestorableFloor::from_head(&committed)?.position, floor.position) {
            return Err(Refusal::Corrupted.into());
        }
        Ok(committed)
    }

    /// Records a clean collection pass against the same observed head.
    /// A later pass can certify its prefix once the stored lease deadline is definitely past.
    pub async fn record_collection(&self, head: &Versioned<Head>, candidate: u64) -> WriteResult<RetainedHistory> {
        self.require_not_moving(head).await?;
        if let Head::Ended { .. } = &head.value {
            return Err(Refusal::Ended { current: Box::new(head.clone()) }.into());
        }
        let mut annex = self.open_annex(head.clone()).await?;
        let now = crate::KeeperTime::new(self).witness().await.map_err(|_| Refusal::Unreachable)?;
        if record_release(annex.value_mut(), candidate, now)? {
            let committed = self.update_annex(annex).await?;
            return Ok(RetainedHistory::from_head(&committed)?);
        }
        Ok(RetainedHistory::from_head(head)?)
    }

    /// Commits the inclusive boundary before a caller can retire its prefix.
    /// A competing seal preserves the annex. Reapply the raise against the
    /// winning version, or use a boundary already raised by another caller.
    ///
    /// `floor.position` is a version of the database's line, which the annex records; `at` is the log position of
    /// the floor's frame in this log, the physical boundary the raise is judged at (engine audit A9): a cold image must
    /// cover it, and no pending row-deadline append may lie at or below it. Once a database's versions leave its log
    /// positions the two differ, and neither stands for the other.
    pub async fn raise_restorable_floor(
        &self, observed: HeadObservation, floor: RestorableFloor, at: Lsn,
    ) -> WriteResult<Versioned<Head>> {
        self.install_restorable_floor(observed, floor, at, Some(at)).await
    }

    /// Once a send was unknown, a raise that stops without finding its floor answers `Unknown`, never a refusal.
    pub(crate) async fn install_restorable_floor(
        &self, observed: HeadObservation, floor: RestorableFloor, at: Lsn, archive_boundary: Option<Lsn>,
    ) -> WriteResult<Versioned<Head>> {
        let mut sends = SealSends::default();
        let raised = self.install_restorable_floor_over(&mut sends, observed, floor, at, archive_boundary).await;
        raised.map_err(|error| sends.conclude(error))
    }

    async fn install_restorable_floor_over(
        &self, sends: &mut SealSends, mut observed: HeadObservation, floor: RestorableFloor, at: Lsn,
        archive_boundary: Option<Lsn>,
    ) -> WriteResult<Versioned<Head>> {
        let epoch = observed.writer_epoch;
        let original = observed.head.clone();
        for _ in 0..crate::database_scope::MAX_ANNEX_RETRY {
            observed.require_source(&self.db, self.scoped_heads().map(std::sync::Arc::as_ref))?;
            let head = observed.head.clone();
            self.require_not_moving(&head).await?;
            let found = self.floor_evidence(&original, &observed, epoch.0)?;
            match self.attempt_floor(sends, head, found, floor, at, archive_boundary).await? {
                Some(committed) if raise::reached(RestorableFloor::from_head(&committed)?.position, floor.position) => return Ok(committed),
                Some(_) => return Err(Refusal::Corrupted.into()),
                // A read-back of a committed raise is sufficient to retire its prefix.
                None => observed = self.observe_head().await?,
            }
        }
        Err(Refusal::Busy.into())
    }

    fn floor_evidence(
        &self, original: &Versioned<Head>, observed: &HeadObservation, epoch: u64,
    ) -> WriteResult<raise::Found> {
        let head = &observed.head;
        // A new writer can admit pins. A proposal from the previous
        // writer's fold must be recomputed under that writer's authority.
        let authority = if self.scoped_heads().is_some() {
            raise::Authority::Scoped { checked_epoch: epoch, writer_epoch: observed.writer_epoch.0 }
        } else {
            raise::Authority::Unscoped {
                checked_version: original.version.0, version: head.version.0, annex_only: head.differs_only_by_annex(original),
            }
        };
        let image_through = match &head.value {
            Head::Sealed { cut, .. } => Some(cut.through.0),
            Head::Open { .. } | Head::Ended { .. } => None,
        };
        let found = raise::Found {
            floor: RestorableFloor::from_head(head)?.position,
            ended: matches!(head.value, Head::Ended { .. }),
            same_authority: raise::same_authority(authority),
            directly_parked: raise::direct_park(
                matches!(original.value, Head::Open { .. }), image_through, original.version.0, observed.last_seal.0,
            ),
            image_through,
        };
        Ok(found)
    }

    async fn attempt_floor(
        &self, sends: &mut SealSends, head: Versioned<Head>, found: raise::Found, floor: RestorableFloor, at: Lsn,
        archive_boundary: Option<Lsn>,
    ) -> WriteResult<Option<Versioned<Head>>> {
        match raise::judge(found, floor.position, at.0) {
            raise::Raise::Reached => Ok(Some(head)),
            raise::Raise::Ended => Err(Refusal::Ended { current: Box::new(head) }.into()),
            raise::Raise::Moved => Err(Refusal::HeadMoved { current: Box::new(head) }.into()),
            raise::Raise::Uncovered => Err(Refusal::InvalidBasis.into()),
            raise::Raise::Open => self.write_floor(sends, head, floor, at, archive_boundary).await,
        }
    }

    async fn write_floor(
        &self, sends: &mut SealSends, head: Versioned<Head>, floor: RestorableFloor, at: Lsn, archive_boundary: Option<Lsn>,
    ) -> WriteResult<Option<Versioned<Head>>> {
        let mut open = self.open_annex(head).await?;
        let annex = open.value_mut();
        if raise::held_by(annex.row_deadline_append.map(|append| append.at().0), at.0) {
            return Err(Refusal::Busy.into());
        }
        annex.floor = floor;
        annex.floor_lsn = archive_boundary;
        self.resend_annex(sends, open).await
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod raise;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod release;

fn record_release(annex: &mut HeadAnnex, candidate: u64, now: crate::Witnessed) -> Result<bool, Refusal> {
    release::advance(
        annex.floor.position,
        &mut annex.collected_before,
        &mut annex.collection_candidate,
        candidate,
        Refusal::InvalidBasis,
        |until| until.judge(now) == crate::DeadlineVerdict::Past,
        || crate::WitnessedDeadline::after_key_lease(now).map_err(|_| Refusal::Corrupted),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn only_a_direct_park_bridges_a_changed_writer_and_a_trim_needs_its_own_idle_head() {
        use raise::{Authority, direct_park, reached, same_authority, trim_ready};

        assert!(!same_authority(Authority::Scoped { checked_epoch: 7, writer_epoch: 8 }));
        assert!(same_authority(Authority::Unscoped { checked_version: 7, version: 8, annex_only: true }));
        assert!(!same_authority(Authority::Unscoped { checked_version: 7, version: 8, annex_only: false }));
        assert!(direct_park(true, Some(0), u64::MAX - 1, u64::MAX));
        assert!(!direct_park(true, Some(0), u64::MAX, 0));
        assert!(!direct_park(true, None, 4, 5));
        assert!(!direct_park(false, Some(0), 4, 5));
        assert!(!direct_park(true, Some(0), 4, 6));
        assert!(trim_ready(4, 4, false));
        assert!(!trim_ready(4, 4, true));
        assert!(!trim_ready(5, 4, false));
        assert!(reached(u64::MAX, u64::MAX));
        assert!(!reached(u64::MAX - 1, u64::MAX));
    }

    #[test]
    fn a_trim_alone_keeps_the_time_and_archive_of_the_original_cut() {
        let held = RestorableFloor { position: 13, time_micros: Some(23) };
        let tied = RestorableFloor { position: 13, time_micros: Some(27) };
        let raised = RestorableFloor { position: 14, time_micros: Some(31) };
        let current = (held, Some(Lsn(7)));
        let slots = Some([9u8; 32]);
        assert_eq!(raise::hot_fields(false, current, (tied, Lsn(8)), slots, Some(None)), (held, Some(Lsn(7)), None));
        assert_eq!(raise::hot_fields(true, current, (raised, Lsn(8)), slots, None), (raised, Some(Lsn(8)), slots));
        assert_eq!(
            raise::hot_fields(true, current, (raised, Lsn(8)), slots, Some(Some([5; 32]))),
            (raised, Some(Lsn(8)), Some([5; 32])),
        );
        assert!(raise::held_by(Some(8), 8));
        assert!(!raise::held_by(Some(9), 8));
    }

    #[test]
    fn a_collection_receipt_waits_for_the_persisted_lease_deadline() {
        let bounds = logkeeper_contract::ClockBounds::new(500_000, 1_500_000, 3_000).unwrap();
        let now = |micros| {
            crate::Witnessed::from_verified_with_bounds(Timestamp(micros), Timestamp(micros), bounds).unwrap()
        };
        let mut annex = HeadAnnex { floor: RestorableFloor { position: 11, time_micros: None }, ..HeadAnnex::default() };
        assert!(record_release(&mut annex, 12, now(0)).is_err());
        assert!(record_release(&mut annex, 7, now(0)).unwrap());
        let mut reopened = HeadAnnex::decode(&annex.encode().unwrap()).unwrap();
        let bare = i64::try_from(logkeeper_contract::L_KEY.as_micros()).unwrap();
        let own_wait = rtdb_domain::lapse::rate_inflated(
            logkeeper_contract::L_KEY,
            bounds.max_rate_ppm,
        );
        let wait = rtdb_domain::lapse::rate_inflated(
            crate::time::KEY_COPY_HOLD,
            logkeeper_contract::MAX_CLOCK_RATE_PPM,
        );
        let own_deadline = i64::try_from(own_wait.as_micros()).unwrap();
        let deadline = i64::try_from(wait.as_micros()).unwrap();
        assert!(deadline > own_deadline && own_deadline > bare, "the wait covers a reader under any policy, past the collector's own 3000 ppm and bare L_KEY");
        assert!(!record_release(&mut reopened, 11, now(bare)).unwrap());
        assert!(!record_release(&mut reopened, 11, now(own_deadline)).unwrap(), "the collector's own rate does not bound a reader's clock");
        assert!(!record_release(&mut reopened, 11, now(deadline - 1)).unwrap());
        assert_eq!(reopened.collected_before, 0);
        let mut exhausted = reopened.clone();
        let held = exhausted.collection_candidate;
        assert!(record_release(&mut exhausted, 11, now(i64::MAX)).is_err());
        assert_eq!((exhausted.collected_before, exhausted.collection_candidate), (0, held));
        assert!(record_release(&mut exhausted, 7, now(i64::MAX)).unwrap());
        assert_eq!((exhausted.collected_before, exhausted.collection_candidate), (7, None));
        assert!(record_release(&mut reopened, 11, now(deadline)).unwrap());
        assert_eq!(reopened.collected_before, 7);
        assert!(!record_release(&mut reopened, 7, now(deadline * 2)).unwrap());
        assert!(record_release(&mut reopened, 11, now(deadline * 2)).unwrap());
        assert_eq!(reopened.collected_before, 11);
        assert_eq!(reopened.collection_candidate, None);
    }
}
