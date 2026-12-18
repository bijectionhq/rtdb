use logkeeper_contract::{Head, Lsn, Refusal, SealSends, Versioned, WriteResult};

use crate::{DatabaseLog, head_annex::HeadAnnex, scoped_head::HeadObservation};

/// The inclusive restore boundary in the head annex.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RestorableFloor {
    pub position: u64,
    pub time_micros: Option<i64>,
}

impl RestorableFloor {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        Self::decode(&head.annex).ok_or(Refusal::Corrupted)
    }

    /// The physical archive boundary carried by a checked floor raise.
    pub fn recorded_lsn(head: &Versioned<Head>) -> Result<Option<Lsn>, Refusal> {
        Ok(HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?.floor_lsn)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Option<Self> {
        Some(HeadAnnex::decode(bytes)?.floor)
    }
}

/// One head observation of read admission and certified cryptographic collection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RetainedHistory {
    pub in_force: RestorableFloor,
    /// Collection has settled the historical copies strictly below this position.
    pub collected_before: u64,
}

impl RetainedHistory {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        Ok(Self { in_force: annex.floor, collected_before: annex.collected_before })
    }
}

/// A prepared change to the reaction checkpoint directory. Firing state
/// belongs to the head that wins the comparison and is never replaced here.
pub struct DeadlineTrim {
    pub from: Option<logkeeper_contract::Digest32>,
    pub to: Option<logkeeper_contract::Digest32>,
}

impl DatabaseLog {
    /// A policy checkpoint may use only the hot observation whose holds the
    /// writer checked. A competing annex edit sends it back for validation.
    pub async fn compare_hot_retention(
        &self, observed: HeadObservation, floor: RestorableFloor, at: Lsn, trim: Option<&DeadlineTrim>,
    ) -> WriteResult<Versioned<Head>> {
        let head = observed.head;
        self.check_head(&head.value)?;
        self.require_not_moving(&head).await?;
        if !matches!(&head.value, Head::Hot { .. }) { return Err(Refusal::NotWriter.into()); }
        let mut annex = self.read_annex(&head).await?;
        if annex.floor.position >= floor.position && trim.is_none() { return Ok(head); }
        if annex.floor.position < floor.position {
            if annex.row_deadline_append.is_some_and(|pending| pending.at() <= at) {
                return Err(Refusal::Busy.into());
            }
            annex.floor = floor;
            annex.floor_lsn = Some(at);
        }
        if let Some(trim) = trim {
            if annex.has_pending_row_deadline_append() || annex.row_deadlines.slots != trim.from {
                return Err(Refusal::HeadMoved { current: Box::new(head) }.into());
            }
            annex.row_deadlines.slots = trim.to;
        }
        let committed = self.update_annex(&head, annex).await?;
        if RestorableFloor::from_head(&committed)?.position < floor.position {
            return Err(Refusal::Corrupted.into());
        }
        Ok(committed)
    }

    /// Records a clean collection pass against the same observed head.
    /// A later pass can certify its prefix once the stored lease deadline is definitely past.
    pub async fn record_collection(&self, head: &Versioned<Head>, candidate: u64) -> WriteResult<RetainedHistory> {
        self.require_not_moving(head).await?;
        if let Head::End { .. } = &head.value {
            return Err(Refusal::Ended { current: Box::new(head.clone()) }.into());
        }
        let mut annex = self.read_annex(head).await?;
        let now = crate::KeeperTime::new(self).witness().await.map_err(|_| Refusal::Unreachable)?;
        if record_release(&mut annex, candidate, now)? {
            let committed = self.update_annex(head, annex).await?;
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
            let head = observed.head;
            self.require_not_moving(&head).await?;
            let current = RestorableFloor::from_head(&head)?;
            if current.position >= floor.position { return Ok(head); }
            if matches!(head.value, Head::End { .. }) {
                return Err(Refusal::Ended { current: Box::new(head) }.into());
            }
            // A new writer can admit pins. A proposal from the previous
            // writer's fold must be recomputed under that writer's authority.
            let same_authority = if self.scoped_heads.is_some() {
                observed.writer_epoch == epoch
            } else {
                head.version == original.version || head.differs_only_by_annex(&original)
            };
            let directly_parked = matches!(original.value, Head::Hot { .. })
                && matches!(head.value, Head::Cold(..))
                && original.version.0.checked_add(1) == Some(observed.last_seal.0);
            if !same_authority && !directly_parked {
                return Err(Refusal::HeadMoved { current: Box::new(head) }.into());
            }
            if matches!(head.value, Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) if through < at) {
                return Err(Refusal::InvalidBasis.into());
            }
            let mut annex = self.read_annex(&head).await?;
            if annex.row_deadline_append.is_some_and(|append| append.at() <= at) {
                return Err(Refusal::Busy.into());
            }
            annex.floor = floor;
            annex.floor_lsn = archive_boundary;
            match self.resend_annex(sends, &head, annex).await? {
                Some(committed) if RestorableFloor::from_head(&committed)?.position >= floor.position => return Ok(committed),
                Some(_) => return Err(Refusal::Corrupted.into()),
                // A read-back of a committed raise is sufficient to retire its prefix.
                None => observed = self.observe_head().await?,
            }
        }
        Err(Refusal::Busy.into())
    }
}

fn record_release(annex: &mut HeadAnnex, candidate: u64, now: crate::Witnessed) -> Result<bool, Refusal> {
    if candidate > annex.floor.position {
        return Err(Refusal::InvalidBasis);
    }
    if candidate <= annex.collected_before {
        return Ok(false);
    }
    if let Some((released, until)) = annex.collection_candidate {
        if released > candidate || until.judge(now) != crate::Verdict::Past {
            return Ok(false);
        }
        annex.collected_before = released;
    }
    annex.collection_candidate = if candidate == annex.collected_before {
        None
    } else {
        // KeyHome caches segment keys for `L_KEY` on a local `BootClock` (rate error <= `now.clock_bounds().max_rate_ppm`).
        // Inflate `L_KEY` by the witnessed round's actual rate bound plus timer precision on top of `now.upper()`
        // so collection never races a slow-clock KeyHome lease eviction.
        let wait = rtdb_value::lapse::rate_inflated(
            logkeeper_contract::L_KEY,
            now.clock_bounds().max_rate_ppm,
        );
        let until = crate::WitnessedDeadline::after(now, wait).map_err(|_| Refusal::Corrupted)?;
        Some((candidate, until))
    };
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::timestamp::Timestamp;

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
        let default_wait = rtdb_value::lapse::rate_inflated(
            logkeeper_contract::L_KEY,
            logkeeper_contract::DEFAULT_MAX_RATE_PPM,
        );
        let wait = rtdb_value::lapse::rate_inflated(
            logkeeper_contract::L_KEY,
            bounds.max_rate_ppm,
        );
        let default_deadline = i64::try_from(default_wait.as_micros()).unwrap();
        let deadline = i64::try_from(wait.as_micros()).unwrap();
        assert!(deadline > default_deadline && default_deadline > bare, "configured 3000 ppm strictly extends collection wait past 500 ppm and bare L_KEY");
        assert!(!record_release(&mut reopened, 11, now(bare)).unwrap());
        assert!(!record_release(&mut reopened, 11, now(default_deadline)).unwrap(), "500 ppm deadline is too early under 3000 ppm bounds");
        assert!(!record_release(&mut reopened, 11, now(deadline - 1)).unwrap());
        assert_eq!(reopened.collected_before, 0);
        assert!(record_release(&mut reopened, 11, now(deadline)).unwrap());
        assert_eq!(reopened.collected_before, 7);
        assert!(!record_release(&mut reopened, 7, now(deadline * 2)).unwrap());
        assert!(record_release(&mut reopened, 11, now(deadline * 2)).unwrap());
        assert_eq!(reopened.collected_before, 11);
        assert_eq!(reopened.collection_candidate, None);
    }
}
