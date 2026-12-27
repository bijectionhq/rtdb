//! Receipt policy and publication share a single conditional decision point.
//! A contender must finish the one durable decision before changing policy.
//! Projections only join, so a delayed helper cannot undo a later decision.

#[path = "receipt_clock_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_clock_step;

use super::{
    BirthFloorAdvance, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Pool, Register,
    RegisterKey, SendOutcome, UpdateOutcome, Uuid,
};
use crate::receipt_expiry_step::widening;
use crate::timing::{ForkTimeWitness, TargetClockPolicy, ValidatedClockBounds};
use rtdb_store::register::{Attempts, Identified};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

#[async_trait::async_trait]
pub trait ReceiptLeader: Copy + Send + Sync {
    fn instance(self) -> Uuid;
    async fn ranked(self, authority: Option<Uuid>) -> Result<bool>;
}

#[cfg(test)]
#[async_trait::async_trait]
impl ReceiptLeader for Uuid {
    fn instance(self) -> Uuid { self }
    async fn ranked(self, _: Option<Uuid>) -> Result<bool> { Ok(true) }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Publication {
    PoolPolicy { pool: Pool, bounds: ValidatedClockBounds },
    Watermark { pool: Pool, through: i64 },
    Birth { witness: ForkTimeWitness },
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReceiptClock {
    pub bounds: ValidatedClockBounds,
    pending: Option<Publication>,
}

/// The registered bounds of one pool, for its nodes to read. A pool's registered bounds only join, so what this says stays
/// true however old it is, and a node that it covers has nothing to register.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PoolClockStatement {
    bounds: ValidatedClockBounds,
}

const CLOCK_HELP_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

fn busy() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::CONTENDED, "Receipt clock decision changed or remains unsettled")
}

fn envelope(bounds: ValidatedClockBounds) -> (u64, u64, u32) {
    let limits = bounds.into_inner();
    (limits.max_behind_us, limits.max_ahead_us, limits.max_rate_ppm)
}

fn registered_bounds(outcome: SendOutcome, bounds: ValidatedClockBounds) -> Result<ValidatedClockBounds> {
    let applied = match outcome {
        SendOutcome::Applied(_) => Some(true),
        SendOutcome::NotApplied => Some(false),
        SendOutcome::Unknown => None,
    };
    receipt_clock_step::registration_settled(applied).then_some(bounds).ok_or_else(busy)
}

impl ControlRecords {
    fn receipt_clock(&self, cell: &Cell) -> Result<(Register<ReceiptClock>, RegisterKey)> {
        let family = ControlFamily::ReceiptSweep;
        Ok((self.store().family(family.declaration()), family.key(cell.as_str(), &["clock"])?))
    }

    async fn project_clock(&self, cell: &Cell, clock: &ReceiptClock) -> Result<()> {
        match &clock.pending {
            None => Ok(()),
            Some(Publication::PoolPolicy { pool, bounds }) => self.project_pool_policy(cell, pool, *bounds).await,
            Some(Publication::Watermark { pool, through }) => {
                let update = self.advance_receipt_watermark(pool, *through).await?;
                receipt_clock_step::watermark_settled(matches!(update, UpdateOutcome::Contended))
                    .then_some(()).ok_or_else(busy)
            }
            Some(Publication::Birth { witness }) => {
                let target = TargetClockPolicy::CellWide(clock.bounds);
                let advance = self.advance_receipt_birth_floor(cell, witness, target).await?;
                receipt_clock_step::birth_settled(matches!(advance, BirthFloorAdvance::UncoveredPolicy { .. }))
                    .then_some(()).ok_or_else(busy)
            }
        }
    }

    /// Help an interrupted publication before accepting another decision. Never clear a
    /// successor's pending slot, even if its value is byte-for-byte identical.
    pub(super) async fn ready_clock(&self, cell: &Cell) -> Result<Identified<ReceiptClock>> {
        // A pending projection can stall without returning an error. Release
        // the turn for DrainOnly without assuming the last send was rejected.
        self.store.space().within(CLOCK_HELP_BUDGET, self.help_clock(cell)).await.ok_or_else(|| {
            Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Receipt clock help did not settle in time")
        })?
    }

    async fn help_clock(&self, cell: &Cell) -> Result<Identified<ReceiptClock>> {
        let (rows, key) = self.receipt_clock(cell)?;
        for _ in 0..DEFAULT_CAS_BUDGET {
            let current = rows.read_identified(&key).await?.ok_or_else(busy)?;
            if current.value.pending.is_none() {
                return Ok(current);
            }
            self.project_clock(cell, &current.value).await?;
            let ready = ReceiptClock { bounds: current.value.bounds, pending: None };
            let mut clear = rows.prepare_replace(&current, &ready)?;
            if let SendOutcome::Applied(tag) = rows.send(&mut clear).await? {
                return Ok(Identified { value: ready, tag, write: clear.write_id() });
            }
        }
        Err(busy())
    }

    /// Only called with a ready snapshot taken BEFORE reading target policy and ranking.
    /// No blind retry on a newer generation. Unknown delivery is helped on the next turn.
    pub(super) async fn decide_clock(
        &self, cell: &Cell, snapshot: &Identified<ReceiptClock>, publication: Publication,
    ) -> Result<()> {
        let (rows, key) = self.receipt_clock(cell)?;
        let next = ReceiptClock { bounds: snapshot.value.bounds, pending: Some(publication) };
        snapshot.tag.at(&key)?;
        let mut proposal = rows.prepare_replace(snapshot, &next)?;
        if !matches!(rows.send(&mut proposal).await?, SendOutcome::Applied(_)) {
            return Err(busy());
        }
        self.ready_clock(cell).await?;
        Ok(())
    }

    /// Reopen a covered deployment even while a projection is blocked.
    /// Maintenance explicitly helps before collecting any new evidence.
    pub async fn open_cell_policy(
        &self, cell: &Cell, requested: ValidatedClockBounds,
    ) -> Result<ValidatedClockBounds> {
        let (rows, key) = self.receipt_clock(cell)?;
        let held = rows.read_identified(&key).await?.map(|row| row.value.bounds);
        if receipt_clock_step::reopen(held.map(envelope), envelope(requested)) {
            return held.ok_or_else(busy);
        }
        self.acquire_cell_policy(cell, requested).await
    }

    pub async fn acquire_cell_policy(
        &self, cell: &Cell, requested: ValidatedClockBounds,
    ) -> Result<ValidatedClockBounds> {
        let (rows, key) = self.receipt_clock(cell)?;
        let mut current = rows.read_identified(&key).await?;
        if receipt_clock_step::help_before_join(current.as_ref().map(|row| row.value.pending.is_some())) {
            current = Some(self.ready_clock(cell).await?);
        }
        let bounds = current.as_ref().map_or(requested, |row| row.value.bounds.join(requested));
        if !receipt_clock_step::write_cell(current.as_ref().map(|row| row.value.bounds == bounds)) {
            return Ok(bounds);
        }
        let next = ReceiptClock { bounds, pending: None };
        let mut proposal = match &current {
            None => rows.prepare_create(&key, &next)?,
            Some(current) => rows.prepare_replace(current, &next)?,
        };
        registered_bounds(rows.send(&mut proposal).await?, bounds)
    }

    pub async fn acquire_pool_policy(
        &self, cell: &Cell, pool: &Pool, requested: ValidatedClockBounds,
    ) -> Result<ValidatedClockBounds> {
        let snapshot = self.ready_clock(cell).await?;
        let required = requested.join(snapshot.value.bounds);
        let persisted = self.pool_sweep_policy_floor(cell, pool).await?;
        let bounds = persisted.map_or(required, |prior| prior.join(required));
        if receipt_clock_step::publish_pool(persisted.map(|prior| prior == bounds)) {
            self.decide_clock(cell, &snapshot, Publication::PoolPolicy { pool: pool.clone(), bounds }).await?;
        }
        Ok(bounds)
    }

    fn pool_clock_statements(&self) -> Register<PoolClockStatement> {
        self.store().family(ControlFamily::PoolClockStatement.declaration())
    }

    /// Copies `registered`, which [`Self::acquire_pool_policy`] answered for `pool`, to where the pool's nodes may read it.
    /// The registration has landed by then, so the copy never says more than Control holds. Copies join, so a late one
    /// takes nothing back.
    pub async fn state_pool_clock(&self, cell: &Cell, pool: &Pool, registered: ValidatedClockBounds) -> Result<()> {
        let key = ControlFamily::PoolClockStatement.key(cell.as_str(), &[pool.as_str()])?;
        self.pool_clock_statements().exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            widening(held.map(|statement| statement.bounds), registered, ValidatedClockBounds::covers, ValidatedClockBounds::join)
                .map(|bounds| PoolClockStatement { bounds })
        }).await?.into_update(&key)?.or_contended(&key)?;
        Ok(())
    }

    /// Bounds that Control holds for `pool` at least. `None` says nothing about what it holds.
    pub async fn stated_pool_clock(&self, cell: &Cell, pool: &Pool) -> Result<Option<ValidatedClockBounds>> {
        let key = ControlFamily::PoolClockStatement.key(cell.as_str(), &[pool.as_str()])?;
        Ok(self.pool_clock_statements().read(&key).await?.map(|statement| statement.value.bounds))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::register::RegisterStore;
    use crate::records::{BirthFloorAdvanceEvidence, WatermarkAdvanceEvidence};
    use crate::timing::{RETRY_FOR, millis};

    fn wide() -> ValidatedClockBounds {
        ValidatedClockBounds::new(logkeeper_contract::ClockBounds::new(120_000_000, 120_000_000, 500).unwrap()).unwrap()
    }

    #[tokio::test]
    async fn a_narrower_policy_narrows_neither_the_registration_nor_its_copy() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let (cell, pool, narrow) = (Cell::new("c"), Pool::new("p"), ValidatedClockBounds::DEFAULT);
        records.acquire_cell_policy(&cell, narrow).await.unwrap();
        assert_eq!(records.stated_pool_clock(&cell, &pool).await.unwrap(), None);
        for (asked, stands) in [(narrow, narrow), (wide(), wide()), (narrow, wide())] {
            let registered = records.acquire_pool_policy(&cell, &pool, asked).await.unwrap();
            assert_eq!(registered, stands);
            records.state_pool_clock(&cell, &pool, registered).await.unwrap();
            assert_eq!(records.pool_sweep_policy_floor(&cell, &pool).await.unwrap(), Some(stands));
            assert_eq!(records.stated_pool_clock(&cell, &pool).await.unwrap(), Some(stands));
        }
        records.state_pool_clock(&cell, &pool, narrow).await.unwrap();
        assert_eq!(records.stated_pool_clock(&cell, &pool).await.unwrap(), Some(wide()), "a late copy takes nothing back");
        assert_eq!(records.stated_pool_clock(&cell, &Pool::new("other")).await.unwrap(), None);
    }

    #[tokio::test]
    async fn departing_pool_without_time_survives_restart_and_blocks_stale_through() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c");
        let pool = Pool::new("departed");
        let narrow = ValidatedClockBounds::DEFAULT;
        records.acquire_cell_policy(&cell, narrow).await.unwrap();
        let stale = records.ready_clock(&cell).await.unwrap();
        let first = WatermarkAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::PoolPolicy(wide()) };
        records.reclaim_expired_receipts_owned(&cell, &pool, Uuid::new_v4(), None, first, RETRY_FOR, 60_000, 2, 2, true).await.unwrap();
        let reopened = ControlRecords::on(store);
        assert_eq!(reopened.next_reclaim_pools_batch(&cell, None, 8).await.unwrap().pools, vec![pool.clone()]);
        assert!(records.decide_clock(&cell, &stale, Publication::Watermark { pool: pool.clone(), through: 1 }).await.is_err());
        let lo = (millis(RETRY_FOR) + 125_000) * 1_000;
        let witness = ForkTimeWitness::from_validated(lo, lo, narrow, wide()).unwrap();
        let evidence = WatermarkAdvanceEvidence::Witness { witness, target_policy: TargetClockPolicy::PoolPolicy(narrow) };
        reopened.reclaim_expired_receipts_owned(&cell, &pool, Uuid::new_v4(), None, evidence, RETRY_FOR, 60_000, 2, 2, true).await.unwrap();
        assert!(reopened.receipt_watermarks().read(&records.receipt_watermark_key(&pool).unwrap()).await.unwrap().is_none());
        assert_eq!(reopened.pool_sweep_policy_floor(&cell, &pool).await.unwrap(), Some(wide()));
    }

    #[tokio::test]
    async fn cell_policy_without_birth_floor_fences_a_prepared_narrow_answer() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c");
        let narrow = ValidatedClockBounds::DEFAULT;
        records.acquire_cell_policy(&cell, narrow).await.unwrap();
        let stale = records.ready_clock(&cell).await.unwrap();
        let first = BirthFloorAdvanceEvidence::NoWitness { target_policy: TargetClockPolicy::CellWide(wide()) };
        records.reclaim_expired_receipt_births_owned(&cell, Uuid::new_v4(), None, first, 2, 2, true).await.unwrap();
        let witness = ForkTimeWitness::from_validated(100, 100, narrow, narrow).unwrap();
        assert!(records.decide_clock(&cell, &stale, Publication::Birth { witness }).await.is_err());
        let reopened = ControlRecords::on(store);
        assert_eq!(reopened.acquire_cell_policy(&cell, narrow).await.unwrap(), wide());
        let next = BirthFloorAdvanceEvidence::Witness { witness, target_policy: TargetClockPolicy::CellWide(narrow) };
        reopened.reclaim_expired_receipt_births_owned(&cell, Uuid::new_v4(), None, next, 2, 2, true).await.unwrap();
        assert!(reopened.receipt_birth_floor(&cell).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn restart_before_and_after_projection_finishes_the_decision_before_widening() {
        let cell = Cell::new("c");
        let pool = Pool::new("p");
        let narrow = ValidatedClockBounds::DEFAULT;
        let witness = ForkTimeWitness::from_validated(100, 100, narrow, narrow).unwrap();
        for action in [
            Publication::PoolPolicy { pool: pool.clone(), bounds: wide() },
            Publication::Birth { witness },
            Publication::Watermark { pool: pool.clone(), through: 10 },
        ] {
            for projected in [false, true] {
                let store = RegisterStore::in_memory();
                let records = ControlRecords::on(store.clone());
                records.acquire_cell_policy(&cell, narrow).await.unwrap();
                records.acquire_pool_policy(&cell, &pool, narrow).await.unwrap();
                let ready = records.ready_clock(&cell).await.unwrap();
                let pending = ReceiptClock { bounds: narrow, pending: Some(action.clone()) };
                let (rows, key) = records.receipt_clock(&cell).unwrap();
                let mut write = rows.prepare_replace(&ready, &pending).unwrap();
                assert!(matches!(rows.send(&mut write).await.unwrap(), SendOutcome::Applied(_)));
                if projected {
                    records.project_clock(&cell, &pending).await.unwrap();
                }
                let recovered = ControlRecords::on(store.clone());
                recovered.acquire_cell_policy(&cell, wide()).await.unwrap();
                let again = ControlRecords::on(store);
                assert_eq!(again.ready_clock(&cell).await.unwrap().value.bounds, wide());
                assert!(records.decide_clock(&cell, &ready, action.clone()).await.is_err());
                records.project_clock(&cell, &pending).await.unwrap();
                match &action {
                    Publication::Birth { .. } => assert_eq!(again.receipt_birth_floor(&cell).await.unwrap().unwrap().as_micros(), 100),
                    Publication::PoolPolicy { .. } => assert_eq!(again.pool_sweep_policy_floor(&cell, &pool).await.unwrap(), Some(wide())),
                    Publication::Watermark { .. } => {
                        let key = again.receipt_watermark_key(&pool).unwrap();
                        assert_eq!(again.receipt_watermarks().read(&key).await.unwrap().unwrap().value, 10);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn departed_policy_rank_handoff_and_equal_pending_bytes_keep_distinct_generations() {
        let store = RegisterStore::in_memory();
        let old = ControlRecords::on(store.clone());
        let cell = Cell::new("c");
        let pool = Pool::new("departed");
        let narrow = ValidatedClockBounds::DEFAULT;
        old.acquire_cell_policy(&cell, narrow).await.unwrap();
        let stale = old.ready_clock(&cell).await.unwrap();
        old.acquire_pool_policy(&cell, &pool, wide()).await.unwrap();
        let receipt = crate::standing::ReceiptKey { issued_at_millis: 10, principal: "p".into(), key: "equal".into() };
        let database = rtdb_store::register::Db(Uuid::new_v4());
        old.begin_receipt(&pool, &receipt, &crate::records::ReceiptRecord {
            request_fingerprint: [1; 32], planned: Some(database), fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
            outcome: Some(crate::records::LifecycleOutcome::Created {
                database, writer_epoch: 1, pool: pool.clone(), birth_bytes: Vec::new(),
            }),
            issued_at_millis: 10,
        }).await.unwrap().unwrap();
        let action = Publication::Watermark { pool: pool.clone(), through: 10 };
        assert!(old.decide_clock(&cell, &stale, action.clone()).await.is_err());
        let ready = old.ready_clock(&cell).await.unwrap();
        let (rows, key) = old.receipt_clock(&cell).unwrap();
        let pending = ReceiptClock { bounds: narrow, pending: Some(action) };
        let mut first = rows.prepare_replace(&ready, &pending).unwrap();
        assert!(matches!(rows.send(&mut first).await.unwrap(), SendOutcome::Applied(_)));
        let helper = ControlRecords::on(store.clone());
        let seen = rows.read_identified(&key).await.unwrap().unwrap();
        helper.project_clock(&cell, &seen.value).await.unwrap();
        let mut delayed = rows.prepare_replace(&seen, &ready.value).unwrap();
        let successor = ControlRecords::on(store);
        let reopened = successor.ready_clock(&cell).await.unwrap();
        let mut second = rows.prepare_replace(&reopened, &pending).unwrap();
        assert!(matches!(rows.send(&mut second).await.unwrap(), SendOutcome::Applied(_)));
        assert_ne!(first.write_id(), second.write_id());
        assert_eq!(successor.open_cell_policy(&cell, narrow).await.unwrap(), narrow);
        let drained = successor.reclaim_expired_receipts_owned(
            &cell, &pool, Uuid::new_v4(), None, WatermarkAdvanceEvidence::DrainOnly,
            RETRY_FOR, 60_000, 2, 2, true,
        ).await.unwrap();
        assert_eq!(drained.deleted, 1);
        helper.project_clock(&cell, &seen.value).await.unwrap();
        assert!(matches!(rows.send(&mut delayed).await.unwrap(), SendOutcome::NotApplied));
        assert_eq!(rows.read_identified(&key).await.unwrap().unwrap().write, second.write_id());
        successor.ready_clock(&cell).await.unwrap();
        assert_eq!(successor.pool_sweep_policy_floor(&cell, &pool).await.unwrap(), Some(wide()));
        let wm = successor.receipt_watermark_key(&pool).unwrap();
        assert_eq!(successor.receipt_watermarks().read(&wm).await.unwrap().unwrap().value, 10);
    }
}
