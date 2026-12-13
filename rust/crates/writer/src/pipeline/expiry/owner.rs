use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

use logkeeper_contract::{Head, Refusal as LogRefusal, Versioned, WriteError};
use rtdb_fold_persisted::{HeadState, row_deadlines::{ExpiryDeadline, RowDeadlineIndex, RowRemovals}};
use rtdb_history::row_deadline::RowAddress;
use rtdb_log::{deadline::{RowDeadlineHead, RowDeadlineRoots}, segment_log::SeatedLog};
use rtdb_store::register::{Db, Pool};
use rtdb_typed::{model::TableName, seek, submit::{Evidence, ExpiryEntry, Refusal, SWEEP_PAGE_SIZE, SWEEP_PRINCIPAL, Submit, WindowSide}};
use rtdb_tx::request::RequestKind;
use rtdb_value::{coord::{DatabaseId, LogId, TimedCut}, error::Result, labels::DecisionVisibility};

use super::{CLOCK_RETRY_MICROS, WriterCore, expiry_indexes, expiry_keys, sweep_error};
use crate::pipeline::Role;

const PAGE: NonZeroUsize = NonZeroUsize::new(SWEEP_PAGE_SIZE).unwrap();

/// Passive timer state owned by the unsharded writer.
/// A retired arm may leave an earlier wake, which the time index resolves at that wake.
#[derive(Default)]
pub(in crate::pipeline) struct OwnerExpiry {
    next: Option<i64>,
    retry_at: Option<i64>,
}

impl OwnerExpiry {
    pub(in crate::pipeline) fn arm(&mut self, deadline: i64) {
        if self.next.is_none_or(|next| deadline < next) {
            self.next = Some(deadline);
            self.retry_at = None;
        }
    }

    fn observed(&mut self, next: Option<i64>) {
        self.next = next;
        self.retry_at = None;
    }
}

impl WriterCore {
    fn owns_automatic_expiry(&self) -> bool {
        self.options.shards.get() == 1 && !self.is_sharded()
    }

    /// The serving timer or the invitation that a park hands to the cell.
    pub(in crate::pipeline) fn row_expiry_due(&self) -> Option<i64> {
        self.owns_automatic_expiry().then_some(self.row_expiry.next).flatten()
    }

    pub(in crate::pipeline) fn row_expiry_delay(&self) -> Option<Duration> {
        if !matches!(self.role(), Role::Writer(_)) || self.require_admitted(RequestKind::Write).is_err() {
            return None;
        }
        let at = self.row_expiry_due()?;
        let at = self.row_expiry.retry_at.map_or(at, |retry| at.max(retry));
        Some(Duration::from_micros(at.saturating_sub(self.options.wall.now().as_micros()).max(0) as u64))
    }

    pub(in crate::pipeline) fn defer_row_expiry(&mut self) {
        self.row_expiry.retry_at = Some(self.options.wall.now().as_micros().saturating_add(CLOCK_RETRY_MICROS));
    }

    pub(in crate::pipeline) async fn open_automatic_expiry(&mut self) -> Result<()> {
        if !self.owns_automatic_expiry() || self.options.row_deadline_store.is_none() {
            return Ok(());
        }
        let head = self.head();
        let restore = head.meta.restores().last().map_or(0, |mark| mark.at);
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let index = self.automatic_expiry_index(seat)?;
        let mut next = None;
        for _ in 0..8 {
            let (observed, roots) = open_roots(seat).await?;
            let coverage = index.automatic_expiry_coverage(roots).await?;
            if coverage == Some(restore) {
                next = Some(index.next_automatic_expiry(roots).await?);
                break;
            }
            if coverage.is_none() && expiry_indexes(&head).next().is_none() {
                next = Some(None);
                break;
            }
            let seeded = self.seed_automatic_expiry(&head, &index, roots, head.cut(), restore).await?;
            if publish_roots(seat, observed, seeded).await? {
                next = Some(index.next_automatic_expiry(seeded).await?);
                break;
            }
        }
        self.row_expiry.observed(next.ok_or_else(|| rtdb_log::log_error(LogRefusal::Busy))?);
        Ok(())
    }

    pub(in crate::pipeline) fn observe_automatic_expiry(&mut self, next: Option<i64>) {
        self.row_expiry.observed(next);
    }

    /// Projects the folded expiry entries at a birth, first admission, or restore.
    /// The seat publishes the coverage marker with the complete root.
    pub(in crate::pipeline) async fn seed_automatic_expiry(
        &self, head: &HeadState, index: &RowDeadlineIndex<'_>, mut roots: RowDeadlineRoots, cut: TimedCut, restore: u64,
    ) -> Result<RowDeadlineRoots> {
        loop {
            let old = index.fired_automatic_expiries(roots, i64::MAX, PAGE).await?;
            if old.is_empty() { break; }
            roots = index.stage_automatic_expiry(roots, &RowRemovals::default(), retire(old)).await?;
        }
        for (table, typed) in head.meta.tables(cut.basis).filter_map(|(table, _)| Some((table, seek::expiry_table(table)?))) {
            let resident = head.make_resident(std::slice::from_ref(table)).await?;
            let mut from = Vec::new();
            loop {
                let keys = expiry_keys(&resident, &self.buffers, &self.options.memory, table, cut, &from, &[], PAGE.get()).await?;
                let Some((last, _)) = keys.last() else { break; };
                from = last.clone();
                from.push(0);
                let mut entries = BTreeMap::new();
                for (key, live) in keys {
                    if !live { continue; }
                    let (place, at_micros, id) = seek::split_expires_key(&key)
                        .ok_or_else(|| sweep_error("Malformed folded automatic expiry key"))?;
                    let row = RowAddress { table: typed.table_ref(), row_key: rtdb_value::place::row_key(&place, id) };
                    entries.insert(ExpiryDeadline::row(row, at_micros), true);
                }
                roots = index.stage_automatic_expiry(roots, &RowRemovals::default(), entries).await?;
            }
        }
        index.cover_automatic_expiry(roots, restore).await
    }

    pub(in crate::pipeline) async fn sweep_row_expiry_page(&mut self) -> Result<bool> {
        self.require_admitted(RequestKind::Write)?;
        let Role::Writer(epoch) = self.role() else { return Err(rtdb_log::no_writer()); };
        let Some(next) = self.row_expiry_due() else { return Ok(false); };
        let now = self.options.wall.now().as_micros();
        if next > now { return Ok(false); }

        let through = self.keeper_time().await?.lower().0;
        let seat = self.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        let deadlines = {
            let index = self.automatic_expiry_index(&seat)?;
            let (_, roots) = open_roots(&seat).await?;
            index.fired_automatic_expiries(roots, through, PAGE).await?
        };
        let wrote = if deadlines.is_empty() {
            false
        } else {
            let basis = self.head().cut().basis.position();
            let entries = deadlines.iter().map(|deadline| {
                let table = TableName::new(&deadline.row.table.schema, &deadline.row.table.table)
                    .ok_or_else(|| sweep_error("Invalid automatic expiry table"))?;
                Ok(ExpiryEntry { table, key: deadline.row.row_key.clone(), expires: deadline.at_micros })
            }).collect::<Result<Vec<_>>>()?;
            let database = LogId::of(DatabaseId(self.database_id())).bytes();
            let submit = Submit::sweep(database, basis, entries);
            let receipt = self.writes().adapter_submit(epoch.0, SWEEP_PRINCIPAL, submit, DecisionVisibility::unrestricted()).await?;
            match receipt.adapter {
                Some(Evidence::Applied { .. }) => true,
                Some(Evidence::Validated { .. }) => {
                    self.retire_validated_expiries(&seat, deadlines).await?;
                    false
                }
                Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => {
                    self.defer_row_expiry();
                    return Ok(false);
                }
                other => return Err(sweep_error(format!("Expiry sweep at {basis} answered {other:?}"))),
            }
        };
        let next = {
            let index = self.automatic_expiry_index(&seat)?;
            let (_, roots) = open_roots(&seat).await?;
            index.next_automatic_expiry(roots).await?
        };
        self.row_expiry.observed(next);
        if next.is_some_and(|at| through < at && at <= now) {
            self.defer_row_expiry();
        }
        Ok(wrote)
    }

    fn automatic_expiry_index(&self, seat: &SeatedLog) -> Result<RowDeadlineIndex<'_>> {
        let objects = self.options.row_deadline_store.as_ref().ok_or_else(rtdb_log::no_writer)?;
        let pool = Pool::new(seat.log.db.pool.name.as_str());
        Ok(RowDeadlineIndex::new(objects, &self.options.memory, &pool, Db(seat.log.database())))
    }

    /// A page that keeps all its rows may validate without an append.
    /// It retires only its exact nominations under the writer's current seat.
    async fn retire_validated_expiries(&self, seat: &SeatedLog, deadlines: Vec<ExpiryDeadline>) -> Result<()> {
        let index = self.automatic_expiry_index(seat)?;
        let entries = retire(deadlines);
        for _ in 0..8 {
            let (observed, roots) = open_roots(seat).await?;
            let next = index.stage_automatic_expiry(roots, &RowRemovals::default(), entries.clone()).await?;
            if next == roots || publish_roots(seat, observed, next).await? { return Ok(()); }
        }
        Err(rtdb_log::log_error(LogRefusal::Busy))
    }
}

fn retire(deadlines: Vec<ExpiryDeadline>) -> BTreeMap<ExpiryDeadline, bool> {
    deadlines.into_iter().map(|deadline| (deadline, false)).collect()
}

async fn open_roots(seat: &SeatedLog) -> Result<(Versioned<Head>, RowDeadlineRoots)> {
    let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
    if observed.value.segment().is_none_or(|current| current.id != seat.segment().id) {
        return Err(rtdb_log::no_writer());
    }
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&observed).map_err(rtdb_log::log_error)? else {
        return Err(rtdb_log::no_writer());
    };
    Ok((observed, roots))
}

async fn publish_roots(seat: &SeatedLog, observed: Versioned<Head>, roots: RowDeadlineRoots) -> Result<bool> {
    match seat.log.compare_row_deadline_roots(observed, roots).await {
        Ok(_) => Ok(true),
        Err(WriteError::Definite(LogRefusal::HeadMoved { .. })) => Ok(false),
        Err(error) => Err(rtdb_log::write_error(error)),
    }
}
