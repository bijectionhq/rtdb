use std::{collections::BTreeMap, num::NonZeroUsize, time::Duration};

use logkeeper_effects::Tick;
use logkeeper_contract::{Refusal as LogRefusal, WriteError};
use rtdb_fold_persisted::{HeadState, expiry_entries::{expiry_keys, shown_ends}};
use rtdb_row_deadlines::{ExpiryDeadline, RowRemovals};
use rtdb_row_deadline_store::RowDeadlineIndex;
use rtdb_history::row_deadline::RowAddress;
use rtdb_history::row_deadline::RowDeadlineRoots;
use rtdb_log::{deadline::{HeadRoots, RowDeadlineHead}, segment_log::SeatedLog};
use rtdb_store::register::Db;
use rtdb_typed_model::{
    erase::row_ends::takes_up, model::TableName, seek,
    submit::{Evidence, ExpiryEntry, Refusal, SWEEP_PAGE_SIZE, WindowSide},
};
use rtdb_tx::request::RequestKind;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_value::{coord::TimedCut, error::{Anomaly, Result}, id::TableRef};

use super::{CLOCK_RETRY, WriterCore, expiry_indexes, sweep_error};
use crate::pipeline::{Role, writer::fewer_rows};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owner_step;

use owner_step::Opening;

#[allow(clippy::unwrap_used, reason = "The compiler evaluates it, so a zero page does not build.")]
const PAGE: NonZeroUsize = NonZeroUsize::new(SWEEP_PAGE_SIZE).unwrap();

/// How long a walk waits before it tries work again that alone fits no record or no memory.
pub(in crate::pipeline) const STUCK_RETRY: Duration = Duration::from_secs(60);

/// Passive timer state owned by the unsharded writer.
/// A retired arm may leave an earlier wake, which the time index resolves at that wake.
#[derive(Clone, Default)]
pub(in crate::pipeline) struct OwnerExpiry {
    next: Option<i64>,
    /// The sweep waits until then after a failure. The wall clock can fall back, and would make this wait longer.
    retry_at: Option<Tick>,
    /// The last due entry that alone fits no record or no memory. The sweep goes on behind it, and starts over once nothing due is left there.
    stuck: Option<ExpiryDeadline>,
    invitation: super::ExpiryInvitation,
}

impl OwnerExpiry {
    pub(in crate::pipeline) fn invitation(&self) -> &super::ExpiryInvitation { &self.invitation }

    /// The arm that the writer owes before it appends a row that expires at `row`.
    pub(in crate::pipeline) fn claim_invitation(&self, row: i64, now: i64) -> Option<super::invitation::Arming> {
        self.invitation.claim(self.next, row, now)
    }

    pub(in crate::pipeline) fn arm(&mut self, deadline: i64) {
        (self.next, self.retry_at) = owner_step::arm(self.next, self.retry_at, deadline);
    }

    fn observed(&mut self, next: Option<i64>) {
        self.next = next;
        self.retry_at = None;
    }
}

impl WriterCore {
    /// The serving timer or the invitation that a park hands to the cell.
    pub(in crate::pipeline) fn row_expiry_due(&self) -> Option<i64> {
        self.row_expiry.next
    }

    pub(in crate::pipeline) fn row_expiry_delay(&self) -> Option<Duration> {
        if !matches!(self.role(), Role::Writer(_)) || self.require_admitted(RequestKind::Write).is_err() {
            return None;
        }
        let at = self.row_expiry_due()?;
        let due = Duration::from_micros(owner_step::micros_until(self.options.wall.now().as_micros(), at));
        let retry = self.row_expiry.retry_at.map_or(Duration::ZERO, |at| at.saturating_duration_since(self.options.monotonic.now()));
        Some(due.max(retry))
    }

    pub(in crate::pipeline) fn defer_row_expiry(&mut self) { self.defer_row_expiry_by(CLOCK_RETRY); }

    fn defer_row_expiry_by(&mut self, wait: Duration) {
        self.row_expiry.retry_at = Some(self.options.monotonic.now().saturating_add(wait));
    }

    /// Goes on behind an entry that alone fits no record, after a pause, because its neighbours can be as large. Its row stays
    /// stored, and every read has hidden it since its expiry.
    fn pass_stuck_expiry(&mut self, entry: ExpiryDeadline, refused: &Anomaly) {
        let (database, table) = (self.options.database, &entry.row.table);
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::ROW_EXPIRY_STUCK_TOTAL, refused.code.name,
            format!("The removal of one expired row of {table} fits no record or no memory, so the row stays stored. No read \
                shows it. The sweep goes on with the other rows and tries this one again: {refused}"),
        ).with_database(database.to_string()));
        tracing::warn!(metric = crate::incidents::ROW_EXPIRY_STUCK_TOTAL, %database, %table, code = %refused.code.name,
            "An expired row can not be removed");
        self.row_expiry.stuck = Some(entry);
        self.defer_row_expiry();
    }

    pub(in crate::pipeline) async fn open_automatic_expiry(&mut self) -> Result<()> {
        self.row_expiry.invitation.forget();
        if self.options.row_deadline_store.is_none() {
            return Ok(());
        }
        let head = self.applied_head()?;
        let restore = head.meta.newest_incarnation();
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let index = self.automatic_expiry_index(seat)?;
        let mut next = None;
        for _ in 0..8 {
            let named = open_roots(seat).await?;
            let roots = named.roots();
            let coverage = index.automatic_expiry_coverage(roots).await?;
            match owner_step::opening(coverage, restore, expiry_indexes(&head).next().is_some()) {
                Opening::Reads => {
                    next = Some(index.next_automatic_expiry(roots).await?);
                    break;
                }
                Opening::Nothing => {
                    next = Some(None);
                    break;
                }
                Opening::Seeds => (),
            }
            let seeded = self.seed_automatic_expiry(&head, &index, roots, head.cut(), restore).await?;
            if publish_roots(seat, named.step(roots, seeded)).await? {
                next = Some(index.next_automatic_expiry(seeded).await?);
                break;
            }
        }
        self.row_expiry.observed(next.ok_or_else(|| rtdb_log::log_error(LogRefusal::Busy))?);
        Ok(())
    }

    /// The entries of `held` whose end no version of their row has at `cut`.
    async fn ended_entries(&self, head: &HeadState, cut: TimedCut, held: Vec<ExpiryDeadline>) -> Result<Vec<ExpiryDeadline>> {
        let mut tables = BTreeMap::<TableRef, Vec<ExpiryDeadline>>::new();
        for entry in held { tables.entry(entry.row.table.clone()).or_default().push(entry); }
        let mut ended = Vec::new();
        for (table, entries) in tables {
            if !head.meta.tables(cut.basis).any(|(known, _)| *known == table) {
                ended.extend(entries);
                continue;
            }
            let resident = head.make_resident(std::slice::from_ref(&table)).await?;
            let keys = entries.iter().map(|entry| entry.row.row_key.clone()).collect();
            let shown = shown_ends(&resident, &self.buffers, &self.options.memory, &table, cut, keys).await?;
            ended.extend(entries.into_iter().filter(|entry| {
                owner_step::has_ended(shown.get(&entry.row.row_key).map(|ends| takes_up(ends, entry.at_micros)))
            }));
        }
        Ok(ended)
    }

    /// Projects the folded expiry entries at a birth, first admission, or restore. An entry whose end no version of its row
    /// has at `cut` is left out ([`takes_up`]): a rewritten row keeps its earlier entry until a sweep ends it, and an erased row
    /// must not be named again. By the same rule an entry that the index holds already stays. In a fork that is more than the
    /// folded entries say: an ancestor's erase hides its entry here also where the fork wrote a version with the same end.
    /// The seat publishes the coverage marker with the complete root.
    pub(in crate::pipeline) async fn seed_automatic_expiry(
        &self, head: &HeadState, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, cut: TimedCut, restore: u64,
    ) -> Result<RowDeadlineRoots> {
        let mut roots = self.retire_ended(head, index, roots, cut).await?;
        for (table, typed) in head.meta.tables(cut.basis).filter_map(|(table, _)| Some((table, seek::expiry_table(table)?))) {
            roots = self.seed_table(head, index, roots, cut, table, typed.table_ref()).await?;
        }
        index.cover_automatic_expiry(roots, restore).await
    }

    /// Takes the entries out of the index whose end no version of their row has at `cut`.
    async fn retire_ended(
        &self, head: &HeadState, index: &RowDeadlineIndex<'_>, mut roots: RowDeadlineRoots, cut: TimedCut,
    ) -> Result<RowDeadlineRoots> {
        let mut passed = None;
        loop {
            let old = index.automatic_expiry_page(roots, i64::MAX, PAGE, passed.as_ref()).await?;
            let Some(last) = old.last() else { return Ok(roots); };
            passed = Some(last.clone());
            let ended = self.ended_entries(head, cut, old).await?;
            roots = index.stage_automatic_expiry(roots, &RowRemovals::default(), retire(ended)).await?;
        }
    }

    /// Adds the folded entries of `rows` that the expiry index `table` holds, a page at a time.
    async fn seed_table(
        &self, head: &HeadState, index: &RowDeadlineIndex<'_>, mut roots: RowDeadlineRoots, cut: TimedCut, table: &TableRef, rows: TableRef,
    ) -> Result<RowDeadlineRoots> {
        let resident = head.make_resident(&[table.clone(), rows.clone()]).await?;
        let mut from = Vec::new();
        loop {
            let keys = expiry_keys(&resident, &self.buffers, &self.options.memory, table, cut, &from, &[], PAGE.get()).await?;
            let Some((last, _)) = keys.last() else { return Ok(roots); };
            from = owner_step::behind(last.clone());
            let named = named_rows(&keys)?;
            let nominated = named.iter().map(|(key, _)| key.clone()).collect();
            let shown = shown_ends(&resident, &self.buffers, &self.options.memory, &rows, cut, nominated).await?;
            let entries = named.into_iter()
                .filter(|(key, at)| !owner_step::has_ended(shown.get(key).map(|ends| takes_up(ends, *at))))
                .map(|(row_key, at)| (ExpiryDeadline::row(RowAddress { table: rows.clone(), row_key }, at), true)).collect();
            roots = index.stage_automatic_expiry(roots, &RowRemovals::default(), entries).await?;
        }
    }

    pub(in crate::pipeline) async fn sweep_row_expiry_page(&mut self) -> Result<bool> {
        self.require_admitted(RequestKind::Write)?;
        self.settled_prefix()?;
        let Some(next) = self.row_expiry_due() else { return Ok(false); };
        let now = self.options.wall.now().as_micros();
        if !owner_step::has_come(next, now) { return Ok(false); }

        let through = self.keeper_time().await?.lower().0;
        let seat = self.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        let mut deadlines = {
            let index = self.automatic_expiry_index(&seat)?;
            let roots = open_roots(&seat).await?.roots();
            index.automatic_expiry_page(roots, through, PAGE, self.row_expiry.stuck.as_ref()).await?
        };
        if owner_step::starts_over(deadlines.len(), self.row_expiry.stuck.is_some()) {
            self.row_expiry.stuck = None;
            self.defer_row_expiry_by(STUCK_RETRY);
            return Ok(false);
        }
        let Some(wrote) = self.sweep_deadlines(&seat, &mut deadlines).await? else { return Ok(false); };
        let next = {
            let index = self.automatic_expiry_index(&seat)?;
            let roots = open_roots(&seat).await?.roots();
            index.next_automatic_expiry(roots).await?
        };
        self.row_expiry.observed(next);
        if owner_step::waits_for_keepers(next, through, now) {
            self.defer_row_expiry();
        }
        Ok(wrote)
    }

    /// Whether the sweep of `deadlines` wrote a record, or none if it waits before it goes on.
    async fn sweep_deadlines(&mut self, seat: &SeatedLog, deadlines: &mut Vec<ExpiryDeadline>) -> Result<Option<bool>> {
        if deadlines.is_empty() { return Ok(Some(false)); }
        let basis = self.applied_head()?.cut().basis.position();
        let Some(receipt) = self.order_fitting_page(deadlines).await? else { return Ok(None); };
        match receipt.adapter {
            Some(Evidence::Applied { .. }) => Ok(Some(true)),
            Some(Evidence::Validated { .. }) => {
                self.retire_validated_expiries(seat, std::mem::take(deadlines)).await?;
                Ok(Some(false))
            }
            Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))) => {
                self.defer_row_expiry();
                Ok(None)
            }
            other => Err(sweep_error(format!("Expiry sweep at {basis} answered {other:?}"))),
        }
    }

    /// Orders the page, and a smaller one while it is refused for its size. None if one entry alone does not fit.
    /// The size of a page is known only once it is decided. What a smaller one leaves stays due.
    async fn order_fitting_page(&mut self, deadlines: &mut Vec<ExpiryDeadline>) -> Result<Option<Receipt>> {
        loop {
            let refused = match self.order_expiry_sweep(nominated(deadlines)?).await {
                Ok(receipt) => return Ok(Some(receipt)),
                Err(refused) => never_fits(refused)?,
            };
            if let Some(kept) = fewer_rows(deadlines.len()) {
                deadlines.truncate(kept);
            } else if let Some(entry) = deadlines.pop() {
                self.pass_stuck_expiry(entry, &refused);
                return Ok(None);
            }
        }
    }

    fn automatic_expiry_index(&self, seat: &SeatedLog) -> Result<RowDeadlineIndex<'_>> {
        let objects = self.options.row_deadline_store.as_ref().ok_or_else(rtdb_log::no_writer)?;
        Ok(RowDeadlineIndex::new(objects, &self.options.memory, seat.log.db.cell.as_str(), Db(seat.log.database())))
    }

    /// A page that keeps all its rows may validate without an append.
    /// It retires only its exact nominations under the writer's current seat.
    async fn retire_validated_expiries(&self, seat: &SeatedLog, deadlines: Vec<ExpiryDeadline>) -> Result<()> {
        let index = self.automatic_expiry_index(seat)?;
        let entries = retire(deadlines);
        for _ in 0..8 {
            let named = open_roots(seat).await?;
            let roots = named.roots();
            let next = index.stage_automatic_expiry(roots, &RowRemovals::default(), entries.clone()).await?;
            if next == roots || publish_roots(seat, named.step(roots, next)).await? { return Ok(()); }
        }
        Err(rtdb_log::log_error(LogRefusal::Busy))
    }
}

/// The key and the end of each live row that a page of folded expiry keys names.
fn named_rows(keys: &[(Vec<u8>, bool)]) -> Result<Vec<(Vec<u8>, i64)>> {
    keys.iter().filter(|(_, live)| *live).map(|(key, _)| {
        let (place, at_micros, id) = seek::split_expires_key(key)
            .ok_or_else(|| sweep_error("Malformed folded automatic expiry key"))?;
        Ok((rtdb_value::place::row_key(&place, id), at_micros))
    }).collect()
}

fn nominated(deadlines: &[ExpiryDeadline]) -> Result<Vec<ExpiryEntry>> {
    deadlines.iter().map(|deadline| {
        let table = TableName::new(&deadline.row.table.schema, &deadline.row.table.table)
            .ok_or_else(|| sweep_error("Invalid automatic expiry table"))?;
        Ok(ExpiryEntry { table, key: deadline.row.row_key.clone(), expires: deadline.at_micros })
    }).collect()
}

/// The refusal that the same page gets at each try: its record is too large, or what it reads needs more memory than there is.
/// Every other refusal is an error of this try.
pub(in crate::pipeline) fn never_fits(refused: Anomaly) -> Result<Anomaly> {
    let refused = rtdb_budget::memory::end_of_read(refused, true);
    let (too_large, over_memory) = (rtdb_log::errors::RECORD_TOO_LARGE, rtdb_budget::errors::READ_OVER_MEMORY);
    if owner_step::is_refused_again(refused.code == too_large, refused.code == over_memory) { Ok(refused) } else { Err(refused) }
}

fn retire(deadlines: Vec<ExpiryDeadline>) -> BTreeMap<ExpiryDeadline, bool> {
    deadlines.into_iter().map(|deadline| (deadline, false)).collect()
}

async fn open_roots(seat: &SeatedLog) -> Result<HeadRoots> {
    let observed = seat.log.head().await.map_err(rtdb_log::log_error)?;
    if !owner_step::keeps_seat(observed.value.segment().map(|current| current.id == seat.segment().id)) {
        return Err(rtdb_log::no_writer());
    }
    let RowDeadlineHead::Open(_) = RowDeadlineHead::from_head(&observed).map_err(rtdb_log::log_error)? else {
        return Err(rtdb_log::no_writer());
    };
    HeadRoots::of(observed).map_err(rtdb_log::log_error)
}

async fn publish_roots(seat: &SeatedLog, staged: HeadRoots) -> Result<bool> {
    match seat.log.publish_head_roots(staged).await {
        Ok(_) => Ok(true),
        Err(WriteError::Definite(LogRefusal::HeadMoved { .. })) => Ok(false),
        Err(error) => Err(rtdb_log::write_error(error)),
    }
}
