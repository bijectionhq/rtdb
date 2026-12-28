use std::{collections::BTreeSet, num::NonZeroUsize, time::Duration};

use bijection_effects::Tick;
use rtdb_fold_persisted::expiry_entries::{ExpiryDeadline, RowAddress, expiry_keys, shown_ends};
use rtdb_domain::row_ends::ShownEnd;
use rtdb_typed_model::seek;
use rtdb_submit::submit::{Evidence, ExpiryEntry, Refusal, SWEEP_PAGE_SIZE, WindowSide};
use rtdb_schema::model::TableName;
use rtdb_tx::request::RequestKind;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_value::error::{Anomaly, Result};
use rtdb_storage_encoding::id::TableRef;

use super::{CLOCK_RETRY, WriterCore, sweep_error};
use crate::pipeline::{Role, writer::fewer_rows};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owner_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owner_w46_step;
use owner_w46_step::expires_together;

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
        let next = self.expiry_page(i64::MAX, None).await?.first().map(|entry| entry.at_micros);
        self.row_expiry.observed(next);
        Ok(())
    }

    async fn expiry_page(&self, through: i64, after: Option<&ExpiryDeadline>) -> Result<Vec<ExpiryDeadline>> {
        let head = self.applied_head()?;
        self.expiry_page_at(&head, head.cut(), through, after).await
    }

    pub(in crate::pipeline) async fn expiry_page_at(
        &self, head: &rtdb_fold_persisted::HeadState, cut: rtdb_storage_encoding::coord::TimedCut,
        through: i64, after: Option<&ExpiryDeadline>,
    ) -> Result<Vec<ExpiryDeadline>> {
        let mut earliest = BTreeSet::new();
        for (table, typed) in head.meta.tables(cut.basis).filter_map(|(table, _)| Some((table, seek::expiry_table(table)?))) {
            let rows = typed.table_ref();
            let resident = head.make_resident(&[table.clone(), rows.clone()]).await?;
            let mut from = Vec::new();
            loop {
                let keys = expiry_keys(&resident, &self.buffers, &self.options.memory, table, cut, &from, &[], PAGE.get()).await?;
                let Some((last, _)) = keys.last() else { break; };
                from = owner_step::behind(last.clone());
                let named = named_rows(&keys)?;
                let nominated = named.iter().map(|(key, _)| key.clone()).collect();
                let shown = shown_ends(&resident, &self.buffers, &self.options.memory, &rows, cut, nominated).await?;
                let entries = named.into_iter()
                    .filter(|(key, at)| shown.get(key).is_some_and(|ends| expires_together(ends, *at)));
                retain_earliest(&mut earliest, &rows, entries, through, after);
            }
        }
        Ok(earliest.into_iter().collect())
    }

    pub(in crate::pipeline) async fn sweep_row_expiry_page(&mut self) -> Result<bool> {
        self.require_admitted(RequestKind::Write)?;
        self.settled_prefix()?;
        let Some(next) = self.row_expiry_due() else { return Ok(false); };
        let now = self.options.wall.now().as_micros();
        if !owner_step::has_come(next, now) { return Ok(false); }

        let through = self.keeper_time().await?.lower().timestamp().0;
        let mut deadlines = self.expiry_page(through, self.row_expiry.stuck.as_ref()).await?;
        if owner_step::starts_over(deadlines.len(), self.row_expiry.stuck.is_some()) {
            self.row_expiry.stuck = None;
            self.defer_row_expiry_by(STUCK_RETRY);
            return Ok(false);
        }
        let Some(wrote) = self.sweep_deadlines(&mut deadlines).await? else { return Ok(false); };
        let next = self.expiry_page(i64::MAX, None).await?.first().map(|entry| entry.at_micros);
        self.row_expiry.observed(next);
        if owner_step::waits_for_keepers(next, through, now) {
            self.defer_row_expiry();
        }
        Ok(wrote)
    }

    /// Whether the sweep of `deadlines` wrote a record, or none if it waits before it goes on.
    async fn sweep_deadlines(&mut self, deadlines: &mut Vec<ExpiryDeadline>) -> Result<Option<bool>> {
        if deadlines.is_empty() { return Ok(Some(false)); }
        let basis = self.applied_head()?.cut().basis.position();
        let Some(receipt) = self.order_fitting_page(deadlines).await? else { return Ok(None); };
        match receipt.adapter {
            Some(Evidence::Applied { .. }) => Ok(Some(true)),
            Some(Evidence::Validated { .. }) => {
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

}

/// The key and the end of each live row that a page of folded expiry keys names.
fn named_rows(keys: &[(Vec<u8>, bool)]) -> Result<Vec<(Vec<u8>, i64)>> {
    keys.iter().filter(|(_, live)| *live).map(|(key, _)| {
        let (place, at_micros, id) = seek::split_expires_key(key)
            .ok_or_else(|| sweep_error("Malformed folded automatic expiry key"))?;
        Ok((rtdb_storage_encoding::row_key::row_key(&place, id), at_micros))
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

/// Merge one table's candidates into the earliest page across all tables.
fn retain_earliest(
    earliest: &mut BTreeSet<ExpiryDeadline>, table: &TableRef, entries: impl Iterator<Item = (Vec<u8>, i64)>,
    through: i64, after: Option<&ExpiryDeadline>,
) {
    for (row_key, at) in entries {
        let entry = ExpiryDeadline::row(RowAddress { table: table.clone(), row_key }, at);
        if owner_w46_step::in_window(entry.at_micros, through, after.is_none_or(|last| &entry > last)) {
            earliest.insert(entry);
            if earliest.len() > PAGE.get() { earliest.pop_last(); }
        }
    }
}

#[test]
fn the_folded_expiry_walk_nominates_only_the_last_end_of_a_live_row() {
    use ShownEnd::{At, Never, Unread};
    assert!(!expires_together(&[], 3));
    assert!(!expires_together(&[At(2), At(3)], 2));
    assert!(expires_together(&[At(2), At(3)], 3));
    assert!(!expires_together(&[At(2), At(3)], 4));
    assert!(!expires_together(&[At(3), Never], 3));
    assert!(expires_together(&[Unread], 3));
    assert!(expires_together(&[Never, At(4), Unread], 3));
    assert!(expires_together(&[At(3), At(3), At(2)], 3));
}

#[test]
fn the_expiry_cursor_excludes_only_visited_rows_at_the_clock_bound() {
    let table = TableRef { schema: "app".into(), table: "events".into() };
    let deadline = |key| ExpiryDeadline::row(RowAddress { table: table.clone(), row_key: vec![key] }, 3);
    let mut earliest = BTreeSet::new();
    let entries = [(vec![1], 3), (vec![2], 3), (vec![3], 3), (vec![4], 4)];
    retain_earliest(&mut earliest, &table, entries.into_iter(), 3, Some(&deadline(2)));
    assert_eq!(earliest, BTreeSet::from([deadline(3)]));
}
