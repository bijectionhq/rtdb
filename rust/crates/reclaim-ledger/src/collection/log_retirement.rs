//! How far a database's log is given up, and what of that is still owed.
//!
//! Logkeeper destroys segments and keeps its own record of each until it is gone. What it cannot know is what RTDB decided and
//! what an erase may conclude from it, and that is the one row at `collection/log-retirement/<db>`:
//!
//! 1. The decision is stored first, with the segments that can have a copy in the recovery history. Any node goes on from it.
//! 2. The keys go. From the end of their lease on nobody reads the records, wherever a ciphertext is still kept.
//! 3. The keepers' copies go. A keeper that is away holds up this step alone.
//! 4. The copies in the recovery history go.
//!
//! The row stays for ever. A node that was suspended over the whole disposal then finds the log ended and gone, and decides
//! nothing again.

use bytes::Bytes;
use {logkeeper_proto::{Cause, WriteFailure}, logkeeper_contract::Lsn};
use rtdb_log::{
    AccountedHistory, DatabaseLog, KeeperTime, SegmentSpan, TrimBasis, Witnessed, WitnessedDeadline, database_scope::HistoryGivenUp,
    settled_children::SettledChildren,
};
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::log_retirement_step as step;
pub use step::Held;
use super::{COLLECTION_FORMAT, CollectionKey, CollectionRecords, Completion, ObjectKey, Tag, is_past, key_step, malformed_retirement};

/// Every key through `through` is retired in both regions, and nobody uses one from `until` on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeysGone {
    through: u64,
    until: WitnessedDeadline,
}

/// The end of a log that was given up as a whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EndedLog {
    end: u64,
    /// When nobody uses one of its keys any more, once all are retired.
    keys_until: Option<WitnessedDeadline>,
    /// Logkeeper has no record of it.
    disposed: bool,
}

/// The row. See the module.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogRetirement {
    format: u8,
    /// RTDB gave up every record at or below it. It is the end of a segment.
    through: u64,
    /// Logkeeper has no record of a segment at or below it.
    trimmed: u64,
    /// In ascending order.
    keys: Vec<KeysGone>,
    /// The segments whose copies in the recovery history are not known to be gone.
    copies: Vec<SegmentSpan>,
    ended: Option<EndedLog>,
}

impl Default for LogRetirement {
    fn default() -> Self {
        Self { format: COLLECTION_FORMAT, through: 0, trimmed: 0, keys: Vec::new(), copies: Vec::new(), ended: None }
    }
}

/// The first frame that retirement does not yet rule out, and why it may remain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetainedFrame {
    pub position: u64,
    pub held: Held,
}

impl LogRetirement {
    pub fn through(&self) -> Lsn { Lsn(self.through) }

    /// Whether a pass still has something to do for what was given up.
    pub fn is_owed(&self) -> bool {
        step::is_owed(self.ended.map(|end| end.disposed), self.copies.len(), self.trimmed, self.through)
    }

    /// Whether the log was given up as a whole and nothing of it is left.
    pub fn is_gone(&self) -> bool {
        step::is_gone(self.ended.is_some_and(|ended| ended.disposed), self.copies.len())
    }

    pub fn first_retained(&self, now: Witnessed) -> RetainedFrame {
        self.first_retained_where(is_past(now))
    }

    fn first_retained_where(&self, past: impl Fn(WitnessedDeadline) -> bool) -> RetainedFrame {
        let through = self.unreadable_where(&past);
        let position = rtdb_storage_encoding::counter::next_or_last(through);
        // At exhaustion there is no successor. The last frame still blocks a destruction grant.
        let held = self.held_where(position, through, past).unwrap_or(Held::Retiring);
        RetainedFrame { position, held }
    }

    fn unreadable_where(&self, past: impl Fn(WitnessedDeadline) -> bool) -> u64 {
        let ended = self.ended.map(|ended| (ended.end, ended.keys_until.map(&past)));
        let keys = match step::expired_end(ended) {
            Some(end) => end,
            None => step::lease_frontier(self.keys.iter().rev().find(|gone| past(gone.until)).map(|gone| gone.through)),
        };
        step::frontier(keys, self.copies.iter().map(|copy| copy.base).min())
    }

    /// The end of the log and the deadline of its keys, once all of them are retired and no copy is left.
    pub(super) fn whole(&self) -> Option<Completion> {
        let ended = self.ended.map(|ended| (ended.end, ended.keys_until));
        step::whole_log(ended, self.copies.len()).map(|(end, until)| Completion { end, until: until.as_micros() })
    }

    /// Where the log ended, once it was given up as a whole.
    pub fn ended_at(&self) -> Option<Lsn> { self.ended.map(|ended| Lsn(ended.end)) }

    fn held_where(&self, at: u64, through: u64, past: impl Fn(WitnessedDeadline) -> bool) -> Option<Held> {
        if step::is_unreadable(at, through) { return None; }
        let until = match &self.ended {
            Some(ended) => ended.keys_until,
            None => self.keys.iter().find(|gone| gone.through >= at).map(|gone| gone.until),
        };
        Some(step::held(at, self.through, self.ended.is_some(), until.map(past)))
    }

    /// From when nobody reads a record of the log, which ended at `end`. `None` while a key or a copy is left.
    pub fn unreadable_from(&self, end: Lsn) -> Option<WitnessedDeadline> {
        self.whole().and_then(|whole| whole.at(end.0)).map(WitnessedDeadline::from_micros)
    }

    fn keys_gone_through(&self) -> u64 { step::lease_frontier(self.keys.last().map(|gone| gone.through)) }

    fn give_up(&mut self, segments: &[SegmentSpan], ships: bool) {
        // A log that ended goes as a whole, and its copies are on the row already.
        if self.ended.is_some() { return; }
        self.through = step::given_up_through(self.through, segments.iter().map(|segment| segment.end).max());
        if ships { self.owe_copies(segments); }
    }

    fn owe_copies(&mut self, segments: &[SegmentSpan]) {
        for segment in segments {
            if !self.copies.contains(segment) { self.copies.push(*segment); }
        }
    }

    /// Refuses another end of the same log.
    fn end_at(&mut self, end: u64, segments: &[SegmentSpan]) -> Result<()> {
        match step::end_edit(self.ended.map(|ended| ended.end), end) {
            step::EndEdit::Replay => Ok(()),
            step::EndEdit::Conflict => Err(malformed_retirement()),
            step::EndEdit::Record(end) => {
                self.ended = Some(EndedLog { end, keys_until: None, disposed: false });
                self.owe_copies(segments);
                Ok(())
            }
        }
    }

    /// Forgets a lease that has passed once a later one has too.
    fn record_keys_gone(&mut self, through: u64, until: WitnessedDeadline, past: impl Fn(WitnessedDeadline) -> bool) {
        let Some(through) = step::uncovered_cut_step(self.keys_gone_through(), through) else { return };
        let expired = self.keys.iter().rposition(|gone| past(gone.until));
        let (first, keep) = step::lease_window(self.keys.len(), expired);
        self.keys.drain(..first);
        self.keys.truncate(keep);
        self.keys.push(KeysGone { through, until });
    }

    fn encode(&self) -> Result<Bytes> { serde_json::to_vec(self).map(Bytes::from).map_err(|_| malformed_retirement()) }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let row: Self = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
        let ascends = row.keys.is_sorted_by(|a, b| a.through < b.through);
        if !step::valid_row(
            key_step::format_matches(row.format, COLLECTION_FORMAT), ascends, row.keys.len(),
            row.keys_gone_through(), row.trimmed, row.through,
        ) {
            return Err(malformed_retirement());
        }
        Ok(row)
    }
}

impl CollectionRecords<'_> {
    /// The row of `database`. A log that was never given up in part or as a whole has the default one.
    pub async fn log_retirement(&self, database: Uuid) -> Result<LogRetirement> {
        let key = CollectionKey::LogRetirement { database }.encode()?;
        Ok(self.tagged_log_retirement(&key).await?.0)
    }

    async fn tagged_log_retirement(&self, key: &ObjectKey) -> Result<(LogRetirement, Option<Tag>)> {
        let observed = self.store.get_tagged(key).await?
            .map(|(bytes, tag)| LogRetirement::decode(&bytes).map(|row| (row, tag))).transpose()?;
        Ok(step::observation_step(observed, LogRetirement::default()))
    }

    /// Makes `edit` on the row as it is read, and again on every winner of a race.
    async fn edit_log_retirement(&self, database: Uuid, edit: impl Fn(&mut LogRetirement) -> Result<()> + Send + Sync) -> Result<LogRetirement> {
        let key = CollectionKey::LogRetirement { database }.encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            if rtdb_buggify::buggify!("reclaim_ledger::delay_log_retirement") { rtdb_effects::yield_now().await; }
            let (current, tag) = self.tagged_log_retirement(&key).await?;
            let mut next = current.clone();
            edit(&mut next)?;
            let outcome = if current == next {
                step::Edit::Unchanged
            } else {
                step::Edit::CompareAndSet(self.write_tagged_bytes(&key, tag.as_ref(), next.encode()?).await?)
            };
            if let Some(row) = step::finish_edit(outcome, next) { return Ok(row); }
        }
    }

    /// Records that the segments of the live `log` that end at or below `through` are given up, and destroys nothing yet.
    ///
    /// Nothing walks the rows for one that a crash left alone. Whoever is not itself run by a stored due of the database arms
    /// one between this and [`Self::retire_through`].
    ///
    /// `basis` replaces the records for a recovery, and `accounted` says that the archive answers whoever else asks for one.
    pub async fn give_up_through(
        &self, log: &DatabaseLog, basis: &TrimBasis, accounted: &AccountedHistory, through: Lsn,
    ) -> Result<LogRetirement> {
        let (database, name) = (log.database(), rtdb_log::log_address::log_ref(&log.db));
        if !basis.covers(&name, through) || !accounted.covers(database, through) { return Err(rtdb_log::log_error(Cause::InvalidBasis)); }
        let row = self.log_retirement(database).await?;
        if row.ended.is_some() || row.through >= through.0 { return Ok(row); }
        let segments = log.ended_spans(row.through(), through).await?;
        self.edit_log_retirement(database, |row| { row.give_up(&segments, log.ships_history()); Ok(()) }).await
    }

    /// [`Self::give_up_through`], and takes what is given up as far as it goes now. Repeat it while the row
    /// [is owed](LogRetirement::is_owed). A row that another node raised past `through` is left to a pass with a newer basis.
    pub async fn retire_through(
        &self, log: &DatabaseLog, basis: &TrimBasis, accounted: &AccountedHistory, through: Lsn,
    ) -> Result<LogRetirement> {
        let (database, name) = (log.database(), rtdb_log::log_address::log_ref(&log.db));
        let mut row = self.give_up_through(log, basis, accounted, through).await?;
        let given_up = row.through();
        if !row.is_owed() || row.ended.is_some() || !basis.covers(&name, given_up) || !accounted.covers(database, given_up) { return Ok(row); }
        if row.trimmed < row.through { row = self.trim_log(log, basis, accounted, row).await?; }
        self.retire_copies(log, row).await
    }

    async fn shred_log_keys(
        &self, log: &DatabaseLog, basis: &TrimBasis, accounted: &AccountedHistory, row: LogRetirement,
    ) -> Result<LogRetirement> {
        if let Some(through) = step::uncovered_cut_step(row.keys_gone_through(), row.through).map(Lsn)
            && let Some(shredded) = log.shred_through(basis, accounted, through).await?
        {
            return self.record_keys_gone(log, through, shredded.unusable_from()).await;
        }
        Ok(row)
    }

    async fn trim_log(
        &self, log: &DatabaseLog, basis: &TrimBasis, accounted: &AccountedHistory, row: LogRetirement,
    ) -> Result<LogRetirement> {
        let through = row.through();
        let mut row = self.shred_log_keys(log, basis, accounted, row).await?;
        let trimmed = match log.trim_through(basis, accounted, through).await {
            Ok(trimmed) => trimmed,
            // The head still needs one of the segments, or its chain does not show yet that it does not.
            Err(WriteFailure::Definite(Cause::Needed { .. })) => return Ok(row),
            Err(error) => return Err(rtdb_log::write_error(error)),
        };
        if let Some(through) = step::uncovered_cut_step(row.keys_gone_through(), through.0).map(Lsn)
            && let Some(until) = log.trimmed_keys_unusable_from(&trimmed).await?
        {
            row = self.record_keys_gone(log, through, until).await?;
        }
        if let Some(limit) = step::completed_trim(through.0, trimmed.retirement.is_complete()) {
            row = self.edit_log_retirement(log.database(), |row| { row.trimmed = row.trimmed.max(limit); Ok(()) }).await?;
        }
        Ok(row)
    }

    async fn record_keys_gone(&self, log: &DatabaseLog, through: Lsn, until: WitnessedDeadline) -> Result<LogRetirement> {
        let now = KeeperTime::new(log).witness().await?;
        self.edit_log_retirement(log.database(), |row| { row.record_keys_gone(through.0, until, is_past(now)); Ok(()) }).await
    }

    /// Gives up the whole of an ended log and takes it as far as it goes now: every segment, and every attempt that lost its
    /// compare-and-set, the lost segment of a declared loss among them. Repeat it until [`LogRetirement::is_gone`].
    ///
    /// Nothing is decided while the head does not show the end that `given_up` records.
    pub async fn retire_ended_log(&self, log: &DatabaseLog, given_up: &HistoryGivenUp, children: &SettledChildren) -> Result<LogRetirement> {
        let (database, end) = (log.database(), given_up.end());
        if given_up.db() != database { return Err(malformed_retirement()); }
        let mut row = self.log_retirement(database).await?;
        if row.ended.is_none() {
            let Some(segments) = log.given_up_segments(given_up, children, row.through()).await? else { return Ok(row) };
            row = self.edit_log_retirement(database, |row| row.end_at(end.0, &segments)).await?;
        }
        let ended = row.ended.filter(|ended| ended.end == end.0).ok_or_else(malformed_retirement)?;
        if ended.keys_until.is_none() {
            let until = log.shred_ended(given_up, children).await?.unusable_from();
            row = self.edit_ended_log(database, |ended| { ended.keys_until.get_or_insert(until); }).await?;
        }
        if !ended.disposed && log.dispose(given_up, children).await.map_err(rtdb_log::write_error)?.retirement.is_complete() {
            row = self.edit_ended_log(database, |ended| ended.disposed = true).await?;
        }
        self.retire_copies(log, row).await
    }

    async fn edit_ended_log(&self, database: Uuid, edit: impl Fn(&mut EndedLog) + Send + Sync) -> Result<LogRetirement> {
        self.edit_log_retirement(database, |row| {
            edit(row.ended.as_mut().ok_or_else(malformed_retirement)?);
            Ok(())
        }).await
    }

    /// Deletes copies whose key is gone, oldest first. The rest waits for the next pass.
    async fn retire_copies(&self, log: &DatabaseLog, mut row: LogRetirement) -> Result<LogRetirement> {
        let ended = row.ended.map(|end| end.keys_until);
        let gone = row.keys_gone_through();
        let mut due: Vec<_> = row.copies.iter().copied().filter(|copy| step::copy_due_step(copy.end, gone, ended)).collect();
        due.sort_unstable_by_key(|copy| (copy.base, copy.end));
        let mut windows = 0;
        for copy in due {
            loop {
                let Some(next) = step::copy_window_step(windows) else { return Ok(row) };
                windows = next;
                if log.retire_shipped(copy).await? { break; }
            }
            row = self.edit_log_retirement(log.database(), |row| { row.copies.retain(|left| *left != copy); Ok(()) }).await?;
        }
        Ok(row)
    }

    /// Records what a pass over an ended log would.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn end_log_for_test(&self, database: Uuid, end: u64, keys_until: Option<WitnessedDeadline>, disposed: bool) {
        let ended = Some(EndedLog { end, keys_until, disposed });
        let written = self.edit_log_retirement(database, |row| { row.ended = ended; Ok(()) }).await;
        assert!(written.is_ok(), "the row of the test is written");
    }

    /// Whether nothing of the log of `database` is left. One that never had a log has no row, and it is not asked for one.
    pub(super) async fn log_is_gone(&self, database: Uuid) -> Result<bool> {
        let row = self.log_retirement(database).await?;
        Ok(row == LogRetirement::default() || row.is_gone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DB: Uuid = Uuid::from_u128(7);

    fn span(id: u128, base: u64, end: u64) -> SegmentSpan { SegmentSpan { segment: Uuid::from_u128(id), base, end } }

    fn until(at: i64) -> WitnessedDeadline { WitnessedDeadline::from_micros(at) }

    /// Every deadline up to `at` has passed.
    fn now(at: i64) -> impl Fn(WitnessedDeadline) -> bool { move |until| until.as_micros() <= at }

    fn held(row: &LogRetirement, position: u64, at: i64) -> Option<Held> {
        row.held_where(position, row.unreadable_where(now(at)), now(at))
    }

    #[test]
    fn a_retirement_at_the_last_frame_does_not_wrap_the_frontier() {
        let row = LogRetirement {
            ended: Some(EndedLog { end: u64::MAX, keys_until: Some(until(2)), disposed: false }),
            ..LogRetirement::default()
        };
        assert_eq!(row.first_retained_where(now(1)), RetainedFrame { position: 1, held: Held::Leased });
        assert_eq!(row.first_retained_where(now(2)), RetainedFrame { position: u64::MAX, held: Held::Retiring });
    }

    #[test]
    fn a_later_trim_does_not_take_back_what_an_earlier_lease_already_freed() {
        let mut row = LogRetirement { through: 9, ..LogRetirement::default() };
        row.record_keys_gone(5, until(100), now(0));
        assert_eq!(row.unreadable_where(now(99)), 0);
        assert_eq!(row.unreadable_where(now(100)), 5);
        row.record_keys_gone(9, until(200), now(150));
        assert_eq!(row.unreadable_where(now(150)), 5);
        assert_eq!(row.unreadable_where(now(200)), 9);
    }

    #[test]
    fn a_replayed_trim_cannot_replace_the_latest_expired_lease() {
        let mut row = LogRetirement { through: 17, ..LogRetirement::default() };
        row.keys = (1..=16).map(|through| KeysGone { through, until: until(through as i64) }).collect();
        let original = row.clone();
        row.record_keys_gone(16, until(50), now(2));
        row.record_keys_gone(15, until(50), now(2));
        assert_eq!(row, original);
        row.record_keys_gone(17, until(50), now(2));
        assert_eq!(row.keys.len(), 16);
        assert_eq!(row.unreadable_where(now(2)), 2);
        assert_eq!(row.unreadable_where(now(16)), 16);
        assert_eq!(row.unreadable_where(now(50)), 17);
    }

    #[test]
    fn trims_that_come_faster_than_a_lease_ends_keep_the_row_small_and_the_frontier_moving() {
        let mut row = LogRetirement::default();
        for at in 1..=200_u64 {
            row.through = at;
            row.record_keys_gone(at, until(at as i64 + 30), now(at as i64));
            assert_eq!(LogRetirement::decode(&row.encode().unwrap()).unwrap(), row);
        }
        assert!(row.unreadable_where(now(200)) > 100);
        assert_eq!(row.unreadable_where(now(230)), 200);
    }

    #[test]
    fn a_copy_in_the_recovery_history_holds_the_frontier_and_the_end() {
        let mut row = LogRetirement::default();
        row.give_up(&[span(2, 5, 9), span(1, 1, 4)], true);
        row.record_keys_gone(9, until(1), now(0));
        assert_eq!(row.unreadable_where(now(1)), 0);
        row.copies.retain(|copy| copy.base != 1);
        assert_eq!(row.unreadable_where(now(1)), 4);

        row.end_at(12, &[span(3, 10, 12)]).unwrap();
        row.ended = Some(EndedLog { end: 12, keys_until: Some(until(2)), disposed: true });
        assert_eq!((row.is_gone(), row.unreadable_from(Lsn(12))), (false, None));
        row.copies.clear();
        assert_eq!((row.is_gone(), row.unreadable_from(Lsn(12))), (true, Some(until(2))));
        assert_eq!(row.unreadable_from(Lsn(11)), None, "the proof is of one end");
    }

    #[test]
    fn keys_that_are_gone_free_the_records_while_a_keeper_still_owes_its_copy() {
        let mut row = LogRetirement::default();
        row.end_at(12, &[]).unwrap();
        row.ended = Some(EndedLog { end: 12, keys_until: Some(until(2)), disposed: false });
        assert_eq!(row.unreadable_from(Lsn(12)), Some(until(2)));
        assert!(row.is_owed() && !row.is_gone());
    }

    #[test]
    fn a_record_that_can_be_read_names_what_holds_it() {
        let mut row = LogRetirement::default();
        assert_eq!(held(&row, 1, 0), Some(Held::Kept));
        row.give_up(&[span(1, 1, 4)], true);
        assert_eq!(held(&row, 4, 0), Some(Held::Retiring));
        assert_eq!(held(&row, 5, 0), Some(Held::Kept));
        row.record_keys_gone(4, until(9), now(0));
        assert_eq!(held(&row, 4, 8), Some(Held::Leased));
        assert_eq!(held(&row, 4, 9), Some(Held::Retiring), "the copy is what is left");
        row.copies.clear();
        assert_eq!(held(&row, 4, 9), None);

        row.end_at(12, &[]).unwrap();
        assert_eq!(held(&row, 12, 9), Some(Held::Retiring), "an end gives up every record");
        assert_eq!(held(&row, 4, 9), None, "the keys that an earlier trim retired stay retired");
    }

    #[test]
    fn a_running_whole_log_lease_preserves_the_expired_prefix() {
        let mut row = LogRetirement::default();
        row.give_up(&[span(1, 1, 4)], false);
        row.record_keys_gone(4, until(5), now(0));
        row.end_at(12, &[]).unwrap();
        assert_eq!(row.unreadable_where(now(5)), 4);
        assert_eq!(held(&row, 5, 5), Some(Held::Retiring));
        row.ended.as_mut().unwrap().keys_until = Some(until(9));
        assert_eq!(row.unreadable_where(now(8)), 4);
        assert_eq!(held(&row, 4, 8), None);
        assert_eq!(held(&row, 5, 8), Some(Held::Leased));
        assert_eq!(row.unreadable_where(now(9)), 12);
        assert_eq!(held(&row, 12, 9), None);
    }

    #[test]
    fn an_ended_log_takes_no_other_end_and_no_later_trim() {
        let mut row = LogRetirement::default();
        row.end_at(12, &[span(3, 10, 12)]).unwrap();
        let ended = row.clone();
        assert!(row.end_at(13, &[]).is_err());
        row.end_at(12, &[span(4, 1, 9)]).unwrap();
        row.give_up(&[span(4, 1, 9)], true);
        assert_eq!(row, ended);
    }

    #[test]
    fn a_whole_log_owes_disposal_instead_of_the_previous_live_trim() {
        let mut row = LogRetirement { through: 9, ..LogRetirement::default() };
        assert!(row.is_owed());
        row.trimmed = 9;
        assert!(!row.is_owed());
        row.owe_copies(&[span(1, 1, 9)]);
        assert!(row.is_owed());
        row.ended = Some(EndedLog { end: 12, keys_until: Some(until(2)), disposed: true });
        assert!(row.is_owed());
        row.copies.clear();
        row.trimmed = 4;
        assert!(!row.is_owed());
    }

    #[test]
    fn a_full_lease_list_is_valid_but_one_more_is_not() {
        let mut row = LogRetirement { through: 17, trimmed: 17, ..LogRetirement::default() };
        row.keys = (1..=16).map(|through| KeysGone { through, until: until(1) }).collect();
        assert_eq!(LogRetirement::decode(&row.encode().unwrap()).unwrap(), row);
        row.keys.push(KeysGone { through: 17, until: until(2) });
        assert!(LogRetirement::decode(&row.encode().unwrap()).is_err());
    }

    #[test]
    fn a_row_that_contradicts_itself_is_refused() {
        let gone = |through| KeysGone { through, until: until(1) };
        for row in [
            LogRetirement { trimmed: 3, through: 2, ..LogRetirement::default() },
            LogRetirement { through: 2, keys: vec![gone(3)], ..LogRetirement::default() },
            LogRetirement { through: 4, keys: vec![gone(3), gone(3)], ..LogRetirement::default() },
            LogRetirement { format: COLLECTION_FORMAT ^ 1, ..LogRetirement::default() },
        ] {
            assert!(LogRetirement::decode(&row.encode().unwrap()).is_err(), "{row:?}");
        }
    }

    #[tokio::test]
    async fn racing_edits_of_one_row_keep_both_decisions() {
        let (store, _) = rtdb_unit_store::memory::units_and_retirement();
        let records = CollectionRecords::new(&store);
        assert_eq!(records.log_retirement(DB).await.unwrap(), LogRetirement::default());
        let give = |segment: SegmentSpan| {
            let records = &records;
            async move { records.edit_log_retirement(DB, |row| { row.give_up(&[segment], true); Ok(()) }).await.unwrap() }
        };
        futures::future::join(give(span(1, 1, 4)), give(span(2, 5, 9))).await;
        let row = records.log_retirement(DB).await.unwrap();
        assert_eq!(row.through(), Lsn(9));
        assert_eq!(row.copies.len(), 2);
        assert!(!records.log_is_gone(DB).await.unwrap());
    }
}
