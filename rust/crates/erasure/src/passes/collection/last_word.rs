//! The last word on each erase of an ended issuer, before its ledger goes.
//!
//! Whoever was told that an erase is pending is owed an end of that. A receipt is published only from the ledger and the progress
//! of its issuer, and the disposal of the issuer deletes both. So the disposal publishes what settled, waits for what can still
//! come, and stores for the rest that the content is destroyed and which line is not proved. Once everything is gone, it never waits
//! past the legal deadline of the erase. A legal hold and content that is left are never ended by time.

use rtdb_reclaim_ledger::deadline::RetirementClock;
use std::collections::BTreeSet;

use rtdb_erase_ledger::{failed_read::FailedRead, purge_archive::GaveUp};
use rtdb_reclaim_ledger::deadline::Verdict;
use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd};
use rtdb_erase_ledger::purge::MissingLine;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use rtdb_gc::{last_word::{self as word, Asked, Needs, Word, waits, word}, last_word_step as step};
use super::{FinalRetirement, Reclamation, collection_w50_step, disposal_evidence, is_damaged};
use crate::passes::erasure::images::holds_rows;
use crate::settlement::{CommittedErase, ErasureRecords};

fn needs(line: &MissingLine, issuer: DatabaseId) -> Needs {
    match line {
        MissingLine::Files { database } | MissingLine::Root { database } | MissingLine::Rewrite { database }
        | MissingLine::Disposal { database } => word::publication_need(*database == issuer),
        MissingLine::Audit | MissingLine::Routers => Needs::Pass,
        MissingLine::Log { database } | MissingLine::Images { database } =>
            word::review_need(*database == issuer),
        // The search reads the files that relatives share with the issuer.
        MissingLine::Search { .. } | MissingLine::Recovery | MissingLine::Resolutions | MissingLine::LostRegion { .. }
        | MissingLine::Undated => Needs::Elsewhere,
    }
}

/// The database that an open line names.
fn named(line: &MissingLine) -> Option<Uuid> {
    match line {
        MissingLine::Files { database } | MissingLine::Root { database } | MissingLine::Search { database }
        | MissingLine::Rewrite { database } | MissingLine::Disposal { database } | MissingLine::Log { database }
        | MissingLine::Images { database } => Some(database.uuid()),
        MissingLine::Audit | MissingLine::Routers | MissingLine::Recovery | MissingLine::Resolutions
        | MissingLine::LostRegion { .. } | MissingLine::Undated => None,
    }
}

/// Whom the open lines `missing` wait for, now that `issuer` has ended.
fn open_lines(missing: &BTreeSet<MissingLine>, issuer: DatabaseId) -> step::Open {
    missing.iter().fold(step::nothing_open(), |open, line| {
        let need = needs(line, issuer);
        step::joined(open, step::Open {
            issuer: need == Needs::Issuer, pass: need == Needs::Pass, elsewhere: need == Needs::Elsewhere,
        })
    })
}

/// The databases beside `issuer` that an open line names.
fn relatives(missing: &BTreeSet<MissingLine>, issuer: Uuid) -> BTreeSet<Uuid> {
    missing.iter().filter_map(|line| step::relative(issuer.as_u128(), named(line).map(|database| database.as_u128())))
        .map(Uuid::from_u128).collect()
}

/// Ledger and progress records each have their own decoding error.
fn record_repair(error: &Anomaly) -> Option<word::Repair> {
    word::repair(
        is_damaged(error), FailedRead::of(error) == FailedRead::Lost,
        error.code.is_one_of(&[rtdb_erase_ledger::errors::ERASE_LEDGER, crate::errors::ERASE_PROGRESS]),
    )
}

fn failed_object(error: &Anomaly) -> &str {
    error.context.get("key").and_then(|key| key.as_str()).unwrap_or("not named")
}

/// What ends the wait of the erase at `position`, a record of which failed with `error`, as an operator is told it.
fn way_out(position: u64, error: &Anomaly, repair: word::Repair) -> String {
    let object = failed_object(error);
    let newer = match repair {
        word::Repair::RestoreCopy => "Put",
        word::Repair::DecodeFormat => "A node of a build that knows its format ends the wait. If the bytes are damaged, put",
    };
    format!(
        "The database ended, and its erase at {position} gets no last word, because a record of it cannot be read (object: {object}). {} \
         {newer} the object and its keyring back from a version of the bucket or from the recovery copy, with the same names \
         and bytes, and the next pass goes on. Where no copy opens, no act ends the wait: the erase stays pending, and its ledger \
         and progress stay. Do not remove them. Everything else of the database is deleted, and its other erases go on",
        error.message.as_deref().unwrap_or_default(),
    )
}

/// What a pass found of the ended issuer and its relatives, as [`Asked`] names it.
struct Remains {
    held: bool,
    destroyed: bool,
    read: bool,
}

impl Reclamation<'_> {
    /// Gives each erase of the ended `issuer` its last word where it has none, and answers whether one still waits, so that the
    /// ledger and the progress have to stay. `read` says that a relative can still read the ledger.
    pub(super) async fn erases_wait(&self, issuer: Uuid, read: bool) -> Result<bool> {
        // Without masking marks a store keeps no receipts, and nobody is answered from one.
        let Some(marks) = self.storage.masking_marks() else { return Ok(false) };
        let store = self.storage.store().as_ref();
        let records = ErasureRecords::new(store, self.storage.domain_name(), issuer, Some(marks));
        if !self.receipts_readable(issuer).await? { return Ok(false); }
        self.owing_wait(&records, issuer, read).await
    }

    async fn owing_wait(&self, records: &ErasureRecords<'_>, issuer: Uuid, read: bool) -> Result<bool> {
        let (owing, mut words) = self.all_owing(records, issuer).await?;
        if !owing.is_empty() {
            self.review_owing(records, issuer, read, &owing, &mut words).await?;
        }
        Ok(waits(&words))
    }

    async fn review_owing(
        &self, records: &ErasureRecords<'_>, issuer: Uuid, read: bool, owing: &[CommittedErase], words: &mut Vec<Word>,
    ) -> Result<()> {
        // Read once for all of them, after the last receipt that could be published was.
        let (held, gone) = self.remains(issuer).await?;
        for committed in owing {
            words.push(match self.last_word(records, issuer, committed, held, gone, read).await {
                Ok(said) => said,
                Err(error) => self.set_aside(issuer, committed.position(), error)?,
            });
        }
        Ok(())
    }

    async fn receipts_readable(&self, issuer: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        // A family without a birth record has lost the key that its records are sealed under, so they say nothing any more.
        let founder = rtdb_unit_store::birth_records::lineage_of(store, issuer).await;
        let lost = founder.as_ref().is_err_and(|error| error.code == rtdb_unit_contract::errors::LINEAGE_UNRESOLVED);
        Ok(step::unless_absent(founder, lost)?.is_some())
    }

    /// Whether what `issuer` left is held, and whether all of it is gone.
    async fn remains(&self, issuer: Uuid) -> Result<(bool, bool)> {
        let store = self.storage.store().as_ref();
        let held = match CollectionRecords::new(store).stored_ending(issuer).await? {
            Some(ended) => CollectionRecords::new(store).awaits_lost_cut(&ended).await?,
            None => true,
        };
        let gone = !held && self.nothing_left_to_read(issuer).await?;
        Ok((held, gone))
    }

    /// The erases of `issuer` that are owed a last word, and the wait of each one whose records cannot be read.
    async fn all_owing(&self, records: &ErasureRecords<'_>, issuer: Uuid) -> Result<(Vec<CommittedErase>, Vec<Word>)> {
        let (mut owing, mut words) = (Vec::new(), Vec::new());
        for &position in self.storage.active_erases(issuer).await?.listed.iter() {
            match self.owing(records, position).await {
                Ok(owed) => owing.extend(owed),
                Err(error) => words.push(self.set_aside(issuer, position, error)?),
            }
        }
        Ok((owing, words))
    }

    /// The erase at `position` where it is committed and has no last word, once a receipt that could be published was.
    async fn owing(&self, records: &ErasureRecords<'_>, position: u64) -> Result<Option<CommittedErase>> {
        if records.has_last_word(position).await? { return Ok(None); }
        let Some(committed) = records.committed(position).await? else { return Ok(None) };
        Ok(if records.publish_settled(&committed).await? { None } else { Some(committed) })
    }

    /// A record that stays unread keeps its erase waiting until it is restored or a build that knows it runs, as it keeps the
    /// ledger, and an operator is told. The other erases go on, and so does the sweep of everything else. Any other failure ends
    /// the pass.
    fn set_aside(&self, issuer: Uuid, position: u64, error: Anomaly) -> Result<Word> {
        let Some(repair) = record_repair(&error) else { return Err(error) };
        self.storage.raise_ledger_short(issuer, &error, way_out(position, &error, repair));
        Ok(Word::Wait)
    }

    async fn last_word(
        &self, records: &ErasureRecords<'_>, issuer: Uuid, committed: &CommittedErase, held: bool, gone: bool, read: bool,
    ) -> Result<Word> {
        // Nothing is concluded from the lines before the content is gone.
        if !word::may_judge(held, gone) { return Ok(Word::Wait); }
        // Before the lines: a root that a relative owes later moves the count, and the word is judged again.
        let judged = records.debts(committed).await?;
        let missing = records.missing_lines(committed).await?;
        let destroyed = self.family_destroyed(issuer, &missing, gone).await?;
        let said = self.judged(records, issuer, committed, &missing, Remains { held, destroyed, read }).await?;
        if said != Word::Unproven { return Ok(said); }
        Ok(Self::recorded_word(records.record_unproven(committed, missing, judged).await?))
    }

    async fn family_destroyed(&self, issuer: Uuid, missing: &BTreeSet<MissingLine>, gone: bool) -> Result<bool> {
        let ledger = CollectionRecords::new(self.storage.store().as_ref());
        let others = relatives(missing, issuer);
        // A lost region that the family was imported from keeps its own copies until an operator states that its storage is
        // destroyed. The recovery line is no such doubt: it is about copies of keys, and what they opened is gone.
        let mut destroyed = word::issuer_destroyed(gone, missing.iter().any(|line| matches!(line, MissingLine::LostRegion { .. })));
        // A declared-loss predecessor cannot settle disposal until its successor finishes sweeping and unlinks from it;
        // once the predecessor itself has no remaining roots, row objects, or readable lost log, it no longer holds this erase.
        let lost_predecessor = self.lost_predecessor(issuer).await?;
        for database in others {
            let relative_gone = self.relative_gone(&ledger, database, lost_predecessor).await?;
            destroyed = word::include_relative(destroyed, relative_gone);
        }
        Ok(destroyed)
    }

    async fn relative_gone(&self, ledger: &CollectionRecords<'_>, database: Uuid, lost_predecessor: Option<Uuid>) -> Result<bool> {
        let settled = ledger.disposal_settled(database).await?.is_some();
        if collection_w50_step::inspect_predecessor(settled, lost_predecessor == Some(database)) {
            return self.predecessor_destroyed(database).await;
        }
        Ok(settled)
    }

    fn recorded_word(outcome: Option<GaveUp>) -> Word {
        match outcome {
            Some(GaveUp::GivenUp) => Word::Unproven,
            Some(GaveUp::OwedSince) => Word::Wait,
            Some(GaveUp::Published) | None => Word::Proved,
        }
    }

    /// The word on an erase whose open lines are `missing`.
    async fn judged(
        &self, records: &ErasureRecords<'_>, issuer: Uuid, committed: &CommittedErase, missing: &BTreeSet<MissingLine>, left: Remains,
    ) -> Result<Word> {
        let open = open_lines(missing, DatabaseId::from_uuid(issuer));
        let erase_by = committed.entry().erase_by;
        Ok(word(Asked {
            proved: false, held: left.held, destroyed: left.destroyed, read: left.read,
            needs_issuer: open.issuer, needs_pass: open.pass, open_elsewhere: open.elsewhere,
            // With no witness nothing is late, and the next pass asks again.
            late: word::past_deadline(self.witnessed_lower(issuer).await.map(|lower| lower.as_timestamp().0), erase_by.0),
            given_up: records.receipt_given_up(committed).await?,
        }))
    }

    /// Whether nothing of `issuer` can be read any more but the records of its erases: no object or claim is stored, and every key
    /// of its log is destroyed with the last lease on one past.
    async fn nothing_left_to_read(&self, issuer: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        if !disposal_evidence::inventory(store, self.storage.domain_name(), issuer).await?.objects_and_claims.is_empty() { return Ok(false); }
        let ledger = CollectionRecords::new(store);
        let Some(ended) = ledger.stored_ending(issuer).await? else { return Ok(false) };
        self.ending_unreadable(issuer, ended.ending(), &ledger).await
    }

    async fn ending_unreadable(&self, issuer: Uuid, ending: DisposalEnd, ledger: &CollectionRecords<'_>) -> Result<bool> {
        let leased_until = match ending {
            // An attempt that never bore its database has no log.
            DisposalEnd::Unborn => return Ok(true),
            DisposalEnd::Dropped { end } | DisposalEnd::UnsealedFork { end } =>
                ledger.log_retirement(issuer).await?.unreadable_from(rtdb_storage_encoding::coord::Lsn(end)),
            DisposalEnd::DeclaredLoss => self.lost_log_settled(issuer).await?.map(|(_, deadline)| deadline),
        };
        let Some(leased_until) = leased_until else { return Ok(false) };
        Ok(leased_until.judge(self.time.observe().await?) == Verdict::Past)
    }

    /// Whether a declared-loss predecessor has no remaining row-holding objects or readable lost log.
    /// Once its final retirement settles it has no tombstone until its successor unlinks, and its birth root
    /// object may stay pinned by that successor's own birth reference until the successor reaches `forget_ended`.
    async fn predecessor_destroyed(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let ledger = CollectionRecords::new(store);
        if ledger.lost_cut(database).await?.is_none() {
            return Ok(false);
        }
        if let Some(final_record) = ledger.final_retirement(database).await? {
            if !self.predecessor_rows_gone(&final_record).await? {
                return Ok(false);
            }
        }
        self.predecessor_unreadable(database).await
    }

    async fn predecessor_unreadable(&self, database: Uuid) -> Result<bool> {
        let store = self.storage.store().as_ref();
        let inv = disposal_evidence::inventory(store, self.storage.domain_name(), database).await?;
        for key in &inv.objects_and_claims {
            if holds_rows(key)? {
                return Ok(false);
            }
        }
        let Some((_, leased_until)) = self.lost_log_settled(database).await? else { return Ok(false) };
        Ok(leased_until.judge(self.time.observe().await?) == Verdict::Past)
    }

    async fn predecessor_rows_gone(&self, final_record: &FinalRetirement) -> Result<bool> {
        for key in final_record.retired_keys() {
            if !holds_rows(&key)? {
                continue;
            }
            if !self.retired_key_gone(&key).await {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn retired_key_gone(&self, key: &rtdb_unit_contract::key::ObjectKey) -> bool {
        let store = self.storage.store().as_ref();
        let missing = matches!(store.head_fresh(key).await, Err(rtdb_unit_contract::error::Error::MissingObject(_)));
        let settled = matches!(store.retirement_state(key).await, Ok(rtdb_unit_store::retirement::RetirementState::Settled));
        collection_w50_step::retired_row_gone(missing, settled)
    }

    /// The end of the lost log of `database` and the last lease on a key of it, once nothing of it can be read. Takes the log
    /// further first.
    pub(super) async fn lost_log_settled(
        &self, database: Uuid,
    ) -> Result<Option<(u64, rtdb_reclaim_ledger::deadline::Deadline)>> {
        if let Some(lost) = self.read_loss(database).await? { self.lost_retirement_pending(lost).await?; }
        self.lost_log_unreadable(database).await
    }

    /// What the retirement of the lost log says. It has an end only once a pass gave the log up under its released loss.
    async fn lost_log_unreadable(&self, database: Uuid) -> Result<Option<(u64, rtdb_reclaim_ledger::deadline::Deadline)>> {
        let row = CollectionRecords::new(self.storage.store().as_ref()).log_retirement(database).await?;
        Ok(row.ended_at().and_then(|end| step::settled_end(end.0, row.unreadable_from(end))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ISSUER: DatabaseId = DatabaseId([1; 16]);
    const FORK: DatabaseId = DatabaseId([2; 16]);

    /// Everything is gone, no relative reads the ledger, and the review of the issuer's own log is open.
    const GONE: Asked = Asked {
        proved: false, held: false, destroyed: true, read: false, needs_issuer: false, needs_pass: false, open_elsewhere: false, late: false,
        given_up: false,
    };

    #[test]
    fn only_a_released_issuer_with_nothing_left_reaches_line_review() {
        assert!(!word::may_judge(true, false));
        assert!(!word::may_judge(true, true));
        assert!(!word::may_judge(false, false));
        assert!(word::may_judge(false, true));
    }

    #[test]
    fn settling_the_last_relative_cannot_clear_an_earlier_doubt() {
        for (gone, lost, settled) in [(false, false, true), (true, true, true), (true, false, false)] {
            let first = word::include_relative(word::issuer_destroyed(gone, lost), settled);
            let destroyed = word::include_relative(first, true);
            assert_eq!(word(Asked { destroyed, late: true, given_up: true, ..GONE }), Word::Wait);
        }
    }

    #[test]
    fn a_line_that_can_never_come_is_named_at_once() {
        assert_eq!(word(Asked { needs_issuer: true, ..GONE }), Word::Unproven);
        assert_eq!(word(Asked { needs_issuer: true, read: true, ..GONE }), Word::Unproven, "a fork that lives for years does not keep it pending");
        assert_eq!(word(Asked { needs_pass: true, ..GONE }), Word::Unproven, "no pass runs without a root of the issuer or a relative");
    }

    #[test]
    fn what_can_still_come_is_waited_for_until_the_legal_deadline() {
        assert_eq!(word(GONE), Word::Wait);
        assert_eq!(word(Asked { open_elsewhere: true, ..GONE }), Word::Wait);
        assert_eq!(word(Asked { open_elsewhere: true, late: true, ..GONE }), Word::Unproven);
    }

    /// The lines can close after an earlier pass gave the receipt up, and then nothing else would end the wait.
    #[test]
    fn a_receipt_that_was_given_up_is_followed_by_its_record_unless_a_hold_stands() {
        let given_up = Asked { given_up: true, ..GONE };
        assert_eq!(word(given_up), Word::Unproven);
        assert_eq!(word(Asked { read: true, open_elsewhere: true, ..given_up }), Word::Unproven);
        assert_eq!(word(Asked { held: true, ..given_up }), Word::Wait);
        assert_eq!(word(Asked { destroyed: false, ..given_up }), Word::Wait);
    }

    #[test]
    fn neither_a_hold_nor_content_that_may_be_left_is_ended_by_time() {
        let late = Asked { late: true, needs_issuer: true, ..GONE };
        for asked in [Asked { held: true, ..late }, Asked { destroyed: false, ..late }, Asked { read: true, needs_pass: true, ..late },
            Asked { read: true, open_elsewhere: true, ..late }]
        {
            assert_eq!(word(asked), Word::Wait);
        }
    }

    #[test]
    fn one_erase_that_waits_keeps_the_ledger_for_all() {
        assert!(waits(&[Word::Proved, Word::Wait, Word::Unproven]));
        assert!(!waits(&[Word::Proved, Word::Unproven]));
        assert!(!waits(&[]));
    }

    #[test]
    fn a_record_whose_key_is_lost_or_that_does_not_decode_holds_up_its_own_erase_alone() {
        for code in [
            rtdb_unit_contract::error::CORRUPT_UNIT, rtdb_unit_contract::error::UNIT_UNREADABLE, rtdb_erase_ledger::errors::ERASE_LEDGER,
            crate::errors::ERASE_PROGRESS,
        ] {
            let error = Anomaly::from_code(code.clone(), "read");
            let repair = record_repair(&error).expect("a permanent read failure");
            let newer = code.is_one_of(&[rtdb_erase_ledger::errors::ERASE_LEDGER, crate::errors::ERASE_PROGRESS]);
            assert_eq!(way_out(9, &error, repair).contains("A node of a build"), newer, "no newer build opens damaged bytes: {code:?}");
        }
        assert_eq!(word::repair(false, true, true), Some(word::Repair::RestoreCopy));
        assert_eq!(word::repair(true, false, true), Some(word::Repair::RestoreCopy));
        for code in [rtdb_unit_contract::error::REMOTE, rtdb_unit_contract::error::KEY_HOME_BUSY, rtdb_unit_contract::error::MISSING_OBJECT] {
            assert!(record_repair(&Anomaly::from_code(code.clone(), "read")).is_none(), "the next pass can read it: {code:?}");
        }
    }

    #[test]
    fn open_lines_join_whom_each_waits_for_and_name_the_relatives_alone() {
        let none = open_lines(&BTreeSet::from([MissingLine::Log { database: ISSUER }]), ISSUER);
        assert!(!none.issuer && !none.pass && !none.elsewhere);
        let lines = BTreeSet::from([MissingLine::Files { database: ISSUER }, MissingLine::Audit, MissingLine::Search { database: FORK }]);
        let open = open_lines(&lines, ISSUER);
        assert!(open.issuer && open.pass && open.elsewhere);
        assert_eq!(relatives(&lines, ISSUER.uuid()), BTreeSet::from([FORK.uuid()]));
    }

    #[test]
    fn each_open_line_waits_for_who_can_settle_it() {
        assert_eq!(needs(&MissingLine::Files { database: ISSUER }, ISSUER), Needs::Issuer);
        assert_eq!(needs(&MissingLine::Rewrite { database: FORK }, ISSUER), Needs::Pass);
        assert_eq!(needs(&MissingLine::Log { database: ISSUER }, ISSUER), Needs::OwnReview);
        assert_eq!(needs(&MissingLine::Log { database: FORK }, ISSUER), Needs::Elsewhere);
        assert_eq!(needs(&MissingLine::LostRegion { region: "west".to_owned() }, ISSUER), Needs::Elsewhere);
    }
}
