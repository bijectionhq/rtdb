//! The last word on each erase of an ended issuer, before its ledger goes.
//!
//! Whoever was told that an erase is pending is owed an end of that. A receipt is published only from the ledger and the progress
//! of its issuer, and the disposal of the issuer deletes both. So the disposal publishes what settled, waits for what can still
//! come, and stores for the rest that the content is destroyed and which line is not proved. Once everything is gone, it never waits
//! past the legal deadline of the erase. A legal hold and content that is left are never ended by time.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod word;

use std::collections::BTreeSet;

use rtdb_erase_ledger::{failed_read::FailedRead, purge_archive::GaveUp};
use rtdb_log::{DatabaseLog, DeadlineVerdict};
use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd, LostLog};
use rtdb_typed::purge::MissingLine;
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}};
use uuid::Uuid;

use self::word::{Asked, Word, waits, word};
use super::{Reclamation, disposal_evidence, is_damaged};
use crate::settlement::{CommittedErase, ErasureRecords};

/// What an open line waits for, now that its issuer has no root left.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Needs {
    /// The issuer itself. Its records go before its disposal settles, so this never comes.
    Issuer,
    /// A pass over the family.
    Pass,
    /// The review of what the issuer left, which is gone when this is asked.
    OwnReview,
    /// A review, a statement or another erase, about more than the issuer's own remains.
    Elsewhere,
}

fn needs(line: &MissingLine, issuer: DatabaseId) -> Needs {
    match line {
        MissingLine::Files { database } | MissingLine::Root { database } | MissingLine::Rewrite { database }
        | MissingLine::Disposal { database } => if *database == issuer { Needs::Issuer } else { Needs::Pass },
        MissingLine::Audit | MissingLine::Routers => Needs::Pass,
        MissingLine::Log { database } | MissingLine::Images { database } =>
            if *database == issuer { Needs::OwnReview } else { Needs::Elsewhere },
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

/// Whether no retry of this build reads the record of an erase that failed with `error`: its bytes are damaged, its key is lost, or
/// it does not decode. The ledger and the progress have a code of their own for the last.
fn stays_unread(error: &Anomaly) -> bool {
    is_damaged(error) || FailedRead::of(error) == FailedRead::Lost
        || error.code.is_one_of(&[rtdb_erase_ledger::errors::ERASE_LEDGER, crate::errors::ERASE_PROGRESS])
}

/// What ends the wait of the erase at `position`, a record of which failed with `error`, as an operator is told it.
fn way_out(position: u64, error: &Anomaly) -> String {
    let object = error.context.get("key").and_then(|key| key.as_str()).unwrap_or("not named");
    let newer = if is_damaged(error) || FailedRead::of(error) == FailedRead::Lost { "Put" } else {
        "A node of a build that knows its format ends the wait. If the bytes are damaged, put"
    };
    format!(
        "The database ended, and its erase at {position} gets no last word, because a record of it cannot be read (object: {object}). {} \
         {newer} the object and its keyring back from a version of the bucket or from the recovery copy, with the same names \
         and bytes, and the next pass goes on. Where no copy opens, no act ends the wait: the erase stays pending, and its ledger \
         and progress stay. Do not remove them. Everything else of the database is deleted, and its other erases go on",
        error.message.as_deref().unwrap_or_default(),
    )
}

impl Reclamation<'_> {
    /// Gives each erase of the ended `issuer` its last word where it has none, and answers whether one still waits, so that the
    /// ledger and the progress have to stay. `read` says that a relative can still read the ledger.
    pub(super) async fn erases_wait(&self, issuer: Uuid, log: Option<&DatabaseLog>, read: bool) -> Result<bool> {
        // Without masking marks a store keeps no receipts, and nobody is answered from one.
        let Some(marks) = self.storage.masking_marks() else { return Ok(false) };
        let store = self.storage.store().as_ref();
        let records = ErasureRecords::new(store, self.storage.domain_name(), issuer, Some(marks));
        // A family without a birth record has lost the key that its records are sealed under, so they say nothing any more.
        match rtdb_lineage::lineage_secrets::lineage_of(store, issuer).await {
            Err(error) if error.code == rtdb_lineage::errors::LINEAGE_UNRESOLVED => return Ok(false),
            founder => { founder?; }
        }
        let (mut owing, mut words) = (Vec::new(), Vec::new());
        for &position in self.storage.active_erases(issuer).await?.listed.iter() {
            match self.owing(&records, position).await {
                Ok(owed) => owing.extend(owed),
                Err(error) => words.push(self.set_aside(issuer, position, error)?),
            }
        }
        if owing.is_empty() { return Ok(waits(&words)); }
        // Read once for all of them, after the last receipt that could be published was.
        let held = match CollectionRecords::new(store).stored_ending(issuer).await? {
            Some(ended) => CollectionRecords::new(store).loss_waits(&ended).await?,
            None => true,
        };
        let gone = !held && self.nothing_left_to_read(issuer, log).await?;
        for committed in &owing {
            words.push(match self.last_word(&records, issuer, committed, held, gone, read).await {
                Ok(said) => said,
                Err(error) => self.set_aside(issuer, committed.position(), error)?,
            });
        }
        Ok(waits(&words))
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
        if !stays_unread(&error) { return Err(error); }
        self.storage.raise_ledger_short(issuer, &error, way_out(position, &error));
        Ok(Word::Wait)
    }

    async fn last_word(
        &self, records: &ErasureRecords<'_>, issuer: Uuid, committed: &CommittedErase, held: bool, gone: bool, read: bool,
    ) -> Result<Word> {
        // Nothing is concluded from the lines before the content is gone.
        if held || !gone { return Ok(Word::Wait); }
        // Before the lines: a root that a relative owes later moves the count, and the word is judged again.
        let judged = records.debts(committed).await?;
        let missing = records.missing_lines(committed).await?;
        let ledger = CollectionRecords::new(self.storage.store().as_ref());
        let others: BTreeSet<_> = missing.iter().filter_map(named).filter(|database| *database != issuer).collect();
        // A lost region that the family was imported from keeps its own copies until an operator states that its storage is
        // destroyed. The recovery line is no such doubt: it is about copies of keys, and what they opened is gone.
        let mut destroyed = word::issuer_destroyed(gone, missing.iter().any(|line| matches!(line, MissingLine::LostRegion { .. })));
        for database in others {
            destroyed = word::include_relative(destroyed, ledger.disposal_settled(database).await?.is_some());
        }
        let open = |of: Needs| missing.iter().any(|line| needs(line, DatabaseId::from_uuid(issuer)) == of);
        let erase_by = committed.entry().erase_by;
        let said = word(Asked {
            proved: false, held, destroyed, read, needs_issuer: open(Needs::Issuer), needs_pass: open(Needs::Pass), open_elsewhere: open(Needs::Elsewhere),
            // With no witness nothing is late, and the next pass asks again.
            late: self.witnessed_lower(issuer).await.is_some_and(|lower| lower.as_timestamp() > erase_by),
            given_up: records.receipt_given_up(committed).await?,
        });
        if said != Word::Unproven { return Ok(said); }
        Ok(match records.record_unproven(committed, missing, judged).await? {
            Some(GaveUp::GivenUp) => Word::Unproven,
            Some(GaveUp::OwedSince) => Word::Wait,
            Some(GaveUp::Published) | None => Word::Proved,
        })
    }

    /// Whether nothing of `issuer` can be read any more but the records of its erases: no object or claim is stored, and every key
    /// of its log is destroyed with the last lease on one past.
    async fn nothing_left_to_read(&self, issuer: Uuid, log: Option<&DatabaseLog>) -> Result<bool> {
        let store = self.storage.store().as_ref();
        if !disposal_evidence::inventory(store, self.storage.domain_name(), issuer).await?.objects_and_claims.is_empty() { return Ok(false); }
        let ledger = CollectionRecords::new(store);
        let Some(ended) = ledger.stored_ending(issuer).await? else { return Ok(false) };
        let leased_until = match ended.ending() {
            // An attempt that never bore its database has no log.
            DisposalEnd::Unborn => return Ok(true),
            DisposalEnd::Dropped { .. } | DisposalEnd::UnsealedFork { .. } => ledger.log_keys_retired(issuer).await?.map(|gone| gone.lease_deadline),
            DisposalEnd::DeclaredLoss => self.lost_log_settled(issuer, log).await?.map(|(_, deadline)| deadline),
        };
        let Some(leased_until) = leased_until else { return Ok(false) };
        Ok(leased_until.judge(self.time.witness_scope().await?) == DeadlineVerdict::Past)
    }

    /// The end of the lost log of `database` and the last lease on a key of it, once every key is destroyed. Asks for that first.
    pub(super) async fn lost_log_settled(
        &self, database: Uuid, log: Option<&DatabaseLog>,
    ) -> Result<Option<(u64, rtdb_log::WitnessedDeadline)>> {
        let Some(log) = log else { return Ok(None) };
        let head = match log.head().await {
            Ok(head) => head,
            Err(logkeeper_contract::Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let lost = rtdb_log::lost_end::LostEnd::checked(database, &head.value)?;
        let lost = self.read_loss(database, log.surviving(&head, lost).await)?;
        if !self.retire_lost_log(log, lost).await? { return Ok(None); }
        Ok(match CollectionRecords::new(self.storage.store().as_ref()).lost_log(log, &head).await? {
            LostLog::Settled(deadline) => Some((lost.end(), deadline)),
            LostLog::Unnamed | LostLog::Held => None,
        })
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
            rtdb_blob::error::CORRUPT_UNIT, rtdb_blob::error::UNIT_UNREADABLE, rtdb_erase_ledger::errors::ERASE_LEDGER,
            crate::errors::ERASE_PROGRESS,
        ] {
            let error = Anomaly::from_code(code.clone(), "read");
            assert!(stays_unread(&error), "{code:?}");
            let newer = code.is_one_of(&[rtdb_erase_ledger::errors::ERASE_LEDGER, crate::errors::ERASE_PROGRESS]);
            assert_eq!(way_out(9, &error).contains("A node of a build"), newer, "no newer build opens damaged bytes: {code:?}");
        }
        for code in [rtdb_blob::error::REMOTE, rtdb_blob::error::KEY_HOME_BUSY, rtdb_blob::error::MISSING_OBJECT] {
            assert!(!stays_unread(&Anomaly::from_code(code.clone(), "read")), "the next pass can read it: {code:?}");
        }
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
