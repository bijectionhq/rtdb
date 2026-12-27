//! What this pool arms when a node of another one asks for it ([`crate::maintenance::asked_dues`]).
//!
//! The request is a hint. This pool decides from its own records whether the asker may ask, what is owed and when, and it
//! arms that in its own queue. So a pool with wrong or stolen credentials can at worst cause runs that find nothing to do.

#[path = "asked_dues_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod asked_dues_step;

use super::*;
use crate::node_dues::{LedgerSays, ledger_says};
use crate::maintenance::asked_dues::{AskedDues, AskedFollowUp, AskedWork, WORKS_PER_REQUEST};
use crate::maintenance::asked_step::{Asker, closes_hold, may_ask};
use crate::maintenance::database_dues::DatabaseDue;
use rtdb_cell_registers::records::ForkDisposition;
use rtdb_value::error::{BusyKind, Kind};
use rtdb_erasure::progress::EraseProgressRecords;
use rtdb_lineage::{lineage::fork_fence::ForkFence, birth_records};

impl Seats {
    /// Arms in this pool what `from`, the certified pool of the node that asks, asks for. `Ok` says that all of it that is
    /// owed is armed. It never asks another pool in turn: a database that is not held here is refused.
    ///
    /// Until the right is proved, every answer is the same refusal, whatever this pool knows or could not read. After that
    /// an error says what failed. Nothing that the request says makes this answer `Ok` with a due left out: only this
    /// pool's records do, and one that is missing is an error.
    pub async fn arm_asked_dues(&self, from: &Pool, asked: &AskedDues) -> Result<()> {
        if !asked_dues_step::remote_request(from == &self.pool, asked.works.len(), WORKS_PER_REQUEST) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::DUE_KEY, "The request for dues is malformed"));
        }
        let asker = match self.asker(from, asked).await {
            Ok(asker) if may_ask(asker) => asker,
            Ok(asker) => {
                tracing::warn!(database = %asked.database, asker = %asked.asker, pool = %from, ?asker, "A pool asked for dues without a right to them");
                return Err(crate::peer::unauthenticated());
            }
            Err(error) => {
                tracing::warn!(database = %asked.database, asker = %asked.asker, pool = %from, code = %error.code.name,
                    "The right of a pool to ask for dues could not be read");
                return Err(crate::peer::unauthenticated());
            }
        };
        if self.disposed(asked.database).await? { return Ok(()); }
        self.arm_owed(asked, asker).await
    }

    async fn arm_owed(&self, asked: &AskedDues, asker: Asker) -> Result<()> {
        let mut dues = Vec::new();
        for &work in &asked.works { dues.extend(self.owed(asked.database, asker, work).await?); }
        if dues.is_empty() { return Ok(()); }
        self.registers.arm_asked_dues(&self.cell, &self.pool, &dues).await
    }

    /// What this pool's records say about the request.
    async fn asker(&self, from: &Pool, asked: &AskedDues) -> Result<Asker> {
        if asked_dues_step::relative(asked.asker.0.as_u128(), asked.database.0.as_u128()) {
            let held = match self.observe(asked.asker).await? {
                Some(observed) => rtdb_cell_registers::pool_name::holder(&observed.head)?.as_str() == from.as_str(),
                None => false,
            };
            let family = match asked_dues_step::family_check(held) {
                asked_dues_step::FamilyCheck::Reject => false,
                asked_dues_step::FamilyCheck::Inspect => self.relative_family(asked).await?,
            };
            return Ok(Asker::Relative { held, family });
        }
        let routed = self.records.read_route(&self.cell, asked.database).await?.is_some();
        let unrouted_end = if routed { None } else { Some(self.ended_here(asked.database).await?) };
        let ended = asked_dues_step::self_end(unrouted_end);
        let departed = if ended { false } else { self.departed(from, asked.database).await? };
        Ok(Asker::Itself { departed, ended })
    }

    async fn relative_family(&self, asked: &AskedDues) -> Result<bool> {
        let kinship = if self.disposed(asked.database).await? {
            asked_dues_step::Kinship::Disposed
        } else {
            asked_dues_step::Kinship::Compared(self.same_family(asked.asker, asked.database).await?)
        };
        Ok(asked_dues_step::relative_permitted(kinship))
    }

    async fn departed(&self, from: &Pool, database: Db) -> Result<bool> {
        let moved = self.records.has_move_from(&self.cell, from, database).await?;
        let attached = !moved && self.attached_from(from, database).await?;
        Ok(asked_dues_step::departure(moved, attached))
    }

    async fn ended_here(&self, database: Db) -> Result<bool> {
        let Some(observed) = self.observe(database).await? else { return Ok(false) };
        Ok(asked_dues_step::local_end(self.log(database).holds_pool(&observed.head), matches!(observed.head.value, Head::Ended { .. })))
    }

    /// Whether the disposal of `database`, which ended here, took its birth record, the last one. Nothing of it is owed then.
    async fn disposed(&self, database: Db) -> Result<bool> {
        let ended = self.ended_here(database).await?;
        let birth = if ended { Some(self.has_birth(database).await?) } else { None };
        Ok(asked_dues_step::disposed(birth))
    }

    async fn has_birth(&self, database: Db) -> Result<bool> {
        match birth_records::lineage_of(self.databases.opener().store().as_ref(), database.0).await {
            Ok(_) => Ok(true),
            Err(error) if error.code == rtdb_lineage::errors::LINEAGE_UNRESOLVED => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn same_family(&self, asker: Db, database: Db) -> Result<bool> {
        let store = self.databases.opener().store();
        let first = birth_records::lineage_of(store.as_ref(), asker.0).await?;
        let second = birth_records::lineage_of(store.as_ref(), database.0).await?;
        Ok(asked_dues_step::same_founder(first.as_u128(), second.as_u128()))
    }

    /// An uncovered member can have a known family, or only a head left after disposal.
    async fn review_evidence(&self, member: Db, issuer: Db) -> Result<asked_dues_step::Review> {
        Ok(if self.has_birth(member).await? {
            asked_dues_step::Review::Family(self.same_family(member, issuer).await?)
        } else {
            asked_dues_step::Review::WithoutBirth(self.observe(member).await?.map(|observed| matches!(observed.head.value, Head::Ended { .. })))
        })
    }

    /// Whether `from` prepared the fork `database` and gave it to another pool. The route of such a fork begins in the pool
    /// that attached it, so no move of the route says where it came from.
    async fn attached_from(&self, from: &Pool, database: Db) -> Result<bool> {
        Ok(self.records.fork_disposition(from, database).await?.is_some_and(|row| {
            asked_dues_step::attachment(
                matches!(&row.value, ForkDisposition::Attaching { .. }), matches!(&row.value, ForkDisposition::Attached { .. }),
            )
        }))
    }

    /// The due that this pool owes for `work`, at the time that its own records give, or `None` when nothing is owed.
    async fn owed(&self, database: Db, asker: Asker, work: AskedWork) -> Result<Option<DatabaseDue>> {
        let now = |kind| Some(DatabaseDue::now(&self.pool, database, kind, self.node.as_str()));
        Ok(match work {
            AskedWork::Erase => now(DueKind::Erasure),
            AskedWork::Collect => now(DueKind::Collect),
            AskedWork::Maintain => now(DueKind::Maintenance),
            AskedWork::SettleHoldLease => now(DueKind::Awake),
            AskedWork::CloseHold => {
                let store = self.databases.opener().store();
                let family = birth_records::lineage_of(store.as_ref(), database.0).await?;
                closes_hold(asker, ForkFence::stands(store.as_ref(), family, database.0).await?)
                    .then(|| DatabaseDue::close_holds_of(&self.pool, database, self.node.as_str())).transpose()?
            }
            AskedWork::AfterErase { position, purpose } => self.owed_follow_up(database, position, purpose).await?,
        })
    }

    /// The follow-up at the time that the ledger entry of its erase gives. Only an entry that the ledger retired owes none.
    /// One that is not written, and a member that is no relative and is not covered, are refused: the asker keeps its due.
    async fn owed_follow_up(&self, database: Db, position: u64, purpose: AskedFollowUp) -> Result<Option<DatabaseDue>> {
        let opener = self.databases.opener();
        let issuer = Db(purpose.issuer(database));
        let unknown = || Anomaly::from_code(Kind::Busy(BusyKind::Busy).code(),
            format!("This pool's records do not show the erase of {issuer} at {position} that {database} is to follow up"));
        let entry = match ledger_says(rtdb_erase_ledger::erase_ledger::written_entry(
            opener.store().as_ref(), opener.domain_name(), issuer.0, position,
        ).await)? {
            LedgerSays::Entry(entry) => entry,
            LedgerSays::Unshown => return Err(unknown()),
            LedgerSays::Retired => return Ok(None),
        };
        if let AskedFollowUp::DestroyFrames { member } = purpose
            && !self.may_review_frames(database, issuer, position, Db(member)).await?
        {
            return Err(unknown());
        }
        let due = match purpose {
            AskedFollowUp::ReviewArchive | AskedFollowUp::RouterRetirement => Timestamp(0),
            AskedFollowUp::RewriteCondemned { .. } => rtdb_erasure::rewrite_due(entry.erase_by),
            AskedFollowUp::DestroyFrames { member } => rtdb_erasure::frame_review_due(&entry, member),
        };
        DatabaseDue::follow_up(&self.pool, &purpose.owed(database, &self.cell, position, due), self.node.as_str()).map(Some)
    }

    async fn may_review_frames(&self, database: Db, issuer: Db, position: u64, member: Db) -> Result<bool> {
        if !asked_dues_step::relative(member.0.as_u128(), database.0.as_u128()) { return Ok(true); }
        let opener = self.databases.opener();
        let evidence = EraseProgressRecords::new(opener.store().as_ref(), opener.domain_name()).evidence(issuer.0, position).await?;
        let review = if evidence.covered.contains_key(&member.0) {
            asked_dues_step::Review::Covered
        } else {
            self.review_evidence(member, database).await?
        };
        Ok(asked_dues_step::reviewable(review))
    }
}

#[cfg(test)]
mod tests {
    use super::{WORKS_PER_REQUEST, asked_dues_step::{Kinship, Review, relative_permitted, remote_request, reviewable, self_end}};

    #[test]
    fn another_member_needs_a_review_even_when_the_low_half_of_its_id_matches() {
        use super::asked_dues_step::{attachment, departure, relative, same_founder};

        assert!(relative(1, (1 << 64) | 1));
        assert!(!relative(1, 1));
        assert!(!same_founder(1, (1 << 64) | 1));
        assert!(same_founder(1, 1));
        assert!(!departure(false, attachment(false, false)));
        assert!(departure(false, attachment(true, false)));
        assert!(departure(false, attachment(false, true)));
        assert!(departure(true, false));
    }

    #[test]
    fn only_a_local_end_without_a_route_skips_the_departure_check() {
        assert!(!self_end(None));
        assert!(!self_end(Some(false)));
        assert!(self_end(Some(true)));
    }

    #[test]
    fn only_disposal_excuses_the_founder_comparison_for_a_held_relative() {
        assert!(relative_permitted(Kinship::Disposed));
        assert!(relative_permitted(Kinship::Compared(true)));
        assert!(!relative_permitted(Kinship::Compared(false)));
    }

    #[test]
    fn only_a_nonempty_bounded_request_from_another_pool_can_ask() {
        assert!(remote_request(false, WORKS_PER_REQUEST, WORKS_PER_REQUEST));
        assert!(!remote_request(true, 1, WORKS_PER_REQUEST));
        assert!(!remote_request(false, 0, WORKS_PER_REQUEST));
        assert!(!remote_request(false, WORKS_PER_REQUEST + 1, WORKS_PER_REQUEST));
    }

    #[test]
    fn an_uncovered_member_needs_kinship_or_a_terminal_head_after_disposal() {
        assert!(reviewable(Review::Covered));
        assert!(reviewable(Review::Family(true)));
        assert!(!reviewable(Review::Family(false)));
        assert!(reviewable(Review::WithoutBirth(Some(true))));
        assert!(!reviewable(Review::WithoutBirth(Some(false))));
        assert!(!reviewable(Review::WithoutBirth(None)));
    }
}
