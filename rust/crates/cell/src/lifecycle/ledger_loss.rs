//! Whether an erase ledger that lost an entry, or whose first entries cannot be read, keeps every writer of a database from opening.

#[path = "ledger_loss_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger_loss_step;
use ledger_loss_step as step;

use logkeeper_contract::Head;
use rtdb_erase_ledger::erase_ledger::{self, MaskingMarks};
use rtdb_fold_persisted::durable_roots::{self, ColdImage as RootImage};
use rtdb_lineage::lineage::{self, Ancestry, Descent};
use rtdb_store::register::Db;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

/// The erase ledgers of a node's storage domain.
#[derive(Clone, Copy)]
pub(in crate::lifecycle) struct LedgerReads<'a> {
    pub store: &'a UnitStore,
    pub domain: &'a str,
    pub marks: Option<&'a MaskingMarks>,
}

impl<'a> LedgerReads<'a> {
    pub fn of(opener: &'a rtdb_writer::DatabaseOpener) -> Self {
        Self { store: opener.store().as_ref(), domain: opener.domain_name(), marks: opener.masking_marks() }
    }

    /// The refusal of every writer that opens `db` from `head`, if a ledger that such a writer reads lacks an entry that its
    /// mark counts. It opens no entry and replays no log. `None` is no promise that a writer opens. An error says that the
    /// ledgers could not be judged, and never that an entry is lost.
    pub async fn lost_entry(self, db: Db, head: &Head) -> Result<Option<Anomaly>> {
        let Some(marks) = self.marks else { return Ok(None) };
        // Asked first, so that a loss is told also where the birth records cannot be read.
        let local = erase_ledger::lost_entry(self.store, self.domain, marks, db.0).await?;
        if !step::search_ancestors(local.is_some()) { return Ok(local); }
        for ledger in self.inherited(db, head).await? {
            let refusal = erase_ledger::lost_entry(self.store, self.domain, marks, ledger).await?;
            if step::stop_at_ledger(refusal.is_some()) { return Ok(refusal); }
        }
        Ok(None)
    }

    /// The refusal of every writer that opens `db` from `head`, if a ledger that such a writer reads lists an entry that cannot
    /// be read under a mark at no position. [`FailedRead::of`](rtdb_erase_ledger::failed_read::FailedRead::of) says of it
    /// whether a later read can still end it.
    pub async fn unread_entry(self, db: Db, head: &Head) -> Result<Option<Anomaly>> {
        let Some(marks) = self.marks else { return Ok(None) };
        let local = erase_ledger::unread_entry(self.store, self.domain, marks, db.0).await?;
        if !step::search_ancestors(local.is_some()) { return Ok(local); }
        for ledger in self.inherited(db, head).await? {
            let refusal = erase_ledger::unread_entry(self.store, self.domain, marks, ledger).await?;
            if step::stop_at_ledger(refusal.is_some()) { return Ok(refusal); }
        }
        Ok(None)
    }

    /// Why no writer opens `db` from `head` now, for good or not. A seal to `Hot` over it would leave a head that nobody can park.
    pub async fn refusal(self, db: Db, head: &Head) -> Result<Option<Anomaly>> {
        match self.lost_entry(db, head).await? {
            None => self.unread_entry(db, head).await,
            lost => Ok(lost),
        }
    }

    /// The other ledgers that a writer opened from `head` reads. The root says how many ancestors its fold has, and the birth
    /// records name them. A filtered fork records its parent and reads none of its ledger, and its root is no fork deep. A
    /// root that is no fork deep and succeeds a loss is left to the writer, which reads the ledger of the lost database.
    async fn inherited(self, db: Db, head: &Head) -> Result<Vec<Uuid>> {
        let mut remaining = self.fork_depth(db, head).await?;
        let mut ancestors = Vec::new();
        let mut ancestry = Ancestry::of(self.store, db.0);
        while let Some(next) = step::parent_budget(remaining) {
            let Some(inherited) = ancestry.parent().await? else { break };
            ancestors.push(inherited.birth.database);
            remaining = next;
        }
        if !step::expand_chain(ancestors.len()) { return Ok(ancestors); }
        let mut chain = lineage::chain_of(self.store, db.0, Descent::unfolded(ancestors)).await?;
        chain.retain(|ledger| step::other_ledger(db.0.as_u128(), ledger.as_u128()));
        Ok(chain)
    }

    async fn fork_depth(self, db: Db, head: &Head) -> Result<u32> {
        let (root, damage) = match head {
            Head::Cold(..) => (RootImage::of_cold_head(head), None),
            Head::Hot { .. } => {
                let origin = lineage::lineage(self.store, db.0).await?.born_of;
                if !step::needs_replay_root(origin.is_some()) { return Ok(0); }
                // Every root of a database is as many forks deep, so an older one answers too.
                durable_roots::newest_replay_base(self.store, db.0, None).await?.or_older()
            }
            Head::End { .. } => return Ok(0),
        };
        step::replay_depth(root.map(|image| image.depth()), damage)
    }
}
