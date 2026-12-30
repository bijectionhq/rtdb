//! Verification on [`Seats`] of the successor that an end names, before the parent is sealed.
//!
//! They come first, so an act that stops between the two leaves a parent that is still parked, and children that stand on roots
//! of their own. The next call of the same order finds them, checks them again and seals the end.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_w50_step;

#[path = "terminal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_step;
#[path = "terminal_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_w34_step;

use rtdb_fold_persisted::durable_roots::ColdRoot;
use rtdb_log::{CommittedPacket, no_head};
use rtdb_storage_encoding::coord::Version;
use rtdb_store::register::{Db, Pool};
use rtdb_unit_store::lineage::ChildBirth;
use rtdb_erase_ledger::failed_read::FailedRead;
use rtdb_value::error::{Anomaly, MovedHead, Result};

use super::{Seats, head_moved};
use crate::decide::{self, terminal_step::{expected_time_holds, forks_at}};
use crate::floor_evidence::{birth_packet, stated_birth};
use crate::observed::Observed;
use rtdb_cell_registers::{pool_logs::{PoolLogs, ScopedLog}, records::TerminalSealEvidenceRecord};

/// Whether a later read of the owner counters can still answer. It can not where the failure says that the history is lost or
/// damaged. A fault that says neither proves nothing, since keepers that are down or a damaged key home can be behind it. Every
/// other failure refuses a Drop that does not give the counters up, also one that lasts, as wrong credentials of the store do.
/// The order can be repeated with that statement, so no such failure keeps a database from its end.
pub(in crate::lifecycle) fn can_pass(error: &Anomaly) -> bool { terminal_step::can_retry(FailedRead::of(error).is_final()) }

/// `error`, for which nobody can say now what `db` owes, as the refusal of its Drop. It names the statement that ends the
/// database although the error lasts, as with a key home that nobody can repair.
pub(in crate::lifecycle) fn counters_unread(db: Db, mut error: Anomaly) -> Anomaly {
    let why = terminal_step::reason_or(error.message.take(), String::new());
    error.message = Some(format!("{db}: the owner counters that it may still owe cannot be read, so it is not dropped: {why}. Order the \
        drop again once the cause has passed or is repaired. If nobody can repair it, order the drop with \
        `owed_counters_abandoned`, which gives the counters up"));
    error
}

pub(in crate::lifecycle) fn counters_pending(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_COUNTERS_PENDING,
        format!("{db} still owes owner counters, which nobody would deliver after its end. A drop gives them up with `owed_counters_abandoned`"))
}

/// The branch that the signed birth of `child` states, if it leads from `parent` to it.
async fn signed_branch(log: &ScopedLog, observed: &Observed, parent: Db, child: Db) -> Result<Option<rtdb_history::lineage::ForkPoint>> {
    let packet = birth_packet(log, observed, None).await?.ok_or_else(|| {
        Anomaly::from_code(rtdb_cell_registers::errors::FORK_BIRTH_PENDING, "The published child's signed birth is unavailable")
    })?;
    let Some(birth) = stated_birth(log, observed, Some(&packet)).await?.and_then(|birth| birth.forked()) else { return Ok(None) };
    let branch = birth.branch().map(|point| (u128::from_be_bytes(point.cut.basis.database.0), point));
    Ok(terminal_w34_step::branch_between(branch, u128::from_be_bytes(birth.child().0), (parent.0.as_u128(), child.0.as_u128())))
}

impl Seats {
    /// How many owner counters `db` owes at `version`. Their receiver adds up what the counters of all databases say, and nothing
    /// would tell it that a part is missing.
    pub(in crate::lifecycle) async fn owed_counters(&self, db: Db, version: u64) -> Result<u64> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        if !terminal_step::head_matches(observed.version(), version) { return Err(head_moved(db, "the record of the drop changed")); }
        let reader = self.reader_of(&observed).await?;
        terminal_step::counter_answer(reader.applied_frontier().await.map(|folded| folded.owed_owner_counters))
    }

    /// Checks the parked database that the End is decided over, also one that an earlier writer parked.
    pub(in crate::lifecycle) async fn require_parked_home_history(&self, db: Db, version: u64) -> Result<()> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        if !terminal_step::parked_revision(observed.is_parked(), observed.version(), version) {
            return Err(head_moved(db, "the terminal seal's parked head changed"));
        }
        if !self.reader_of(&observed).await?.applied_frontier().await?.holds_full_history {
            return Err(Anomaly::from_code(rtdb_adapter_feeds::errors::BASIS_UNRETAINED,
                "Terminal sealing requires a parked head whose full history is held by Home"));
        }
        Ok(())
    }

    /// The committed packet at the end of the parked `db`, which the receipt of a terminal End carries. A cut without one is
    /// refused here, before the End, because no receipt could prove it. An empty database has none.
    ///
    /// No packet of this database holds a cut that it inherited. Its first writer signed a birth above that cut, so an end that
    /// stands can be answered.
    pub(in crate::lifecycle) async fn terminal_cut_seal(&self, db: Db, evidence: &TerminalSealEvidenceRecord) -> Result<Option<CommittedPacket>> {
        let cut = evidence.cut_version;
        if terminal_step::head_matches(cut.0, 0) { return Ok(None); }
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let packet = birth_packet(&self.own, &observed, None).await?;
        let birth = match &packet { Some(packet) => stated_birth(&self.own, &observed, Some(packet)).await?, None => None };
        let inherited = birth.and_then(|birth| birth.forked()).and_then(|fork| fork.point()).map(|point| point.cut.basis.version());
        if let Some(through) = terminal_w50_step::inherited_prefix(cut.0, inherited.map(|version| version.0)) {
            return Err(rtdb_writer::cut_evidence::inherited_cut(cut.0, Version(through)));
        }
        if !observed.is_parked() { return Err(head_moved(db, "the database of the terminal seal is not parked")); }
        let at = observed.position(&self.own).await?;
        let recorded = self.parked_record(&observed, at).await?.version;
        if !terminal_step::head_matches(recorded.0, cut.0) {
            return Err(head_moved(db, "the terminal seal's final cut changed"));
        }
        self.packet_of_end(db, at).await?.map(Some).ok_or_else(|| Anomaly::from_code(
            rtdb_writer::errors::SEAL_UNAVAILABLE, "The committed packet of the final cut is unavailable; retry the seal",
        ))
    }

    /// Birth alone is insufficient. A preparation may already have a
    /// signed birth and a lineage entry while it can still expire. Follow
    /// the published route (which can change pools), then check the live
    /// binding, the branch under that same head, and that the child has a root in the store.
    async fn published_branch(
        &self, parent: Db, child: Db, pools: &dyn PoolLogs,
    ) -> Result<Option<rtdb_history::lineage::ForkPoint>> {
        let Some(pool) = self.published_pool(child).await? else { return Ok(None) };
        let log = pools.of(&pool).await?;
        let Some(observed) = Observed::read(&self.records, &self.cell, &log, child).await? else { return Ok(None) };
        let serves = terminal_w34_step::may_serve(observed.standing.is_ended(), !observed.left());
        if !serves || observed.standing.is_unbound() { return Ok(None); }
        let buffers = self.databases.opener().buffers();
        // The end names no root. A child without one in the store would leave nobody who can read the history.
        if rtdb_fold_persisted::durable_roots::durable_point(buffers.object_store().as_ref(), child.0).await?.is_none() { return Ok(None); }
        signed_branch(&log, &observed, parent, child).await
    }

    /// The pool that the published route of a visible `child` names.
    async fn published_pool(&self, child: Db) -> Result<Option<Pool>> {
        let named = self.records.binding(&self.cell, child).await?;
        if !terminal_w34_step::is_visible(named.map(|named| named.access.is_hidden())) { return Ok(None); }
        let route = self.records.read_route(&self.cell, child).await?;
        Ok(terminal_w34_step::routed(route.map(|route| (route.value.database == child, route.value.pool))))
    }

    /// Checks the live successor against the signed parent snapshot at the closing cut.
    pub async fn verify_terminal_children(
        &self,
        db: Db,
        expected_version: u64,
        evidence: &TerminalSealEvidenceRecord,
        pools: &dyn PoolLogs,
    ) -> Result<()> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        if observed.version() != expected_version {
            return Err(head_moved(db, "the terminal seal's expected head moved"));
        }
        let at = observed.position(&self.own).await?;
        let head = self.line_at(&observed).await?.ok_or_else(no_head)?.version(at)?;
        let moved = |time_micros| Anomaly::head_moved(&MovedHead {
            database: *db.0.as_bytes(), position: head.0, time_micros, version: expected_version, held: None,
        });
        let reader = self.reader_of(&observed).await?;
        let folded = reader.applied_frontier().await?;
        // Whoever follows is a fork, and a fork takes over no counter: its parent delivers them while it lives.
        if folded.owed_owner_counters != 0 {
            return Err(counters_pending(db));
        }
        let root = match self.checked_restore_root(&observed).await? {
            Some(ColdRoot::Root(root)) => Some(root.root_publish.frontier.0),
            _ => None,
        };
        let version = Version(terminal_w50_step::fork_version(
            root, folded.inherited_birth_version.map(|version| version.0),
            folded.forked, at.0, folded.cut.basis.version().0,
        ));
        let recorded = reader.restore_cap_time(version).await?.map(|time| time.0);
        if !terminal_step::witnessed(Some(head.0), evidence.cut_version.0) || !expected_time_holds(evidence.cut_time_micros, recorded) {
            return Err(moved(recorded));
        }
        self.verify_published_successor(db, version, evidence, pools).await
    }

    async fn verify_published_successor(
        &self, db: Db, version: Version, evidence: &TerminalSealEvidenceRecord,
        pools: &dyn PoolLogs,
    ) -> Result<()> {
        let successor = Db(evidence.successor);
        let buffers = self.databases.opener().buffers();
        let birth = rtdb_unit_store::lineage::child_birth(
            buffers.object_store().as_ref(),
            db.0,
            successor.0,
        )
        .await?;
        let wrong = || Anomaly::from_code(rtdb_cell_registers::errors::NOT_FORKED_AT,
            format!("{successor} is not a live published whole fork of {db} at version {}", evidence.cut_version.0));
        match birth {
            ChildBirth::Forked { at, as_of } if forks_at(at, as_of, version.0, evidence.cut_time_micros) => {}
            ChildBirth::Forked { .. } | ChildBirth::NotForked => return Err(wrong()),
            ChildBirth::Unrecorded => return Err(decide::successor_unrecorded(successor)),
        }
        let point = self.published_branch(db, successor, pools).await?.ok_or_else(wrong)?;
        if !terminal_w50_step::published_at(
            point.cut.basis.version.0, point.time_micros(), evidence.cut_version.0, evidence.cut_time_micros,
        ) {
            return Err(wrong());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use super::*;

    #[test]
    fn a_parked_revision_cannot_substitute_for_a_translated_version() {
        assert!(terminal_step::parked_revision(true, 7, 7));
        assert!(!terminal_step::parked_revision(false, 7, 7));
        assert!(!terminal_step::parked_revision(true, 7, 9));
        assert!(!terminal_step::witnessed(None, 0));
        assert!(!terminal_step::witnessed(Some(9), 7));
        assert!(terminal_step::witnessed(Some(9), 9));
    }

    #[test]
    fn a_drop_loses_its_counters_unasked_only_where_their_history_is_lost_or_damaged() {
        use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, Kind};

        let passes = |code: Code| can_pass(&Anomaly::from_code(code, "read"));
        for kind in [Kind::Busy(BusyKind::Busy).code(), public::LOG_UNAVAILABLE.code(), public::HEAD_MOVED.code(),
            Kind::Conflict(ConflictKind::Conflict).code(), Kind::Fault(FaultKind::Internal).code(), public::REGRESSED.code()]
        {
            assert!(passes(kind.clone()), "{kind:?}");
        }
        // A key home that an operator can repair has the kind of a damaged object, and a stopped task that of a fault. A fault of
        // the erase ledger can be an object of a newer build. A ledger that lost an entry is asked for before
        // (`PoolHeads::never_opens`).
        for refused in [rtdb_unit_contract::error::KEY_HOME_DAMAGED, rtdb_unit_contract::error::INVALID_INVENTORY, rtdb_unit_contract::error::TASK, rtdb_erase_ledger::errors::ERASE_LEDGER]
        {
            assert!(passes(refused.clone()), "{refused:?}");
        }
        for lasts in [
            public::CORRUPT_OBJECT.code(), public::KEY_LOST.code(), public::PLAIN_COMMITMENT.code(),
            public::MISSING_OBJECT.code(),
        ] {
            assert!(!passes(lasts.clone()), "{lasts:?}");
        }
    }

    #[test]
    fn a_drop_whose_counters_cannot_be_read_names_the_statement_that_ends_it() {
        let refused = counters_unread(Db(uuid::Uuid::nil()), Anomaly::from_code(rtdb_unit_contract::error::KEY_HOME_DAMAGED, "the copies disagree"));
        assert_eq!(refused.code, rtdb_unit_contract::error::KEY_HOME_DAMAGED);
        assert!(refused.message.is_some_and(|message| message.contains("the copies disagree") && message.contains("owed_counters_abandoned")));
    }
}
