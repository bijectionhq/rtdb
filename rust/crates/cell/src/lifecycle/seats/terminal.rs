//! Verification on [`Seats`] of the successor or the split children that an end names, before the parent is sealed.
//!
//! They come first, so an act that stops between the two leaves a parent that is still parked, and children that stand on roots
//! of their own. The next call of the same order finds them, checks them again and seals the end.

#[path = "terminal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_step;
#[path = "terminal_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_w34_step;

use logkeeper_contract::{Head, Refusal, Versioned};
use rtdb_fold_persisted::durable_roots::ColdRoot;
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_log::{DatabaseLog, log_error, no_head};
use rtdb_log::scoped_head::{HeadObservation, RecordedCut};
use rtdb_value::coord::Version;
use rtdb_store::register::{Db, Pool};
use rtdb_lineage::lineage::ChildBirth;
use rtdb_erase_ledger::failed_read::FailedRead;
use rtdb_value::error::{Anomaly, MovedHead, Result};

use super::{Seats, head_moved};
use crate::decide::{self, terminal_step::{ends_past_cut, expected_time_holds, forks_at}};
use rtdb_cell_registers::records::{SplitChildRefusal, TerminalSealEvidenceRecord};

fn terminal_cut_at(observed: &HeadObservation, line: FrameCoordinates, expected: Version) -> Option<RecordedCut> {
    let translated = line.version(observed.head.value.recorded()).ok().map(|version| version.0);
    terminal_step::witnessed(translated, expected.0).then_some(observed.cut)
}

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

/// The checked head of a branch that is bound and served where its route says, or none.
async fn served_head(log: &DatabaseLog) -> Result<Option<Versioned<Head>>> {
    let head = match log.head().await {
        Ok(head) => head,
        Err(Refusal::NotFound) => return Ok(None),
        Err(error) => return Err(log_error(error)),
    };
    rtdb_log::checked_head(log, &head.value)?;
    if !terminal_w34_step::may_serve(matches!(&head.value, Head::Ended { .. }), log.holds_pool(&head)) { return Ok(None); }
    let unbound = rtdb_cell_registers::standing::Standing::read_live(log, &head).await?.is_unbound();
    Ok((!unbound).then_some(head))
}

/// The branch that the signed birth under `head` states, if it leads from `parent` to `child`.
async fn signed_branch(log: &DatabaseLog, head: &Head, parent: Db, child: Db) -> Result<Option<rtdb_history::lineage::ForkPoint>> {
    let birth = log.fork_birth_evidence(head).await?.ok_or_else(|| {
        Anomaly::from_code(rtdb_cell_registers::errors::FORK_BIRTH_PENDING, "The published child's signed birth is unavailable")
    })?;
    let birth = birth.forked(log.facts())?.ok_or_else(rtdb_log::seal_pack::malformed)?;
    let branch = birth.branch().map(|point| (u128::from_be_bytes(point.cut.basis.database.0), point));
    Ok(terminal_w34_step::branch_between(branch, u128::from_be_bytes(birth.child().0), (parent.0.as_u128(), child.0.as_u128())))
}

impl Seats {
    /// How many owner counters `db` owes at the head of `version`. Their receiver adds up what the counters of all databases say,
    /// and nothing would tell it that a part is missing.
    pub(in crate::lifecycle) async fn owed_counters(&self, db: Db, version: u64) -> Result<u64> {
        let log = self.log(db);
        let head = log.head().await.map_err(log_error)?;
        let seen = head.version.0;
        let head = terminal_step::head_at(head, seen, version)
            .ok_or_else(|| head_moved(db, "the head of the drop changed"))?;
        let reader = self.databases.opener().recorded_reader_at_head(log, head).await?;
        terminal_step::counter_answer(reader.applied_frontier().await.map(|folded| folded.owed_owner_counters))
    }

    /// Checks the same Sealed head the terminal seal expects, including heads parked by earlier writers.
    pub(in crate::lifecycle) async fn require_parked_home_history(&self, db: Db, version: u64) -> Result<()> {
        let log = self.log(db);
        let head = log.head().await.map_err(log_error)?;
        if !terminal_step::parked_revision(matches!(&head.value, Head::Sealed { .. }), head.version.0, version) {
            return Err(head_moved(db, "the terminal seal's parked head changed"));
        }
        let reader = self.databases.opener().recorded_reader_at_head(log, head).await?;
        let folded = reader.applied_frontier().await?;
        if !folded.holds_full_history {
            return Err(Anomaly::from_code(rtdb_adapter_feeds::errors::BASIS_UNRETAINED,
                "Terminal sealing requires a parked head whose full history is held by Home"));
        }
        Ok(())
    }

    /// Birth alone is insufficient. A preparation may already have a
    /// signed birth and a lineage entry while it can still expire. Follow
    /// the published route (which can change pools), then check the live
    /// binding, the branch under that same head, and that the child has a root in the store.
    async fn published_branch(
        &self, parent: Db, child: Db, pools: &dyn crate::PoolLogs,
    ) -> Result<Option<rtdb_history::lineage::ForkPoint>> {
        let Some(pool) = self.published_pool(child).await? else { return Ok(None) };
        let log = pools.of(&pool).await?.database(child.0);
        let Some(head) = served_head(&log).await? else { return Ok(None) };
        let buffers = self.databases.opener().buffers();
        // The end names no root. A child without one in the store would leave nobody who can read the history.
        if rtdb_fold_persisted::durable_roots::durable_point(buffers.object_store().as_ref(), child.0).await?.is_none() { return Ok(None); }
        signed_branch(&log, &head.value, parent, child).await
    }

    /// The pool that the published route of a visible `child` names.
    async fn published_pool(&self, child: Db) -> Result<Option<Pool>> {
        let named = self.records.binding(&self.cell, child).await?;
        if !terminal_w34_step::is_visible(named.map(|named| named.access.is_hidden())) { return Ok(None); }
        let route = self.records.read_route(&self.cell, child).await?;
        Ok(terminal_w34_step::routed(route.map(|route| (route.value.database == child, route.value.pool))))
    }

    /// Verifies that the successor or ordered filtered split children named in `evidence` were
    /// directly forked from `db` (or `evidence.split_source`) at the exact cut and filter digests.
    ///
    /// The cut is a version. A successor continues the parked head, so its cut is the version of that head. Split children fork
    /// a version that the parent answered at, and RTDB sweeps expired rows and publishes the park after it. The parked parent
    /// of a split ends only when its own records decided nothing later ([`ends_past_cut`]).
    ///
    /// A parent is refused while it still owes owner counters, whether one successor follows it or the children of a split.
    pub async fn verify_terminal_children(
        &self,
        db: Db,
        expected_version: u64,
        evidence: &TerminalSealEvidenceRecord,
        pools: &dyn crate::PoolLogs,
    ) -> Result<()> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        if observed.head.version.0 != expected_version {
            return Err(head_moved(db, "the terminal seal's expected head moved"));
        }
        let split = evidence.is_split();
        if split && !matches!(&observed.head.value, Head::Sealed { .. }) {
            return Err(head_moved(db, "the split parent is not parked"));
        }
        let log = self.log(db);
        let line = self.line_at(&log, &observed).await?.ok_or_else(no_head)?;
        let head = line.version(observed.head.value.recorded())?;
        let moved = |time_micros| Anomaly::head_moved(&MovedHead {
            database: *db.0.as_bytes(), position: head.0, time_micros, version: expected_version, held: None,
        });
        let recorded_cut = if split { None } else {
            Some(terminal_cut_at(&observed, line, evidence.cut_version).ok_or_else(|| moved(observed.cut.time_micros))?)
        };
        let scoped = log.scoped_heads().is_some();
        let cold = self.checked_restore_root(db, &observed.head).await?;
        let (recorded_at, head_time) = (observed.head.value.recorded(), observed.cut.time_micros);
        let reader = self.databases.opener().recorded_reader_at_head(log, observed.into_head()).await?;
        let folded = reader.applied_frontier().await?;
        // Whoever follows is a fork, and a fork takes over no counter: its parent delivers them while it lives.
        if folded.owed_owner_counters != 0 {
            return Err(counters_pending(db));
        }
        let version = if split {
            if !ends_past_cut(folded.decided_through.map(|version| version.0), evidence.cut_version.0, folded.version.0) {
                return Err(moved(head_time));
            }
            evidence.cut_version
        } else if let Some(ColdRoot::Root(root)) = cold {
            // A published root can follow the last data batch. Direct forks
            // record the root's authenticated frontier in their lineage.
            root.root_publish.frontier
        } else {
            folded.inherited_birth_version
                .filter(|_| folded.forked && recorded_at.0 == 0)
                .unwrap_or_else(|| folded.cut.basis.version())
        };
        let recorded = match recorded_cut {
            Some(recorded_cut) if scoped => recorded_cut.time_micros,
            _ => reader.restore_cap_time(version).await?.map(|time| time.0),
        };
        if !expected_time_holds(evidence.cut_time_micros, recorded) {
            return Err(moved(recorded));
        }
        if !evidence.is_split() {
            let successor = Db(evidence.successor);
            let buffers = self.databases.opener().buffers();
            let birth = rtdb_lineage::lineage::child_birth(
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
            if point.filter.is_some() || point.cut.basis.version != evidence.cut_version || point.time_micros() != evidence.cut_time_micros {
                return Err(wrong());
            }
            return Ok(());
        }

        evidence.validate_split()?;
        let (source_db, source_version, source_time) = evidence.split_source.map_or(
            (db, version, evidence.cut_time_micros),
            |source| (source.database, Version(source.cut.position), source.cut.time_micros),
        );
        let buffers = self.databases.opener().buffers();

        for (child, filter_digest) in &evidence.split_children {
            let not_reserved = || SplitChildRefusal::NotReserved(*child).refusal();
            if !matches!(
                rtdb_lineage::lineage::child_birth(buffers.object_store().as_ref(), source_db.0, child.0).await?,
                ChildBirth::Forked { .. }
            ) {
                return Err(not_reserved());
            }
            let point = self.published_branch(source_db, *child, pools).await?.ok_or_else(not_reserved)?;
            if point.cut.basis.version != source_version || point.time_micros() != source_time {
                return Err(SplitChildRefusal::WrongCut(*child).refusal());
            }
            if point.filter.map(|digest| digest.0) != Some(*filter_digest) {
                return Err(SplitChildRefusal::WrongFilter(*child).refusal());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{DurablePoint, EMPTY_CHAIN, HeadVersion, Lsn, SealedCut, Versioned};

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
        use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, Kind, NotFoundKind, UnavailableKind};

        let passes = |code: Code| can_pass(&Anomaly::from_code(code, "read"));
        for kind in [Kind::Busy(BusyKind::Busy), Kind::Unavailable(UnavailableKind::LogUnavailable), Kind::Conflict(ConflictKind::HeadMoved),
            Kind::Conflict(ConflictKind::Conflict), Kind::Fault(FaultKind::Internal), Kind::Fault(FaultKind::Regressed)]
        {
            assert!(passes(kind.code()), "{kind:?}");
        }
        // A key home that an operator can repair has the kind of a damaged object, and a stopped task that of a fault. A fault of
        // the erase ledger can be an object of a newer build. A ledger that lost an entry is asked for before
        // (`PoolHeads::never_opens`).
        for refused in [rtdb_log::errors::REFUSED_CONFLICT, rtdb_log::errors::REFUSED_FORBIDDEN, rtdb_log::errors::REFUSED_NOT_FOUND,
            rtdb_blob::error::KEY_HOME_DAMAGED, rtdb_blob::error::INVALID_INVENTORY, rtdb_blob::error::TASK, rtdb_erase_ledger::errors::ERASE_LEDGER]
        {
            assert!(passes(refused.clone()), "{refused:?}");
        }
        for lasts in [
            Kind::Fault(FaultKind::CorruptObject), Kind::Fault(FaultKind::KeyLost), Kind::Fault(FaultKind::PlainCommitment),
            Kind::NotFound(NotFoundKind::MissingObject),
        ] {
            assert!(!passes(lasts.code()), "{lasts:?}");
        }
    }

    #[test]
    fn a_drop_whose_counters_cannot_be_read_names_the_statement_that_ends_it() {
        let refused = counters_unread(Db(uuid::Uuid::nil()), Anomaly::from_code(rtdb_blob::error::KEY_HOME_DAMAGED, "the copies disagree"));
        assert_eq!(refused.code, rtdb_blob::error::KEY_HOME_DAMAGED);
        assert!(refused.message.is_some_and(|message| message.contains("the copies disagree") && message.contains("owed_counters_abandoned")));
    }

    #[test]
    fn terminal_time_comes_from_the_observation_at_the_exact_recorded_version() {
        let head = Versioned {
            owner: logkeeper_testkit::test_group("pool"),
            version: HeadVersion(8), annex: Default::default(),
            value: Head::Sealed {
                cut: SealedCut { through: Lsn(7), chain: EMPTY_CHAIN, opaque_root_digest: [1; 32] }, proof: DurablePoint::Empty,
            },
        };
        let observed = HeadObservation::from_parts(head, rtdb_value::coord::WriterEpoch(6), HeadVersion(8), RecordedCut::parked(Some(113), [5; 32]));

        for (distance, version, other) in [(0, 7, 47), (40, 47, 7)] {
            let line = FrameCoordinates::aligned_at(Lsn(0), Version(distance)).unwrap();
            assert_eq!(terminal_cut_at(&observed, line, Version(version)).unwrap().time_micros, Some(113));
            assert_eq!(terminal_cut_at(&observed, line, Version(other)), None);
        }
    }
}
