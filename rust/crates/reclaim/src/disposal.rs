//! Stateless disposal verdict recomputed from fresh evidence (Pass D §2, §3.5, N7, N7a, N7b, X13-g'').

use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use crate::evidence::{CheckedEnding, CondemnedSeries, Coverage, EndingKind, LineageEvidence, TombstoneEvidence, Witness};

/// Why an ended database's disposal cannot advance yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AwaitReason {
    /// Scoped predicate erases on this database or its ancestors are not yet resolved.
    PredicateResolutionPending,
    /// Generation-range certification coverage is unknown for an ending that cannot skip coverage.
    UncertifiedCoverage,
    /// A declared-loss database's successor has neither registered a root nor ended.
    SuccessorUnrooted { successor: Uuid },
    /// A dropped database's terminal retention hold has not expired on a keeper-witnessed lower bound.
    RetentionHeld { until: Timestamp },
    /// Fork staging writers are still active for this database.
    ForkStagingActive,
    /// Live fork children or open fork edges still reference this database.
    LineageHoldsRemain,
    /// Retired or swept objects remain reached by another database; retry by `until` if condemned.
    ObjectsRemaining { until: Option<Timestamp> },
}

/// What the `Disposer`'s single `Retire` arm writes for any checked ending variant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FinalRetirementPlan {
    pub database: Uuid,
    pub include_root_objects: bool,
    pub parent_for_tombstone: Option<Option<Uuid>>,
}

/// Stateless verdict recomputed on every `Disposer::run(db)` pass (Pass D §3.5, N7b).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisposalVerdict {
    Await(AwaitReason),
    Retire(FinalRetirementPlan),
    Sweep,
    Gone(CondemnedSeries),
}

/// Fresh evidence gathered by `Disposer` before asking [`disposal_verdict`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalEvidence {
    pub ending: CheckedEnding,
    pub witness: Option<Witness>,
    pub lineage_destroyed: bool,
    pub successor_rooted_or_ended: bool,
    pub predicates_resolved: bool,
    pub coverage: Coverage,
    pub has_root_objects: bool,
    pub has_root_register: bool,
    pub has_final_retirement: bool,
    pub tombstone: TombstoneEvidence,
    pub has_fork_staging_writers: bool,
    pub lineage: LineageEvidence,
    pub remaining_objects: bool,
    pub condemned_until: Option<Timestamp>,
    pub progress_swept: bool,
    pub ledger_swept: bool,
}

/// Only [`EndingKind::Unborn`] and [`EndingKind::UnsealedFork`] (with `end_position == inherited_cut`)
/// skip generation-range coverage certification; [`EndingKind::Dropped`] and [`EndingKind::Lost`]
/// never skip coverage (Pass D law 6).
pub fn ending_skips_coverage(ending: &CheckedEnding) -> bool {
    match ending.kind {
        EndingKind::Unborn => true,
        EndingKind::UnsealedFork { inherited_cut } => ending.end_position == inherited_cut,
        EndingKind::Dropped { .. } | EndingKind::Lost { .. } => false,
    }
}

/// Returns the active terminal retention (RH) hold deadline if and only if `ending` is
/// [`EndingKind::Dropped`] with `retain_until: Some(until)` and the hold has not been released by
/// an existing tombstone, whole-database lineage destruction, or a keeper-witnessed lower bound
/// reaching `until` (Pass D law 7).
pub fn retention_hold_active(
    ending: &CheckedEnding,
    tombstone_present: bool,
    lineage_destroyed: bool,
    witness: Option<Witness>,
) -> Option<Timestamp> {
    let EndingKind::Dropped { retain_until: Some(until) } = ending.kind else {
        return None;
    };
    let released = tombstone_present
        || lineage_destroyed
        || witness.is_some_and(|w| w.lower >= until);
    if released { None } else { Some(until) }
}

/// Returns the cert-compact floor pin (`Some(committed_floor)`) while an RH hold is active on a
/// dropped database, or `None` once released or for any non-Dropped ending (Pass D law 7).
pub fn retention_hold_pin(
    ending: &CheckedEnding,
    tombstone_present: bool,
    lineage_destroyed: bool,
    witness: Option<Witness>,
    committed_floor: u64,
) -> Option<u64> {
    if retention_hold_active(ending, tombstone_present, lineage_destroyed, witness).is_some() {
        Some(committed_floor)
    } else {
        None
    }
}

/// Computes the next disposal step from fresh evidence alone.
///
/// Key destruction happens ONLY on [`DisposalVerdict::Gone`], which is the sole constructor of
/// [`CondemnedSeries`] (Pass D §2, §3.5, X13-g'').
pub fn disposal_verdict(evidence: &DisposalEvidence) -> DisposalVerdict {
    let db = evidence.ending.database;

    // Terminal retention hold: Dropped-only, judged strictly on a keeper-witnessed lower bound,
    // released early only if the database is already tombstoned or its whole lineage key has been destroyed.
    if let Some(until) = retention_hold_active(
        &evidence.ending,
        evidence.tombstone.present,
        evidence.lineage_destroyed,
        evidence.witness,
    ) {
        return DisposalVerdict::Await(AwaitReason::RetentionHeld { until });
    }

    // Already completely absent on an ordinary drop: idempotently return Gone so a partial key-series
    // destruction re-runs cleanly on retry.
    if matches!(evidence.ending.kind, EndingKind::Dropped { .. })
        && !evidence.tombstone.present
        && evidence.predicates_resolved
        && evidence.coverage == Coverage::Known
        && !evidence.has_fork_staging_writers
        && !evidence.has_root_objects
        && !evidence.has_final_retirement
        && !evidence.has_root_register
        && !evidence.remaining_objects
        && evidence.progress_swept
        && evidence.ledger_swept
        && !evidence.lineage.has_lineage_holds()
    {
        return DisposalVerdict::Gone(CondemnedSeries::from_gone(db));
    }

    // One Retire arm serves every checked ending variant before any sweep begins.
    if !evidence.tombstone.present && !evidence.has_final_retirement {
        if let EndingKind::Lost { successor } = evidence.ending.kind
            && !evidence.successor_rooted_or_ended
        {
            return DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { successor });
        }
        if !evidence.predicates_resolved {
            return DisposalVerdict::Await(AwaitReason::PredicateResolutionPending);
        }
        if !ending_skips_coverage(&evidence.ending) && evidence.coverage != Coverage::Known {
            return DisposalVerdict::Await(AwaitReason::UncertifiedCoverage);
        }
        let is_loss = matches!(evidence.ending.kind, EndingKind::Lost { .. });
        let parent_for_tombstone = if is_loss && evidence.lineage.has_lineage_holds() {
            None
        } else {
            Some(evidence.lineage.parent)
        };
        return DisposalVerdict::Retire(FinalRetirementPlan {
            database: db,
            include_root_objects: is_loss,
            parent_for_tombstone,
        });
    }

    if evidence.has_fork_staging_writers {
        return DisposalVerdict::Await(AwaitReason::ForkStagingActive);
    }

    // A declared-loss database waits for its children and open fork edges to leave before sweeping its
    // own prefixes under a tombstone.
    if !evidence.tombstone.present && evidence.lineage.has_lineage_holds() {
        return DisposalVerdict::Await(AwaitReason::LineageHoldsRemain);
    }

    // Sweep runs once final retirement exists (and tombstone exists or is writable) until every prefix,
    // register, root object, predicate resolution, erase progress, erase ledger (including `punctured`
    // records), and lineage hold is clear.
    let swept = evidence.tombstone.present
        && evidence.predicates_resolved
        && (evidence.coverage == Coverage::Known || ending_skips_coverage(&evidence.ending))
        && !evidence.has_root_objects
        && !evidence.has_root_register
        && !evidence.remaining_objects
        && !evidence.lineage.has_lineage_holds()
        && evidence.progress_swept
        && evidence.ledger_swept;

    if !swept {
        return DisposalVerdict::Sweep;
    }

    DisposalVerdict::Gone(CondemnedSeries::from_gone(db))
}

#[cfg(test)]
mod tests {
    use rtdb_budget::kernel::RetirementGrant;

    use super::*;

    const DB: Uuid = Uuid::from_u128(11);
    const SUCC: Uuid = Uuid::from_u128(22);

    fn base(ending: CheckedEnding) -> DisposalEvidence {
        DisposalEvidence {
            ending,
            witness: None,
            lineage_destroyed: false,
            successor_rooted_or_ended: false,
            predicates_resolved: true,
            coverage: Coverage::Known,
            has_root_objects: true,
            has_root_register: true,
            has_final_retirement: false,
            tombstone: TombstoneEvidence::default(),
            has_fork_staging_writers: false,
            lineage: LineageEvidence::default(),
            remaining_objects: true,
            condemned_until: None,
            progress_swept: false,
            ledger_swept: false,
        }
    }

    #[test]
    fn loss_without_successor_constructs_no_checked_ending() {
        assert!(CheckedEnding::lost(DB, 5, None).is_none());
        assert!(CheckedEnding::lost(DB, 5, Some(SUCC)).is_some());
    }

    #[test]
    fn drop_retention_hold_requires_witnessed_lower_bound() {
        let mut ev = base(CheckedEnding::dropped(DB, 5, Some(Timestamp(100))));
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::RetentionHeld { until: Timestamp(100) }));

        // Upper bound >= until is insufficient; lower bound must reach until.
        ev.witness = Some(Witness { lower: Timestamp(99), upper: Timestamp(150) });
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::RetentionHeld { until: Timestamp(100) }));

        ev.witness = Some(Witness { lower: Timestamp(100), upper: Timestamp(150) });
        assert!(matches!(disposal_verdict(&ev), DisposalVerdict::Retire(_)));
    }

    #[test]
    fn loss_awaits_rooted_successor_then_retires_then_sweeps_then_gone_with_grant() {
        let ending = CheckedEnding::lost(DB, 5, Some(SUCC)).unwrap();
        let mut ev = base(ending);
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { successor: SUCC }));

        ev.successor_rooted_or_ended = true;
        ev.predicates_resolved = false;
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::PredicateResolutionPending));

        ev.predicates_resolved = true;
        assert_eq!(
            disposal_verdict(&ev),
            DisposalVerdict::Retire(FinalRetirementPlan {
                database: DB,
                include_root_objects: true,
                parent_for_tombstone: Some(None),
            }),
        );

        ev.has_final_retirement = true;
        ev.tombstone.present = true;
        ev.has_fork_staging_writers = true;
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::ForkStagingActive));

        ev.has_fork_staging_writers = false;
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Sweep);

        ev.has_root_objects = false;
        ev.has_root_register = false;
        ev.remaining_objects = false;
        ev.progress_swept = true;
        // Ledger not yet swept -> still Sweep, NOT Gone.
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Sweep);

        ev.ledger_swept = true;
        // Unresolved predicates or remaining root objects never return Gone.
        let mut unresolved = ev.clone();
        unresolved.predicates_resolved = false;
        assert_eq!(disposal_verdict(&unresolved), DisposalVerdict::Sweep);
        let mut with_roots = ev.clone();
        with_roots.has_root_objects = true;
        assert_eq!(disposal_verdict(&with_roots), DisposalVerdict::Sweep);

        match disposal_verdict(&ev) {
            DisposalVerdict::Gone(grant) => {
                assert_eq!(grant.condemned_series(), rtdb_budget::kernel::catalog_database_id(*DB.as_bytes()));
            }
            other => panic!("expected Gone, got {other:?}"),
        }
    }

    #[test]
    fn absent_drop_returns_gone_while_absent_unborn_and_tombstoned_disposal_retire_or_sweep() {
        let absent_drop = DisposalEvidence {
            ending: CheckedEnding::dropped(DB, 5, None),
            witness: None,
            lineage_destroyed: false,
            successor_rooted_or_ended: true,
            predicates_resolved: true,
            coverage: Coverage::Known,
            has_root_objects: false,
            has_root_register: false,
            has_final_retirement: false,
            tombstone: TombstoneEvidence::default(),
            has_fork_staging_writers: false,
            lineage: LineageEvidence::default(),
            remaining_objects: false,
            condemned_until: None,
            progress_swept: true,
            ledger_swept: true,
        };
        assert!(matches!(disposal_verdict(&absent_drop), DisposalVerdict::Gone(_)));

        let absent_unborn = DisposalEvidence {
            ending: CheckedEnding::unborn(DB),
            ..absent_drop.clone()
        };
        assert!(matches!(disposal_verdict(&absent_unborn), DisposalVerdict::Retire(_)));

        let disposing = DisposalEvidence {
            tombstone: TombstoneEvidence { present: true, parent: None },
            remaining_objects: true,
            ..absent_drop
        };
        assert_eq!(disposal_verdict(&disposing), DisposalVerdict::Sweep);
    }

    #[test]
    fn predicates_are_resolved_for_every_ending_kind_and_only_unborn_and_unsealed_fork_skip_coverage() {
        assert!(CheckedEnding::unsealed_fork(DB, 7, 5).is_none());
        let unsealed = CheckedEnding::unsealed_fork(DB, 5, 5).expect("end == inherited cut");
        let unborn = CheckedEnding::unborn(DB);
        let dropped = CheckedEnding::dropped(DB, 5, None);
        let lost = CheckedEnding::lost(DB, 5, Some(SUCC)).unwrap();

        // Every EndKind requires predicate resolution before Retire.
        for ending in [dropped, lost, unborn, unsealed] {
            let mut ev = base(ending);
            ev.successor_rooted_or_ended = true;
            ev.predicates_resolved = false;
            assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::PredicateResolutionPending));
        }

        // Only Unborn and UnsealedFork (end == inherited cut) skip coverage; Dropped and Lost do not.
        assert!(ending_skips_coverage(&unborn));
        assert!(ending_skips_coverage(&unsealed));
        assert!(!ending_skips_coverage(&dropped));
        assert!(!ending_skips_coverage(&lost));

        for skips in [unborn, unsealed] {
            let mut ev = base(skips);
            ev.coverage = Coverage::Unknown;
            assert!(matches!(disposal_verdict(&ev), DisposalVerdict::Retire(_)));
        }
        for requires_coverage in [dropped, lost] {
            let mut ev = base(requires_coverage);
            ev.successor_rooted_or_ended = true;
            ev.coverage = Coverage::Unknown;
            assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
        }
    }

    #[test]
    fn drop_retention_hold_releases_early_on_whole_database_destroy_and_pins_cert_compact() {
        use std::collections::BTreeSet;
        use crate::evidence::CertifiedGenerations;

        let held = CheckedEnding::dropped(DB, 10, Some(Timestamp(100)));
        let mut ev = base(held);
        assert_eq!(disposal_verdict(&ev), DisposalVerdict::Await(AwaitReason::RetentionHeld { until: Timestamp(100) }));

        // While held, cert-compact is pinned at the committed floor (5), preserving Coverage::Known for (5, 10].
        let mut cert = CertifiedGenerations {
            certified_prefix: 0,
            certified_frames: (1..=10).collect::<BTreeSet<_>>(),
        };
        let pin = retention_hold_pin(&held, false, false, None, 5);
        assert_eq!(pin, Some(5));
        cert.compact(9, 10, 10, pin);
        assert_eq!(cert.certified_prefix, 4);
        assert_eq!(cert.project(5, 10), Coverage::Known);

        // Non-Dropped endings never carry a hold or pin cert-compact.
        let lost = CheckedEnding::lost(DB, 10, Some(SUCC)).unwrap();
        assert_eq!(retention_hold_pin(&lost, false, false, None, 5), None);
        assert_eq!(retention_hold_pin(&CheckedEnding::unborn(DB), false, false, None, 5), None);
        assert_eq!(retention_hold_pin(&CheckedEnding::unsealed_fork(DB, 5, 5).unwrap(), false, false, None, 5), None);

        // Whole-database destroy releases the RH hold early even with no keeper witness (or lower < until).
        ev.witness = Some(Witness { lower: Timestamp(50), upper: Timestamp(60) });
        ev.lineage_destroyed = true;
        assert!(matches!(disposal_verdict(&ev), DisposalVerdict::Retire(_)));
        assert_eq!(retention_hold_pin(&held, false, true, ev.witness, 5), None);

        // Once released, cert-compact can fold up to retained_from - 1.
        cert.compact(9, 10, 10, None);
        assert_eq!(cert.certified_prefix, 8);
    }
}
