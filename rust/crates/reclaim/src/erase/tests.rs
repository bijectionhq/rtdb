use std::collections::{BTreeMap, BTreeSet};
use rtdb_value::id::{Iid, TableRef};
use {rtdb_budget::kernel::{Edge, ErasureProfile, Op, Receipt}, rtdb_store::DeleteOutcome, rtdb_value::coord::Version};
use super::inherited_bound;
use super::state::{Erase, EraseRestoreError, ErasureIdentity, ErasureState, Scope, key_name};
use super::arm::{Arm, ArmAttempt, ArmPolicy, ArmRefusal, ArmSample, CommittedErase, LedgerArm, LedgerArmRefusal, admit_erase_recorded, arm, arm_in_ledger, committed_batch_erase, confirm_arm};
use super::rotation::{ManifestEntry, PublishRefusal, RotationReadback, Summary, TableCoverage, admit_publish, plan_rotation, record_applied_rotation, record_rotation};
use super::clip::{ClipOp, ClipRoot, EraseClip, EraseProgressError, ForkRetarget, backup_erased, clip_cut, clip_for_commit, clip_in_ledger, clip_plan, clipped_key_candidates, key_generations, record_clip};
use super::receipt::{CommittedReceipt, ErasePhase, EraseStatus, erasure_progress, receipt, record_receipt, settlement_versions, status};
use super::disposal::{DisposalRecord, TerminalReadback, arm_disposal, authorize_disposal, confirm_disposal, disposal_completion, disposal_inventory, disposal_receipt, dispose_plan, plan_disposal_in_ledger};
use super::inherit::{AppendRefusal, ChangedInheritedErase, InheritedErase, TimedErase, admit_append, fork_domain, fork_domain_in_ledger, inherited_for, pull_inherited, withheld};
use rtdb_budget::kernel::DatabaseId as HistoryDatabaseId;

const IDENTITY: ErasureIdentity = HistoryDatabaseId([1; 32]);

const ERASE: CommittedErase = CommittedErase {
    database_id: IDENTITY,
    position: 9,
    digest: [2; 32],
};

fn sample(wall_micros: i64, monotonic_ns: u64) -> ArmSample {
    ArmSample {
        wall_micros,
        monotonic_ns,
    }
}

fn scope() -> Scope {
    Scope::from_entities([(TableRef::new("public", "people"), Iid([1; 16]))])
}

#[test]
fn erase_readback_unions_resolved_entities_at_one_bound() {
    use rtdb_budget::kernel::{Batch, EraseScope};

    let people = TableRef::new("public", "people");
    let books = TableRef::new("public", "books");
    let at = Version(9);
    let mut batch = Batch::<()> {
        t: rtdb_value::timestamp::Timestamp(10),
        ops: vec![
            Op::Erase {
                scope: EraseScope {
                    table: people.clone(),
                    iids: vec![Iid([1; 16])],
                },
                bound: at,
            },
            Op::Erase {
                scope: EraseScope {
                    table: books.clone(),
                    iids: vec![Iid([2; 16])],
                },
                bound: at,
            },
            Op::Erase {
                scope: EraseScope {
                    table: people.clone(),
                    iids: vec![Iid([1; 16]), Iid([3; 16])],
                },
                bound: at,
            },
        ],
        key: None,
        intake: None,
    };
    let (erase, readback) = committed_batch_erase(IDENTITY, at, ERASE.digest, &batch)
        .unwrap()
        .unwrap();
    assert_eq!(readback, ERASE);
    assert_eq!(
        erase.scope.iids(&people),
        Some(&[Iid([1; 16]), Iid([3; 16])].into())
    );
    assert_eq!(erase.scope.iids(&books), Some(&[Iid([2; 16])].into()));
    if let Op::Erase { bound, .. } = &mut batch.ops[1] {
        *bound = Version(8);
    }
    assert_eq!(
        committed_batch_erase(IDENTITY, at, ERASE.digest, &batch),
        Err(ArmRefusal::MixedEraseBounds)
    );
    batch.ops.clear();
    assert_eq!(
        committed_batch_erase(IDENTITY, at, ERASE.digest, &batch),
        Ok(None)
    );
}

#[test]
fn erase_arm_reserves_the_next_key_in_the_same_ledger_proposal() {
    let domain = IDENTITY;
    let producer = HistoryDatabaseId([7; 32]);
    let mut ledger = crate::install(&crate::State::new(domain), 3).unwrap();
    let state = ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified);
    let erase = Erase {
        at: ERASE.position,
        scope: scope(),
        bound: ERASE.position,
    };
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    use crate::erase::settlement::Erasure;
    let recorded = admit_erase_recorded(
        IDENTITY, ERASE.position, ERASE.position, ERASE.position, Some((ERASE.position, Some(Erasure::Pending))),
    ).unwrap();
    let installed = ledger.require_installed(3).unwrap();
    assert!(matches!(
        arm_in_ledger(
            installed,
            &state,
            producer,
            recorded,
            erase.clone(),
            ERASE,
            sample(0, 0),
            policy
        ),
        Err(LedgerArmRefusal::Ledger(crate::Refusal::BeyondHead {
            head: 0
        }))
    ));

    ledger.head = ERASE.position;
    let installed = ledger.require_installed(3).unwrap();
    let mut other_history = ERASE;
    other_history.database_id.0[31] ^= 1;
    assert!(matches!(
        arm_in_ledger(
            installed,
            &state,
            producer,
            recorded,
            erase.clone(),
            other_history,
            sample(0, 0),
            policy,
        ),
        Err(LedgerArmRefusal::Erasure(ArmRefusal::AnotherErasure))
    ));
    let LedgerArm::Propose {
        ledger: next,
        erase: armed,
        ..
    } = arm_in_ledger(
        installed,
        &state,
        producer,
        recorded,
        erase,
        ERASE,
        sample(0, 0),
        policy,
    )
    .unwrap()
    else {
        panic!()
    };
    assert_eq!(armed.current(), 6);
    let key = key_name(domain, armed.current());
    assert!(!ledger.allocations.contains_key(&key));
    assert_eq!(next.allocations[&key].producer, producer);
    assert!(next.retry_grant(key).is_none());
}

#[test]
fn erase_rearms_one_generation_and_acknowledges_the_confirmed_deadline_on_retry() {
    let erase = Erase {
        at: ERASE.position,
        scope: scope(),
        bound: ERASE.position,
    };
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let Arm::Propose {
        next: first,
        attempt,
        born: Some(6),
    } = arm(
        &ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified),
        erase.clone(),
        ERASE,
        sample(0, 0),
        policy,
    )
    .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        confirm_arm(&first, attempt, 90_000_000_000),
        Err(ArmRefusal::Late)
    );
    let Arm::Propose {
        next: second,
        attempt,
        born: None,
    } = arm(
        &first,
        erase.clone(),
        ERASE,
        sample(90_000_000, 90_000_000_000),
        policy,
    )
    .unwrap()
    else {
        panic!()
    };
    assert_eq!(second.current(), 6);
    assert_eq!(second.armed()[&ERASE.position].from, 5);
    let confirmed = confirm_arm(&second, attempt, 90_000_000_001).unwrap();
    assert_eq!(
        arm(
            &confirmed,
            erase,
            ERASE,
            sample(91_000_000, 91_000_000_000),
            policy
        ),
        Ok(Arm::Acknowledged(210_000_000))
    );
}

#[test]
fn erase_rotation_rejects_tainted_publications_and_covers_the_live_inventory() {
    let erase = Erase {
        at: ERASE.position,
        scope: scope(),
        bound: ERASE.position,
    };
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let Arm::Propose { next, attempt, .. } = arm(
        &ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified),
        erase,
        ERASE,
        sample(0, 0),
        policy,
    )
    .unwrap() else {
        panic!()
    };
    let state = confirm_arm(&next, attempt, 1).unwrap();
    let people = TableRef::new("public", "people");
    let books = TableRef::new("public", "books");
    let unrelated = [TableCoverage {
        table: &books,
        first_position: 1,
        iid_range: None,
    }];
    let dirty = [TableCoverage {
        table: &people,
        first_position: 1,
        iid_range: None,
    }];
    let rewritten = [TableCoverage {
        table: &people,
        first_position: ERASE.position,
        iid_range: None,
    }];
    let live = [
        (1, Summary::Opaque),
        (2, Summary::Known(&unrelated)),
        (3, Summary::Known(&dirty)),
    ]
    .into();
    let plan = plan_rotation(&state, &live).unwrap();
    assert_eq!(plan.rewrite(), &[1, 3].into());
    assert_eq!(plan.rewrap(), &[2].into());

    let mut manifest = BTreeMap::new();
    manifest.insert(
        1,
        ManifestEntry {
            wrapped_under: 6,
            summary: Summary::Opaque,
        },
    );
    assert_eq!(
        admit_publish(&state, &manifest, None),
        Err(PublishRefusal::Tainted(&1))
    );
    let replacements = [(1, BTreeSet::new()), (3, [4].into())].into();
    manifest.clear();
    manifest.insert(
        4,
        ManifestEntry {
            wrapped_under: 6,
            summary: Summary::Known(&rewritten),
        },
    );
    assert_eq!(
        admit_publish(&state, &manifest, Some((&plan, &replacements))),
        Err(PublishRefusal::Uncovered(&2))
    );
    manifest.insert(
        2,
        ManifestEntry {
            wrapped_under: 6,
            summary: Summary::Known(&unrelated),
        },
    );
    assert_eq!(
        record_rotation(&state, 8, &manifest, &plan, &replacements),
        Err(PublishRefusal::StalePlan)
    );
    let recorded = record_rotation(&state, 12, &manifest, &plan, &replacements).unwrap();
    let mut late = BTreeMap::from([(
        1,
        ManifestEntry {
            wrapped_under: 5,
            summary: Summary::Known(&dirty),
        },
    )]);
    assert_eq!(
        admit_publish(&recorded, &late, None),
        Err(PublishRefusal::StaleGeneration(&1))
    );
    late.get_mut(&1).unwrap().wrapped_under = 6;
    assert_eq!(
        admit_publish(&recorded, &late, None),
        Err(PublishRefusal::Tainted(&1))
    );
    assert_eq!(clip_cut(&state, ERASE.position, 120_000_000), None);
    assert_eq!(clip_cut(&recorded, ERASE.position, 119_999_999), None);
    assert_eq!(clip_cut(&recorded, ERASE.position, 120_000_000), Some(12));
}

#[test]
fn erase_receipt_requires_clip_settlement_and_matching_history() {
    use std::ops::RangeInclusive;

    use {
        crate::{Cuts, EdgeSet, Edges, Owner, RecoveryEdges, RootId, SourcePosition, SourceWatermarks, State, Target, advance_head, create, grant, install, retain, retain_recovery, settle},
        rtdb_budget::kernel::{Name, Src},
    };

    struct Edgeless(BTreeMap<Src, SourcePosition>);

    impl SourceWatermarks for Edgeless {
        fn intake_at(&self, _: &Src, _: u64) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for Edgeless {
        fn catalog(&self, _: RangeInclusive<u64>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn replica(&self, _: RangeInclusive<u64>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.0)
        }
    }

    struct Checkpoint(Edge);

    impl RecoveryEdges for Checkpoint {
        fn cover_edges(&self) -> EdgeSet {
            EdgeSet::Known(vec![self.0.clone()])
        }
    }

    let edges = Edgeless(BTreeMap::new());
    let database = IDENTITY;
    let producer = HistoryDatabaseId([27; 32]);
    let older = key_name(database, 3);
    let old = key_name(database, 5);
    let next_key = key_name(database, 6);
    let checkpoint_manifest = Edge {
        name: Name::Obj(rtdb_budget::kernel::ObjectName {
            database_id: producer,
            seq: 1,
        }),
        digest: [9; 32],
    };
    let mut ledger = install(&State::new(database), 1).unwrap();
    for generation in [3, 5, 6] {
        ledger = ledger
            .allocate_key(
                ledger.require_installed(1).unwrap(),
                producer,
                database,
                generation,
            )
            .unwrap();
    }
    ledger = advance_head(ledger.require_installed(1).unwrap(), &edges, 13).unwrap();
    ledger = create(
        &ledger,
        &edges,
        producer,
        &checkpoint_manifest.name,
        checkpoint_manifest.digest,
        &[Edge {
            name: next_key.clone(),
            digest: [0; 32],
        }],
    )
    .unwrap();
    ledger = retain(
        ledger.require_installed(1).unwrap(),
        &edges,
        Owner::Hold(1),
        RootId(1),
        Target {
            names: [old.clone()].into(),
            cuts: Some(Cuts::point(8)),
            from: None,
        },
    )
    .unwrap();
    let fork = Owner::Fork(HistoryDatabaseId([83; 32]));
    ledger = retain(
        ledger.require_installed(1).unwrap(),
        &edges,
        fork,
        RootId(3),
        Target {
            names: [old.clone()].into(),
            cuts: Some(Cuts::point(8)),
            from: None,
        },
    )
    .unwrap();
    ledger = retain_recovery(
        ledger.require_installed(1).unwrap(),
        &edges,
        2,
        RootId(2),
        12,
        &Checkpoint(checkpoint_manifest.clone()),
    )
    .unwrap();

    let erase = Erase {
        at: ERASE.position,
        scope: scope(),
        bound: ERASE.position,
    };
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let Arm::Propose { next, attempt, .. } = arm(
        &ErasureState::new(IDENTITY, 5, ErasureProfile::Qualified),
        erase,
        ERASE,
        sample(0, 0),
        policy,
    )
    .unwrap() else {
        panic!()
    };
    let armed = confirm_arm(&next, attempt, 1).unwrap();
    let fork_history = HistoryDatabaseId([83; 32]);
    assert_eq!(
        fork_domain_in_ledger(&armed, &ledger, &edges),
        Ok([IDENTITY, fork_history].into())
    );
    let disposal = plan_disposal_in_ledger(&ledger, &edges).unwrap();
    assert_eq!(disposal.retain, [(5, [fork_history].into())].into());
    assert_eq!(disposal.destroy, [3, 6].into());
    assert_eq!(
        key_generations(&ledger)
            .map(|(generation, _)| generation)
            .collect::<Vec<_>>(),
        [3, 5, 6]
    );
    let manifest = BTreeMap::<Name, _>::new();
    let plan = plan_rotation(&armed, &BTreeMap::<Name, _>::new()).unwrap();
    let readback = RotationReadback {
        database_id: IDENTITY,
        through: 12,
        generation: 6,
        manifest: checkpoint_manifest.name,
        manifest_digest: checkpoint_manifest.digest,
    };
    assert_eq!(
        record_applied_rotation(
            &armed,
            &ledger,
            &edges,
            RotationReadback {
                manifest_digest: [8; 32],
                ..readback.clone()
            },
            &manifest,
            &plan,
            &BTreeMap::new(),
        ),
        Err(PublishRefusal::StalePlan)
    );
    let rotated = record_applied_rotation(
        &armed,
        &ledger,
        &edges,
        readback,
        &manifest,
        &plan,
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        record_clip(&rotated, &ledger, 9, 120_000_000, [5].into()),
        Err(EraseProgressError::ClipPending)
    );
    assert!(
        grant(
            ledger.require_installed(1).unwrap(),
            &edges,
            std::slice::from_ref(&old)
        )
        .1
        .is_empty()
    );

    let plan = EraseClip {
        at: 9,
        now_micros: 120_000_000,
    };
    let installed = ledger.require_installed(1).unwrap();
    assert_eq!(
        clip_in_ledger(installed, &rotated, &edges, plan.clone(), &BTreeMap::new()),
        Err(EraseProgressError::ForkNeedsRetarget(RootId(3)))
    );
    let mut retargets: BTreeMap<_, _> = [(
        RootId(3),
        ForkRetarget {
            replacement: RootId(4),
            target: Target {
                names: [old.clone()].into(),
                cuts: Some(Cuts::point(12)),
                from: None,
            },
        },
    )]
    .into();
    assert_eq!(
        clip_in_ledger(installed, &rotated, &edges, plan.clone(), &retargets),
        Err(EraseProgressError::DirtyRetarget(RootId(3)))
    );
    retargets.get_mut(&RootId(3)).unwrap().target.names = [next_key.clone()].into();
    let (proposal, clipped) =
        clip_for_commit(installed, &rotated, &edges, plan.clone(), &retargets).unwrap();
    assert!(proposal.for_snapshot(&ledger.clone()).is_none());
    let (proposal, _) =
        clip_for_commit(installed, &rotated, &edges, plan, &retargets).unwrap();
    let ledger = proposal.for_snapshot(&ledger).unwrap();
    assert!(
        ledger
            .roots()
            .any(|(id, root)| (id, root.owner) == (RootId(4), fork))
    );
    assert!(!ledger.roots().any(|(id, _)| id == RootId(3)));
    assert_eq!(
        ledger.allocations[&old].status,
        crate::AllocationStatus::Released
    );
    assert_eq!(
        ledger.allocations[&next_key].status,
        crate::AllocationStatus::Allocated
    );
    assert!(clipped_key_candidates(&rotated, &ledger).is_empty());
    assert_eq!(
        clipped_key_candidates(&clipped, &ledger),
        [older.clone(), old.clone()].into()
    );
    let mut incomplete = clipped.erasure_image();
    incomplete.armed.get_mut(&9).unwrap().scoped_generations = Some([5].into());
    assert_eq!(
        ErasureState::restore_erasure(&ledger, IDENTITY, incomplete),
        Err(EraseRestoreError::InvalidArm(9))
    );
    assert!(clipped_key_candidates(&clipped, &State::new(producer)).is_empty());
    assert!(receipt(&clipped, &ledger, 9, |_| Some(10)).is_none());
    let (granted, grants) = grant(
        ledger.require_installed(1).unwrap(),
        &edges,
        std::slice::from_ref(&old),
    );
    assert!(receipt(&clipped, &granted, 9, |_| Some(10)).is_none());
    assert_eq!(
        clipped_key_candidates(&clipped, &granted),
        [older.clone(), old].into()
    );
    let ledger = settle(&granted, &grants[0], DeleteOutcome::Deleted).unwrap();
    assert_eq!(
        clipped_key_candidates(&clipped, &ledger),
        [older.clone()].into()
    );
    assert!(receipt(&clipped, &ledger, 9, |_| Some(10)).is_none());
    let (ledger, grants) = grant(ledger.require_installed(1).unwrap(), &edges, &[older]);
    let ledger = settle(&ledger, &grants[0], DeleteOutcome::Deleted).unwrap();
    assert!(clipped_key_candidates(&clipped, &ledger).is_empty());
    let receipt = receipt(&clipped, &ledger, 9, |_| Some(10)).unwrap();
    assert_eq!(receipt.settlements, BTreeMap::from([(3, 10), (5, 10)]));
    assert_eq!(
        status(&clipped, 9, 121_000_000, 1_000_000),
        Some(EraseStatus::Overdue(ErasePhase::Receipt))
    );

    let digest = |bytes: &[u8]| {
        let mut digest = [0u8; 32];
        for (i, &byte) in bytes.iter().enumerate() {
            digest[i % 32] ^= byte;
        }
        digest
    };
    let operation = receipt.erasure_op::<()>(digest);
    assert!(CommittedReceipt::from_erasure_op(ERASE, 12, 6, 12, &operation).is_none());
    let committed =
        CommittedReceipt::from_erasure_op(ERASE, 12, 6, 13, &operation).unwrap();
    assert_eq!(
        committed.stored_evidence(),
        (13, digest(&receipt.canonical_bytes()))
    );
    assert_eq!(
        record_receipt(
            &clipped,
            &ledger,
            CommittedReceipt {
                rotation_generation: 5,
                ..committed
            },
            |_| Some(10),
            digest
        ),
        Err(EraseProgressError::ReceiptMismatch)
    );
    let complete =
        record_receipt(&clipped, &ledger, committed, |_| Some(10), digest).unwrap();
    assert_eq!(
        status(&complete, 9, 121_000_000, 1_000_000),
        Some(EraseStatus::Complete {
            evidence: committed.evidence,
            qualified: true
        })
    );
    let progress = erasure_progress(&complete, 9, 121_000_000, 1_000_000).unwrap();
    assert_eq!(progress.deadline, Some(120_000_000));
    assert_eq!(progress.profile, ErasureProfile::Qualified);
    assert_eq!(
        record_receipt(&complete, &ledger, committed, |_| Some(10), digest),
        Ok(complete.clone())
    );
    assert_eq!(
        ErasureState::restore_erasure(&granted, IDENTITY, complete.erasure_image()),
        Err(EraseRestoreError::InvalidArm(9))
    );
    assert_eq!(
        ErasureState::restore_erasure(&ledger, IDENTITY, complete.erasure_image()),
        Ok(complete)
    );
}

#[test]
fn erase_disposal_arms_from_terminal_readback_and_preserves_fork_roots() {
    let db_writer = HistoryDatabaseId([7; 32]);
    let plan = disposal_inventory(10, [2, 3, 4], |key| {
        (key == 2).then_some(db_writer).into_iter().collect()
    });
    assert_eq!(plan.destroy, [3, 4].into());
    assert_eq!(plan.retain, [(2, [db_writer].into())].into());
    let operation = plan.disposal_op::<()>(IDENTITY, |_| [8; 32]);
    assert!(
        DisposalRecord::from_readback(plan.clone(), 11, [2; 32], &operation, |_| [9; 32])
            .is_none()
    );
    let receipt =
        DisposalRecord::from_readback(plan, 11, [2; 32], &operation, |_| [8; 32]).unwrap();
    let end = TerminalReadback {
        database_id: IDENTITY,
        final_database_position: 11,
        last_record_digest: [2; 32],
        terminal_digest: [3; 32],
    };
    assert!(
        disposal_receipt(
            &receipt,
            TerminalReadback {
                final_database_position: 12,
                ..end
            }
        )
        .is_none()
    );
    assert_eq!(disposal_receipt(&receipt, end), Some(&receipt));

    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let Arm::Propose {
        next,
        attempt,
        born: None,
    } = arm_disposal(
        &ErasureState::new(IDENTITY, 4, ErasureProfile::Qualified),
        receipt,
        end,
        sample(10_000_000, 500),
        policy,
    )
    .unwrap()
    else {
        panic!()
    };
    let confirmed = confirm_disposal(&next, attempt, 501).unwrap();
    let roots = [
        ClipRoot {
            root: 1,
            reaches_pre_rotation: false,
            fork_cut: None,
        },
        ClipRoot {
            root: 2,
            reaches_pre_rotation: true,
            fork_cut: Some(5),
        },
    ];
    assert_eq!(dispose_plan(&next, 130_000_000, roots.clone()), None);
    assert_eq!(dispose_plan(&confirmed, 129_999_999, roots.clone()), None);
    assert_eq!(
        dispose_plan(&confirmed, 130_000_000, roots),
        Some(vec![ClipOp::EndDisposed(1)])
    );

    use {crate::{AllocationStatus, EdgeSet, Edges, SourcePosition, SourceWatermarks, State, install}, rtdb_budget::kernel::Src};
    use std::{collections::BTreeMap, ops::RangeInclusive};

    struct Intake {
        through: u64,
        heads: BTreeMap<Src, SourcePosition>,
    }

    impl SourceWatermarks for Intake {
        fn intake_at(&self, source: &Src, through: u64) -> Option<SourcePosition> {
            (through == self.through).then(|| self.heads.get(source).copied()).flatten()
        }
    }

    impl Edges for Intake {
        fn catalog(&self, _: RangeInclusive<u64>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
        fn replica(&self, _: RangeInclusive<u64>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet { EdgeSet::Known(Vec::new()) }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> { Some(&self.heads) }
    }

    let heads = [(Src::Source, SourcePosition::from_parts(3, 5))].into();
    let intake = Intake { through: end.final_database_position, heads };

    let writer = HistoryDatabaseId([31; 32]);
    let mut ledger = install(&State::new(IDENTITY), 1).unwrap();
    ledger.head = end.final_database_position;
    for generation in [2, 3, 4] {
        ledger = ledger
            .allocate_key(
                ledger.require_installed(1).unwrap(),
                writer,
                IDENTITY,
                generation,
            )
            .unwrap();
    }
    assert!(disposal_completion(&confirmed, &ledger, 130_000_000, |_| Some(7)).is_none());
    assert!(
        authorize_disposal(ledger.require_installed(1).unwrap(), &next, &intake, 130_000_000)
            .is_none()
    );
    assert!(
        authorize_disposal(
            ledger.require_installed(1).unwrap(),
            &confirmed,
            &intake,
            129_999_999
        )
        .is_none()
    );
    let earlier = Intake { through: intake.through - 1, heads: intake.heads.clone() };
    assert!(authorize_disposal(ledger.require_installed(1).unwrap(), &confirmed, &earlier, 130_000_000).is_none());
    let authority = authorize_disposal(
        ledger.require_installed(1).unwrap(),
        &confirmed,
        &intake,
        130_000_000,
    )
    .unwrap();
    assert!(authority.authorizes(&ledger));
    assert!(!authority.authorizes(&ledger.clone()));
    assert_eq!(authority.terminal(), end);
    assert_eq!(authority.deadline(), 130_000_000);
    for generation in [3, 4] {
        ledger
            .allocations
            .get_mut(&key_name(IDENTITY, generation))
            .unwrap()
            .status = AllocationStatus::Settled;
    }
    assert!(disposal_completion(&confirmed, &ledger, 129_999_999, |_| Some(7)).is_none());
    let completed =
        disposal_completion(&confirmed, &ledger, 130_000_000, |_| Some(7)).unwrap();
    assert_eq!(completed.settlement_versions, [(3, 7), (4, 7)].into());
    assert_eq!(completed.plan.retain, [(2, [db_writer].into())].into());
    assert_eq!(completed.terminal_digest, end.terminal_digest);
    let wrong_inventory = ledger
        .allocate_key(ledger.require_installed(1).unwrap(), writer, IDENTITY, 5)
        .unwrap();
    assert!(
        disposal_completion(&confirmed, &wrong_inventory, 130_000_000, |_| Some(7))
            .is_none()
    );
}

#[test]
fn erase_arm_replaces_a_slow_attempt_and_preserves_a_confirmed_deadline() {
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let (first, slow) = ArmAttempt::propose(ERASE, None, sample(0, 0), policy).unwrap();
    assert_eq!(first.acknowledged_at(), None);
    assert_eq!(slow.confirm(first, 90_000_000_000), Err(ArmRefusal::Late));

    let (second, fast) = ArmAttempt::propose(
        ERASE,
        Some(first),
        sample(90_000_000, 90_000_000_000),
        policy,
    )
    .unwrap();
    assert_eq!(
        slow.confirm(second, 90_000_000_000),
        Err(ArmRefusal::ReplacedAttempt)
    );
    assert_eq!(second.proposed_at(), 210_000_000);
    let confirmed = fast.confirm(second, 90_000_000_001).unwrap();
    assert_eq!(confirmed.acknowledged_at(), Some(210_000_000));
    assert!(matches!(
        ArmAttempt::propose(
            ERASE,
            Some(confirmed),
            sample(100_000_000, 100_000_000_000),
            policy
        ),
        Err(ArmRefusal::AlreadyConfirmed)
    ));
}

#[test]
fn erase_arm_budget_accounts_for_slow_writer_and_slow_reader_clocks() {
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let (deadline, arm) = ArmAttempt::propose(ERASE, None, sample(0, 0), policy).unwrap();
    assert!(arm.confirm(deadline, 87_882_000_000).is_ok());
    assert_eq!(arm.confirm(deadline, 87_882_000_001), Err(ArmRefusal::Late));
    assert_eq!(
        ArmPolicy::for_lease(30_000_000, 250_000, 40_000_000),
        Err(ArmRefusal::DeadlineTooShort)
    );
}

#[test]
fn erase_commit_deadline_certificate_needs_more_than_a_timely_cas() {
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let slack = policy.commit_slack_micros() as i64;
    assert_eq!(slack, 87_969_969);
    let (pending, attempt) =
        ArmAttempt::propose(ERASE, None, sample(slack, 0), policy).unwrap();
    assert_eq!(pending.certify_commit_bound(ERASE, 0, policy), None);
    let timed = attempt.confirm(pending, 1).unwrap();
    assert_eq!(
        timed.certify_commit_bound(ERASE, 0, policy),
        Some(slack + 120_000_000)
    );
    assert_eq!(
        timed.certify_commit_bound(
            CommittedErase {
                digest: [3; 32],
                ..ERASE
            },
            0,
            policy
        ),
        None
    );
    let (pending, attempt) =
        ArmAttempt::propose(ERASE, None, sample(slack + 1, 0), policy).unwrap();
    let acknowledged = attempt.confirm(pending, 1).unwrap();
    assert_eq!(acknowledged.acknowledged_at(), Some(slack + 120_000_001));
    assert_eq!(acknowledged.certify_commit_bound(ERASE, 0, policy), None);
}

#[test]
fn erase_arm_proof_cannot_confirm_a_different_commit_at_the_same_wall_time() {
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    let sample = sample(0, 0);
    let (first, attempt) = ArmAttempt::propose(ERASE, None, sample, policy).unwrap();
    let other = CommittedErase {
        position: 10,
        ..ERASE
    };
    let (second, _) = ArmAttempt::propose(other, None, sample, policy).unwrap();
    assert_eq!(attempt.confirm(second, 1), Err(ArmRefusal::ReplacedAttempt));
    assert_eq!(
        ArmAttempt::propose(other, Some(first), sample, policy),
        Err(ArmRefusal::AnotherErasure)
    );
}

#[test]
fn erase_lagging_and_inherited_reads_refuse_only_the_touched_scope_after_deadline() {
    let erase = Erase {
        at: 9,
        scope: scope(),
        bound: 9,
    };
    let armed = [TimedErase {
        erase: &erase,
        due_micros: 500,
    }];
    let inherited = [inherited_for(&erase, ERASE, 500, 7, |_, _| true).unwrap()];
    let table = TableRef::new("public", "people");
    let touched = |scope: &Scope| {
        scope
            .iids(&table)
            .is_some_and(|iids| iids.contains(&Iid([1; 16])))
    };
    assert_eq!(withheld(&armed, &[], 9, 8, 499, touched), None);
    assert_eq!(withheld(&armed, &[], 9, 8, 500, touched), Some(9));
    assert_eq!(withheld(&armed, &[], 9, 9, 500, touched), None);
    assert_eq!(withheld(&armed, &[], 8, 9, 500, touched), Some(9));
    assert_eq!(withheld(&[], &inherited, 19, 19, 500, touched), Some(9));
    assert_eq!(withheld(&armed, &inherited, 8, 8, 500, |_| false), None);
}

#[test]
fn erase_fork_caps_inherited_material_and_applies_before_ordinary_writes() {
    let erase = Erase {
        at: ERASE.position,
        scope: scope(),
        bound: ERASE.position,
    };
    let inherited = inherited_for(&erase, ERASE, 500, 3, |_, cut| cut > 1).unwrap();
    assert_eq!(inherited.op.bound, 4);
    assert!(inherited_for(&erase, ERASE, 500, 1, |_, _| false).is_none());
    assert_eq!(inherited_bound(u64::MAX, u64::MAX), u64::MAX);

    let pending = [inherited];
    assert_eq!(
        admit_append(&pending, None),
        Err(AppendRefusal::PendingInherited(&pending[0].op))
    );
    assert_eq!(admit_append(&pending, Some(&pending[0].op)), Ok(()));
    assert_eq!(
        admit_append(&[], Some(&pending[0].op)),
        Err(AppendRefusal::UnexpectedInherited)
    );
    assert_eq!(
        fork_domain(1, [1, 2, 3, 4], |db_id| db_id % 2 == 0),
        [1, 2, 4].into()
    );
}

#[test]
fn erase_pull_preserves_pending_order_and_never_resurrects_inherited_commits() {
    let erase = Erase {
        at: ERASE.position,
        scope: scope(),
        bound: ERASE.position,
    };
    let inherited = inherited_for(&erase, ERASE, 500, 7, |_, _| true).unwrap();
    let empty = BTreeSet::new();
    let child = HistoryDatabaseId([5; 32]);
    let state = pull_inherited(
        &ErasureState::new(child, 0, ErasureProfile::Qualified),
        [inherited.clone()],
        &empty,
    )
    .unwrap();
    let later = InheritedErase {
        due_micros: 600,
        ..inherited.clone()
    };
    let state = pull_inherited(&state, [later.clone(), inherited.clone()], &empty).unwrap();
    assert_eq!(state.inherited(), &[later]);
    let mut conflicting = inherited.clone();
    conflicting.op.origin.digest[0] ^= 1;
    let origin = conflicting.op.origin;
    assert_eq!(
        pull_inherited(&state, [conflicting], &empty),
        Err(ChangedInheritedErase(origin))
    );
    let state = pull_inherited(&state, [inherited], &[ERASE].into()).unwrap();
    assert_eq!(admit_append(state.inherited(), None), Ok(()));
}

#[test]
fn erase_differential() {
    let fixtures =
        include_str!("../../../../../verification/rtdb/link/areas/erase_kernel/fixtures.tsv");
    let policy = ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap();
    assert_eq!(fixtures.lines().count(), 4096);
    for (seed, line) in fixtures.lines().enumerate() {
        let columns: Vec<u64> = line
            .split('\t')
            .map(|value| value.parse().unwrap())
            .collect();
        let [
            wall,
            latency,
            retry_wall,
            at,
            cut,
            applied,
            fork_cut,
            touches,
            inherited,
            due,
            rotated,
            is_fork,
            final_position,
            expected_deadline,
            expected_gate,
            expected_bound,
            expected_clip,
            expected_disposal,
            expected_backup,
        ]: [u64; 19] = columns.try_into().unwrap();
        let scope = scope();
        let erase = Erase {
            at,
            scope,
            bound: at,
        };
        let readback = CommittedErase {
            position: at,
            ..ERASE
        };
        let Arm::Propose { next, attempt, .. } = arm(
            &ErasureState::new(IDENTITY, 0, ErasureProfile::Qualified),
            erase.clone(),
            readback,
            sample(wall as i64, 0),
            policy,
        )
        .unwrap() else {
            panic!()
        };
        let mut state = match confirm_arm(&next, attempt, latency) {
            Ok(confirmed) => confirmed,
            Err(ArmRefusal::Late) => {
                let Arm::Propose {
                    next,
                    attempt,
                    born: None,
                } = arm(
                    &next,
                    erase.clone(),
                    readback,
                    sample(retry_wall as i64, latency + 1),
                    policy,
                )
                .unwrap()
                else {
                    panic!()
                };
                confirm_arm(&next, attempt, latency + 2).unwrap()
            }
            Err(error) => panic!("trace {seed}: {error:?}"),
        };
        let rotation = at + 3;
        if rotated == 1 {
            let live: BTreeMap<u64, Summary<'_>> = BTreeMap::new();
            let plan = plan_rotation(&state, &live).unwrap();
            state = record_rotation(
                &state,
                rotation,
                &BTreeMap::new(),
                &plan,
                &BTreeMap::new(),
            )
            .unwrap();
        }

        let deadline = state.armed()[&at].deadline.acknowledged_at().unwrap();
        let now = deadline - i64::from(due == 0);
        let local = [TimedErase {
            erase: &erase,
            due_micros: deadline,
        }];
        let pulled =
            [inherited_for(&erase, readback, deadline, fork_cut, |_, _| true).unwrap()];
        let gate = if inherited == 1 {
            withheld(&[], &pulled, cut, applied, now, |_| touches == 1)
        } else {
            withheld(&local, &[], cut, applied, now, |_| touches == 1)
        };
        let roots = [ClipRoot {
            root: 1,
            reaches_pre_rotation: cut < rotation,
            fork_cut: (is_fork == 1).then_some(fork_cut),
        }];
        let clip = match clip_plan(&state, at, now, roots).as_deref() {
            Some([ClipOp::RetargetFork { .. }]) => 1,
            Some([ClipOp::Clip { .. }]) => 2,
            Some([]) | None => 0,
            other => panic!("trace {seed}: {other:?}"),
        };
        let record = DisposalRecord {
            plan: disposal_inventory(rotation, [0, 1], |k| {
                (k == 0).then_some(IDENTITY).into_iter().collect()
            }),
            database_id: IDENTITY,
            position: rotation + 1,
            digest: [17; 32],
        };
        let terminal = TerminalReadback {
            database_id: ERASE.database_id,
            final_database_position: final_position,
            last_record_digest: [17; 32],
            terminal_digest: [18; 32],
        };
        let matches_disposal = disposal_receipt(&record, terminal).is_some();
        let backup = backup_erased(is_fork == 0, cut, at, due == 1, rotated == 1);
        assert_eq!(
            [
                deadline as u64,
                u64::from(gate.is_some()),
                pulled[0].op.bound,
                clip,
                u64::from(matches_disposal),
                u64::from(backup)
            ],
            [
                expected_deadline,
                expected_gate,
                expected_bound,
                expected_clip,
                expected_disposal,
                expected_backup
            ],
            "trace {seed}",
        );
    }
}

#[test]
fn placed_arm_accepts_only_the_pending_receipts_record() {
    use super::arm::{LedgerEntry, RecordEraseRefusal, admit_erase_recorded, ledger_entry};
    use crate::erase::settlement::Erasure;

    let pending = Some((9, Some(Erasure::Pending)));
    assert_eq!(admit_erase_recorded(IDENTITY, 8, 8, 8, pending), Err(RecordEraseRefusal::WrongPosition));
    assert_eq!(admit_erase_recorded(IDENTITY, 9, 8, 8, Some((9, None))), Err(RecordEraseRefusal::InvalidReceipt));
    assert_eq!(admit_erase_recorded(IDENTITY, 9, 8, 7, pending), Err(RecordEraseRefusal::Unmasked));
    assert_eq!(admit_erase_recorded(IDENTITY, 9, 7, 9, pending), Err(RecordEraseRefusal::Unmasked));
    assert!(admit_erase_recorded(IDENTITY, 9, 8, 8, pending).is_ok());

    assert_eq!(ledger_entry(9, &[8], None), LedgerEntry::Recorded(8));
    assert_eq!(ledger_entry(9, &[7], Some(8)), LedgerEntry::Write(8));
    assert_eq!(ledger_entry(9, &[7], Some(7)), LedgerEntry::MissingNotice);
}

#[test]
fn placed_receipt_keeps_pending_until_its_own_record_is_armed() {
    use super::receipt::settle_pending;
    use {rtdb_value::{timestamp::Timestamp, coord::Cut as Basis}, rtdb_budget::kernel::EraseBy, crate::erase::settlement::Erasure};

    let basis = Basis::new([1; 16], 9);
    assert_eq!(settle_pending(Some(Erasure::Pending), basis, Some(basis), |_| unreachable!()), Some(Erasure::Pending));
    assert_eq!(
        settle_pending(Some(Erasure::Pending), basis, None, |at| {
            if at == 8 { EraseBy::Due(Timestamp(41)) } else { EraseBy::Unknown }
        }),
        Some(Erasure::Armed { unreadable_by: Timestamp(41) }),
    );
}

#[test]
fn an_unrooted_publication_needs_a_pass_for_entries_above_its_mask() {
    use super::inherit::needs_masking;

    assert!(!needs_masking(None, None));
    assert!(needs_masking(Some(9), None));
    assert!(needs_masking(Some(9), Some(8)));
    assert!(!needs_masking(Some(9), Some(9)));
}
