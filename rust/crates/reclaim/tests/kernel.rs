use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use rtdb_budget::kernel::{Edge, ErasureProfile};
use rtdb_store::DeleteOutcome;
use rtdb_reclaim::erase::{arm::{Arm, ArmPolicy, ArmSample}, disposal::{DisposalRecord, TerminalReadback, arm_disposal, authorize_disposal, confirm_disposal, disposal_inventory}, state::{EraseRestoreError, ErasureState}};
use rtdb_reclaim::*;
use {rtdb_budget::kernel::{Cut, HistoryFloor, Intake, KeyName, ObjectName}, rtdb_value::coord::Version};

const DATABASE: DatabaseId = DatabaseId([10; 32]);
const PRODUCER: DatabaseId = DatabaseId([11; 32]);
const SESSION: DatabaseId = DatabaseId([12; 32]);
const EPOCH: Epoch = 7;

#[derive(Default)]
struct History {
    catalog: Vec<(CutLife, Edge)>,
    replica: BTreeMap<Position, Vec<Edge>>,
    source: BTreeMap<SourcePosition, Vec<Edge>>,
    heads: BTreeMap<Src, SourcePosition>,
    watermarks: BTreeMap<Position, SourcePosition>,
    unknown: Option<Scope>,
    unknown_sources: bool,
}

impl SourceWatermarks for History {
    fn intake_at(&self, source: &Src, through: Position) -> Option<SourcePosition> {
        (source == &Src::Source)
            .then(|| {
                self.watermarks
                    .range(..=through)
                    .next_back()
                    .map(|(_, &at)| at)
            })
            .flatten()
    }
}

impl Edges for History {
    fn catalog(&self, cuts: RangeInclusive<Position>) -> EdgeSet {
        if let Some(scope) = &self.unknown {
            return EdgeSet::Unknown(scope.clone());
        }
        EdgeSet::Known(
            self.catalog
                .iter()
                .filter(|(life, _)| life.intersects(&cuts))
                .map(|(_, edge)| edge.clone())
                .collect(),
        )
    }

    fn replica(&self, positions: RangeInclusive<Position>) -> EdgeSet {
        EdgeSet::Known(
            self.replica
                .range(positions)
                .flat_map(|(_, edges)| edges.iter().cloned())
                .collect(),
        )
    }

    fn source(&self, _source: &Src, positions: RangeInclusive<SourcePosition>) -> EdgeSet {
        EdgeSet::Known(
            self.source
                .range(positions)
                .flat_map(|(_, edges)| edges.iter().cloned())
                .collect(),
        )
    }

    fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
        (!self.unknown_sources).then_some(&self.heads)
    }
}

struct Cover(Vec<Edge>);

impl RecoveryEdges for Cover {
    fn cover_edges(&self) -> EdgeSet {
        EdgeSet::Known(self.0.clone())
    }
}

fn object(sequence: u64) -> Name {
    Name::Obj(ObjectName {
        database_id: PRODUCER,
        seq: sequence,
    })
}

fn source_name(source: Src, coordinate: SourcePosition) -> Name {
    Name::Src(Intake {
        src: source,
        coord: coordinate.into(),
    })
}

fn edge(name: &Name) -> Edge {
    Edge {
        name: name.clone(),
        digest: [0; 32],
    }
}

fn boot(history: &History, head: Position) -> State {
    let state = install(&State::new(DATABASE), EPOCH).unwrap();
    advance_head(state.require_installed(EPOCH).unwrap(), history, head).unwrap()
}

fn point(cut: Position) -> Target {
    Target {
        cuts: Some(Cuts::point(cut)),
        ..Target::default()
    }
}

fn allocate_object(state: &State, history: &History, sequence: u64) -> (State, Name) {
    let name = object(sequence);
    (
        create(state, history, PRODUCER, &name, [0; 32], &[]).unwrap(),
        name,
    )
}

fn hold_object(name: &Name) -> Target {
    Target {
        names: BTreeSet::from([name.clone()]),
        ..Target::default()
    }
}

#[test]
fn takeover_rejects_durable_bindings_before_install_and_fences_old_grants() {
    let history = History::default();
    let state = State::new(DATABASE);
    assert!(matches!(
        state.require_installed(EPOCH),
        Err(Refusal::NotInstalled { current: None })
    ));
    let state = install(&state, EPOCH - 1).unwrap();
    assert!(state.require_installed(EPOCH).is_err());
    let state = install(&state, EPOCH).unwrap();
    assert!(state.require_installed(EPOCH - 1).is_err());
    assert_eq!(
        install(&state, EPOCH - 1),
        Err(Refusal::NotInstalled {
            current: Some(EPOCH)
        })
    );
    assert!(
        retain(
            state.require_installed(EPOCH).unwrap(),
            &history,
            Owner::Hold(1),
            RootId(1),
            point(0)
        )
        .is_ok()
    );
}

#[test]
fn shared_child_survives_until_the_last_root_releases() {
    let history = History::default();
    let state = boot(&history, 8);
    let (state, child) = allocate_object(&state, &history, 1);
    let parent = object(2);
    let state = create(
        &state,
        &history,
        PRODUCER,
        &parent,
        [0; 32],
        &[edge(&child)],
    )
    .unwrap();
    let state = retain_session(&state, &history, SESSION, RootId(1), hold_object(&parent)).unwrap();
    let state = retain_session(&state, &history, SESSION, RootId(2), hold_object(&child)).unwrap();
    let state = release_allocation(&state, PRODUCER, &child).unwrap();
    let state = release_allocation(&state, PRODUCER, &parent).unwrap();
    assert_eq!(
        why(&state, &history, &child).unwrap().path,
        vec![
            PathStep::Name(parent.clone()),
            PathStep::Name(child.clone())
        ]
    );
    assert!(plan(&state, &history, &[child.clone(), parent.clone()]).is_empty());
    let state = release(&state, RootId(1), Reason::Released).unwrap();
    assert_eq!(
        plan(&state, &history, &[child.clone(), parent.clone()]),
        vec![parent.clone()]
    );
    let state = release(&state, RootId(2), Reason::Released).unwrap();
    let (state, grants) = grant(
        state.require_installed(EPOCH).unwrap(),
        &history,
        &[child.clone(), child.clone()],
    );
    assert_eq!(grants.len(), 1);
    assert_eq!(state.pending_grants().collect::<Vec<_>>(), grants);
    assert_eq!(
        state
            .allocations()
            .find(|&(name, _)| name == &child)
            .unwrap()
            .1
            .status,
        AllocationStatus::Granted
    );
    assert_eq!(
        retain_session(&state, &history, SESSION, RootId(3), hold_object(&child)),
        Err(Refusal::Retired(child.clone()))
    );
    let fresh = object(3);
    assert_eq!(
        create(&state, &history, PRODUCER, &fresh, [0; 32], &[edge(&child)]),
        Err(Refusal::Retired(child.clone()))
    );
    let state = install(&state, EPOCH + 1).unwrap();
    let settled = settle(&state, &grants[0], DeleteOutcome::Deleted).unwrap();
    assert_eq!(
        settle(&settled, &grants[0], DeleteOutcome::Absent),
        Ok(settled.clone())
    );
    assert!(settled.is_settled(&child));
    assert!(!settled.is_settled(&parent));
    assert_eq!(
        create(&settled, &history, PRODUCER, &child, [0; 32], &[]),
        Err(Refusal::Reused(child))
    );
}

#[test]
fn unknown_scope_blocks_only_its_declared_candidates() {
    let mut history = History::default();
    let state = boot(&history, 1);
    let (state, protected) = allocate_object(&state, &history, 1);
    let (state, other) = allocate_object(&state, &history, 2);
    let state = release_allocation(&state, PRODUCER, &protected).unwrap();
    let state = release_allocation(&state, PRODUCER, &other).unwrap();

    history.unknown = Some(Scope::Names(BTreeSet::from([protected.clone()])));
    assert_eq!(
        plan(&state, &history, &[protected.clone(), other.clone()]),
        vec![other.clone()]
    );
    assert!(
        why(&state, &history, &protected)
            .unwrap()
            .path
            .contains(&PathStep::Unknown)
    );

    history.unknown = Some(Scope::Database);
    assert!(plan(&state, &history, &[protected.clone(), other.clone()]).is_empty());
}

#[test]
fn recovery_covers_the_replica_suffix_and_bounds_source_trim() {
    let mut history = History::default();
    let coord = |ordinal| SourcePosition::from_parts(17, ordinal);
    history.heads.insert(Src::Source, coord(85));
    history.watermarks.extend([
        (1, coord(53)),
        (2, coord(55)),
        (3, coord(60)),
        (4, coord(70)),
    ]);
    let state = boot(&history, 9);
    let (state, manifest) = allocate_object(&state, &history, 1);
    let recovery = Owner::Recovery(1);
    let installed = state.require_installed(EPOCH).unwrap();
    let wrong = Cover(vec![Edge {
        name: manifest.clone(),
        digest: [1; 32],
    }]);
    assert_eq!(
        retain_recovery(installed, &history, 1, RootId(1), 4, &wrong),
        Err(Refusal::InvalidEdge(manifest.clone())),
    );
    let cover = Cover(vec![edge(&manifest)]);
    let state = retain_recovery(installed, &history, 1, RootId(1), 4, &cover).unwrap();
    assert_eq!(
        release(&state, RootId(1), Reason::Released),
        Err(Refusal::LastRecoveryRoot)
    );
    assert_eq!(
        end(&state, recovery, Reason::Released),
        Err(Refusal::LastRecoveryRoot)
    );
    assert_eq!(trim_bound(&state, &history), 4);
    assert!(reach(&state, &history).contains(Name::Version(Version(9))));
    assert!(!reach(&state, &history).contains(Name::Version(Version(10))));
    assert_eq!(trim_bound_src(&state, &history, &Src::Source), None);
    let (state, replica) =
        grant_trim(state.require_installed(EPOCH).unwrap(), &history, 4).unwrap();
    assert_eq!(replica.through(), 4);
    assert_eq!(
        trim_bound_src(&state, &history, &Src::Source),
        Some(coord(70))
    );
    assert!(reach(&state, &history).contains(source_name(Src::Source, coord(71))));
    for (held, bound) in [(SourcePosition::FIRST, None), (coord(70), Some(coord(69)))] {
        let with_hold = retain_session(
            &state,
            &history,
            SESSION,
            RootId(2),
            hold_object(&source_name(Src::Source, held)),
        )
        .unwrap();
        assert_eq!(trim_bound_src(&with_hold, &history, &Src::Source), bound);
    }
    let (state, source) = grant_trim_src(
        state.require_installed(EPOCH).unwrap(),
        &history,
        Src::Source,
        coord(70),
    )
    .unwrap();
    assert_eq!(source.through(), coord(70));
    assert_eq!(
        retain_session(
            &state,
            &history,
            SESSION,
            RootId(2),
            hold_object(&source_name(Src::Source, coord(70)))
        ),
        Err(Refusal::Retired(source_name(Src::Source, coord(70))))
    );
}

#[test]
fn restored_trim_floor_requires_a_recovery_root_with_exact_suffix() {
    let history = History::default();
    let state = boot(&history, 9);
    let (state, manifest) = allocate_object(&state, &history, 1);
    let id = RootId(1);
    let state = retain_recovery(
        state.require_installed(EPOCH).unwrap(),
        &history,
        1,
        id,
        4,
        &Cover(vec![edge(&manifest)]),
    )
    .unwrap();
    let (state, _) = grant_trim(state.require_installed(EPOCH).unwrap(), &history, 4).unwrap();
    assert_eq!(
        State::restore(DATABASE, state.to_image()),
        Ok(state.clone())
    );

    let mut incomplete = state.to_image();
    incomplete.roots.get_mut(&id).unwrap().target.from = None;
    assert_eq!(
        State::restore(DATABASE, incomplete),
        Err(RestoreError::InvalidRoot(id))
    );
    let mut missing = state.to_image();
    missing.roots.clear();
    assert_eq!(
        State::restore(DATABASE, missing),
        Err(RestoreError::MissingRecovery)
    );
}

#[test]
fn recovery_checkpoint_requires_a_representable_suffix() {
    let history = History::default();
    let state = boot(&history, Position::MAX);
    let (state, manifest) = allocate_object(&state, &history, 1);
    let cover = Cover(vec![edge(&manifest)]);
    let id = RootId(1);

    assert_eq!(
        retain_recovery(
            state.require_installed(EPOCH).unwrap(),
            &history,
            1,
            id,
            Position::MAX,
            &cover
        ),
        Err(Refusal::UnknownRecovery)
    );
    let prior = retain_recovery(
        state.require_installed(EPOCH).unwrap(),
        &history,
        1,
        id,
        Position::MAX - 1,
        &cover,
    )
    .unwrap();
    assert_eq!(
        State::restore(DATABASE, prior.to_image()),
        Ok(prior.clone())
    );

    let mut invalid = prior.to_image();
    let root = invalid.roots.get_mut(&id).unwrap();
    root.target.cuts = Some(Cuts::point(Position::MAX));
    root.target.from = None;
    assert_eq!(
        State::restore(DATABASE, invalid),
        Err(RestoreError::InvalidRoot(id))
    );
}

#[test]
fn clipping_follows_rotation_and_requires_clean_fork_retargeting() {
    let history = History::default();
    let state = boot(&history, 9);
    let state = retain_session(&state, &history, SESSION, RootId(1), point(5)).unwrap();
    let fork = Owner::Fork(DatabaseId([19; 32]));
    let state = retain(
        state.require_installed(EPOCH).unwrap(),
        &history,
        fork,
        RootId(2),
        point(5),
    )
    .unwrap();
    assert_eq!(
        clip(state.require_installed(EPOCH).unwrap(), 6, 4),
        Err(Refusal::ForkNeedsRetarget(RootId(2)))
    );
    let state = retain(
        state.require_installed(EPOCH).unwrap(),
        &history,
        fork,
        RootId(3),
        point(6),
    )
    .unwrap();
    let state = release(&state, RootId(2), Reason::Released).unwrap();
    let state = clip(state.require_installed(EPOCH).unwrap(), 6, 4).unwrap();
    assert_eq!(
        classify(&state, RootId(1), 5),
        ReadOutcome::Refusal(Reason::Erased(4))
    );
    assert_eq!(classify(&state, RootId(3), 6), ReadOutcome::Fault);
    assert!(!reach(&state, &history).contains(state.cut_name(5)));
}

#[test]
fn session_miss_follows_replacement_coverage_and_recorded_retirement() {
    let history = History::default();
    let state = boot(&history, 10);
    let original = RootId(1);
    let replacement = RootId(2);
    let state = retain_session(
        &state,
        &history,
        SESSION,
        original,
        Target {
            cuts: Some(Cuts::suffix(4)),
            ..Target::default()
        },
    )
    .unwrap();
    assert_eq!(
        classify_session(&state, SESSION, 11),
        ReadOutcome::Refusal(Reason::Floor)
    );
    let other = retain_session(&state, &history, PRODUCER, RootId(3), point(7)).unwrap();
    let replaced = retain_session(&other, &history, SESSION, replacement, point(6)).unwrap();
    let replaced = release(&replaced, original, Reason::Released).unwrap();
    assert_eq!(
        classify(&replaced, original, 6),
        ReadOutcome::Refusal(Reason::Released)
    );
    assert_eq!(classify_session(&replaced, SESSION, 6), ReadOutcome::Fault);
    assert_eq!(
        classify_session(&replaced, SESSION, 7),
        ReadOutcome::Refusal(Reason::Floor)
    );
    assert_eq!(
        classify_session(&replaced, DATABASE, 6),
        ReadOutcome::Refusal(Reason::Released)
    );

    let released = release(&replaced, replacement, Reason::Released).unwrap();
    assert_eq!(
        classify_session(&released, SESSION, 6),
        ReadOutcome::Refusal(Reason::Released)
    );

    let ended = end(&replaced, Owner::Session(SESSION), Reason::SessionExpired).unwrap();
    assert_eq!(
        classify_session(&ended, SESSION, 6),
        ReadOutcome::Refusal(Reason::SessionExpired)
    );
    let clipped = clip(ended.require_installed(EPOCH).unwrap(), 7, 5).unwrap();
    assert_eq!(
        classify_session(&clipped, SESSION, 6),
        ReadOutcome::Refusal(Reason::Erased(5))
    );
}

#[test]
fn cache_root_blocks_new_io_and_holds_plaintext_through_drain() {
    use std::{cell::Cell, rc::Rc};

    #[derive(Debug)]
    struct Cached(Rc<Cell<bool>>);
    impl Drop for Cached {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    let history = History::default();
    let state = boot(&history, 10);
    let range = Target {
        cuts: Some(Cuts::suffix(0)),
        ..Target::default()
    };
    let state = retain_session(&state, &history, SESSION, RootId(0), range).unwrap();
    let mut roots = RootTable::new(SESSION, 0, &state).unwrap();
    let dropped = Rc::new(Cell::new(false));
    let id = roots
        .admit_cache(2, 0, Cached(Rc::clone(&dropped)))
        .unwrap();
    let active = roots.begin_io(id).unwrap();
    assert_eq!(roots.finish_io(active), Ok(None));
    let first = roots.begin_io(id).unwrap();
    let last = roots.begin_io(id).unwrap();
    assert_eq!(id.session(), SESSION);
    assert_eq!(first.local_id(), id);
    assert_eq!(last.local_id().sequence(), id.sequence());
    assert_eq!(roots.drop_local(id), Dropped::Draining);
    assert!(roots.cache(id).is_none());
    assert!(!dropped.get());
    assert!(matches!(roots.begin_io(id), Err(RootError::Closed)));

    let proposal = roots.propose(10, 5, 1).unwrap();
    assert_eq!(proposal.first(), 10);
    assert_eq!(proposal.exact(), &BTreeSet::from([2]));
    assert_eq!(roots.admit(3, 5), Err(RootError::NeedsExact));
    assert_eq!(
        roots.adopt(&proposal, &state),
        Err(RootError::Unacknowledged)
    );
    let state = proposal
        .targets()
        .enumerate()
        .fold(state, |state, (index, target)| {
            retain_session(&state, &history, SESSION, RootId(index as u128 + 1), target).unwrap()
        });
    let state = release(&state, RootId(0), Reason::Released).unwrap();
    roots.adopt(&proposal, &state).unwrap();
    assert_eq!(roots.finish_io(first), Ok(None));
    assert!(!dropped.get());
    let drained = roots.finish_io(last).unwrap().unwrap();
    assert_eq!(drained, id);
    assert_eq!(roots.drop_local(drained), Dropped::Dropped);
    assert!(id.sequence() < roots.admit(10, 5).unwrap().sequence());
    assert!(dropped.get());
}

#[test]
fn discarding_a_pending_root_requires_the_same_ledgers_published_cover() {
    let history = History::default();
    let state = boot(&history, 10);
    let old = RootId(0);
    let state = retain_session(
        &state,
        &history,
        SESSION,
        old,
        Target {
            cuts: Some(Cuts::suffix(0)),
            ..Target::default()
        },
    )
    .unwrap();
    let mut roots = RootTable::<()>::new(SESSION, 0, &state).unwrap();
    let pending = roots.propose_exact(10, 5, 1, 2).unwrap();
    assert_eq!(roots.admit(3, 5), Err(RootError::NeedsExact));

    let replaced = release(&state, old, Reason::Released).unwrap();
    assert_eq!(
        roots.discard_pending(&pending, &replaced),
        Err(RootError::Unacknowledged)
    );
    let mut other_image = state.to_image();
    other_image.database = PRODUCER;
    let other = State::restore(PRODUCER, other_image).unwrap();
    let mut other_roots = RootTable::<()>::new(SESSION, 0, &other).unwrap();
    let other_pending = other_roots.propose_exact(10, 5, 1, 2).unwrap();
    assert_ne!(
        roots.admit(10, 5).unwrap(),
        other_roots.admit(10, 5).unwrap()
    );
    assert_eq!(
        roots.discard_pending(&other_pending, &state),
        Err(RootError::StaleProposal)
    );
    assert_eq!(
        roots.discard_pending(&pending, &other),
        Err(RootError::Unacknowledged)
    );
    assert_eq!(roots.admit(3, 5), Err(RootError::NeedsExact));
    roots.discard_pending(&pending, &state).unwrap();
    assert!(roots.admit(3, 5).is_ok());
    assert_eq!(
        roots.discard_pending(&pending, &state),
        Err(RootError::StaleProposal)
    );
}

#[test]
fn differential_interval_reach_matches_per_cut_inventory() {
    let history = History::default();
    let state = boot(&history, 31);
    let (state, object) = allocate_object(&state, &history, 1);
    let state = release_allocation(&state, PRODUCER, &object).unwrap();
    for seed in 0..4096 {
        let start = seed % 16;
        let retired = start + 1 + seed / 16 % 16;
        let mut history = History::default();
        history
            .catalog
            .push((CutLife::new(start, Some(retired)).unwrap(), edge(&object)));
        let lo = seed / 37 % 32;
        let hi = lo + seed / 113 % (32 - lo);
        let state = retain_session(
            &state,
            &history,
            SESSION,
            RootId(1),
            Target {
                cuts: Cuts::range(lo, hi),
                ..Target::default()
            },
        )
        .unwrap();
        let expected = (lo..=hi)
            .chain([31])
            .any(|at| (start..retired).contains(&at));
        assert_eq!(
            reach(&state, &history).contains(&object),
            expected,
            "seed {seed}"
        );
    }
}

#[test]
fn restored_ledger_retries_the_exact_grant_after_a_late_put() {
    let history = History::default();
    let state = boot(&history, 1);
    let (state, name) = allocate_object(&state, &history, 1);
    let state = release_allocation(&state, PRODUCER, &name).unwrap();
    let (state, grants) = grant(
        state.require_installed(EPOCH).unwrap(),
        &history,
        std::slice::from_ref(&name),
    );
    let state = State::restore(DATABASE, state.to_image()).unwrap();
    assert_eq!(state.pending_grants().collect::<Vec<_>>(), grants);
    let state = settle(&state, &grants[0], DeleteOutcome::Deleted).unwrap();
    let state = State::restore(DATABASE, state.to_image()).unwrap();
    assert_eq!(state.pending_grants().count(), 0);
    assert_eq!(state.retry_grant(&name).as_ref(), grants.first());
    assert_eq!(
        State::restore(PRODUCER, state.to_image()),
        Err(RestoreError::WrongDatabase)
    );
}

#[test]
fn unavailable_source_inventory_keeps_key_generations_reachable() {
    let mut history = History::default();
    let state = boot(&history, 1);
    let key = Name::Key(KeyName {
        domain: DATABASE,
        generation: 1,
    });
    let state = state
        .allocate_key(
            state.require_installed(EPOCH).unwrap(),
            PRODUCER,
            DATABASE,
            1,
        )
        .unwrap();
    let state = release_allocation(&state, PRODUCER, &key).unwrap();
    assert_eq!(
        plan(&state, &history, std::slice::from_ref(&key)),
        vec![key.clone()]
    );
    history.unknown_sources = true;
    assert!(plan(&state, &history, std::slice::from_ref(&key)).is_empty());
    assert_eq!(
        why(&state, &history, &key).unwrap().origin,
        Origin::UnknownIntake
    );
}

#[test]
fn wrong_catalog_digest_cannot_enable_collection() {
    let mut history = History::default();
    let state = boot(&history, 1);
    let (state, referenced) = allocate_object(&state, &history, 1);
    let (state, otherwise_unused) = allocate_object(&state, &history, 2);
    let state = release_allocation(&state, PRODUCER, &otherwise_unused).unwrap();
    history.catalog.push((
        CutLife::new(1, None).unwrap(),
        Edge {
            name: referenced,
            digest: [1; 32],
        },
    ));
    assert!(plan(&state, &history, std::slice::from_ref(&otherwise_unused)).is_empty());
}

#[test]
fn differential_lean_reclamation_traces() {
    fn encode(state: &State, history: &History, result: Option<Refusal>) -> u64 {
        let image = state.to_image();
        let closure = reach(state, history);
        let phase = |index| match image.allocations.get(&object(index)) {
            None => 0,
            Some(record) => match record.status {
                AllocationStatus::Allocated => 1,
                AllocationStatus::Released => 2,
                AllocationStatus::Granted => 3,
                AllocationStatus::Settled => 4,
            },
        };
        let object_phases = (0..3).map(|id| phase(id) << (3 * id)).sum::<u64>();
        let reachable = (0..3)
            .filter(|&id| closure.contains(object(id)))
            .map(|id| 1u64 << id)
            .sum::<u64>();
        let active = state.roots().map(|(id, _)| 1u64 << id.0).sum::<u64>();
        let verdict = match result {
            None => 0,
            Some(Refusal::Ended(Reason::SessionExpired)) => 1,
            Some(Refusal::Reused(_)) => 2,
            Some(Refusal::Retired(_)) => 3,
            Some(Refusal::ReusedRoot(_)) => 4,
            Some(Refusal::NotInstalled { .. }) => 5,
            Some(Refusal::InvalidGrant) => 6,
            Some(unexpected) => panic!("unexpected refusal {unexpected:?}"),
        };
        let children = image
            .allocations
            .iter()
            .map(|(name, allocation)| {
                let Name::Obj(ObjectName {
                    database_id: PRODUCER,
                    seq: id,
                }) = name
                else {
                    panic!("unexpected fixture name {name:?}")
                };
                match &allocation.edges {
                    EdgeSet::Known(edges) if edges.is_empty() => 0,
                    EdgeSet::Known(edges) => {
                        let [
                            Edge {
                                name:
                                    Name::Obj(ObjectName {
                                        database_id: PRODUCER,
                                        seq: child,
                                    }),
                                digest,
                            },
                        ] = edges.as_slice()
                        else {
                            panic!("unexpected fixture edges {edges:?}")
                        };
                        assert_eq!(*digest, [0; 32]);
                        (child + 1) << (2 * id)
                    }
                    EdgeSet::Unknown(scope) => panic!("unexpected fixture scope {scope:?}"),
                }
            })
            .sum::<u64>();
        let root_targets = image
            .roots
            .iter()
            .map(|(id, root)| {
                assert_eq!(root.owner, Owner::Session(PRODUCER));
                let (
                    1,
                    Some(Name::Obj(ObjectName {
                        database_id: PRODUCER,
                        seq: target,
                    })),
                ) = (root.target.names.len(), root.target.names.first())
                else {
                    panic!("unexpected fixture root {root:?}")
                };
                assert!(root.target.cuts.is_none() && root.target.from.is_none());
                (target + 1 + u64::from(root.released.is_some()) * 4) << (3 * id.0)
            })
            .sum::<u64>();
        object_phases
            + (reachable << 9)
            + (active << 12)
            + (state.epoch().unwrap_or(0) << 15)
            + (u64::from(image.ended.contains_key(&Owner::Session(PRODUCER))) << 17)
            + (verdict << 18)
            + (children << 21)
            + (root_targets << 27)
    }

    #[derive(Debug)]
    enum Action {
        Install(Epoch),
        Create(u64, Option<u64>),
        ReleaseObject(u64),
        Retain(u128, u64),
        ReleaseRoot(u128),
        EndSession,
        Grant(Epoch, u64),
        Settle(u64),
    }

    fn step(state: &State, history: &History, action: &Action) -> Result<State, Refusal> {
        let name = |id| object(id);
        match *action {
            Action::Install(epoch) => install(state, epoch),
            Action::Create(id, child) => {
                let children: Vec<_> = child.map(|id| edge(&name(id))).into_iter().collect();
                create(state, history, PRODUCER, &name(id), [0; 32], &children)
            }
            Action::ReleaseObject(id) => release_allocation(state, PRODUCER, &name(id)),
            Action::Retain(id, target) => retain_session(
                state,
                history,
                PRODUCER,
                RootId(id),
                hold_object(&name(target)),
            ),
            Action::ReleaseRoot(id) => release(state, RootId(id), Reason::Released),
            Action::EndSession => end(state, Owner::Session(PRODUCER), Reason::SessionExpired),
            Action::Grant(epoch, mask) => {
                let candidates = (0..3)
                    .filter(|id| mask & (1 << id) != 0)
                    .map(name)
                    .collect::<Vec<_>>();
                let installed = state.require_installed(epoch)?;
                Ok(grant(installed, history, &candidates).0)
            }
            Action::Settle(id) => match state.retry_grant(name(id)) {
                Some(grant) => settle(state, &grant, DeleteOutcome::Deleted),
                None => Err(Refusal::InvalidGrant),
            },
        }
    }

    let fixture = include_str!("fixtures/reclaim.tsv");
    let history = History::default();
    assert_eq!(fixture.lines().count(), 4096);
    for (seed, line) in fixture.lines().enumerate() {
        let seed = seed as u64;
        let mut expected = line.split('\t').map(|value| value.parse::<u64>().unwrap());
        assert_eq!(expected.next(), Some(seed));
        let actions = [
            Action::Install(1),
            Action::Create(0, None),
            Action::Create(1, (seed & 1 != 0).then_some(0)),
            Action::Create(2, Some(if seed & 2 != 0 { 1 } else { 0 })),
            Action::Retain(0, seed / 4 % 3),
            Action::ReleaseObject(0),
            Action::ReleaseObject(1),
            Action::ReleaseObject(2),
            Action::Grant(1, seed / 16 % 8),
            Action::Retain(1, seed / 128 % 3),
            Action::ReleaseRoot(u128::from(seed / 512 % 2)),
            Action::Grant(if seed & 1024 != 0 { 0 } else { 1 }, 7),
            Action::Settle(seed % 3),
            Action::Install(2),
            Action::Grant(1, 7),
            Action::EndSession,
            Action::Retain(2, 0),
            Action::Grant(2, 7),
            Action::Settle(0),
            Action::Settle(1),
            Action::Settle(2),
            Action::Create(0, None),
            Action::Install(1),
        ];
        let mut state = State::new(DATABASE);
        for action in actions {
            let result = step(&state, &history, &action);
            let refusal = match result {
                Ok(next) => {
                    state = next;
                    None
                }
                Err(refusal) => Some(refusal),
            };
            assert_eq!(
                Some(encode(&state, &history, refusal)),
                expected.next(),
                "seed {seed}: {action:?}"
            );
        }
        assert_eq!(expected.next(), None);
    }
}

#[test]
fn shared_names_preserve_full_database_ids_and_external_source_ids() {
    let source = Src::External("region/warehouse/orders".into());
    let other_source = Src::External("region/warehouse/orders-copy".into());
    let coordinate = SourcePosition::from_parts(-1, u64::MAX);
    let next_time = SourcePosition::from_parts(0, 0);
    assert_eq!(
        SourcePosition::from(rtdb_budget::kernel::Coord::from(coordinate)),
        coordinate
    );
    assert!(coordinate < next_time);

    let mut history = History::default();
    history.heads.insert(source.clone(), coordinate);
    let state = boot(&history, 1);
    let mut foreign_id = DATABASE.0;
    foreign_id[31] ^= 1;
    let foreign_database = DatabaseId(foreign_id);
    let foreign = Name::Cut(Cut {
        database_id: foreign_database,
        through: Version(1),
    });
    let local_object = Name::Obj(ObjectName {
        database_id: DATABASE,
        seq: 7,
    });
    let foreign_object = Name::Obj(ObjectName {
        database_id: foreign_database,
        seq: 7,
    });
    let state = create(&state, &history, DATABASE, &local_object, [0; 32], &[]).unwrap();
    let state = create(
        &state,
        &history,
        foreign_database,
        &foreign_object,
        [0; 32],
        &[],
    )
    .unwrap();
    assert_eq!(state.to_image().allocations.len(), 2);
    let closure = reach(&state, &history);
    assert!(closure.contains(state.cut_name(1)));
    assert!(!closure.contains(&foreign));
    assert!(closure.contains(source_name(source, coordinate)));
    assert!(!closure.contains(source_name(other_source, coordinate)));
    assert_eq!(
        retain_session(&state, &history, SESSION, RootId(1), hold_object(&foreign)),
        Err(Refusal::InvalidTarget)
    );
}

#[test]
fn feed_hold_ends_at_its_recorded_history_time() {
    use rtdb_value::timestamp::Timestamp;

    struct Applied(Option<Timestamp>);

    impl FeedHoldHistory for Applied {
        fn time_through(&self, database: DatabaseId, head: Position) -> Option<Timestamp> {
            assert_eq!(database, DATABASE);
            assert_eq!(head, 5);
            self.0
        }

        fn feed_hold_until(
            &self,
            database: DatabaseId,
            id: u128,
            head: Position,
        ) -> Option<Timestamp> {
            assert_eq!(database, DATABASE);
            assert_eq!(head, 5);
            (id == 1).then_some(Timestamp(20))
        }
    }

    let history = History::default();
    let state = boot(&history, 5);
    let (state, feed_object) = allocate_object(&state, &history, 1);
    let (state, legal_object) = allocate_object(&state, &history, 2);
    let mut feed = hold_object(&feed_object);
    feed.cuts = Some(Cuts::point(2));
    let state = retain(
        state.require_installed(EPOCH).unwrap(),
        &history,
        Owner::Hold(1),
        RootId(1),
        feed,
    )
    .unwrap();
    let mut legal = hold_object(&legal_object);
    legal.cuts = Some(Cuts::point(2));
    let state = retain(
        state.require_installed(EPOCH).unwrap(),
        &history,
        Owner::Hold(2),
        RootId(2),
        legal,
    )
    .unwrap();
    let state = release_allocation(&state, PRODUCER, &feed_object).unwrap();
    let state = release_allocation(&state, PRODUCER, &legal_object).unwrap();

    let candidates = [feed_object.clone(), legal_object];
    assert!(
        plan(
            &expire_feed_holds(&state, &Applied(None)),
            &history,
            &candidates
        )
        .is_empty()
    );
    assert!(
        plan(
            &expire_feed_holds(&state, &Applied(Some(Timestamp(19)))),
            &history,
            &candidates
        )
        .is_empty()
    );

    let expired = expire_feed_holds(&state, &Applied(Some(Timestamp(20))));
    assert_eq!(plan(&expired, &history, &candidates), vec![feed_object]);
    assert_eq!(
        classify(&expired, RootId(1), 2),
        ReadOutcome::Refusal(Reason::HoldExpired)
    );
    assert_eq!(classify(&expired, RootId(2), 2), ReadOutcome::Fault);
    assert_eq!(classify(&state, RootId(1), 2), ReadOutcome::Fault);
}

#[test]
fn history_floor_checks_only_selected_tables_and_includes_system_time_caps() {
    use rtdb_value::{id::TableRef, timestamp::Timestamp};

    let events = TableRef::new("public", "events");
    let jobs = TableRef::new("public", "jobs");
    let isolated = TableRef::new("other", "events");
    let floors = BTreeMap::from([
        (
            events.clone(),
            HistoryFloor {
                position: 7,
                system_time: Timestamp(70),
            },
        ),
        (
            jobs.clone(),
            HistoryFloor {
                position: 14,
                system_time: Timestamp(140),
            },
        ),
    ]);
    assert_eq!(check_history_floor(None, [], 1, None), Ok(()));
    assert_eq!(
        check_history_floor(None, [&events], 7, None),
        Err(Refusal::UnknownHistoryFloor)
    );
    assert_eq!(
        check_history_floor(Some(&floors), [&isolated], 1, Some(Timestamp(0))),
        Ok(())
    );
    assert_eq!(
        check_history_floor(Some(&floors), [&events], 7, Some(Timestamp(70))),
        Ok(())
    );
    assert_eq!(
        check_history_floor(Some(&floors), [&events], 6, Some(Timestamp(99))),
        Err(Refusal::BelowFloor { floor: 7 })
    );
    assert_eq!(
        check_history_floor(Some(&floors), [&events], 7, Some(Timestamp(69))),
        Err(Refusal::BelowFloor { floor: 7 })
    );
    assert_eq!(
        check_history_floor(Some(&floors), [&events, &jobs], 6, None),
        Err(Refusal::BelowFloor { floor: 14 })
    );
}

const DISPOSAL_DUE_MICROS: i64 = 130_000_000;

fn confirmed_disposal(terminal: TerminalReadback) -> ErasureState {
    let through = terminal.final_database_position.checked_sub(1).unwrap();
    let plan_input = disposal_inventory(through, [4], |_| BTreeSet::new());
    let operation = plan_input.disposal_op::<()>(terminal.database_id, |_| [8; 32]);
    let receipt = DisposalRecord::from_readback(
        plan_input,
        terminal.final_database_position,
        terminal.last_record_digest,
        &operation,
        |_| [8; 32],
    )
    .unwrap();
    let active = ErasureState::new(terminal.database_id, 4, ErasureProfile::Qualified);
    let Arm::Propose { next, attempt, .. } = arm_disposal(
        &active,
        receipt,
        terminal,
        ArmSample {
            wall_micros: 10_000_000,
            monotonic_ns: 500,
        },
        ArmPolicy::for_lease(30_000_000, 1_000, 1_000_000).unwrap(),
    )
    .unwrap() else {
        panic!()
    };
    confirm_disposal(&next, attempt, 501).unwrap()
}

#[test]
fn disposed_ledger_protects_only_live_fork_closure_after_reopen() {
    let mut history = History::default();
    let state = boot(&history, 2);
    let (state, fork) = allocate_object(&state, &history, 1);
    let (state, head) = allocate_object(&state, &history, 2);
    let (state, in_flight) = allocate_object(&state, &history, 3);
    let key = Name::Key(KeyName {
        domain: DATABASE,
        generation: 4,
    });
    let state = state
        .allocate_key(
            state.require_installed(EPOCH).unwrap(),
            PRODUCER,
            DATABASE,
            4,
        )
        .unwrap();
    history
        .catalog
        .push((CutLife::new(1, None).unwrap(), edge(&head)));
    let state = retain_recovery(
        state.require_installed(EPOCH).unwrap(),
        &history,
        1,
        RootId(1),
        1,
        &Cover(vec![edge(&head)]),
    )
    .unwrap();
    let (state, _) = grant_trim(state.require_installed(EPOCH).unwrap(), &history, 1).unwrap();
    let child = DatabaseId([21; 32]);
    let state = retain(
        state.require_installed(EPOCH).unwrap(),
        &history,
        Owner::Fork(child),
        RootId(2),
        hold_object(&fork),
    )
    .unwrap();
    let state = retain(
        state.require_installed(EPOCH).unwrap(),
        &history,
        Owner::Hold(1),
        RootId(3),
        hold_object(&in_flight),
    )
    .unwrap();
    let state = release_allocation(&state, PRODUCER, &fork).unwrap();
    let state = release_allocation(&state, PRODUCER, &head).unwrap();
    let candidates = [fork.clone(), head.clone(), in_flight.clone(), key.clone()];
    assert!(plan(&state, &history, &candidates).is_empty());

    let terminal = TerminalReadback {
        database_id: DATABASE,
        final_database_position: 2,
        last_record_digest: [5; 32],
        terminal_digest: [6; 32],
    };
    let confirmed = confirmed_disposal(terminal);
    let installed = state.require_installed(EPOCH).unwrap();
    assert!(authorize_disposal(installed, &confirmed, DISPOSAL_DUE_MICROS - 1).is_none());
    let authorization = || authorize_disposal(installed, &confirmed, DISPOSAL_DUE_MICROS).unwrap();
    assert_eq!(
        dispose(&state.clone(), authorization()),
        Err(Refusal::InvalidDisposal)
    );
    let disposed = dispose(&state, authorization()).unwrap();
    let restored = TerminalState::restore(DATABASE, disposed.to_image()).unwrap();
    assert_eq!(restored, disposed);
    assert_eq!(restored.epoch(), EPOCH);
    assert_eq!(
        restored
            .to_image()
            .encode_with(|ledger, _| ledger.trim_floor),
        1
    );
    assert_eq!(restored.disposal().terminal, terminal);
    assert_eq!(restored.disposal().deadline, DISPOSAL_DUE_MICROS);
    assert_eq!(
        restored.roots().map(|(id, _)| id).collect::<Vec<_>>(),
        [RootId(2)]
    );
    assert_eq!(restored.allocations().count(), candidates.len());
    assert_eq!(
        restored.classify(RootId(3), 1),
        ReadOutcome::Refusal(Reason::Disposed)
    );
    assert_eq!(
        restored.classify_session(SESSION, 1),
        ReadOutcome::Refusal(Reason::Disposed)
    );

    assert_eq!(State::restore(DATABASE, state.to_image()), Ok(state));

    history.unknown_sources = true;
    let expected = BTreeSet::from([head.clone(), in_flight, key.clone()]);
    assert_eq!(
        restored
            .plan(&history, &candidates)
            .into_iter()
            .collect::<BTreeSet<_>>(),
        expected
    );
    assert_eq!(
        restored.why(&history, &fork).unwrap().origin,
        Origin::Root(RootId(2))
    );
    assert!(restored.why(&history, &head).is_none());
    let (granted, grants) = restored.grant(EPOCH, &history, &candidates).unwrap();
    assert_eq!(
        grants
            .iter()
            .map(|grant| grant.name().clone())
            .collect::<BTreeSet<_>>(),
        expected
    );
    let successor = TerminalState::restore(DATABASE, granted.to_image())
        .unwrap()
        .install(EPOCH + 1)
        .unwrap();
    assert_eq!(successor.epoch(), EPOCH + 1);
    let pending = successor.retry_grant(&key).unwrap();
    let settled = successor.settle(&pending, DeleteOutcome::Deleted).unwrap();
    assert!(settled.is_settled(&key));
    let no_forks = settled.end_fork(child).unwrap();
    assert!(no_forks.plan(&history, &candidates).contains(&fork));

    let image = disposed.to_image().encode_with(|ledger, mut disposal| {
        disposal.terminal.database_id = PRODUCER;
        TerminalStateImage::from_authenticated_parts(ledger, disposal)
    });
    assert_eq!(
        TerminalState::restore(DATABASE, image),
        Err(RestoreError::InvalidDisposal)
    );
    let image = disposed.to_image().encode_with(|mut ledger, disposal| {
        ledger.roots.get_mut(&RootId(3)).unwrap().released = None;
        TerminalStateImage::from_authenticated_parts(ledger, disposal)
    });
    assert_eq!(
        TerminalState::restore(DATABASE, image),
        Err(RestoreError::InvalidDisposal)
    );
}

#[test]
fn disposed_ledger_reopens_with_no_trim_floor_or_recovery_roots() {
    let state = boot(&History::default(), 1);
    let state = state
        .allocate_key(
            state.require_installed(EPOCH).unwrap(),
            PRODUCER,
            DATABASE,
            4,
        )
        .unwrap();
    let readback = TerminalReadback {
        database_id: DATABASE,
        final_database_position: 1,
        last_record_digest: [4; 32],
        terminal_digest: [5; 32],
    };
    let confirmed = confirmed_disposal(readback);
    let authorization = authorize_disposal(
        state.require_installed(EPOCH).unwrap(),
        &confirmed,
        DISPOSAL_DUE_MICROS,
    )
    .unwrap();
    let disposed = dispose(&state, authorization).unwrap();
    let terminal = TerminalState::restore(DATABASE, disposed.to_image()).unwrap();

    assert_eq!(terminal.disposal().terminal, readback);
    assert_eq!(terminal.disposal().deadline, DISPOSAL_DUE_MICROS);
    let image = confirmed.erasure_image();
    assert_eq!(terminal.restore_erasure(image.clone()), Ok(confirmed));

    let mut missing = image.clone();
    missing.disposal = None;
    assert_eq!(
        terminal.restore_erasure(missing),
        Err(EraseRestoreError::InvalidDisposal)
    );

    let mut unacknowledged = image.clone();
    unacknowledged
        .disposal
        .as_mut()
        .unwrap()
        .deadline
        .acknowledged = false;
    assert_eq!(
        terminal.restore_erasure(unacknowledged),
        Err(EraseRestoreError::InvalidDisposal)
    );

    let mut another_readback = image.clone();
    let arm = another_readback.disposal.as_mut().unwrap();
    arm.terminal.last_record_digest = [6; 32];
    arm.plan_record_digest = [6; 32];
    assert_eq!(
        terminal.restore_erasure(another_readback),
        Err(EraseRestoreError::InvalidDisposal)
    );

    let mut later = image;
    later.disposal.as_mut().unwrap().deadline.due_micros += 1;
    assert_eq!(
        terminal.restore_erasure(later),
        Err(EraseRestoreError::InvalidDisposal)
    );
    assert_eq!(
        terminal.classify_session(SESSION, 0),
        ReadOutcome::Refusal(Reason::Disposed)
    );
}
