use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;

use rtdb_reclaim::*;

const DATABASE: Incarnation = Incarnation(10);
const PRODUCER: Incarnation = Incarnation(11);
const SESSION: Incarnation = Incarnation(12);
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
    fn intake_at(&self, source: Src, through: Position) -> Option<SourcePosition> {
        (source == Src::Source)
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
                .map(|(_, edge)| *edge)
                .collect(),
        )
    }

    fn replica(&self, positions: RangeInclusive<Position>) -> EdgeSet {
        EdgeSet::Known(
            self.replica
                .range(positions)
                .flat_map(|(_, edges)| edges.iter().copied())
                .collect(),
        )
    }

    fn source(&self, _source: Src, positions: RangeInclusive<SourcePosition>) -> EdgeSet {
        EdgeSet::Known(
            self.source
                .range(positions)
                .flat_map(|(_, edges)| edges.iter().copied())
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

fn edge(name: Name) -> Edge {
    Edge {
        name,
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
    let name = Name::Obj(PRODUCER, sequence);
    (
        create(state, history, PRODUCER, name, [0; 32], &[]).unwrap(),
        name,
    )
}

fn hold_object(name: Name) -> Target {
    Target {
        names: BTreeSet::from([name]),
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
    let parent = Name::Obj(PRODUCER, 2);
    let state = create(&state, &history, PRODUCER, parent, [0; 32], &[edge(child)]).unwrap();
    let state = retain_session(&state, &history, SESSION, RootId(1), hold_object(parent)).unwrap();
    let state = retain_session(&state, &history, SESSION, RootId(2), hold_object(child)).unwrap();
    let state = release_allocation(&state, PRODUCER, child).unwrap();
    let state = release_allocation(&state, PRODUCER, parent).unwrap();
    assert_eq!(
        why(&state, &history, child).unwrap().path,
        vec![PathStep::Name(parent), PathStep::Name(child)]
    );
    assert!(plan(&state, &history, &[child, parent]).is_empty());
    let state = release(&state, RootId(1), Reason::Released).unwrap();
    assert_eq!(plan(&state, &history, &[child, parent]), vec![parent]);
    let state = release(&state, RootId(2), Reason::Released).unwrap();
    let (state, grants) = grant(
        state.require_installed(EPOCH).unwrap(),
        &history,
        &[child, child],
    );
    assert_eq!(grants.len(), 1);
    assert_eq!(state.pending_grants().collect::<Vec<_>>(), grants);
    assert_eq!(
        retain_session(&state, &history, SESSION, RootId(3), hold_object(child)),
        Err(Refusal::Retired(child))
    );
    let fresh = Name::Obj(PRODUCER, 3);
    assert_eq!(
        create(&state, &history, PRODUCER, fresh, [0; 32], &[edge(child)]),
        Err(Refusal::Retired(child))
    );
    let state = install(&state, EPOCH + 1).unwrap();
    let settled = settle(&state, &grants[0], Settled::Deleted).unwrap();
    assert_eq!(
        settle(&settled, &grants[0], Settled::ConclusivelyAbsent),
        Ok(settled.clone())
    );
    assert!(settled.is_settled(child));
    assert!(!settled.is_settled(parent));
    assert_eq!(
        create(&settled, &history, PRODUCER, child, [0; 32], &[]),
        Err(Refusal::Reused(child))
    );
}

#[test]
fn unknown_scope_blocks_only_its_declared_candidates() {
    let mut history = History::default();
    let state = boot(&history, 1);
    let (state, protected) = allocate_object(&state, &history, 1);
    let (state, other) = allocate_object(&state, &history, 2);
    let state = release_allocation(&state, PRODUCER, protected).unwrap();
    let state = release_allocation(&state, PRODUCER, other).unwrap();

    history.unknown = Some(Scope::Names(BTreeSet::from([protected])));
    assert_eq!(plan(&state, &history, &[protected, other]), vec![other]);
    assert!(
        why(&state, &history, protected)
            .unwrap()
            .path
            .contains(&PathStep::Unknown)
    );

    history.unknown = Some(Scope::Database);
    assert!(plan(&state, &history, &[protected, other]).is_empty());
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
        name: manifest,
        digest: [1; 32],
    }]);
    assert_eq!(
        retain_recovery(installed, &history, 1, RootId(1), 4, &wrong),
        Err(Refusal::InvalidEdge(manifest)),
    );
    let cover = Cover(vec![edge(manifest)]);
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
    assert!(reach(&state, &history).contains(Name::Pos(9)));
    assert!(!reach(&state, &history).contains(Name::Pos(10)));
    assert_eq!(trim_bound_src(&state, &history, Src::Source), None);
    let (state, replica) =
        grant_trim(state.require_installed(EPOCH).unwrap(), &history, 4).unwrap();
    assert_eq!(replica.through(), 4);
    assert_eq!(
        trim_bound_src(&state, &history, Src::Source),
        Some(coord(70))
    );
    assert!(reach(&state, &history).contains(Name::Src(Src::Source, coord(71))));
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
            hold_object(Name::Src(Src::Source, coord(70)))
        ),
        Err(Refusal::Retired(Name::Src(Src::Source, coord(70))))
    );
}

#[test]
fn clipping_follows_rotation_and_requires_clean_fork_retargeting() {
    let history = History::default();
    let state = boot(&history, 9);
    let state = retain_session(&state, &history, SESSION, RootId(1), point(5)).unwrap();
    let fork = Owner::Fork(Incarnation(19));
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
    assert!(!reach(&state, &history).contains(Name::Cut(5)));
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
    assert!(dropped.get());
}

#[test]
fn differential_interval_reach_matches_per_cut_inventory() {
    let history = History::default();
    let state = boot(&history, 31);
    let (state, object) = allocate_object(&state, &history, 1);
    let state = release_allocation(&state, PRODUCER, object).unwrap();
    for seed in 0..4096 {
        let start = seed % 16;
        let retired = start + 1 + seed / 16 % 16;
        let mut history = History::default();
        history
            .catalog
            .push((CutLife::new(start, Some(retired)).unwrap(), edge(object)));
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
            reach(&state, &history).contains(object),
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
    let state = release_allocation(&state, PRODUCER, name).unwrap();
    let (state, grants) = grant(state.require_installed(EPOCH).unwrap(), &history, &[name]);
    let state = State::restore(DATABASE, state.to_image()).unwrap();
    assert_eq!(state.pending_grants().collect::<Vec<_>>(), grants);
    let state = settle(&state, &grants[0], Settled::Deleted).unwrap();
    let state = State::restore(DATABASE, state.to_image()).unwrap();
    assert_eq!(state.pending_grants().count(), 0);
    assert_eq!(state.retry_grant(name).as_ref(), grants.first());
    assert_eq!(
        State::restore(PRODUCER, state.to_image()),
        Err(RestoreError::WrongDatabase)
    );
}

#[test]
fn unavailable_source_inventory_keeps_key_generations_reachable() {
    let mut history = History::default();
    let state = boot(&history, 1);
    let key = Name::Key(DATABASE, 1);
    let state = state
        .allocate_key(
            state.require_installed(EPOCH).unwrap(),
            PRODUCER,
            DATABASE,
            1,
        )
        .unwrap();
    let state = release_allocation(&state, PRODUCER, key).unwrap();
    assert_eq!(plan(&state, &history, &[key]), vec![key]);
    history.unknown_sources = true;
    assert!(plan(&state, &history, &[key]).is_empty());
    assert_eq!(
        why(&state, &history, key).unwrap().origin,
        Origin::UnknownIntake
    );
}

#[test]
fn wrong_catalog_digest_cannot_enable_collection() {
    let mut history = History::default();
    let state = boot(&history, 1);
    let (state, referenced) = allocate_object(&state, &history, 1);
    let (state, otherwise_unused) = allocate_object(&state, &history, 2);
    let state = release_allocation(&state, PRODUCER, otherwise_unused).unwrap();
    history.catalog.push((
        CutLife::new(1, None).unwrap(),
        Edge {
            name: referenced,
            digest: [1; 32],
        },
    ));
    assert!(plan(&state, &history, &[otherwise_unused]).is_empty());
}
