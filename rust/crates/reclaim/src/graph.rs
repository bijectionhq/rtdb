use std::{
    borrow::Borrow,
    collections::{BTreeMap, BTreeSet, VecDeque},
};

use {rtdb_budget::kernel::Intake, rtdb_value::coord::Version};

use crate::state::State;
use {crate::{Cuts, EdgeSet, Edges, Owner, Position, RootId, Scope, SourcePosition, Target}, rtdb_budget::kernel::{DatabaseId, Name, Src}};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Intervals(BTreeMap<u128, u128>);

impl Intervals {
    fn contains(&self, at: u128) -> bool {
        self.0
            .range(..=at)
            .next_back()
            .is_some_and(|(_, &last)| at <= last)
    }

    fn extend(&mut self, first: u128, last: u128) -> Vec<(u128, u128)> {
        let start = self
            .0
            .range(..=first)
            .next_back()
            .map_or(first, |(&lo, &hi)| if hi >= first { lo } else { first });
        let overlap: Vec<_> = self
            .0
            .range(start..=last)
            .map(|(&lo, &hi)| (lo, hi))
            .collect();
        let mut uncovered = Vec::new();
        let mut cursor = Some(first);
        let mut end = last;
        for (lo, hi) in overlap {
            if let Some(at) = cursor {
                let (gap_last, next) = crate::decision::uncovered_beside(at, last, lo, hi);
                if let Some(gap_last) = gap_last {
                    uncovered.push((at, gap_last));
                }
                cursor = next;
            }
            end = end.max(hi);
            self.0.remove(&lo);
        }
        if let Some(at) = cursor {
            uncovered.push((at, last));
        }
        self.0.insert(start, end);
        uncovered
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reach {
    database_id: DatabaseId,
    names: BTreeSet<Name>,
    cuts: Intervals,
    replica_from: Option<Position>,
    head: Position,
    cut_floor: Position,
    source: BTreeMap<Src, Intervals>,
    database: bool,
    unknown: bool,
}

impl Reach {
    pub fn contains(&self, name: impl Borrow<Name>) -> bool {
        match name.borrow() {
            Name::Version(Version(at)) => {
                (1..=self.head).contains(at)
                    && (self.database || self.replica_from.is_some_and(|first| first <= *at))
            }
            Name::Cut(cut) => {
                cut.database_id == self.database_id
                    && (self.cut_floor..=self.head).contains(&cut.through.0)
                    && (self.database || self.cuts.contains(u128::from(cut.through.0)))
            }
            Name::Src(intake) => {
                self.database
                    || self.source.get(&intake.src).is_some_and(|intervals| {
                        intervals.contains(SourcePosition::from(intake.coord).0)
                    })
            }
            name @ (Name::Obj(..) | Name::Key(..)) => self.database || self.names.contains(name),
        }
    }

    pub fn known(&self) -> bool {
        !self.unknown
    }

    pub(crate) fn replica_from(&self) -> Option<Position> {
        if self.database && self.head > 0 {
            Some(1)
        } else {
            self.replica_from
        }
    }

    pub(crate) fn first_trimmed(&self, state: &State) -> Option<Name> {
        if let Some(position) = self.replica_from().filter(|&first| first <= state.floor) {
            return Some(Name::Version(Version(position)));
        }
        state.source_floors.iter().find_map(|(source, &floor)| {
            self.first_source(source)
                .filter(|&first| first <= floor)
                .map(|first| {
                    Name::Src(Intake {
                        src: source.clone(),
                        coord: first.into(),
                    })
                })
        })
    }

    pub(crate) fn contains_target(&self, target: &Target, head: Position) -> bool {
        target.names.iter().all(|name| self.contains(name))
            && target
                .from
                .is_none_or(|first| first > head || self.contains(Name::Version(Version(first))))
            && target.cuts.is_none_or(|cuts| {
                let last = u128::from(cuts.last().unwrap_or(head));
                let mut at = u128::from(cuts.first());
                if self.database {
                    return true;
                }
                for (&lo, &hi) in self.cuts.0.range(..=last) {
                    if hi >= at {
                        if lo > at {
                            return false;
                        }
                        if hi >= last {
                            return true;
                        }
                        at = hi + 1;
                    }
                }
                at > last
            })
    }

    pub(crate) fn first_source(&self, source: &Src) -> Option<SourcePosition> {
        if self.database {
            return Some(SourcePosition::FIRST);
        }
        self.source
            .get(source)?
            .0
            .first_key_value()
            .map(|(&at, _)| SourcePosition(at))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Origin {
    Head,
    Root(RootId),
    Allocation(Name),
    Source(Src),
    UnknownIntake,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Explanation {
    pub origin: Origin,
    pub path: Vec<PathStep>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PathStep {
    Name(Name),
    Cuts {
        first: Position,
        last: Position,
    },
    Replica {
        first: Position,
        last: Position,
    },
    Source {
        source: Src,
        first: SourcePosition,
        last: SourcePosition,
    },
    Unknown,
}

enum Work {
    Name(Name),
    Cuts(Position, Position),
    Replica(Position),
    Source(Src, SourcePosition, SourcePosition),
}

struct Closure<'a> {
    state: &'a State,
    edges: &'a dyn Edges,
    queue: VecDeque<(Work, Option<usize>)>,
    paths: Option<Vec<(PathStep, Option<usize>)>>,
    database_path: Option<usize>,
    reached: Reach,
}

impl<'a> Closure<'a> {
    fn new(state: &'a State, edges: &'a dyn Edges, trace: bool) -> Self {
        Self {
            state,
            edges,
            queue: VecDeque::new(),
            paths: trace.then(Vec::new),
            database_path: None,
            reached: Reach {
                database_id: state.database,
                names: BTreeSet::new(),
                cuts: Intervals::default(),
                replica_from: None,
                head: state.head,
                cut_floor: state.cut_floor(),
                source: BTreeMap::new(),
                database: false,
                unknown: false,
            },
        }
    }

    fn push(&mut self, work: Work, parent: Option<usize>) {
        self.queue.push_back((work, parent));
    }

    fn target(&mut self, target: &Target) {
        if let Some(cuts) = target.cuts {
            self.cut_range(cuts, None);
        }
        if let Some(from) = target.from {
            self.push(Work::Replica(from), None);
        }
        for name in &target.names {
            self.push(Work::Name(name.clone()), None);
        }
    }

    fn cut_range(&mut self, cuts: Cuts, parent: Option<usize>) {
        let first = cuts.first().max(self.state.cut_floor());
        let last = cuts.last().unwrap_or(self.state.head).min(self.state.head);
        if first <= last {
            self.push(Work::Cuts(first, last), parent);
        }
    }

    fn source_tail(&mut self, source: &Src, head: SourcePosition) {
        let first = match self.edges.intake_at(source, self.state.floor) {
            Some(watermark) => watermark.next(),
            None => Some(SourcePosition::FIRST),
        };
        if let Some(first) = first.filter(|first| *first <= head) {
            self.push(Work::Source(source.clone(), first, head), None);
        }
    }

    fn batch(&mut self, edges: EdgeSet, parent: Option<usize>) {
        match edges {
            EdgeSet::Known(edges) => {
                for edge in edges {
                    let valid_position = match &edge.name {
                        Name::Cut(_) => false,
                        Name::Version(Version(at)) => (1..=self.state.head).contains(at),
                        Name::Src(intake) => self
                            .edges
                            .source_heads()
                            .and_then(|heads| heads.get(&intake.src))
                            .is_some_and(|&head| SourcePosition::from(intake.coord) <= head),
                        Name::Obj(..) | Name::Key(..) => true,
                    };
                    let matches_digest = self
                        .state
                        .allocations
                        .get(&edge.name)
                        .and_then(|record| record.digest)
                        .is_none_or(|digest| digest == edge.digest);
                    if !valid_position || !matches_digest {
                        self.unknown(Scope::Database, parent);
                    } else {
                        self.push(Work::Name(edge.name), parent);
                    }
                }
            }
            EdgeSet::Unknown(scope) => self.unknown(scope, parent),
        }
    }

    fn unknown(&mut self, scope: Scope, parent: Option<usize>) {
        self.reached.unknown = true;
        let parent = self.trace(PathStep::Unknown, parent);
        match scope {
            Scope::Names(names) => {
                for name in names {
                    self.push(Work::Name(name), parent);
                }
            }
            Scope::Producer(producer) => {
                for (name, allocation) in &self.state.allocations {
                    if allocation.producer == producer {
                        self.push(Work::Name(name.clone()), parent);
                    }
                }
            }
            Scope::Database => {
                self.reached.database = true;
                self.database_path = parent;
            }
        }
    }

    fn trace(&mut self, step: PathStep, parent: Option<usize>) -> Option<usize> {
        self.paths.as_mut().map(|paths| {
            let at = paths.len();
            paths.push((step, parent));
            at
        })
    }

    fn path(&self, mut at: Option<usize>, target: &Name) -> Vec<PathStep> {
        at = self.database_path.or(at);
        let mut path = vec![PathStep::Name(target.clone())];
        if let Some(paths) = &self.paths {
            while let Some(index) = at {
                let (step, parent) = &paths[index];
                if path.last() != Some(step) {
                    path.push(step.clone());
                }
                at = *parent;
            }
        }
        path.reverse();
        path
    }

    fn run(&mut self, target: Option<&Name>) -> Option<Vec<PathStep>> {
        if self.reached.database {
            return target
                .filter(|&target| self.reached.contains(target))
                .map(|target| self.path(None, target));
        }
        while let Some((work, parent)) = self.queue.pop_front() {
            let at = match work {
                Work::Name(name) => {
                    match &name {
                        Name::Cut(cut) if cut.database_id == self.state.database => {
                            self.cut_range(Cuts::point(cut.through.0), parent);
                        }
                        Name::Cut(_) => self.unknown(Scope::Database, parent),
                        Name::Version(Version(at)) => self.push(Work::Replica(*at), parent),
                        Name::Src(intake) => {
                            let at = SourcePosition::from(intake.coord);
                            self.push(Work::Source(intake.src.clone(), at, at), parent);
                        }
                        Name::Obj(..) | Name::Key(..)
                            if self.reached.names.insert(name.clone()) =>
                        {
                            let at = self.trace(PathStep::Name(name.clone()), parent);
                            if let Some(allocation) = self.state.allocations.get(&name) {
                                self.batch(allocation.edges.clone(), at);
                            } else {
                                self.unknown(Scope::Database, at);
                            }
                            if target.is_some_and(|target| self.reached.contains(target)) {
                                return target.map(|target| self.path(at, target));
                            }
                        }
                        Name::Obj(..) | Name::Key(..) => {}
                    }
                    parent
                }
                Work::Cuts(first, last) => {
                    let ranges = self
                        .reached
                        .cuts
                        .extend(u128::from(first), u128::from(last));
                    for (lo, hi) in ranges {
                        let (lo, hi) = (lo as Position, hi as Position);
                        let at = self.trace(
                            PathStep::Cuts {
                                first: lo,
                                last: hi,
                            },
                            parent,
                        );
                        self.batch(self.edges.catalog(lo..=hi), at);
                        if target.is_some_and(|target| self.reached.contains(target)) {
                            return target.map(|target| self.path(at, target));
                        }
                    }
                    parent
                }
                Work::Replica(first) => {
                    let last = self
                        .reached
                        .replica_from
                        .map_or(self.state.head, |old| old - 1);
                    if first > self.state.head {
                        continue;
                    }
                    if first == 0 {
                        self.unknown(Scope::Database, parent);
                    } else if first <= last {
                        self.reached.replica_from = Some(first);
                        let at = self.trace(PathStep::Replica { first, last }, parent);
                        self.batch(self.edges.replica(first..=last), at);
                        if target.is_some_and(|target| self.reached.contains(target)) {
                            return target.map(|target| self.path(at, target));
                        }
                    }
                    parent
                }
                Work::Source(source, first, last) => {
                    let ranges = self
                        .reached
                        .source
                        .entry(source.clone())
                        .or_default()
                        .extend(first.0, last.0);
                    for (lo, hi) in ranges {
                        let (lo, hi) = (SourcePosition(lo), SourcePosition(hi));
                        let at = self.trace(
                            PathStep::Source {
                                source: source.clone(),
                                first: lo,
                                last: hi,
                            },
                            parent,
                        );
                        self.batch(self.edges.source(&source, lo..=hi), at);
                        if target.is_some_and(|target| self.reached.contains(target)) {
                            return target.map(|target| self.path(at, target));
                        }
                    }
                    parent
                }
            };
            if self.reached.database {
                return target
                    .filter(|&target| self.reached.contains(target))
                    .map(|target| self.path(at, target));
            }
        }
        None
    }
}

pub fn reach(state: &State, edges: &dyn Edges) -> Reach {
    let mut closure = Closure::new(state, edges, false);
    if state.disposal().is_none() {
        closure.cut_range(Cuts::point(state.head), None);
    }
    for (_, root) in state.roots() {
        closure.target(&root.target);
    }
    for (name, allocation) in &state.allocations {
        if state.is_inflight(allocation) {
            closure.push(Work::Name(name.clone()), None);
        }
    }
    if state.disposal().is_none() {
        match edges.source_heads() {
            Some(heads) => {
                for (source, &head) in heads {
                    closure.source_tail(source, head);
                }
            }
            None => closure.unknown(Scope::Database, None),
        }
    }
    closure.run(None);
    closure.reached
}

pub(crate) fn reach_target(state: &State, edges: &dyn Edges, target: &Target) -> Reach {
    let mut closure = Closure::new(state, edges, false);
    closure.target(target);
    closure.run(None);
    closure.reached
}

pub fn why(state: &State, edges: &dyn Edges, name: impl Borrow<Name>) -> Option<Explanation> {
    let name = name.borrow();
    let mut origins = Vec::new();
    if state.disposal().is_none() {
        origins.push(Origin::Head);
    }
    origins.extend(state.roots().map(|(id, _)| Origin::Root(id)));
    origins.extend(
        state
            .allocations
            .iter()
            .filter(|(_, allocation)| state.is_inflight(allocation))
            .map(|(name, _)| Origin::Allocation(name.clone())),
    );
    if state.disposal().is_none() {
        match edges.source_heads() {
            Some(heads) => origins.extend(heads.keys().cloned().map(Origin::Source)),
            None => origins.push(Origin::UnknownIntake),
        }
    }
    for origin in origins {
        let mut closure = Closure::new(state, edges, true);
        match &origin {
            Origin::Head => closure.cut_range(Cuts::point(state.head), None),
            Origin::Root(id) => closure.target(&state.roots[id].target),
            Origin::Allocation(name) => closure.push(Work::Name(name.clone()), None),
            Origin::Source(source) => {
                if let Some(head) = edges.source_heads().and_then(|heads| heads.get(source)) {
                    closure.source_tail(source, *head);
                }
            }
            Origin::UnknownIntake => closure.unknown(Scope::Database, None),
        }
        if let Some(path) = closure.run(Some(name)) {
            return Some(Explanation { origin, path });
        }
    }
    None
}

pub(crate) fn clip_target(target: &mut Target, floor: Position, owner: Owner) -> bool {
    if let Some(cuts) = target.cuts {
        target.cuts = cuts.clip(floor);
        if target.cuts.is_none() {
            return false;
        }
    }
    target
        .names
        .retain(|name| !matches!(name, Name::Cut(cut) if cut.through.0 < floor));
    !matches!(owner, Owner::Recovery(_)) || target.cuts.is_some()
}

#[cfg(test)]
mod tests {
    use super::Intervals;

    #[test]
    fn interval_extension_reports_only_unvisited_gaps() {
        let last = u128::MAX;
        let mut intervals = Intervals::default();
        assert_eq!(intervals.extend(1, 2), vec![(1, 2)]);
        assert_eq!(intervals.extend(last - 1, last), vec![(last - 1, last)]);
        assert_eq!(intervals.extend(0, last), vec![(0, 0), (3, last - 2)]);
        assert!(intervals.extend(0, last).is_empty());
    }
}
