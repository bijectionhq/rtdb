//! Every change and every erase that a keyed lane is owed is told to it or named as lost, in runs of random steps.

use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress, Slots};
use rtdb_typed::changes::lanes::LaneCount;

use super::*;

const HALVES: [u32; 2] = [0, UPPER];
const LIVE: u64 = u64::MAX;

/// What the reader of one half of the hash range has not been told yet.
#[derive(Clone, Copy)]
struct Owed { row: usize, erase: bool, required: bool }

/// The row `one/<id>`. Its unit is a new one after each erase.
#[derive(Clone, Copy, Default)]
struct TrackedRow {
    erases: u32,
    /// Where the newest version with a value of each half ends, [`LIVE`] while it stands.
    ends: [Option<u64>; 2],
}

/// Follows a database and the readers of its lanes, and knows from the writes alone what each reader has to learn.
struct Run {
    rows: TwoValues,
    bodies: [String; 2],
    layout: Version,
    tracked: [TrackedRow; 3],
    owed: [BTreeMap<u64, Owed>; 2],
    /// Every version that wrote or erased a row in each half.
    touched: [BTreeSet<u64>; 2],
    seed: u64,
    told: usize,
    lost: usize,
}

impl Run {
    fn new(seed: u64) -> Self {
        let mut run = Self {
            rows: TwoValues::new(), bodies: split_bodies(), layout: Version(2), tracked: Default::default(), owed: Default::default(),
            touched: Default::default(), seed, told: 0, lost: 0,
        };
        // Both lanes consume what the fixture wrote, and its row goes.
        run.rows.advance(0, 5, false);
        run.rows.advance(UPPER, 5, false);
        let id = 1;
        let last = run.rows.commit(Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![id], units: BTreeSet::new() });
        run.rows.advance(UPPER, last, false);
        run
    }

    fn below(&mut self, limit: usize) -> usize {
        self.seed = self.seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mixed = (self.seed ^ (self.seed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((mixed ^ (mixed >> 31)) % limit as u64).unwrap()
    }

    fn id(row: usize) -> u8 { u8::try_from(row + 10).unwrap() }

    fn unit(&self, row: usize) -> Vec<u8> { format!("fixture/{row}/{}", self.tracked[row].erases).into_bytes() }

    fn owe(&mut self, half: usize, at: u64, owed: Owed) {
        self.owed[half].insert(at, owed);
        self.touched[half].insert(at);
    }

    /// Puts an absent row with a value of a random half, or deletes a standing one.
    fn write(&mut self, row: usize) {
        let live = self.tracked[row].ends.iter().position(|end| *end == Some(LIVE));
        let half = live.unwrap_or_else(|| self.below(2));
        let write = match live {
            Some(_) => Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![Self::id(row)], units: BTreeSet::new() },
            None => put(Self::id(row), &self.bodies[half], &self.unit(row)),
        };
        let at = self.rows.commit(write);
        self.tracked[row].ends[half] = Some(if live.is_some() { at } else { LIVE });
        self.owe(half, at, Owed { row, erase: false, required: true });
    }

    /// Erases the unit of `row`. The erase stands for the changes of the row that a reader has not learned.
    fn erase(&mut self, row: usize) {
        let floor = self.rows.db.retention.floor;
        let ends = self.tracked[row].ends;
        let unit = self.unit(row);
        let at = self.rows.erase(&unit);
        for (half, end) in ends.into_iter().enumerate() {
            let Some(end) = end else { continue };
            let before = self.owed[half].len();
            self.owed[half].retain(|_, owed| owed.row != row);
            // Below the floor no version is left that the erase could take, so nothing has to name this half.
            let required = end > floor || self.owed[half].len() < before;
            self.owe(half, at, Owed { row, erase: true, required });
        }
        self.tracked[row] = TrackedRow { erases: self.tracked[row].erases + 1, ends: [None; 2] };
    }

    fn repartition(&mut self) {
        let count = LaneCount::try_from(u32::try_from(self.below(2) + 1).unwrap()).unwrap();
        self.layout = commit_embedded_repartition(&mut self.rows.db, self.rows.reaction, self.layout, count);
    }

    /// Reads the page of one woken lane and consumes it whole or up to one of its commits. A page that ended is given up by name.
    fn consume(&mut self, whole: bool) -> Result<(), String> {
        let firings = self.rows.firings();
        if firings.is_empty() { return Ok(()); }
        let lane = firings[self.below(firings.len())].1.clone();
        let after = lane.retained_after().version().0;
        let covered: Vec<_> = (0..2).filter(|&half| lane.range().contains(HALVES[half])).collect();
        let key = KeySelector::DeclaredColumn("body".into());
        let selection = KeyedSelection::new(table(), b"one".to_vec(), lane.range(), key, false).unwrap();
        let page = self.rows.db.keyed_lane_changes(&lane, None, ChangeLimits::default(), &selection, &ReaderScope::Unrestricted).unwrap();
        let head = self.rows.db.head;
        let start = lane.guard().start;
        match page {
            Changes::Restored { .. } => panic!("no restore"),
            Changes::Expired(_) => {
                let erased = covered.iter().any(|&half| self.owed[half].range(after + 1..).any(|(_, owed)| owed.erase));
                if !erased { return Err(format!("lane {start} ends after {after}, and no erase of its rows lies there")); }
                self.rows.advance(start, head, true);
                for half in covered { self.lost += std::mem::take(&mut self.owed[half]).len(); }
            }
            Changes::Page { groups, .. } => {
                let stops = if whole { 0 } else { groups.len() };
                let stop = self.below(stops + 1);
                let through = groups.get(stop).filter(|_| stop < stops).map_or(head, |group| group.at.0);
                for group in groups.iter().filter(|group| group.at <= Version(through)) {
                    if !covered.iter().any(|&half| self.touched[half].contains(&group.at.0)) {
                        return Err(format!("lane {start} is told of {:?}, which is not its own", group.at));
                    }
                    for &half in &covered { self.told += usize::from(self.owed[half].remove(&group.at.0).is_some()); }
                }
                let passed = covered.iter().find_map(|&half| self.owed[half].range(..=through).find(|(_, owed)| owed.required));
                if let Some((at, _)) = passed { return Err(format!("lane {start} consumed {through} and was not told of {at}")); }
                for &half in &covered { self.owed[half] = self.owed[half].split_off(&(through + 1)); }
                self.rows.advance(start, through, false);
            }
        }
        Ok(())
    }

    /// A lane that is owed something has a pending wake, and the floor passes no lane that has one.
    fn check_law(&mut self) -> Result<(), String> {
        let firings = self.rows.firings();
        for (half, coordinate) in HALVES.into_iter().enumerate() {
            let Some((at, _)) = self.owed[half].iter().find(|(_, owed)| owed.required) else { continue };
            if !firings.iter().any(|(_, lane)| lane.range().contains(coordinate)) {
                return Err(format!("half {half} is owed {at} and has no wake"));
            }
        }
        let floor = Version(self.rows.db.retention.floor);
        match firings.iter().find(|(_, lane)| lane.retained_after().version() < floor) {
            Some((_, lane)) => Err(format!("the floor {floor:?} passed the woken lane {}", lane.guard().start)),
            None => Ok(()),
        }
    }

    fn pending(&self) -> BTreeSet<RowAddress> {
        self.rows.db.state.deadlines.iter().filter(|(_, slots)| slots.get(REACTION_PURPOSE).is_some()).map(|(row, _)| row.clone()).collect()
    }

    /// Takes back the wakes that were armed since `before`.
    fn forget_wakes(&mut self, before: &BTreeSet<RowAddress>) {
        let armed: Vec<_> = self.pending().difference(before).cloned().collect();
        let state = Arc::make_mut(&mut self.rows.db.state);
        for row in armed { state.deadlines.replace(row, Slots::default()); }
    }
}

/// What a run does beside the steps of production.
#[derive(Clone, Copy, PartialEq)]
enum Fault { None, EraseWakesNobody }

/// The changes and erases that the readers of one run were told, and those that they gave up.
fn run(seed: u64, fault: Fault, checks_law: bool) -> Result<(usize, usize), String> {
    let mut run = Run::new(seed);
    for _ in 0..60 {
        let row = run.below(3);
        match run.below(12) {
            0..=4 => run.write(row),
            5 | 6 => {
                let before = run.pending();
                run.erase(row);
                if fault == Fault::EraseWakesNobody { run.forget_wakes(&before); }
            }
            7 => { run.rows.erase(b"fixture/nobody"); }
            8 => {
                let to = Version(run.rows.db.retention.floor.max(run.rows.db.head.saturating_sub(run.below(4) as u64)));
                run.rows.db.reclaim(to).unwrap();
            }
            9 => run.repartition(),
            _ => run.consume(false)?,
        }
        if checks_law { run.check_law()?; }
    }
    for _ in 0..8 { run.consume(true)?; }
    if !run.rows.firings().is_empty() { return Err("a lane that consumed everything wakes again".into()); }
    match run.owed.iter().flatten().find(|(_, owed)| owed.required) {
        Some((at, _)) => Err(format!("nobody was told of {at}")),
        None => Ok((run.told, run.lost)),
    }
}

#[test]
fn the_readers_of_the_lanes_learn_every_change_of_their_rows_or_that_it_is_lost() {
    let (mut told, mut lost) = (0, 0);
    for seed in 0..64 {
        let (more, gone) = run(seed, Fault::None, true).unwrap_or_else(|error| panic!("seed {seed}: {error}"));
        told += more;
        lost += gone;
    }
    assert!(told > 0 && lost > 0, "the runs reach both answers: {told} told, {lost} lost");
}

#[test]
fn an_erase_that_wakes_nobody_is_found_by_the_law_and_by_what_the_readers_learn() {
    for checks_law in [true, false] {
        assert!((0..64).any(|seed| run(seed, Fault::EraseWakesNobody, checks_law).is_err()), "checks_law: {checks_law}");
    }
}
