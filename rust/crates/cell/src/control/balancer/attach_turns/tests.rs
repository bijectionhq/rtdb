use rtdb_effects::actor::tla::{Tla, set, transitions};

use super::*;

type Turns = AttachTurns<&'static str, u32>;

fn review(turns: Turns, present: &[&'static str]) -> (Turns, Vec<StartScan<&'static str, u32>>) {
    let (turns, mut started) = turns.step(PoolNews::Review(present.to_vec()));
    started.sort_by_key(|start| start.pool);
    (turns, started)
}

fn scanned(turns: Turns, pool: &'static str, scan: u32) -> Turns {
    let (turns, started) = turns.step(PoolNews::Scanned { pool, scan });
    assert!(started.is_empty());
    turns
}

fn start(pool: &'static str, scan: u32) -> StartScan<&'static str, u32> {
    StartScan { pool, scan }
}

#[test]
fn a_slow_pool_is_not_scanned_twice_and_delays_no_other() {
    let (turns, started) = review(Turns::new(), &["fast", "slow"]);
    assert_eq!(started, [start("fast", 0), start("slow", 0)]);
    let (turns, started) = review(scanned(turns, "fast", 3), &["fast", "slow"]);
    assert_eq!(started, [start("fast", 3)], "the next scan goes on from where the last one stood");
    assert_eq!(review(scanned(turns, "slow", 7), &["fast", "slow"]).1, [start("slow", 7)]);
}

#[test]
fn an_absent_pool_is_forgotten_only_between_its_scans() {
    let (turns, _) = review(Turns::new(), &["left", "back"]);
    let (turns, started) = review(scanned(turns, "left", 5), &[]);
    assert!(started.is_empty());
    let (_, started) = review(scanned(turns, "back", 6), &["left", "back"]);
    assert_eq!(started, [start("back", 6), start("left", 0)]);
}

#[test]
fn a_pool_that_is_listed_twice_is_scanned_once() {
    assert_eq!(review(Turns::new(), &["a", "a"]).1, [start("a", 0)]);
}

#[test]
fn the_end_of_a_scan_that_does_not_run_changes_nothing() {
    assert_eq!(review(scanned(Turns::new(), "a", 9), &["a"]).1, [start("a", 0)]);
}

impl Tla for AttachTurns<&'static str, ()> {
    fn tla(&self) -> String {
        format!("[idle |-> {}, busy |-> {}]", set(self.idle.keys()), set(&self.busy))
    }
}

impl Tla for PoolNews<&'static str, ()> {
    fn tla(&self) -> String {
        match self {
            Self::Review(present) => format!("[kind |-> \"review\", present |-> {}]", set(present)),
            Self::Scanned { pool, scan: () } => format!("[kind |-> \"scanned\", pool |-> {}]", pool.tla()),
        }
    }
}

impl Tla for StartScan<&'static str, ()> {
    fn tla(&self) -> String { self.pool.tla() }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_of_two_pools_are_written_for_tlc() {
    let messages = [
        PoolNews::Review(vec![]), PoolNews::Review(vec!["a"]), PoolNews::Review(vec!["b"]), PoolNews::Review(vec!["a", "b"]),
        PoolNews::Scanned { pool: "a", scan: () }, PoolNews::Scanned { pool: "b", scan: () },
    ];
    // Each pool is unknown, idle or busy, whatever the other is.
    let module = transitions("AttachTurnsTransitions", AttachTurns::<&str, ()>::new(), &messages, 9);
    assert_eq!(module.matches("[from |-> ").count(), 9 * messages.len());
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("AttachTurnsTransitions.tla"), module).unwrap();
    }
}
