#![recursion_limit = "256"]

//! The search of the cluster simulation as tests. `stack dst run rtdb-cluster` searches the same world for longer.

include!("../../host/tests/support/allocator.rs");

#[path = "../../host/tests/support/backoff.rs"]
mod backoff;
mod cluster;
#[path = "../../host/tests/support/history_law.rs"]
mod history_law;
#[path = "../../host/tests/support/mod.rs"]
mod support;

use std::time::Instant;

use cluster::{DEPTH, DISKS, MUST, start};
use dst_engine::{Allowed, Budget, Recording, Report, Strategy, Taken, search, tell};

fn number<T: std::str::FromStr>(name: &str, otherwise: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(otherwise)
}

fn explore(seed: u64) -> Report {
    let steps = number("RTDB_SIM_TREE_BUDGET", 9);
    search(start, Strategy::Map, seed, Budget { steps, depth: DEPTH, states: 64, ..Budget::default() })
}

#[test]
fn the_same_choices_give_the_same_cluster() {
    let taken = |step, name: &'static str, option| Taken { step, name: name.into(), nth: 0, option };
    let choices = [
        taken(0, "fault", 1), taken(0, "seed", 11), taken(1, "fault", 2), taken(1, "zone", 1), taken(1, "seed", 12),
    ];
    let [first, second] = [(); 2].map(|()| tell(&start, &choices, 3, &Allowed::default()));
    assert_eq!(first.broken, None);
    // The story names the version and time of the last commit after each step.
    assert_eq!(first.story, second.story);
    assert!(first.story.len() >= 3, "{:?}", first.story);
}

#[test]
fn sim_tree_seeded_fleet_sweep() {
    let first: u64 = number("RTDB_SIM_TREE_FIRST", 1);
    let seeds: Vec<u64> = (first..first + number("RTDB_SIM_TREE_SEEDS", 1u64)).collect();
    let began = Instant::now();
    let (mut all, mut failures) = (Report::default(), Vec::new());
    for &seed in &seeds {
        let found = explore(seed);
        all.steps += found.steps;
        all.runs += found.runs;
        all.forks += found.forks;
        all.states += found.states;
        all.sites.merge(&found.sites);
        for (mark, runs) in found.marks {
            *all.marks.entry(mark).or_default() += runs;
        }
        for failure in found.failures {
            let recording = Recording { suite: "rtdb-cluster".to_owned(), steps: failure.steps, choices: failure.choices };
            let signature = format!("{}: {}", failure.broken.law, failure.broken.told());
            failures.push(serde_json::json!({
                "signature": signature, "first_seed": seed, "seed_count": 1, "recording": recording.to_string(),
            }));
            eprintln!("seed {seed} breaks {signature}\nstack dst replay takes this run:\n{recording}");
        }
    }
    let elapsed = began.elapsed().as_secs_f64();
    if let Ok(path) = std::env::var("RTDB_SIM_TREE_RECEIPT_PATH") {
        let sites: serde_json::Map<_, _> = all.sites.clone().with_known().sites.iter().map(|(site, counts)| {
            let counts = serde_json::json!({
                "active_seeds": counts.active_seeds, "hits": counts.hits, "fires": counts.fires,
            });
            ((*site).to_owned(), counts)
        }).collect();
        let disks = DISKS.lock().expect("no step panics while it adds");
        let receipt = serde_json::json!({
            "suite": "sim_tree",
            "seeds": seeds,
            "seed_count": seeds.len(),
            "elapsed_secs": elapsed,
            "seeds_per_sec": seeds.len() as f64 / elapsed.max(1e-6),
            "steps": all.steps,
            "runs": all.runs,
            "cow_forks": all.forks,
            "states": all.states,
            "sometimes_hits": all.marks,
            "coverage_min_seeds": 1,
            "required_gates": MUST,
            "simdisk_stats": {
                "writes": disks.writes,
                "syncs": disks.syncs,
                "crashes": disks.crashes,
                "write_faults": disks.write_faults,
                "sync_faults": disks.sync_faults,
                "unsynced_writes_dropped": disks.unsynced_writes_dropped,
                "torn_writes_on_crash": disks.torn_writes_on_crash,
                "sector_tears_on_crash": disks.sector_tears_on_crash,
            },
            "buggify_compiled": rtdb_effects::buggify::is_compiled(),
            "buggify_fires": all.sites.total_fires(),
            "buggify_sites": sites,
            "failures": failures,
        });
        std::fs::write(&path, serde_json::to_string_pretty(&receipt).expect("a receipt is JSON"))
            .unwrap_or_else(|error| panic!("cannot write the receipt to {path}: {error}"));
    }
    eprintln!("{} steps and {} runs in {elapsed:.1}s reached {:?}", all.steps, all.runs, all.marks);
    assert!(failures.is_empty(), "{} failures, told above", failures.len());
}
