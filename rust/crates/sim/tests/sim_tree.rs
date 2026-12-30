#![recursion_limit = "256"]

//! The search of the cluster simulation as tests. `stack dst run rtdb-cluster` searches the same world for longer.

mod cluster;

use std::cmp::Reverse;
use std::collections::btree_map::Entry;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::Instant;

use cluster::{DEPTH, MUST, start};
use dst_engine::{Allowed, Budget, From, Recording, Region, Report, Strategy, Taken, search, tell};

const FRONTIER_SUITE: &str = "rtdb-cluster";
const DEFAULT_FRONTIER_LIMIT: usize = 64;
const DEFAULT_FRONTIER_PER_SEED: usize = 4;

fn number<T: std::str::FromStr>(name: &str, otherwise: T) -> T {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(otherwise)
}

fn frontier_path() -> Option<PathBuf> {
    std::env::var("DST_FRONTIER_FILE")
        .or_else(|_| std::env::var("RTDB_SIM_TREE_FRONTIER_FILE"))
        .ok()
        .map(|value| value.trim().to_owned())
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

fn parse_recordings(text: &str) -> Vec<Recording> {
    let starts: Vec<usize> = text
        .match_indices(dst_engine::FORMAT)
        .filter(|&(at, _)| at == 0 || text.as_bytes()[at - 1] == b'\n')
        .map(|(at, _)| at)
        .collect();
    let mut out = Vec::with_capacity(starts.len());
    for (idx, &start) in starts.iter().enumerate() {
        let end = starts.get(idx + 1).copied().unwrap_or(text.len());
        if let Ok(rec) = text[start..end].trim().parse::<Recording>()
            && rec.suite == FRONTIER_SUITE
            && rec.plants.is_empty()
        {
            out.push(rec);
        }
    }
    out
}

fn load_frontier(path: &Path) -> Vec<From> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    parse_recordings(&text)
        .into_iter()
        .map(|rec| From { choices: rec.choices, step: rec.steps })
        .collect()
}

fn merge_map(all: &mut Report, other: std::collections::BTreeMap<Vec<&'static str>, Region>) {
    for (marks, region) in other {
        match all.map.entry(marks) {
            Entry::Vacant(free) => {
                free.insert(region);
            }
            Entry::Occupied(mut known) => {
                let known = known.get_mut();
                known.states += region.states;
                known.visits += region.visits;
                known.tried += region.tried;
                known.moments += region.moments;
                known.new += region.new;
                if (region.nearest.step, region.nearest.choices.len())
                    < (known.nearest.step, known.nearest.choices.len())
                {
                    known.nearest = region.nearest;
                }
            }
        }
    }
}

fn save_frontier(report: &Report, path: &Path, limit: usize) -> std::io::Result<usize> {
    let mut regions: Vec<_> = report
        .map
        .iter()
        .filter(|(_, region)| region.nearest.step > 0 || !region.nearest.choices.is_empty())
        .collect();
    regions.sort_by(|(marks_a, a), (marks_b, b)| {
        (Reverse(marks_a.len()), a.visits, a.nearest.step, a.nearest.choices.len(), *marks_a)
            .cmp(&(Reverse(marks_b.len()), b.visits, b.nearest.step, b.nearest.choices.len(), *marks_b))
    });
    let mut merged: Vec<Recording> = Vec::with_capacity(limit);
    for (_, region) in regions {
        let rec = Recording::new(FRONTIER_SUITE, region.nearest.step, region.nearest.choices.clone());
        if !merged.contains(&rec) {
            merged.push(rec);
            if merged.len() >= limit {
                break;
            }
        }
    }
    if merged.len() < limit
        && let Ok(text) = std::fs::read_to_string(path)
    {
        for rec in parse_recordings(&text) {
            if !merged.contains(&rec) {
                merged.push(rec);
                if merged.len() >= limit {
                    break;
                }
            }
        }
    }
    let mut content = String::new();
    for rec in &merged {
        let _ = write!(content, "{rec}");
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("frontier");
    let tmp = path.with_file_name(format!(".{name}.{}.tmp", std::process::id()));
    std::fs::write(&tmp, content)?;
    if let Err(err) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err);
    }
    Ok(merged.len())
}

fn select_seed_frontier(seed: u64, known: &[From], per_seed: usize) -> Vec<From> {
    if known.is_empty() || per_seed == 0 {
        return Vec::new();
    }
    if known.len() <= per_seed {
        return known.to_vec();
    }
    let start = ((seed as usize).wrapping_mul(per_seed)) % known.len();
    (0..per_seed).map(|offset| known[(start + offset) % known.len()].clone()).collect()
}

fn explore(seed: u64, known: &[From]) -> Report {
    let _crypto = rtdb_crypto::SimFastCryptoGuard::for_sweep_seed(seed, false);
    let explore_steps = number("RTDB_SIM_TREE_BUDGET", 12);
    let per_seed = number("RTDB_SIM_TREE_FRONTIER_PER_SEED", DEFAULT_FRONTIER_PER_SEED);
    let seed_known = select_seed_frontier(seed, known, per_seed);
    let replay_steps: u64 = seed_known.iter().map(|from| u64::from(DEPTH.min(from.step))).sum();
    let steps = replay_steps.saturating_add(explore_steps);
    search(
        start,
        Strategy::Map,
        seed,
        Budget { steps, depth: DEPTH, states: 64, known: seed_known, ..Budget::default() },
    )
}

#[test]
fn eight_consecutive_failovers_publish_roots_and_reclaim_log_space() {
    let outcome = tell(&start, &[], DEPTH, &Allowed::default());
    assert_eq!(outcome.broken, None, "{:?}", outcome.story);
    assert!(outcome.story.len() >= usize::try_from(DEPTH).unwrap(), "{:?}", outcome.story);
}

#[test]
fn l0_compaction_backlog_clears_across_extra_flushes_without_deadline_exceeded() {
    let rec: Recording = "dst-run/1\nsuite rtdb-cluster\nsteps 8\n0 1 1 fault site writer.flush.tiny_threshold\n"
        .parse()
        .unwrap();
    let outcome = tell(&start, &rec.choices, rec.steps, &Allowed::default());
    assert_eq!(outcome.broken, None, "{:?}", outcome.story);
    assert!(outcome.story.len() >= usize::try_from(DEPTH).unwrap(), "{:?}", outcome.story);
}

#[test]
fn cold_replay_folds_opening_flush_cut_before_subsequent_flush_cut() {
    let rec: Recording = concat!(
        "dst-run/1\n",
        "suite rtdb-cluster\n",
        "steps 3\n",
        "2 4 1 fault site writer.flush.force_due_on_policy\n",
        "2 331 1 fault site keys::delay_lease_lookup\n",
        "2 349 1 fault site keys::delay_lease_lookup\n",
        "2 354 1 fault site keys::delay_lease_lookup\n",
        "2 6 1 fault site writer.flush.force_bytes_due\n",
        "2 8 1 fault site writer.flush.force_due_on_policy\n",
        "2 1695 1 fault site keys::delay_lease_lookup\n",
        "2 1701 1 fault site keys::delay_lease_lookup\n",
        "2 1706 1 fault site keys::delay_lease_lookup\n",
        "2 1708 1 fault site keys::delay_lease_lookup\n",
    )
    .parse()
    .unwrap();
    let outcome = tell(&start, &rec.choices, rec.steps, &Allowed::default());
    assert_eq!(outcome.broken, None, "{:?}", outcome.story);
}

#[test]
fn newest_replay_base_skips_overtaken_pending_root_under_random_diverge_erasure() {
    let rec: Recording = concat!(
        "dst-run/1\n",
        "suite rtdb-cluster\n",
        "steps 7\n",
        "0 0 2 fault\n",
        "4 0 6 fault\n",
        "5 0 6 fault\n",
        "6 0 6 fault\n",
    )
    .parse()
    .unwrap();
    let outcome = tell(&start, &rec.choices, rec.steps, &Allowed::default());
    assert_eq!(outcome.broken, None, "{:?}", outcome.story);
}

#[test]
fn three_zone_disk_wipes_checkpoint_and_park_before_next_zone_wipe() {
    let rec: Recording = concat!(
        "dst-run/1\n",
        "suite rtdb-cluster\n",
        "steps 3\n",
        "0 0 5 fault\n",
        "0 2 1 fault site log_fresh_rounds_no_coalesce\n",
        "1 0 5 fault\n",
        "1 0 1 zone\n",
        "2 0 3 fault\n",
    )
    .parse()
    .unwrap();
    let outcome = tell(&start, &rec.choices, rec.steps, &Allowed::default());
    assert_eq!(outcome.broken, None, "{:?}", outcome.story);
    assert!(outcome.story.len() >= 3, "{:?}", outcome.story);
}

#[test]
fn killed_node_stops_within_host_budget_under_partition_during_repair_and_drop_commit_ack() {
    let rec: Recording = concat!(
        "dst-run/1\n",
        "suite rtdb-cluster\n",
        "steps 4\n",
        "0 0 4 fault\n",
        "1 0 2 fault\n",
        "2 0 4 fault\n",
        "3 0 2 fault\n",
    )
    .parse()
    .unwrap();
    let outcome = tell(&start, &rec.choices, rec.steps, &Allowed::default());
    assert_eq!(outcome.broken, None, "{:?}", outcome.story);
    assert!(outcome.story.len() >= 4, "{:?}", outcome.story);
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
    let frontier = frontier_path();
    let known = frontier.as_deref().map(load_frontier).unwrap_or_default();
    let frontier_loaded = known.len();
    let began = Instant::now();
    let (mut all, mut failures) = (Report::default(), Vec::new());
    let mut replayed_seeds = Vec::new();
    for &seed in &seeds {
        let found = explore(seed, &known);
        if rtdb_guidance::replay::sampled(seed) && found.failures.is_empty() {
            let second = explore(seed, &known);
            replayed_seeds.push(seed);
            if !second.failures.is_empty()
                || found.marks != second.marks
                || found.map != second.map
                || found.sites != second.sites
                || found.things != second.things
                || found.model != second.model
                || (found.steps, found.runs, found.forks, found.states)
                    != (second.steps, second.runs, second.forks, second.states)
            {
                failures.push(serde_json::json!({
                    "signature": "tree sweep replay diverged", "first_seed": seed, "seed_count": 1,
                }));
                eprintln!("seed {seed}: tree sweep replay diverged");
            }
        }
        all.steps += found.steps;
        all.runs += found.runs;
        all.forks += found.forks;
        all.states += found.states;
        all.sites.merge(&found.sites);
        for (mark, runs) in found.marks {
            *all.marks.entry(mark).or_default() += runs;
        }
        merge_map(&mut all, found.map);
        for failure in found.failures {
            let recording = Recording::new("rtdb-cluster", failure.steps, failure.choices);
            let signature = format!("{}: {}", failure.broken.law, failure.broken.told());
            failures.push(serde_json::json!({
                "signature": signature, "first_seed": seed, "seed_count": 1, "recording": recording.to_string(),
            }));
            eprintln!("seed {seed} breaks {signature}\nstack dst replay takes this run:\n{recording}");
        }
    }
    let frontier_saved = match frontier.as_deref() {
        Some(path) => {
            let limit = number("DST_FRONTIER_LIMIT", DEFAULT_FRONTIER_LIMIT);
            match save_frontier(&all, path, limit) {
                Ok(count) => count,
                Err(error) => {
                    eprintln!("[sim_tree] failed to save frontier {}: {error}", path.display());
                    0
                }
            }
        }
        None => 0,
    };
    let elapsed = began.elapsed().as_secs_f64();
    if let Ok(path) = std::env::var("RTDB_SIM_TREE_RECEIPT_PATH") {
        let buggify_fires = all.sites.total_fires();
        let sites: serde_json::Map<_, _> = all.sites.with_known(&rtdb_buggify::BuggifyCatalogue::linked()).sites.iter().map(|(site, counts)| {
            let counts = serde_json::json!({
                "active_seeds": counts.active_seeds, "hits": counts.hits, "fires": counts.fires,
            });
            ((*site).to_owned(), counts)
        }).collect();
        let mut sometimes_hits: serde_json::Map<String, serde_json::Value> = all
            .marks
            .iter()
            .map(|(mark, &runs)| ((*mark).to_owned(), serde_json::json!(runs)))
            .collect();
        if buggify_fires > 0 {
            sometimes_hits.insert("buggify_fired".to_owned(), serde_json::json!(buggify_fires));
        }
        let receipt = serde_json::json!({
            "suite": "sim_tree",
            "seeds": seeds,
            "seed_count": seeds.len(),
            "fast_crypto": cfg!(feature = "dst-fast-crypto"),
            "replayed_seeds": replayed_seeds,
            "elapsed_secs": elapsed,
            "seeds_per_sec": seeds.len() as f64 / elapsed.max(1e-6),
            "steps": all.steps,
            "runs": all.runs,
            "cow_forks": all.forks,
            "states": all.states,
            "frontier_loaded": frontier_loaded,
            "frontier_saved": frontier_saved,
            "sometimes_hits": sometimes_hits,
            "coverage_min_seeds": 1,
            "required_gates": MUST,
            "buggify_compiled": rtdb_buggify::is_compiled(),
            "buggify_fires": buggify_fires,
            "buggify_sites": sites,
            "failures": failures,
        });
        std::fs::write(&path, serde_json::to_string_pretty(&receipt).expect("a receipt is JSON"))
            .unwrap_or_else(|error| panic!("cannot write the receipt to {path}: {error}"));
    }
    eprintln!("{} steps and {} runs in {elapsed:.1}s reached {:?}", all.steps, all.runs, all.marks);
    assert!(failures.is_empty(), "{} failures, told above", failures.len());
}
