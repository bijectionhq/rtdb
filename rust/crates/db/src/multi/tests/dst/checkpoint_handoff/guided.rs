use std::collections::BTreeSet;

use super::*;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
struct Edge {
    from: String,
    to: String,
}

#[derive(Deserialize)]
struct Observation {
    event: String,
    actor: String,
}

fn coverage(trace: &str) -> BTreeSet<Edge> {
    let mut previous = "start".to_owned();
    let mut edges = BTreeSet::new();
    for line in trace.lines() {
        let event: Observation = serde_json::from_str(line).unwrap();
        let next = format!("{}:{}", event.actor, event.event);
        edges.insert(Edge { from: std::mem::replace(&mut previous, next.clone()), to: next });
    }
    edges
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry { schedule: Schedule, edges: BTreeSet<Edge> }

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Corpus {
    schema_version: u32,
    entries: Vec<Entry>,
}

impl Corpus {
    fn open(input: Option<&Path>) -> Self {
        let corpus: Self = input.map_or_else(|| Self { schema_version: 1, entries: Vec::new() }, |input| {
            serde_json::from_slice(&fs::read(input).unwrap()).unwrap()
        });
        assert_eq!(corpus.schema_version, 1);
        assert!(corpus.entries.len() <= 256);
        corpus
    }

    fn consider(&mut self, schedule: Schedule, trace: &str) -> bool {
        let edges = coverage(trace);
        let seen: BTreeSet<_> = self.entries.iter().flat_map(|entry| &entry.edges).collect();
        if edges.iter().all(|edge| seen.contains(edge)) { return false; }
        self.entries.push(Entry { schedule, edges });
        true
    }

    fn next_schedule(&self, seed: u64, step: u64) -> Schedule {
        let generated = Schedule::from_seed(seed);
        let mut candidate = if self.entries.is_empty() {
            generated.clone()
        } else {
            self.entries[(mix(seed) % self.entries.len() as u64) as usize].schedule.clone()
        };
        candidate.seed = seed;
        candidate.keeper_slot = generated.keeper_slot;
        candidate.store_hold_released_first = step % 2 == 1;
        candidate.takeover_tick = generated.takeover_tick;
        candidate.workload.chosen = generated.workload.chosen;
        candidate.reopened_layout = generated.reopened_layout;
        candidate
    }
}

#[test]
fn checkpoint_handoff_guided_corpus_keeps_new_protocol_edges() {
    let input = env::var_os("RTDB_DST_CORPUS").map(PathBuf::from);
    let mut corpus = Corpus::open(input.as_deref());
    let first = env_integer("RTDB_DST_SEED").unwrap_or(3);
    let cases = env_integer("RTDB_DST_EXPLORE_CASES").unwrap_or(7);
    assert!((1..=128).contains(&cases));
    let files = tempfile::tempdir().unwrap();
    let mut added = 0;
    for (step, seed) in (first..first.checked_add(cases).unwrap()).enumerate() {
        let schedule = corpus.next_schedule(seed, step as u64);
        let path = files.path().join(format!("{seed}.jsonl"));
        let child = run_child(&schedule, &path, true, MutationControl::None);
        assert!(child.status.success(), "{schedule:?}:\n{}", String::from_utf8_lossy(&child.stderr));
        let trace = fs::read_to_string(path).unwrap();
        if corpus.consider(schedule.clone(), &trace) {
            added += 1;
            assert!(!corpus.consider(schedule, &trace));
        }
    }
    if input.is_none() && cases >= 7 {
        assert!((2..cases).contains(&added), "expected new schedules and duplicates, retained {added}");
    }
    if let Some(directory) = env::var_os("RTDB_DST_ARTIFACTS") {
        let directory = PathBuf::from(directory);
        fs::create_dir_all(&directory).unwrap();
        fs::write(directory.join("rtdb-checkpoint-corpus.json"), serde_json::to_vec_pretty(&corpus).unwrap()).unwrap();
    }
    println!("DST_RESULT {}", serde_json::json!({"suite": "rtdb-checkpoint-corpus", "seed_first": first, "seed_count": cases,
        "new_corpus_entries": added, "corpus_entries": corpus.entries.len()}));
}
