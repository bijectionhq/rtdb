use std::collections::{BTreeSet, VecDeque};

use super::*;

const MAX_CASES: usize = 168;
const SEEDED_VARIANTS: u64 = 48;
type Shape = (usize, CompletionOrder, bool, bool, bool, CheckpointCheck, bool);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize)]
struct Edge {
    keeper_slot: usize,
    from: String,
    to: String,
}

#[derive(serde::Deserialize)]
struct Run {
    schedule: Schedule,
    events: Vec<serde_json::Value>,
}

impl Run {
    fn edges(&self) -> BTreeSet<Edge> {
        let mut previous = "start".to_owned();
        let mut edges = BTreeSet::new();
        for event in &self.events {
            let name = match event {
                serde_json::Value::String(name) => name.as_str(),
                serde_json::Value::Object(object) if object.len() == 1 => object.keys().next().unwrap(),
                _ => panic!("the hosted trace has no event name: {event}"),
            }.to_owned();
            let from = std::mem::replace(&mut previous, name.clone());
            edges.insert(Edge { keeper_slot: self.schedule.keeper_slot, from, to: name });
        }
        edges
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
struct Entry {
    schedule: Schedule,
    edges: BTreeSet<Edge>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct Corpus {
    schema_version: u32,
    attempted: BTreeSet<Shape>,
    entries: Vec<Entry>,
}

impl Corpus {
    fn open(input: Option<&Path>) -> Self {
        let corpus: Self = input.map_or_else(|| Self { schema_version: 3, attempted: BTreeSet::new(), entries: Vec::new() }, |input| {
            serde_json::from_slice(&std::fs::read(input).unwrap()).unwrap()
        });
        assert_eq!(corpus.schema_version, 3);
        assert!(corpus.entries.len() <= corpus.attempted.len() && corpus.attempted.len() <= MAX_CASES);
        for entry in &corpus.entries {
            entry.schedule.validate();
            assert!(corpus.attempted.contains(&shape(&entry.schedule)));
        }
        corpus
    }

    fn coverage(&self) -> BTreeSet<&Edge> {
        self.entries.iter().flat_map(|entry| &entry.edges).collect()
    }

    fn save(&self, directory: &Path) {
        let mut file = tempfile::NamedTempFile::new_in(directory).unwrap();
        serde_json::to_writer_pretty(file.as_file_mut(), self).unwrap();
        file.persist(directory.join("rtdb-hosted-corpus.json")).unwrap();
    }
}

fn neighbors(schedule: &Schedule) -> [Schedule; 7] {
    let mut by_checkpoint = schedule.clone();
    by_checkpoint.checkpoint_check = match schedule.checkpoint_check {
        CheckpointCheck::Off => CheckpointCheck::Verify,
        CheckpointCheck::Verify | CheckpointCheck::OverTrim => CheckpointCheck::Off,
    };
    let mut by_minority = schedule.clone();
    by_minority.minority_outage = !by_minority.minority_outage;
    let mut by_keeper = schedule.clone();
    by_keeper.keeper_slot = (by_keeper.keeper_slot + 1) % 3;
    let mut by_order = schedule.clone();
    by_order.order = match schedule.order {
        CompletionOrder::ObjectFirst => CompletionOrder::JournalFirst,
        CompletionOrder::JournalFirst => CompletionOrder::ObjectFirst,
    };
    let mut by_directory = schedule.clone();
    by_directory.lose_directory_reply = !by_directory.lose_directory_reply;
    let mut by_manifest = schedule.clone();
    by_manifest.lose_manifest_reply = !by_manifest.lose_manifest_reply;
    let mut by_journal = schedule.clone();
    by_journal.lose_store_reply = !by_journal.lose_store_reply;
    [by_checkpoint, by_minority, by_keeper, by_order, by_directory, by_manifest, by_journal]
}

fn shape(schedule: &Schedule) -> Shape {
    (schedule.keeper_slot, schedule.order, schedule.lose_directory_reply,
        schedule.lose_manifest_reply, schedule.lose_store_reply, schedule.checkpoint_check,
        schedule.minority_outage)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hosted_corpus_replays_every_retained_protocol_edge() {
    let first = std::env::var("RTDB_DST_SEED").map_or(0u64, |seed| seed.parse().unwrap());
    let maximum = std::env::var("RTDB_DST_HOSTED_CASES").map_or(6, |n| n.parse::<usize>().unwrap());
    assert!((1..=MAX_CASES).contains(&maximum));
    let input = std::env::var_os("RTDB_DST_HOSTED_CORPUS").map(PathBuf::from);
    let artifacts = std::env::var_os("RTDB_DST_ARTIFACTS").map(PathBuf::from);
    let traces = artifacts.as_ref().map(|directory| directory.join("rtdb-hosted-cases"));
    if let Some(traces) = &traces { std::fs::create_dir_all(traces).unwrap(); }
    let mut corpus = Corpus::open(input.as_deref());
    let files = tempfile::tempdir().unwrap();
    let mut pending = VecDeque::from([Schedule::from_seed(first)]);
    pending.extend(corpus.entries.iter().flat_map(|entry| neighbors(&entry.schedule)));
    let mut remaining = [false, true].into_iter().flat_map(|minority_outage| {
        [CheckpointCheck::Off, CheckpointCheck::Verify].into_iter().flat_map(move |checkpoint_check| {
            (0..SEEDED_VARIANTS).map(move |offset| {
                let mut schedule = Schedule::from_seed((first % SEEDED_VARIANTS + offset) % SEEDED_VARIANTS);
                schedule.checkpoint_check = checkpoint_check;
                schedule.minority_outage = minority_outage;
                schedule
            })
        })
    });
    let mut executed = 0usize;
    let retained_before = corpus.entries.len();
    while executed < maximum && let Some(mut schedule) = pending.pop_front().or_else(|| remaining.next()) {
        if !schedule.has_valid_replies() || corpus.attempted.contains(&shape(&schedule)) { continue; }
        schedule.seed = first.checked_add(executed as u64).unwrap();
        executed += 1;
        let candidate = files.path().join(format!("case-{executed}.json"));
        let observed = run_child(&schedule, &candidate).await;
        let run: Run = serde_json::from_str(&observed).unwrap();
        assert_eq!(run.schedule, schedule);
        let edges = run.edges();
        let covered = corpus.coverage();
        if edges.iter().any(|edge| !covered.contains(edge)) {
            let name = format!("{}-seed-{}", corpus.attempted.len(), schedule.seed);
            if let Some(traces) = &traces {
                std::fs::copy(candidate.with_extension("schedule.json"), traces.join(format!("{name}.schedule.json"))).unwrap();
                std::fs::write(traces.join(format!("{name}.json")), &observed).unwrap();
            }
            let replayed = run_child(&schedule, &files.path().join(format!("replay-{executed}.json"))).await;
            if observed != replayed && let Some(traces) = &traces {
                std::fs::write(traces.join(format!("{name}.replay.json")), &replayed).unwrap();
            }
            assert_eq!(observed, replayed, "hosted coverage seed {} diverged", schedule.seed);
            pending.extend(neighbors(&schedule));
            corpus.entries.push(Entry { schedule: schedule.clone(), edges });
        }
        corpus.attempted.insert(shape(&schedule));
        if let Some(artifacts) = &artifacts { corpus.save(artifacts); }
    }
    let added = corpus.entries.len() - retained_before;
    if input.is_none() && first == 0 && maximum >= 8 {
        assert!(added >= 8, "expected the baseline and seven single changes to add coverage");
    } else if input.is_none() && first == 0 && maximum >= 7 {
        assert!(added >= 7, "expected the baseline and six single changes to add coverage");
    } else if input.is_none() && first == 0 && maximum >= 6 {
        assert!(added >= 6, "expected the baseline and five single changes to add coverage");
    }
    if input.is_none() && maximum == MAX_CASES { assert_eq!(executed, MAX_CASES); }
    if executed == 0 && let Some(artifacts) = &artifacts { corpus.save(artifacts); }
    println!("DST_RESULT {}", json!({"suite": "rtdb-hosted-corpus", "seed_first": first, "cases": executed,
        "new_corpus_entries": added, "corpus_entries": corpus.entries.len(), "protocol_edges": corpus.coverage().len()}));
}
