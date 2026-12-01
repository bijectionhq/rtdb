use std::collections::BTreeMap;
use std::error::Error;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::{env, fs, thread};

use rtdb_logkeeper::simulation::{Observation, Scenario, SimulationFailure, simulate};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const VERSION: u32 = 1;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Report {
    version: u32,
    executable: String,
    scenario: Scenario,
    trace: Vec<Observation>,
    failure: Option<SimulationFailure>,
}

impl Report {
    fn run(executable: &str, scenario: Scenario) -> Self {
        let mut trace = Vec::new();
        let failure = match catch_unwind(AssertUnwindSafe(|| simulate(&scenario, &mut trace))) {
            Ok(result) => result.err(),
            Err(panic) => {
                let message = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("non-string panic payload");
                Some(SimulationFailure {
                    check: format!("panic: {message}"),
                    message: message.to_owned(),
                })
            }
        };
        Self {
            version: VERSION,
            executable: executable.to_owned(),
            scenario,
            trace,
            failure,
        }
    }

    fn read(path: &Path) -> Result<Self> {
        Ok(serde_json::from_slice(&fs::read(path)?)?)
    }

    fn failure_signature(&self) -> Option<(&str, Option<&Observation>)> {
        let failure = self.failure.as_ref()?;
        let checkpoint = self.trace.iter().rev().find(|event| {
            !matches!(
                event,
                Observation::ReopenedTornJournal(_)
                    | Observation::ReplicaPartitioned(_)
                    | Observation::LagObserved(_)
            )
        });
        Some((&failure.check, checkpoint))
    }

    fn replay(&self, executable: &str) -> Result<()> {
        if self.version != VERSION {
            return Err("unsupported simulation report version".into());
        }
        if self.executable != executable {
            return Err("replay requires the original simulation executable".into());
        }
        let actual = Self::run(executable, self.scenario.clone());
        if actual.trace != self.trace
            || actual.failure.as_ref().map(|failure| &failure.check)
                != self.failure.as_ref().map(|failure| &failure.check)
        {
            let first = self
                .trace
                .iter()
                .zip(&actual.trace)
                .position(|(a, b)| a != b);
            let position = first.unwrap_or_else(|| self.trace.len().min(actual.trace.len()));
            return Err(format!("replay diverged at observation {position}: expected {:?} with {:?}, observed {:?} with {:?}",
                self.trace.get(position), self.failure.as_ref().map(|failure| &failure.check),
                actual.trace.get(position), actual.failure.as_ref().map(|failure| &failure.check)).into());
        }
        Ok(())
    }

    fn minimize(&self, executable: &str) -> Result<Self> {
        self.replay(executable)?;
        let original = self
            .failure_signature()
            .ok_or("only a failing scenario can be minimized")?;
        let mut minimal = self.scenario.clone();
        let simplifications: [fn(&mut Scenario); 3] = [
            |scenario| scenario.torn_journal = None,
            |scenario| scenario.lagging_replica = None,
            |scenario| scenario.seed = 0,
        ];
        for simplify in simplifications {
            let mut candidate = minimal.clone();
            simplify(&mut candidate);
            if candidate == minimal {
                continue;
            }
            let simplified = Self::run(executable, candidate);
            if simplified.failure_signature() == Some(original) {
                simplified.replay(executable)?;
                minimal = simplified.scenario;
            }
        }
        Ok(Self::run(executable, minimal))
    }
}

fn corpus(executable: &str, path: &Path) -> Result<()> {
    let scenarios: Vec<Scenario> = serde_json::from_slice(&fs::read(path)?)?;
    if scenarios.is_empty() {
        return Err("the regression corpus is empty".into());
    }
    for scenario in scenarios {
        emit(&Report::run(executable, scenario))?;
    }
    Ok(())
}

fn emit(report: &Report) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(report)?);
    match &report.failure {
        Some(failure) => Err(failure.to_string().into()),
        None => Ok(()),
    }
}

fn campaign(executable: &str, first: u64, count: u64, jobs: usize, output: PathBuf) -> Result<()> {
    if jobs == 0 || count == 0 {
        return Err("seed and worker counts must be positive".into());
    }
    let end = first.checked_add(count).ok_or("seed interval overflows")?;
    let worker_count = (jobs as u64).min(count);
    let (observed, failures) = thread::scope(|scope| {
        let workers: Vec<_> = (0..worker_count)
            .map(|worker| {
                scope.spawn(move || {
                    let mut observed = BTreeMap::new();
                    let mut failures = BTreeMap::new();
                    let mut seed = first + worker;
                    while seed < end {
                        let report = Report::run(executable, Scenario::from_seed(seed));
                        for event in &report.trace {
                            *observed.entry(format!("{event:?}")).or_insert(0_u64) += 1;
                        }
                        if report.failure.is_none() {
                            let scenario = &report.scenario;
                            let combination = format!(
                                "{:?}; torn: {}; partition: {}",
                                scenario.fault,
                                scenario.torn_journal.is_some(),
                                scenario.lagging_replica.is_some()
                            );
                            *observed.entry(combination).or_insert(0_u64) += 1;
                        }
                        if let Some(failure) = &report.failure {
                            let group = (
                                failure.check.clone(),
                                format!("{:?}", report.scenario.fault),
                            );
                            failures.entry(group).or_insert(report);
                        }
                        let Some(next) = seed.checked_add(worker_count) else {
                            break;
                        };
                        seed = next;
                    }
                    (observed, failures)
                })
            })
            .collect();

        let mut observed = BTreeMap::new();
        let mut failures: BTreeMap<_, Report> = BTreeMap::new();
        for worker in workers {
            let (events, examples) = worker.join().expect("simulation worker panicked");
            for (event, count) in events {
                *observed.entry(event).or_insert(0_u64) += count;
            }
            for (group, report) in examples {
                if failures
                    .get(&group)
                    .is_none_or(|old| report.scenario.seed < old.scenario.seed)
                {
                    failures.insert(group, report);
                }
            }
        }
        (observed, failures)
    });

    println!("{}", serde_json::to_string_pretty(&observed)?);
    if failures.is_empty() {
        return Ok(());
    }
    fs::create_dir_all(&output)?;
    for (number, report) in failures.values().enumerate() {
        let path = output.join(format!("failure-{}-{number}.json", report.scenario.seed));
        fs::write(&path, serde_json::to_vec_pretty(report)?)?;
        eprintln!("{}", path.display());
    }
    Err(format!("{} failing groups", failures.len()).into())
}

fn main() -> Result<()> {
    let executable = format!("{:x}", Sha256::digest(fs::read(env::current_exe()?)?));
    let args: Vec<_> = env::args().skip(1).collect();
    match args.as_slice() {
        [command, seed] if command == "run" => emit(&Report::run(&executable, Scenario::from_seed(seed.parse()?))),
        [command, path] if command == "corpus" => corpus(&executable, Path::new(path)),
        [command, path] if command == "replay" => Report::read(Path::new(path))?.replay(&executable),
        [command, path] if command == "minimize" => {
            let report = Report::read(Path::new(path))?.minimize(&executable)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        [command, first, count, jobs, output] if command == "campaign" =>
            campaign(&executable, first.parse()?, count.parse()?, jobs.parse()?, output.into()),
        _ => Err("usage: production_dst run SEED | corpus FILE | replay REPORT | minimize REPORT | campaign FIRST COUNT JOBS OUT".into()),
    }
}
