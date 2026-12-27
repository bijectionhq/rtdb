//! The same database over a disk that loses power.

use super::{common::*, test_data::texts};
use logkeeper_keeper::SimDiskFaults;
use crate::{EmbeddedConfig, EmbeddedDatabase, LocalMemory, OpenError, Simulation, SubmitError, WhenAbsent};
use rtdb_frame_evidence::decision_log::Settled;
use rtdb_domain::scope::DecisionScope;

fn failing() -> SimDiskFaults {
    SimDiskFaults {
        enabled: true, power_loss_ppm: 1_000_000, crash_tear_tail_ppm: 500_000, crash_reorder_ppm: 500_000,
        ..SimDiskFaults::calm()
    }
}

fn reopen(simulation: &Simulation) -> EmbeddedDatabase {
    EmbeddedDatabase::open_memory(simulation, EmbeddedConfig { when_absent: WhenAbsent::Refuse, ..config() }).unwrap()
}

#[test]
fn a_power_loss_keeps_what_was_decided_and_settles_what_was_not() {
    for seed in 0..3 {
        let simulation = Simulation::over(LocalMemory::new(seed, SimDiskFaults::calm()));
        let everyone = DecisionScope::unrestricted();
        let mut database = EmbeddedDatabase::open_memory(&simulation, config()).unwrap();
        assert!(matches!(EmbeddedDatabase::open_memory(&simulation, config()), Err(OpenError::AlreadyOpen)));
        assert!(database.submit(&request(1, vec![define(), put(1, "a")]), PRINCIPAL, &everyone).unwrap().applied());
        let before = database.cut().unwrap();

        simulation.memory().disk().set_faults(failing());
        let lost = request(2, vec![put(2, "b")]);
        let failure = database.submit(&lost, PRINCIPAL, &everyone).unwrap_err();
        assert!(simulation.memory().disk().lost_power(), "seed {seed}");
        drop(database);
        simulation.memory().disk().crash();
        simulation.memory().disk().set_faults(SimDiskFaults::calm());

        let mut database = reopen(&simulation);
        let changed = database.cut().unwrap() != before;
        let held = match failure {
            SubmitError::Unknown(claim) => match database.settle(&claim).unwrap() {
                Settled::Held(tip) => {
                    assert_eq!(tip, claim.tip(), "seed {seed}");
                    true
                }
                Settled::Refused(_) => false,
                other => panic!("seed {seed}: unexpected settlement: {other:?}"),
            },
            SubmitError::Withheld { held: Some(tip), .. } => {
                assert_eq!(tip, database.tip().unwrap(), "seed {seed}");
                true
            }
            SubmitError::Refused(_) => false,
            // An I/O error or a withheld reply alone cannot settle a retry.
            SubmitError::Storage(_) | SubmitError::Withheld { held: None, .. } => changed,
            other => panic!("seed {seed}: unexpected submission error: {other:?}"),
        };
        assert_eq!(texts(&database), if held { vec!["a", "b"] } else { vec!["a"] }, "seed {seed}");
        assert_eq!(changed, held, "seed {seed}");
        assert!(database.submit(&lost, PRINCIPAL, &everyone).unwrap().applied(), "seed {seed}");
        assert_eq!(texts(&database), ["a", "b"], "seed {seed}");
        let after = database.cut().unwrap();
        drop(database);

        // A crash of an idle disk loses nothing.
        simulation.memory().disk().crash();
        assert_eq!(reopen(&simulation).cut().unwrap(), after, "seed {seed}");
    }
}

#[test]
fn the_same_handle_goes_on_after_the_disk_comes_back() {
    for seed in 0..3 {
        let simulation = Simulation::over(LocalMemory::new(seed, SimDiskFaults::calm()));
        let everyone = DecisionScope::unrestricted();
        let mut database = EmbeddedDatabase::open_memory(&simulation, config()).unwrap();
        assert!(database.submit(&request(1, vec![define(), put(1, "a")]), PRINCIPAL, &everyone).unwrap().applied());
        let before = database.cut().unwrap();

        simulation.memory().disk().set_faults(failing());
        let lost = request(2, vec![put(2, "b")]);
        database.submit(&lost, PRINCIPAL, &everyone).unwrap_err();
        // The disk is still gone, so each call tries again and fails.
        assert!(database.submit(&lost, PRINCIPAL, &everyone).is_err(), "seed {seed}");
        simulation.memory().disk().crash();
        simulation.memory().disk().set_faults(SimDiskFaults::calm());

        assert!(database.submit(&lost, PRINCIPAL, &everyone).unwrap().applied(), "seed {seed}");
        assert_eq!(texts(&database), ["a", "b"], "seed {seed}");
        assert_eq!(database.cut().unwrap().basis.version().0, before.basis.version().0 + 1, "seed {seed}");
        assert!(database.unsettled().is_none(), "seed {seed}");
    }
}

#[test]
fn an_erase_that_loses_power_ends_at_the_next_opening() {
    for seed in 0..3 {
        let simulation = Simulation::over(LocalMemory::new(seed, SimDiskFaults::calm()));
        let everyone = DecisionScope::unrestricted();
        let mut database = EmbeddedDatabase::open_memory(&simulation, config()).unwrap();
        let rows = vec![define(), put(1, "kept"), put_of(2, "a secret", b"unit/ada")];
        assert!(database.submit(&request(1, rows), PRINCIPAL, &everyone).unwrap().applied());
        simulation.memory().disk().set_faults(failing());
        let _ = database.checkpoint();
        drop(database);
        simulation.memory().disk().crash();
        simulation.memory().disk().set_faults(SimDiskFaults::calm());

        let mut database = reopen(&simulation);
        assert_eq!(texts(&database), ["kept", "a secret"], "seed {seed}");
        let decided = database.submit(&request(2, vec![erase(b"unit/ada")]), PRINCIPAL, &everyone).unwrap();
        assert!(decided.applied() && decided.interrupted.is_none(), "seed {seed}: {:?}", decided.interrupted);
        assert_eq!(texts(&database), ["kept"], "seed {seed}");
        assert!(!simulation.holds(b"a secret"), "seed {seed}");
    }
}

#[test]
fn simulated_keeper_outlives_the_runtime_that_created_the_config() {
    let simulation = Simulation::over(LocalMemory::new(1, SimDiskFaults::calm()));
    let outer = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
    let config = outer.block_on(async { EmbeddedConfig::new([1; 16], [2; 32]) });
    assert!(config.effects.monotonic.parallel());
    drop(outer);
    let mut database = EmbeddedDatabase::open_memory(&simulation, config.clone()).unwrap();
    database.checkpoint().unwrap();
    let cut = database.cut().unwrap();
    drop(database);
    let reopened = EmbeddedDatabase::open_memory(&simulation, config).unwrap();
    assert_eq!(reopened.cut().unwrap(), cut);
}
