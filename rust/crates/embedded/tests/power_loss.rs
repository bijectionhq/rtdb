//! The same database over a disk that loses power.
mod common;

use common::*;
use logkeeper_keeper::SimDiskFaults;
use rtdb_embedded::{EmbeddedConfig, EmbeddedDatabase, LocalMemory, OpenError, Simulation, SubmitError, WhenAbsent};
use rtdb_history::decision_log::Settled;
use rtdb_value::labels::DecisionVisibility;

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
        let everyone = DecisionVisibility::unrestricted();
        let mut database = EmbeddedDatabase::open_memory(&simulation, config()).unwrap();
        assert!(matches!(EmbeddedDatabase::open_memory(&simulation, config()), Err(OpenError::AlreadyOpen)));
        assert!(database.submit(&request(1, vec![define(), put(1, "a")]), PRINCIPAL, &everyone).unwrap().applied());
        let before = database.cut().unwrap();

        simulation.memory().disk().set_faults(failing());
        let lost = request(2, vec![put(2, "b")]);
        let claim = match database.submit(&lost, PRINCIPAL, &everyone) {
            Err(SubmitError::Unknown(claim)) => Some(claim),
            Err(SubmitError::Storage(_)) => None,
            other => panic!("seed {seed}: decided without power: {other:?}"),
        };
        assert!(simulation.memory().disk().lost_power(), "seed {seed}");
        drop(database);
        simulation.memory().disk().crash();
        simulation.memory().disk().set_faults(SimDiskFaults::calm());

        let mut database = reopen(&simulation);
        let held = match claim.map(|claim| (database.settle(&claim).unwrap(), claim.tip)) {
            Some((Settled::Held(tip), sent)) => {
                assert_eq!(tip, sent, "seed {seed}");
                true
            }
            Some((Settled::Refused(_), _)) | None => false,
            Some((other, _)) => panic!("seed {seed}: an opening left the outcome open: {other:?}"),
        };
        assert_eq!(texts(&database), if held { vec!["a", "b"] } else { vec!["a"] }, "seed {seed}");
        assert_eq!(database.cut().unwrap() != before, held, "seed {seed}");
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
fn an_erase_that_loses_power_ends_at_the_next_opening() {
    for seed in 0..3 {
        let simulation = Simulation::over(LocalMemory::new(seed, SimDiskFaults::calm()));
        let everyone = DecisionVisibility::unrestricted();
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
