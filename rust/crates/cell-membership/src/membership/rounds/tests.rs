use rtdb_effects::actor::tla::{Tla, transitions};

use super::*;

fn started(news: &[RoundNews]) -> Vec<Round> {
    let mut rounds = Rounds::Resting;
    news.iter().flat_map(|news| {
        let (next, started) = rounds.step(*news);
        rounds = next;
        started
    }).collect()
}

#[test]
fn a_due_round_starts_at_rest_and_waits_during_a_round() {
    let resting = Rounds::Resting;
    for round in [Round::Discover, Round::Follow] {
        let due = RoundNews::Due(round);
        let (running, effect) = resting.turn(due);
        assert_eq!(running, Rounds::Running { round, discover: false, follow: false });
        assert_eq!(effect, Some(round));
        let (queued, effect) = running.turn(due);
        assert_eq!(effect, None);
        assert_eq!(queued.turn(RoundNews::Ended), (running, Some(round)));
    }
}

#[test]
fn what_falls_due_during_a_round_runs_once_after_it() {
    use Round::Follow;
    use RoundNews::{Due, Ended};
    assert_eq!(started(&[Due(Follow), Due(Follow), Due(Follow)]), [Follow]);
    assert_eq!(started(&[Due(Follow), Due(Follow), Due(Follow), Ended, Ended]), [Follow, Follow]);
}

#[test]
fn the_kind_that_did_not_run_last_goes_first() {
    use Round::{Discover, Follow};
    use RoundNews::{Due, Ended};
    assert_eq!(started(&[Due(Discover), Due(Discover), Due(Follow), Ended, Ended]), [Discover, Follow, Discover]);
    assert_eq!(started(&[Due(Follow), Due(Follow), Due(Discover), Ended, Ended]), [Follow, Discover, Follow]);
}

#[test]
fn a_new_request_preserves_the_other_pending_kind() {
    use Round::{Discover, Follow};
    use RoundNews::{Due, Ended};
    for (running, other) in [(Discover, Follow), (Follow, Discover)] {
        assert_eq!(
            started(&[Due(running), Due(other), Due(running), Ended, Ended, Ended]),
            [running, other, running],
        );
    }
}

impl Tla for Round {
    fn tla(&self) -> String {
        match self {
            Self::Discover => "discover",
            Self::Follow => "follow",
        }.tla()
    }
}

impl Tla for Rounds {
    fn tla(&self) -> String {
        let bool = |is: bool| if is { "TRUE" } else { "FALSE" };
        match self {
            Self::Resting => "[round |-> \"none\", discover |-> FALSE, follow |-> FALSE]".into(),
            Self::Running { round, discover, follow } => {
                format!("[round |-> {}, discover |-> {}, follow |-> {}]", round.tla(), bool(*discover), bool(*follow))
            }
        }
    }
}

impl Tla for RoundNews {
    fn tla(&self) -> String {
        match self {
            Self::Due(round) => format!("[kind |-> \"due\", round |-> {}]", round.tla()),
            Self::Ended => "[kind |-> \"ended\"]".into(),
        }
    }
}

/// `verification/tla/check.py` runs this test for the module that TLC checks, and names the directory it goes to.
#[test]
fn the_transitions_are_written_for_tlc() {
    let messages = [RoundNews::Due(Round::Discover), RoundNews::Due(Round::Follow), RoundNews::Ended];
    // At rest, or one of two rounds with each kind kept or not.
    let module = transitions("RoundsTransitions", Rounds::Resting, &messages, 9);
    assert_eq!(module.matches("[from |-> ").count(), 9 * messages.len());
    if let Some(directory) = std::env::var_os("RTDB_TLA_EXPORT") {
        std::fs::write(std::path::Path::new(&directory).join("RoundsTransitions.tla"), module).unwrap();
    }
}
